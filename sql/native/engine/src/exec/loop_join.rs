// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `CartesianProductExec` của Spark và phần tính điều kiện của phép nối dừng ở cặp khớp đầu.

use std::fmt;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, UInt32Array};
use arrow::compute::{filter_record_batch, take};
use arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

use super::join_table::{copy_batches, has_dynamic_columns, row_bytes};
use super::shuffled_join::{reserve_step, Driver, DriverStream, Feed, OUTPUT_BYTES};
use super::{batch_with_rows, plan_properties};
use crate::error::{EngineError, Result};
use crate::expr::{evaluate_prefix, ExprRef, Prefix};
use crate::memory::{Reservation, TaskMemory};
use crate::spill::{SpillDirectory, SpillFile, SpillReader, SpillWriter};

/// Cỡ khối gom batch bên phải.
const CHUNK_BYTES: usize = 8 << 20;
/// Số dòng gom tối đa một khối, cho bên phải không có cột.
const CHUNK_ROWS: usize = 1 << 20;
/// Số cặp của lần tính đầu tiên sau khi bỏ qua một dòng quét đã khớp.
const RETRY_PAIRS: usize = 32;

/// Điều kiện của SEMI, ANTI, EXISTENCE: lỗi sau cặp khớp đầu của một dòng quét không được báo.
/// `matched`: dòng đầu đã khớp từ trước.
pub(super) fn stopping_mask(
    pairs: &RecordBatch,
    condition: &ExprRef,
    groups: &[u32],
    matched: bool,
) -> Result<Prefix<ArrayRef>> {
    let total = pairs.num_rows();
    if groups.len() != total {
        return Err(EngineError::internal("số nhóm khác số cặp của điều kiện"));
    }
    let mut values: Vec<bool> = Vec::with_capacity(total);
    let mut hit = groups.first().copied().filter(|_| matched);
    let mut start = 0;
    let mut window = total;
    let mut failure = None;
    while start < total {
        let length = window.min(total - start);
        let part = pairs.slice(start, length);
        let prefix = evaluate_prefix(&part, |part| condition.evaluate(part))?;
        let mask = prefix
            .value
            .as_boolean_opt()
            .ok_or_else(|| EngineError::internal("điều kiện nối không trả Boolean"))?;
        for (index, &group) in groups.iter().skip(start).take(mask.len()).enumerate() {
            let pass = mask.is_valid(index) && mask.value(index);
            if pass {
                hit = Some(group);
            }
            values.push(pass);
        }
        let Some(error) = prefix.error else {
            start += length;
            window = window.saturating_mul(2);
            continue;
        };
        let failed = start + mask.len();
        let group = groups.get(failed).copied();
        if !matches!(error, EngineError::Row(_)) || group.is_none() || hit != group {
            failure = Some(error);
            break;
        }
        // Dòng đã khớp nên Spark không tính các cặp còn lại của nó
        let skipped = groups[failed..]
            .iter()
            .take_while(|&&g| Some(g) == group)
            .count();
        start = failed + skipped;
        values.resize(start, false);
        window = RETRY_PAIRS;
    }
    Ok(Prefix {
        value: Arc::new(BooleanArray::from(values)),
        error: failure,
    })
}

/// Các dòng bên phải, giữ trong bộ nhớ tới khi hết phần được cấp thì ghi cả ra đĩa.
struct Store {
    schema: SchemaRef,
    directory: Arc<SpillDirectory>,
    reservation: Reservation,
    pending: Vec<RecordBatch>,
    pending_bytes: usize,
    pending_rows: usize,
    chunks: Vec<RecordBatch>,
    chunk_bytes: usize,
    writer: Option<SpillWriter>,
    file: Option<SpillFile>,
}

impl Store {
    fn add(&mut self, batch: RecordBatch) -> Result<()> {
        self.pending_bytes += batch.get_array_memory_size();
        self.pending_rows += batch.num_rows();
        self.pending.push(batch);
        if self.pending_bytes >= CHUNK_BYTES || self.pending_rows >= CHUNK_ROWS {
            self.combine()?;
        }
        if self.writer.is_none() {
            let wanted = reserve_step(self.chunk_bytes + self.pending_bytes);
            if !self.reservation.try_resize(wanted) {
                self.spill()?;
            }
        }
        Ok(())
    }

    fn combine(&mut self) -> Result<()> {
        let chunk = match self.pending.len() {
            0 => return Ok(()),
            1 => self.pending.remove(0),
            _ => copy_batches(&self.schema, &self.pending)?,
        };
        self.pending.clear();
        self.pending_bytes = 0;
        self.pending_rows = 0;
        match &mut self.writer {
            Some(writer) => writer.write(&chunk)?,
            None => {
                self.chunk_bytes += chunk.get_array_memory_size();
                self.chunks.push(chunk);
            }
        }
        Ok(())
    }

    fn spill(&mut self) -> Result<()> {
        let mut writer = self.directory.writer(Arc::clone(&self.schema))?;
        for chunk in self.chunks.drain(..) {
            writer.write(&chunk)?;
        }
        log::debug!("tích Descartes ghi bên phải ra đĩa");
        self.writer = Some(writer);
        self.chunk_bytes = 0;
        self.reservation.free();
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        self.combine()?;
        if let Some(writer) = self.writer.take() {
            self.file = Some(writer.finish()?);
        }
        Ok(())
    }

    fn is_empty(&self) -> bool {
        self.chunks.is_empty() && self.file.is_none()
    }
}

/// Các cặp của một batch trái với một khối phải.
struct Picked {
    left: RecordBatch,
    right: RecordBatch,
    left_rows: Vec<u32>,
    right_rows: Vec<u32>,
}

struct CartesianDriver {
    build: Feed,
    building: bool,
    stream: Feed,
    rows: Store,
    /// Batch trái đang quét và dòng hiện tại.
    left: Option<(RecordBatch, usize)>,
    /// Khối phải đang ghép và dòng kế tiếp của nó.
    right: Option<RecordBatch>,
    offset: usize,
    next_chunk: usize,
    reader: Option<SpillReader>,
    picked: Option<Picked>,
    condition: Option<ExprRef>,
    pair_schema: SchemaRef,
    schema: SchemaRef,
    batch_size: usize,
}

impl CartesianDriver {
    fn read_chunk(&mut self) -> Result<Option<RecordBatch>> {
        if let Some(file) = &self.rows.file {
            if self.reader.is_none() {
                self.reader = Some(file.open()?);
            }
            return self.reader.as_mut().and_then(Iterator::next).transpose();
        }
        let chunk = self.rows.chunks.get(self.next_chunk).cloned();
        self.next_chunk += 1;
        Ok(chunk)
    }

    fn rewind(&mut self) {
        self.reader = None;
        self.next_chunk = 0;
    }

    /// Thứ tự của Spark là từng dòng trái rồi mọi dòng phải.
    fn gather(&mut self) -> Result<()> {
        let Some((batch, mut row)) = self.left.take() else {
            return Ok(());
        };
        // Bên phải rỗng thì vẫn đọc hết bên trái như Spark
        if self.rows.is_empty() {
            return Ok(());
        }
        // Chỉ một khối trong bộ nhớ thì một batch ra gồm được nhiều dòng trái
        let single = self.rows.file.is_none() && self.rows.chunks.len() == 1;
        let mut left_rows = Vec::new();
        let mut right_rows = Vec::new();
        let mut used = None;
        let mut bytes = 0_usize;
        while row < batch.num_rows() && left_rows.len() < self.batch_size && bytes < OUTPUT_BYTES {
            let chunk = match self.right.take() {
                Some(chunk) => chunk,
                None => match self.read_chunk()? {
                    Some(chunk) => chunk,
                    None => {
                        row += 1;
                        self.rewind();
                        continue;
                    }
                },
            };
            let measured = has_dynamic_columns(&batch) || has_dynamic_columns(&chunk);
            while self.offset < chunk.num_rows()
                && left_rows.len() < self.batch_size
                && bytes < OUTPUT_BYTES
            {
                left_rows.push(row as u32);
                right_rows.push(self.offset as u32);
                if measured {
                    bytes += row_bytes(&batch, row) + row_bytes(&chunk, self.offset);
                }
                self.offset += 1;
            }
            used = Some(chunk.clone());
            if self.offset < chunk.num_rows() {
                self.right = Some(chunk);
                break;
            }
            self.offset = 0;
            if !single {
                break;
            }
            row += 1;
            self.right = Some(chunk);
        }
        if let Some(right) = used {
            self.picked = Some(Picked {
                left: batch.clone(),
                right,
                left_rows,
                right_rows,
            });
        }
        if row < batch.num_rows() {
            self.left = Some((batch, row));
        }
        Ok(())
    }
}

/// Cột của `batch` tại các dòng đã chọn.
fn take_columns(batch: &RecordBatch, rows: Vec<u32>) -> Result<Vec<ArrayRef>> {
    let indices = UInt32Array::from(rows);
    batch
        .columns()
        .iter()
        .map(|column| Ok(take(column.as_ref(), &indices, None)?))
        .collect()
}

impl Driver for CartesianDriver {
    fn advance(&mut self, cx: &mut Context<'_>) -> Poll<Result<bool>> {
        if self.building {
            match ready!(self.build.poll(cx)) {
                Ok(Some((batch, _))) => {
                    return Poll::Ready(self.rows.add(batch).map(|()| false));
                }
                Ok(None) => {
                    self.building = false;
                    if let Err(error) = self.rows.finish() {
                        return Poll::Ready(Err(error));
                    }
                }
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
        if self.left.is_none() {
            match ready!(self.stream.poll(cx)) {
                Ok(Some((batch, _))) => self.left = Some((batch, 0)),
                Ok(None) => return Poll::Ready(Ok(true)),
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
        Poll::Ready(self.gather().map(|()| false))
    }

    fn flush(&mut self) -> Result<Prefix<RecordBatch>> {
        let Some(picked) = self.picked.take() else {
            return Ok(Prefix {
                value: RecordBatch::new_empty(Arc::clone(&self.schema)),
                error: None,
            });
        };
        let rows = picked.left_rows.len();
        let mut columns = take_columns(&picked.left, picked.left_rows)?;
        columns.extend(take_columns(&picked.right, picked.right_rows)?);
        let Some(condition) = &self.condition else {
            return Ok(Prefix {
                value: batch_with_rows(&self.schema, columns, rows)?,
                error: None,
            });
        };
        let pairs = batch_with_rows(&self.pair_schema, columns, rows)?;
        let prefix = evaluate_prefix(&pairs, |pairs| condition.evaluate(pairs))?;
        let mask = prefix
            .value
            .as_boolean_opt()
            .ok_or_else(|| EngineError::internal("điều kiện nối không trả Boolean"))?;
        let kept = filter_record_batch(&pairs.slice(0, mask.len()), mask)?;
        Ok(Prefix {
            value: batch_with_rows(&self.schema, kept.columns().to_vec(), kept.num_rows())?,
            error: prefix.error,
        })
    }
}

/// Con thứ nhất là bên trái, con thứ hai là bên phải.
#[derive(Debug)]
pub struct CartesianExec {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    condition: Option<ExprRef>,
    pair_schema: SchemaRef,
    schema: SchemaRef,
    batch_size: usize,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl CartesianExec {
    pub fn new(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        condition: Option<ExprRef>,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        if batch_size == 0 {
            return Err(EngineError::internal(
                "batch_size của tích Descartes phải lớn hơn 0",
            ));
        }
        if condition
            .as_ref()
            .is_some_and(|c| c.data_type() != &DataType::Boolean)
        {
            return Err(EngineError::internal("điều kiện nối không phải Boolean"));
        }
        let fields: Vec<_> = left
            .schema()
            .fields()
            .iter()
            .chain(right.schema().fields())
            .cloned()
            .collect();
        let expected = fields.iter().map(|field| field.data_type());
        if !schema.fields().iter().map(|f| f.data_type()).eq(expected) {
            return Err(EngineError::internal(
                "cột đầu ra của tích Descartes không khớp hai bên",
            ));
        }
        Ok(Self {
            left,
            right,
            condition,
            pair_schema: Arc::new(Schema::new(fields)),
            properties: plan_properties(Arc::clone(&schema)),
            schema,
            batch_size,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for CartesianExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("CartesianExec")
    }
}

impl ExecutionPlan for CartesianExec {
    fn name(&self) -> &str {
        "CartesianExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.left, &self.right]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        match <[_; 2]>::try_from(children) {
            Ok([left, right]) => Ok(Arc::new(Self::new(
                left,
                right,
                self.condition.clone(),
                Arc::clone(&self.schema),
                self.batch_size,
            )?)),
            Err(_) => Err(EngineError::internal("phép nối cần đúng hai con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let cancellation = context.session_config().get_extension();
        let rows = Store {
            schema: self.right.schema(),
            directory: SpillDirectory::of(&context),
            reservation: TaskMemory::of(&context).reservation(),
            pending: Vec::new(),
            pending_bytes: 0,
            pending_rows: 0,
            chunks: Vec::new(),
            chunk_bytes: 0,
            writer: None,
            file: None,
        };
        let left = self.left.execute(partition, Arc::clone(&context))?;
        let right = self.right.execute(partition, context)?;
        let driver = CartesianDriver {
            build: Feed::new(right, Vec::new()),
            building: true,
            stream: Feed::new(left, Vec::new()),
            rows,
            left: None,
            right: None,
            offset: 0,
            next_chunk: 0,
            reader: None,
            picked: None,
            condition: self.condition.clone(),
            pair_schema: Arc::clone(&self.pair_schema),
            schema: Arc::clone(&self.schema),
            batch_size: self.batch_size,
        };
        Ok(Box::pin(DriverStream::new(
            Arc::clone(&self.schema),
            driver,
            cancellation,
            BaselineMetrics::new(&self.metrics, partition),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::Int32Type;
    use datafusion_execution::config::SessionConfig;
    use futures::{FutureExt, StreamExt};

    use super::*;
    use crate::exec::testing::{int_batch, int_schema, source};
    use crate::expr::SparkExpr;

    /// Đọc một cột: dương là true, âm thì lỗi.
    #[derive(Debug)]
    struct Positive(usize);

    impl SparkExpr for Positive {
        fn data_type(&self) -> &DataType {
            &DataType::Boolean
        }

        fn can_raise(&self) -> bool {
            true
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            let column = batch.column(self.0);
            let values = column.as_primitive::<Int32Type>();
            if let Some(row) =
                (0..values.len()).find(|&i| values.is_valid(i) && values.value(i) < 0)
            {
                return Err(EngineError::at_row(2, row, &[column]));
            }
            let result: BooleanArray = values.iter().map(|v| v.map(|v| v > 0)).collect();
            Ok(Arc::new(result))
        }
    }

    fn mask(values: &[i32], groups: &[u32], matched: bool) -> (Vec<bool>, bool) {
        let pairs = int_batch(values.iter().copied().map(Some).collect());
        let condition: ExprRef = Arc::new(Positive(0));
        let result = stopping_mask(&pairs, &condition, groups, matched).unwrap();
        let mask = result.value.as_boolean();
        let flags = mask.iter().map(|v| v == Some(true)).collect();
        (flags, result.error.is_some())
    }

    // Nguồn: semiJoin trong HashJoin.scala dùng buildIter.exists nên dừng ở cặp khớp
    #[test]
    fn loi_sau_cap_khop_khong_duoc_bao() {
        let (flags, failed) = mask(&[1, -1, 0, 2], &[0, 0, 1, 1], false);
        assert_eq!((flags, failed), (vec![true, false, false, true], false));
        let (flags, failed) = mask(&[1, -1, -1, 0, -1], &[0, 0, 0, 1, 1], false);
        assert_eq!((flags, failed), (vec![true, false, false, false], true));
        let (flags, failed) = mask(&[-1, 5], &[0, 1], true);
        assert_eq!((flags, failed), (vec![false, true], false));
        assert_eq!(mask(&[-1], &[0], false), (vec![], true));
    }

    type Row = Vec<Option<i32>>;

    /// Chạy tích Descartes với bộ nhớ `limit` byte, trả dòng kết quả và có lỗi hay không.
    fn product(left: &[i32], right: &[&[i32]], condition: bool, limit: usize) -> (Vec<Row>, bool) {
        let batch = |values: &[i32]| int_batch(values.iter().copied().map(Some).collect());
        let field = int_schema().fields()[0].clone();
        let schema = Arc::new(Schema::new(vec![field.clone(), field]));
        let right = right.iter().map(|values| batch(values)).collect();
        let plan = CartesianExec::new(
            source(int_schema(), vec![batch(left)]),
            source(int_schema(), right),
            condition.then(|| Arc::new(Positive(1)) as ExprRef),
            schema,
            3,
        )
        .unwrap();
        let config = SessionConfig::new().with_extension(TaskMemory::limited(limit));
        let context = TaskContext::default().with_session_config(config);
        let stream = plan.execute(0, Arc::new(context)).unwrap();
        let mut rows = Vec::new();
        for item in stream.collect::<Vec<_>>().now_or_never().unwrap() {
            let Ok(batch) = item else {
                return (rows, true);
            };
            for row in 0..batch.num_rows() {
                let value = |c: &ArrayRef| Some(c.as_primitive::<Int32Type>().value(row));
                rows.push(batch.columns().iter().map(value).collect());
            }
        }
        (rows, false)
    }

    // Nguồn: UnsafeCartesianRDD lặp mọi dòng phải cho từng dòng trái
    #[test]
    fn thu_tu_theo_ben_trai_ke_ca_khi_ghi_dia() {
        let pair = |l, r| vec![Some(l), Some(r)];
        let expected = [
            pair(1, 7),
            pair(1, 8),
            pair(1, 9),
            pair(2, 7),
            pair(2, 8),
            pair(2, 9),
        ];
        for limit in [usize::MAX, 0] {
            let (rows, failed) = product(&[1, 2], &[&[7, 8], &[9]], false, limit);
            assert_eq!((rows.as_slice(), failed), (expected.as_slice(), false));
        }
        let empty: (Vec<Row>, bool) = (Vec::new(), false);
        assert_eq!(product(&[1, 2], &[], false, usize::MAX), empty);
        assert_eq!(product(&[], &[&[1]], false, usize::MAX), empty);
    }

    #[test]
    fn dieu_kien_loc_va_bao_loi_dung_cho() {
        let (rows, failed) = product(&[1], &[&[5, 0, -1, 6]], true, usize::MAX);
        assert_eq!((rows, failed), (vec![vec![Some(1), Some(5)]], true));
    }
}
