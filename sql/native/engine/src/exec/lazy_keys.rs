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

//! Khoá sau khoá đầu có thể lỗi: chỉ báo lỗi khi có dòng khác bằng dòng đó ở các khoá đứng trước.

use std::collections::VecDeque;
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{new_null_array, Array, ArrayRef, RecordBatch};
use arrow::compute::{concat, SortOptions};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::row::{OwnedRow, Rows};
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::MetricsSet;
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};

use super::sort::{batch_bytes, normalize, reserve};
use super::{plan_properties, Cancellation, GroupLimit, SortExec, SortKey};
use crate::error::{EngineError, Result};
use crate::expr::nested_compare::KeyRows;
use crate::expr::{ExprRef, SparkExpr};
use crate::memory::{Reservation, TaskMemory};
use crate::spill::{SpillDirectory, SpillFile, SpillReader, SpillWriter};

/// Dựng Sort của kế hoạch. Khoá sau có thể lỗi thì thêm bước xét lỗi sau khi sắp.
pub fn sort_operator(
    input: Arc<dyn ExecutionPlan>,
    keys: Vec<SortKey>,
    fetch: Option<u64>,
    swap_nulls: bool,
    limit: Option<GroupLimit>,
    schema: SchemaRef,
    batch_size: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    // Top K không so đủ các cặp bằng nhau nên vẫn báo lỗi ngay
    let deepest = keys.iter().rposition(|key| key.expr.can_raise());
    let Some(deepest) = deepest.filter(|&at| at > 0 && fetch.is_none()) else {
        let sort = SortExec::new(input, keys, fetch, swap_nulls, schema, batch_size)?;
        return Ok(Arc::new(match limit {
            Some(limit) => sort.with_group_limit(limit)?,
            None => sort,
        }));
    };
    let failed = Arc::new(AtomicBool::new(false));
    let tolerant = keys
        .iter()
        .enumerate()
        .map(|(index, key)| {
            let mut key = key.clone();
            if index > 0 && key.expr.can_raise() {
                key.expr = Arc::new(Tolerant {
                    inner: Arc::clone(&key.expr),
                    failed: Arc::clone(&failed),
                });
            }
            key
        })
        .collect();
    // Không bỏ sớm dòng theo nhóm, vì dòng bị bỏ có thể khiến Spark tính tới khoá lỗi
    let sort = SortExec::new(input, tolerant, None, swap_nulls, schema, batch_size)?;
    let properties = plan_properties(sort.schema());
    Ok(Arc::new(TieCheckExec {
        sort: Arc::new(sort),
        keys: keys.into(),
        deepest,
        failed,
        properties,
    }))
}

fn is_row_error(error: &EngineError) -> bool {
    matches!(error, EngineError::Row(_) | EngineError::SparkInternal(_))
}

/// Tính cả batch, dòng lỗi nhận null và được báo cho failed. Chia đôi để đỡ phải tính lại.
fn evaluate_rows(
    expr: &dyn SparkExpr,
    batch: &RecordBatch,
    mut failed: impl FnMut(usize, EngineError),
) -> Result<ArrayRef> {
    let mut parts = Vec::new();
    // Đoạn đứng trước nằm trên cùng nên kết quả giữ đúng thứ tự
    let mut ranges = vec![(0, batch.num_rows())];
    while let Some((start, rows)) = ranges.pop() {
        match expr.evaluate(&batch.slice(start, rows)) {
            Ok(values) => parts.push(values),
            Err(error) if rows == 0 || !is_row_error(&error) => return Err(error),
            Err(_) if rows > 1 => {
                let half = rows / 2;
                ranges.push((start + half, rows - half));
                ranges.push((start, half));
            }
            Err(error) => {
                failed(start, error);
                parts.push(new_null_array(expr.data_type(), 1));
            }
        }
    }
    if parts.len() == 1 {
        return Ok(parts.swap_remove(0));
    }
    let parts: Vec<&dyn Array> = parts.iter().map(|part| part.as_ref()).collect();
    Ok(concat(&parts)?)
}

/// Khoá có thể lỗi: dòng lỗi nhận null và bật cờ để sắp xong mới xét.
#[derive(Debug)]
struct Tolerant {
    inner: ExprRef,
    failed: Arc<AtomicBool>,
}

impl SparkExpr for Tolerant {
    fn data_type(&self) -> &DataType {
        self.inner.data_type()
    }

    fn can_raise(&self) -> bool {
        false
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        evaluate_rows(self.inner.as_ref(), batch, |_, _| {
            self.failed.store(true, Ordering::Relaxed);
        })
    }
}

/// Đứng trên Sort, chỉ làm việc khi Sort gặp dòng lỗi.
#[derive(Debug)]
struct TieCheckExec {
    sort: Arc<dyn ExecutionPlan>,
    /// Khoá gốc, vẫn báo lỗi.
    keys: Arc<[SortKey]>,
    /// Vị trí khoá sâu nhất có thể lỗi.
    deepest: usize,
    failed: Arc<AtomicBool>,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for TieCheckExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "TieCheckExec: keys={}", self.keys.len())
    }
}

impl ExecutionPlan for TieCheckExec {
    fn name(&self) -> &str {
        "TieCheckExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.sort]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(sort), true) => Ok(Arc::new(Self {
                sort,
                keys: Arc::clone(&self.keys),
                deepest: self.deepest,
                failed: Arc::clone(&self.failed),
                properties: Arc::clone(&self.properties),
            })),
            _ => Err(EngineError::internal("TieCheckExec cần đúng một toán tử con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let checker = Checker::new(
            Arc::clone(&self.keys),
            self.deepest,
            &context,
            self.schema(),
        )?;
        Ok(Box::pin(TieCheckStream {
            schema: self.schema(),
            input: Some(self.sort.execute(partition, context)?),
            failed: Arc::clone(&self.failed),
            checker: Some(checker),
            replay: None,
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.sort.metrics()
    }
}

/// Lỗi của khoá ở vị trí level.
struct Failure {
    level: usize,
    error: EngineError,
}

/// Đọc đầu ra đã sắp và tìm dòng lỗi mà Spark chắc chắn phải tính.
struct Checker {
    keys: Arc<[SortKey]>,
    /// Mã hoá riêng từng khoá đứng trước khoá lỗi sâu nhất, để đếm số khoá đầu bằng nhau.
    converters: Vec<KeyRows>,
    /// Khoá của dòng cuối batch trước.
    previous: Option<Vec<OwnedRow>>,
    /// Dòng ngay trước bị lỗi, còn chờ xét với dòng sau.
    pending: Option<Failure>,
    /// Lỗi Spark chắc chắn gặp, lấy ở khoá đứng sớm nhất.
    raised: Option<Failure>,
    held: Held,
    cancellation: Option<Arc<Cancellation>>,
}

impl Checker {
    fn new(
        keys: Arc<[SortKey]>,
        deepest: usize,
        context: &TaskContext,
        schema: SchemaRef,
    ) -> Result<Self> {
        let converters = keys
            .iter()
            .take(deepest)
            .map(|key| {
                let field = (key.expr.data_type().clone(), SortOptions::default());
                KeyRows::new(&[field])
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            keys,
            converters,
            previous: None,
            pending: None,
            raised: None,
            held: Held::new(context, schema),
            cancellation: context.session_config().get_extension(),
        })
    }

    fn push(&mut self, batch: RecordBatch) -> Result<()> {
        if self.cancellation.as_ref().is_some_and(|c| (c.0)()) {
            return Err(EngineError::Cancelled);
        }
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        let mut failures: Vec<Option<Failure>> = (0..rows).map(|_| None).collect();
        let mut encoded = Vec::with_capacity(self.converters.len());
        // Duyệt từ khoá đầu nên mỗi dòng giữ lỗi của khoá sớm nhất
        let checked = self.keys.iter().take(self.converters.len() + 1);
        for (level, key) in checked.enumerate() {
            let values = evaluate_rows(key.expr.as_ref(), &batch, |row, error| {
                failures[row].get_or_insert(Failure { level, error });
            })?;
            if let Some(converter) = self.converters.get(level) {
                encoded.push(converter.convert_columns(&[normalize(values)])?);
            }
        }
        for (row, failure) in failures.into_iter().enumerate() {
            let equal = self.equal_keys(&encoded, row);
            if let Some(last) = self.pending.take().filter(|last| last.level <= equal) {
                self.raise(last);
            }
            match failure {
                Some(failure) if failure.level <= equal => self.raise(failure),
                other => self.pending = other,
            }
        }
        let last = encoded.iter().map(|keys| keys.row(rows - 1).owned());
        self.previous = Some(last.collect());
        // Đã chắc chắn lỗi thì không cần giữ đầu ra nữa
        if self.raised.is_none() {
            self.held.push(batch)?;
        }
        Ok(())
    }

    /// Số khoá đầu của dòng row bằng với dòng đứng ngay trước nó.
    fn equal_keys(&self, encoded: &[Rows], row: usize) -> usize {
        match (row, &self.previous) {
            (0, None) => 0,
            (0, Some(previous)) => encoded
                .iter()
                .zip(previous)
                .take_while(|(keys, last)| keys.row(0) == last.row())
                .count(),
            _ => encoded
                .iter()
                .take_while(|keys| keys.row(row) == keys.row(row - 1))
                .count(),
        }
    }

    fn raise(&mut self, failure: Failure) {
        let earlier = self
            .raised
            .as_ref()
            .is_none_or(|raised| failure.level < raised.level);
        if earlier {
            self.raised = Some(failure);
        }
    }

    fn finish(self) -> Result<Replay> {
        match self.raised {
            Some(failure) => Err(failure.error),
            None => self.held.replay(),
        }
    }
}

/// Đầu ra của Sort giữ lại tới khi xét xong, hết bộ nhớ thì chuyển ra đĩa.
struct Held {
    schema: SchemaRef,
    batches: VecDeque<RecordBatch>,
    bytes: usize,
    reservation: Reservation,
    disk: Arc<SpillDirectory>,
    writer: Option<SpillWriter>,
}

impl Held {
    fn new(context: &TaskContext, schema: SchemaRef) -> Self {
        Self {
            schema,
            batches: VecDeque::new(),
            bytes: 0,
            reservation: TaskMemory::of(context).reservation(),
            disk: SpillDirectory::of(context),
            writer: None,
        }
    }

    fn push(&mut self, batch: RecordBatch) -> Result<()> {
        if let Some(writer) = self.writer.as_mut() {
            return writer.write(&batch);
        }
        let bytes = self.bytes.saturating_add(batch_bytes(&batch));
        if reserve(&mut self.reservation, bytes) {
            self.bytes = bytes;
            self.batches.push_back(batch);
            return Ok(());
        }
        let mut writer = self.disk.writer(Arc::clone(&self.schema))?;
        for held in self.batches.drain(..) {
            writer.write(&held)?;
        }
        writer.write(&batch)?;
        self.reservation.free();
        self.writer = Some(writer);
        Ok(())
    }

    fn replay(self) -> Result<Replay> {
        match self.writer {
            Some(writer) => {
                let file = writer.finish()?;
                Ok(Replay::Disk {
                    reader: Box::new(file.open()?),
                    _file: file,
                })
            }
            None => Ok(Replay::Memory {
                batches: self.batches,
                _reservation: self.reservation,
            }),
        }
    }
}

/// Đầu ra đã xét xong, đang trả dần.
enum Replay {
    Memory {
        batches: VecDeque<RecordBatch>,
        _reservation: Reservation,
    },
    Disk {
        /// Khai trước file để đóng trước khi xoá.
        reader: Box<SpillReader>,
        _file: SpillFile,
    },
}

impl Replay {
    fn pop(&mut self) -> Option<Result<RecordBatch>> {
        match self {
            Self::Memory { batches, .. } => batches.pop_front().map(Ok),
            Self::Disk { reader, .. } => reader.next(),
        }
    }
}

struct TieCheckStream {
    schema: SchemaRef,
    /// Thành None khi đã đọc hết hoặc đã lỗi.
    input: Option<SendableRecordBatchStream>,
    failed: Arc<AtomicBool>,
    checker: Option<Checker>,
    replay: Option<Replay>,
}

impl TieCheckStream {
    fn stop(&mut self) {
        self.input = None;
        self.checker = None;
        self.replay = None;
    }
}

impl Stream for TieCheckStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(replay) = this.replay.as_mut() {
                return Poll::Ready(replay.pop().map(|item| item.map_err(Into::into)));
            }
            let Some(input) = this.input.as_mut() else {
                return Poll::Ready(None);
            };
            let result = match ready!(input.poll_next_unpin(cx)) {
                // Sort đã tính khoá mọi dòng trước batch đầu tiên nên cờ không đổi nữa
                Some(Ok(batch)) if !this.failed.load(Ordering::Relaxed) => {
                    return Poll::Ready(Some(Ok(batch)));
                }
                Some(Ok(batch)) => match this.checker.as_mut() {
                    Some(checker) => checker.push(batch),
                    None => Ok(()),
                },
                Some(Err(error)) => {
                    this.stop();
                    return Poll::Ready(Some(Err(error)));
                }
                None => {
                    this.input = None;
                    match this.checker.take() {
                        Some(checker) => checker.finish().map(|replay| {
                            this.replay = Some(replay);
                        }),
                        None => Ok(()),
                    }
                }
            };
            if let Err(error) = result {
                this.stop();
                return Poll::Ready(Some(Err(error.into())));
            }
        }
    }
}

impl RecordBatchStream for TieCheckStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{AsArray, Int32Array};
    use arrow::datatypes::{Field, Int32Type, Schema};
    use datafusion_execution::config::SessionConfig;
    use futures::FutureExt;

    use super::*;
    use crate::exec::testing::source;
    use crate::proto;
    use crate::proto::literal::Value;

    /// Cột theo vị trí, báo lỗi ở giá trị âm đầu tiên khi fails. Mã biểu thức là vị trí cột.
    #[derive(Debug)]
    struct Column {
        index: usize,
        fails: bool,
    }

    impl SparkExpr for Column {
        fn data_type(&self) -> &DataType {
            &DataType::Int32
        }

        fn can_raise(&self) -> bool {
            self.fails
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            let column = batch.column(self.index);
            if self.fails {
                let values = column.as_primitive::<Int32Type>();
                if let Some(row) = (0..values.len()).find(|&i| values.value(i) < 0) {
                    return Err(EngineError::at_row(self.index as u32, row, &[column]));
                }
            }
            Ok(Arc::clone(column))
        }
    }

    fn schema() -> SchemaRef {
        let fields = ["a", "b", "c"].map(|name| Field::new(name, DataType::Int32, true));
        Arc::new(Schema::new(fields.to_vec()))
    }

    fn batch(rows: &[[i32; 3]]) -> RecordBatch {
        let columns = (0..3)
            .map(|c| {
                let values = Int32Array::from_iter_values(rows.iter().map(|row| row[c]));
                Arc::new(values) as ArrayRef
            })
            .collect();
        RecordBatch::try_new(schema(), columns).unwrap()
    }

    /// Sắp mọi dòng theo các cặp cột và cờ có thể lỗi, mỗi batch ra size dòng.
    fn run(
        rows: &[[i32; 3]],
        keys: &[(usize, bool)],
        nulls_first: bool,
        size: usize,
    ) -> Result<Vec<[i32; 3]>> {
        let keys = keys
            .iter()
            .map(|&(index, fails)| SortKey {
                expr: Arc::new(Column { index, fails }),
                descending: false,
                nulls_first,
            })
            .collect();
        let input = source(schema(), vec![batch(rows)]);
        let plan = sort_operator(input, keys, None, false, None, schema(), size).unwrap();
        let stream = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
        let output = stream.collect::<Vec<_>>().now_or_never().unwrap();
        let mut sorted = Vec::new();
        for batch in output {
            let batch = batch.map_err(EngineError::from)?;
            for row in 0..batch.num_rows() {
                let value = |c| batch.column(c).as_primitive::<Int32Type>().value(row);
                sorted.push([value(0), value(1), value(2)]);
            }
        }
        Ok(sorted)
    }

    /// Mã biểu thức và giá trị của dòng lỗi.
    fn failure(result: Result<Vec<[i32; 3]>>) -> (u32, Vec<proto::Literal>) {
        match result {
            Err(EngineError::Row(error)) => (error.expression_id, error.operands),
            other => panic!("phải báo lỗi dòng nhưng được {other:?}"),
        }
    }

    fn integer(value: i64) -> Vec<proto::Literal> {
        vec![proto::Literal {
            value: Some(Value::Integral(value)),
        }]
    }

    #[test]
    fn chi_dong_loi_nhan_null() {
        let input = batch(&[[1, 0, 0], [-2, 0, 0], [3, 0, 0], [-4, 0, 0], [5, 0, 0]]);
        let column = Column {
            index: 0,
            fails: true,
        };
        let mut failed = Vec::new();
        let values = evaluate_rows(&column, &input, |row, _| failed.push(row)).unwrap();
        let expected = Int32Array::from(vec![Some(1), None, Some(3), None, Some(5)]);
        assert_eq!(values.as_primitive::<Int32Type>(), &expected);
        assert_eq!(failed, [1, 3]);
    }

    // GenerateOrdering trả về ngay khi khoá trước khác nhau nên không tính khoá sau
    #[test]
    fn dong_loi_khong_trung_khoa_dau_thi_khong_bao() {
        let rows = [[3, 1, 0], [1, -5, 0], [2, 2, 0]];
        for size in [1, 16] {
            let sorted = run(&rows, &[(0, false), (1, true)], true, size).unwrap();
            assert_eq!(sorted, [[1, -5, 0], [2, 2, 0], [3, 1, 0]]);
        }
    }

    // TimSort của Spark không so gì khi chỉ có một dòng
    #[test]
    fn mot_dong_thi_khong_bao() {
        let sorted = run(&[[1, -5, 0]], &[(0, false), (1, true)], true, 4).unwrap();
        assert_eq!(sorted, [[1, -5, 0]]);
    }

    #[test]
    fn dong_loi_trung_khoa_dau_thi_bao_loi() {
        let rows = [[1, 4, 0], [2, 2, 0], [1, -5, 0]];
        // Dòng lỗi đứng trước hoặc sau dòng cùng nhóm, cùng batch hoặc khác batch
        for nulls_first in [true, false] {
            for size in [1, 16] {
                let result = run(&rows, &[(0, false), (1, true)], nulls_first, size);
                assert_eq!(failure(result), (1, integer(-5)));
            }
        }
    }

    #[test]
    fn khoa_thu_ba_chi_loi_khi_hai_khoa_dau_bang_nhau() {
        let keys = [(0, false), (1, false), (2, true)];
        let apart = [[1, 1, -7], [1, 2, 3], [2, 1, 3]];
        assert_eq!(run(&apart, &keys, true, 16).unwrap().len(), 3);
        let tied = [[1, 1, -7], [1, 1, 3]];
        assert_eq!(failure(run(&tied, &keys, true, 1)), (2, integer(-7)));
    }

    #[test]
    fn bao_loi_cua_khoa_dung_truoc() {
        let rows = [[1, 1, -7], [1, 1, 3], [2, -4, 0], [2, 5, 0]];
        let keys = [(0, false), (1, true), (2, true)];
        assert_eq!(failure(run(&rows, &keys, true, 16)), (1, integer(-4)));
    }

    #[test]
    fn het_bo_nho_thi_giu_dau_ra_tren_dia() {
        let first = batch(&[[1, 2, 3]]);
        let second = batch(&[[4, 5, 6]]);
        // Vừa đủ cho batch đầu nên batch sau đẩy cả hai ra đĩa
        for limit in [0, batch_bytes(&first)] {
            let config = SessionConfig::new().with_extension(TaskMemory::limited(limit));
            let context = TaskContext::default().with_session_config(config);
            let mut held = Held::new(&context, schema());
            held.push(first.clone()).unwrap();
            held.push(second.clone()).unwrap();
            assert!(held.writer.is_some());
            let mut replay = held.replay().unwrap();
            assert_eq!(replay.pop().unwrap().unwrap(), first);
            assert_eq!(replay.pop().unwrap().unwrap(), second);
            assert!(replay.pop().is_none());
        }
    }
}
