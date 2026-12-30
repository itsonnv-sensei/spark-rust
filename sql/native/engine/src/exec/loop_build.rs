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

//! Tìm dòng dựng đã khớp của một partition, trả một dòng BINARY, mỗi bit ứng với một dòng dựng.

use std::fmt;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, RecordBatch, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::{DataType, SchemaRef};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

use super::join_table::{row_bytes, widest_row, JoinTable};
use super::shuffled_join::{Driver, DriverStream, Feed, OUTPUT_BYTES};
use super::{batch_with_rows, plan_properties};
use crate::error::{EngineError, Result};
use crate::expr::{evaluate_prefix, ExprRef, Prefix};

/// Tập bit của các dòng dựng.
struct Matched {
    bits: Vec<u8>,
    rows: usize,
    unmatched: usize,
}

impl Matched {
    fn new(rows: usize) -> Self {
        Self {
            bits: vec![0; rows.div_ceil(8)],
            rows,
            unmatched: rows,
        }
    }

    fn set(&mut self, row: usize) {
        let mask = 1_u8 << (row % 8);
        if let Some(byte) = self.bits.get_mut(row / 8) {
            if *byte & mask == 0 {
                *byte |= mask;
                self.unmatched -= 1;
            }
        }
    }

    /// Không có điều kiện thì một dòng quét khớp mọi dòng dựng.
    fn set_all(&mut self) {
        self.bits.fill(u8::MAX);
        let tail = self.rows % 8;
        if let Some(last) = self.bits.last_mut().filter(|_| tail > 0) {
            *last = (1_u8 << tail) - 1;
        }
        self.unmatched = 0;
    }
}

/// Vị trí đang xét: batch quét, dòng quét và dòng dựng kế tiếp.
struct Cursor {
    batch: RecordBatch,
    row: usize,
    build: usize,
    measured: bool,
}

struct BuildDriver {
    stream: Feed,
    table: Arc<JoinTable>,
    condition: Option<ExprRef>,
    pair_schema: SchemaRef,
    schema: SchemaRef,
    batch_size: usize,
    matched: Matched,
    current: Option<Cursor>,
    /// Đã đọc hết bên quét mà không lỗi.
    finished: bool,
}

impl BuildDriver {
    fn receive(&mut self, batch: RecordBatch) {
        if self.matched.rows == 0 {
            return;
        }
        let Some(condition) = &self.condition else {
            self.matched.set_all();
            return;
        };
        // Spark xét mọi cặp nên chỉ được bỏ qua khi điều kiện không thể lỗi
        if self.matched.unmatched == 0 && !condition.can_raise() {
            return;
        }
        let widest = self.table.widest().saturating_add(widest_row(&batch));
        self.current = Some(Cursor {
            batch,
            row: 0,
            build: 0,
            measured: widest.saturating_mul(self.batch_size) > OUTPUT_BYTES,
        });
    }

    /// Tính một khối cặp theo thứ tự dòng quét rồi dòng dựng.
    fn step(&mut self) -> Result<()> {
        let (Some(mut cursor), Some(condition)) = (self.current.take(), &self.condition) else {
            return Ok(());
        };
        let mut probe_rows: Vec<u32> = Vec::new();
        let mut build_rows: Vec<u32> = Vec::new();
        let mut bytes = 0_usize;
        while cursor.row < cursor.batch.num_rows()
            && probe_rows.len() < self.batch_size
            && bytes < OUTPUT_BYTES
        {
            // Số dòng quét và dòng dựng đều nằm trong u32
            let build = cursor.build as u32;
            probe_rows.push(cursor.row as u32);
            build_rows.push(build);
            if cursor.measured {
                bytes += row_bytes(&cursor.batch, cursor.row) + self.table.row_bytes(build);
            }
            cursor.build += 1;
            if cursor.build == self.matched.rows {
                cursor.build = 0;
                cursor.row += 1;
            }
        }
        let pairs = probe_rows.len();
        let indices = UInt32Array::from(probe_rows);
        let mut columns = cursor
            .batch
            .columns()
            .iter()
            .map(|column| Ok(take(column.as_ref(), &indices, None)?))
            .collect::<Result<Vec<ArrayRef>>>()?;
        columns.extend(self.table.take(&build_rows)?);
        let batch = batch_with_rows(&self.pair_schema, columns, pairs)?;
        let prefix = evaluate_prefix(&batch, |batch| condition.evaluate(batch))?;
        if let Some(error) = prefix.error {
            return Err(error);
        }
        let mask = prefix
            .value
            .as_boolean_opt()
            .ok_or_else(|| EngineError::internal("điều kiện nối không trả Boolean"))?;
        for (index, &build) in build_rows.iter().enumerate().take(mask.len()) {
            if mask.is_valid(index) && mask.value(index) {
                self.matched.set(build as usize);
            }
        }
        let done = self.matched.unmatched == 0 && !condition.can_raise();
        if cursor.row < cursor.batch.num_rows() && !done {
            self.current = Some(cursor);
        }
        Ok(())
    }
}

impl Driver for BuildDriver {
    fn advance(&mut self, cx: &mut Context<'_>) -> Poll<Result<bool>> {
        if self.current.is_none() {
            match ready!(self.stream.poll(cx)) {
                Ok(Some((batch, _))) => self.receive(batch),
                Ok(None) => {
                    self.finished = true;
                    return Poll::Ready(Ok(true));
                }
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
        // Mỗi lần chỉ tính một khối để kịp dừng khi task bị huỷ
        Poll::Ready(self.step().map(|()| false))
    }

    fn flush(&mut self) -> Result<Prefix<RecordBatch>> {
        let value = if self.finished {
            let column: ArrayRef = Arc::new(BinaryArray::from(vec![self.matched.bits.as_slice()]));
            batch_with_rows(&self.schema, vec![column], 1)?
        } else {
            RecordBatch::new_empty(Arc::clone(&self.schema))
        };
        Ok(Prefix { value, error: None })
    }
}

/// Con duy nhất là bên quét.
#[derive(Debug)]
pub struct BuildMatchedExec {
    input: Arc<dyn ExecutionPlan>,
    table: Arc<JoinTable>,
    condition: Option<ExprRef>,
    schema: SchemaRef,
    batch_size: usize,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl BuildMatchedExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        table: Arc<JoinTable>,
        condition: Option<ExprRef>,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        if batch_size == 0 {
            return Err(EngineError::internal(
                "batch_size của phép nối phải lớn hơn 0",
            ));
        }
        if condition
            .as_ref()
            .is_some_and(|c| c.data_type() != &DataType::Boolean)
        {
            return Err(EngineError::internal("điều kiện nối không phải Boolean"));
        }
        if !matches!(schema.fields().first(), Some(f) if f.data_type() == &DataType::Binary)
            || schema.fields().len() != 1
        {
            return Err(EngineError::internal("tập dòng khớp cần một cột BINARY"));
        }
        Ok(Self {
            input,
            table,
            condition,
            properties: plan_properties(Arc::clone(&schema)),
            schema,
            batch_size,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for BuildMatchedExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("BuildMatchedExec")
    }
}

impl ExecutionPlan for BuildMatchedExec {
    fn name(&self) -> &str {
        "BuildMatchedExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(input), true) => Ok(Arc::new(Self::new(
                input,
                Arc::clone(&self.table),
                self.condition.clone(),
                Arc::clone(&self.schema),
                self.batch_size,
            )?)),
            _ => Err(EngineError::internal("BuildMatchedExec cần đúng một toán tử con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let cancellation = context.session_config().get_extension();
        let input = self.input.execute(partition, context)?;
        let driver = BuildDriver {
            stream: Feed::new(input, Vec::new()),
            table: Arc::clone(&self.table),
            condition: self.condition.clone(),
            pair_schema: self.table.pair_schema(&self.input.schema()),
            schema: Arc::clone(&self.schema),
            batch_size: self.batch_size,
            matched: Matched::new(self.table.rows()),
            current: None,
            finished: false,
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
    use arrow::array::{BooleanArray, Int32Array, RecordBatchIterator};
    use arrow::datatypes::{Field, Int32Type, Schema};

    use super::*;
    use crate::exec::testing::{int_batch, int_schema, run, source};
    use crate::expr::SparkExpr;
    use crate::proto;

    /// Cột quét bằng cột dựng thì khớp, cột dựng âm thì lỗi.
    #[derive(Debug)]
    struct Equal {
        raises: bool,
    }

    impl SparkExpr for Equal {
        fn data_type(&self) -> &DataType {
            &DataType::Boolean
        }

        fn can_raise(&self) -> bool {
            self.raises
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            let probe = batch.column(0).as_primitive::<Int32Type>();
            let build = batch.column(1).as_primitive::<Int32Type>();
            if let Some(row) = (0..build.len()).find(|&i| build.is_valid(i) && build.value(i) < 0) {
                return Err(EngineError::at_row(3, row, &[batch.column(1)]));
            }
            let result: BooleanArray = probe
                .iter()
                .zip(build.iter())
                .map(|(a, b)| Some(a? == b?))
                .collect();
            Ok(Arc::new(result))
        }
    }

    /// Bảng một cột INT, khoá là chính cột đó.
    fn table(values: &[Option<i32>]) -> Arc<JoinTable> {
        let int = || {
            let kind = proto::data_type::Kind::Primitive(proto::PrimitiveType::Int.into());
            Some(proto::DataType { kind: Some(kind) })
        };
        let definition = proto::JoinTable {
            version: crate::PLAN_VERSION,
            session_time_zone: "UTC".to_string(),
            output: vec![proto::Field {
                name: "b".to_string(),
                r#type: int(),
                nullable: true,
            }],
            keys: vec![proto::Expression {
                id: 1,
                r#type: int(),
                kind: Some(proto::expression::Kind::Column(0)),
            }],
            time_zone_rules: None,
            known_empty: false,
            has_null_key: false,
        };
        let schema = int_schema();
        let column: ArrayRef = Arc::new(Int32Array::from(values.to_vec()));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column]);
        let reader = RecordBatchIterator::new(vec![batch], schema);
        Arc::new(JoinTable::build(&definition, Box::new(reader)).unwrap())
    }

    /// Byte của tập dòng khớp, hoặc None khi điều kiện lỗi.
    fn matched(probe: &[i32], build: &[Option<i32>], condition: Option<bool>) -> Option<Vec<u8>> {
        let batch = int_batch(probe.iter().copied().map(Some).collect());
        let schema = Arc::new(Schema::new(vec![Field::new("m", DataType::Binary, true)]));
        let plan = BuildMatchedExec::new(
            source(int_schema(), vec![batch]),
            table(build),
            condition.map(|raises| Arc::new(Equal { raises }) as ExprRef),
            schema,
            3,
        )
        .unwrap();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(plan);
        let mut bytes = Vec::new();
        for item in run(&plan) {
            let batch = item.ok()?;
            bytes.extend_from_slice(batch.column(0).as_binary::<i32>().value(0));
        }
        Some(bytes)
    }

    // Nguồn: getMatchedBroadcastRowsBitSetRDD đặt bit i khi có dòng quét khớp dòng dựng i
    #[test]
    fn dat_bit_cho_dong_dung_da_khop() {
        let build: Vec<_> = (0..10).map(Some).collect();
        for raises in [false, true] {
            assert_eq!(matched(&[9, 0, 9], &build, Some(raises)), Some(vec![1, 2]));
        }
        assert_eq!(matched(&[1], &[None, Some(1)], Some(true)), Some(vec![2]));
        assert_eq!(matched(&[], &build, Some(true)), Some(vec![0, 0]));
        assert_eq!(matched(&[1], &[], Some(true)), Some(vec![]));
    }

    // Nguồn: boundCondition luôn true khi không có điều kiện
    #[test]
    fn khong_dieu_kien_thi_khop_het_khi_co_dong_quet() {
        let build: Vec<_> = (0..10).map(Some).collect();
        assert_eq!(matched(&[5], &build, None), Some(vec![255, 3]));
        assert_eq!(matched(&[], &build, None), Some(vec![0, 0]));
    }

    // Nguồn: vòng while của Spark tính điều kiện cả với dòng dựng đã khớp
    #[test]
    fn loi_van_bao_sau_khi_moi_dong_da_khop() {
        assert_eq!(matched(&[1, 1], &[Some(1), Some(-1)], Some(true)), None);
        assert_eq!(matched(&[1, 1, 1], &[Some(1)], Some(true)), Some(vec![1]));
    }
}
