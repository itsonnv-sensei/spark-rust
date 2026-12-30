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

//! Toán tử nhân dòng theo nhiều danh sách biểu thức, tương ứng `ExpandExec` của Spark.

use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{ArrayRef, RecordBatch, UInt32Array};
use arrow::compute::{interleave, take};
use arrow::datatypes::SchemaRef;
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};
use prost::Message;

use super::{batch_with_rows, plan_properties};
use crate::error::{EngineError, Result};
use crate::expr::{evaluate_prefix, ExprRef};
use crate::proto;

/// Gộp biểu thức giống nhau, trả biểu thức riêng và vị trí của từng cột trong mỗi danh sách.
pub fn share_expressions(
    projections: &[proto::expand::Projection],
) -> (Vec<proto::Expression>, Vec<Vec<usize>>) {
    use proto::expression::Kind;
    let mut unique = Vec::new();
    // So theo byte mã hoá để -0.0 và 0.0 không bị coi là một.
    let mut seen: HashMap<Vec<u8>, usize> = HashMap::new();
    let lists: Vec<Vec<usize>> = projections
        .iter()
        .map(|projection| {
            projection
                .expressions
                .iter()
                .map(|expression| {
                    let mut key = expression.clone();
                    // Cột và hằng không lỗi nên id không quan trọng.
                    if matches!(key.kind, Some(Kind::Column(_) | Kind::Literal(_))) {
                        key.id = 0;
                    }
                    *seen.entry(key.encode_to_vec()).or_insert_with(|| {
                        unique.push(expression.clone());
                        unique.len() - 1
                    })
                })
                .collect()
        })
        .collect();
    (unique, lists)
}

/// Các biểu thức lấp một cột đầu ra.
#[derive(Debug)]
struct OutputColumn {
    /// Các biểu thức khác nhau của cột.
    sources: Vec<usize>,
    /// Với mỗi danh sách, vị trí trong `sources`.
    pick: Vec<usize>,
}

/// Phần kế hoạch dùng chung giữa toán tử và stream.
#[derive(Debug)]
struct Program {
    expressions: Vec<ExprRef>,
    lists: Vec<Vec<usize>>,
    columns: Vec<OutputColumn>,
    /// Biểu thức có thể lỗi kèm danh sách đầu tiên dùng nó, theo thứ tự Spark gặp.
    raising: Vec<(usize, usize)>,
    keep_order: bool,
    batch_size: usize,
}

/// Một đoạn dòng vào đang được trả ra dần.
struct Chunk {
    rows: RecordBatch,
    /// Giá trị theo biểu thức. None là biểu thức không lỗi, tính lúc phát ra.
    values: Vec<Option<ArrayRef>>,
    /// Số dòng ra phải trả.
    total: usize,
    cursor: usize,
}

impl Program {
    /// Tính một đoạn. Lỗi trả kèm thuộc dòng nhỏ nhất, rồi đến danh sách đứng trước.
    fn start(&self, rows: RecordBatch) -> Result<(Chunk, Option<EngineError>)> {
        let count = rows.num_rows();
        let mut values: Vec<Option<ArrayRef>> = vec![None; self.expressions.len()];
        let mut failed = count;
        let mut failed_list = 0;
        let mut error = None;
        for &(index, list) in &self.raising {
            // Chỉ lỗi ở dòng nhỏ hơn mới thay được lỗi của biểu thức đứng trước.
            let expression = &self.expressions[index];
            let prefix = evaluate_prefix(&rows.slice(0, failed), |part| expression.evaluate(part))?;
            if prefix.error.is_some() {
                failed = prefix.value.len();
                failed_list = list;
                error = prefix.error;
            }
            values[index] = Some(prefix.value);
        }
        let total = if self.keep_order {
            // Dòng lỗi còn trả các danh sách đứng trước danh sách lỗi.
            let needed = rows.slice(0, count.min(failed + usize::from(failed_list > 0)));
            for (value, expression) in values.iter_mut().zip(&self.expressions) {
                if value.is_none() {
                    *value = Some(expression.evaluate(&needed)?);
                }
            }
            failed * self.lists.len() + failed_list
        } else if error.is_some() {
            // Không giữ thứ tự thì chỉ cần báo đúng lỗi.
            0
        } else {
            count * self.lists.len()
        };
        let chunk = Chunk {
            rows,
            values,
            total,
            cursor: 0,
        };
        Ok((chunk, error))
    }

    /// Dựng batch ra kế tiếp. Chỉ gọi khi `cursor < total`.
    fn emit(&self, schema: &SchemaRef, chunk: &mut Chunk) -> Result<RecordBatch> {
        let (columns, len) = if self.keep_order {
            self.interleaved(chunk)?
        } else {
            self.one_list(chunk)?
        };
        chunk.cursor += len;
        batch_with_rows(schema, columns, len)
    }

    /// Các dòng xen kẽ: vị trí `p` là dòng `p / m` của danh sách `p % m`.
    fn interleaved(&self, chunk: &Chunk) -> Result<(Vec<ArrayRef>, usize)> {
        let lists = self.lists.len();
        let len = self.batch_size.min(chunk.total - chunk.cursor);
        let positions = chunk.cursor..chunk.cursor + len;
        // Số dòng của đoạn không vượt batch_size nên vừa u32.
        let rows = UInt32Array::from_iter_values(positions.clone().map(|p| (p / lists) as u32));
        let value = |index: usize| {
            chunk.values[index]
                .as_deref()
                .ok_or_else(|| EngineError::internal("Expand thiếu giá trị của biểu thức"))
        };
        let mut pairs = Vec::with_capacity(len);
        let columns = self
            .columns
            .iter()
            .map(|column| -> Result<ArrayRef> {
                if let [index] = column.sources[..] {
                    return Ok(take(value(index)?, &rows, None)?);
                }
                let arrays = column
                    .sources
                    .iter()
                    .map(|&index| value(index))
                    .collect::<Result<Vec<_>>>()?;
                pairs.clear();
                pairs.extend(
                    positions
                        .clone()
                        .map(|p| (column.pick[p % lists], p / lists)),
                );
                Ok(interleave(&arrays, &pairs)?)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((columns, len))
    }

    /// Lần lượt từng danh sách cho cả đoạn, cột đầu vào chỉ được cắt chứ không chép.
    fn one_list(&self, chunk: &Chunk) -> Result<(Vec<ArrayRef>, usize)> {
        let count = chunk.rows.num_rows();
        let offset = chunk.cursor % count;
        let len = self.batch_size.min(count - offset);
        let rows = chunk.rows.slice(offset, len);
        let columns = self.lists[chunk.cursor / count]
            .iter()
            .map(|&index| match &chunk.values[index] {
                Some(value) => Ok(value.slice(offset, len)),
                None => self.expressions[index].evaluate(&rows),
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((columns, len))
    }
}

/// Mỗi dòng vào cho ra một dòng với mỗi danh sách biểu thức.
#[derive(Debug)]
pub struct ExpandExec {
    input: Arc<dyn ExecutionPlan>,
    program: Arc<Program>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl ExpandExec {
    /// `lists[j][c]` là vị trí trong `expressions` của cột `c` thuộc danh sách `j`.
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        expressions: Vec<ExprRef>,
        lists: Vec<Vec<usize>>,
        keep_order: bool,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        if lists.is_empty() {
            return Err(EngineError::internal("Expand không có danh sách nào"));
        }
        let width = schema.fields().len();
        let mut columns: Vec<OutputColumn> = (0..width)
            .map(|_| OutputColumn {
                sources: Vec::new(),
                pick: Vec::with_capacity(lists.len()),
            })
            .collect();
        let mut positions: Vec<HashMap<usize, usize>> = vec![HashMap::new(); width];
        let mut visited = vec![false; expressions.len()];
        let mut raising = Vec::new();
        for (number, list) in lists.iter().enumerate() {
            if list.len() != width {
                return Err(EngineError::internal(format!(
                    "danh sách {number} của Expand có {} biểu thức nhưng {width} cột đầu ra",
                    list.len()
                )));
            }
            let outputs = columns.iter_mut().zip(&mut positions).zip(schema.fields());
            for (&index, ((column, position), field)) in list.iter().zip(outputs) {
                let expression = expressions.get(index).ok_or_else(|| {
                    EngineError::internal(format!("Expand không có biểu thức {index}"))
                })?;
                if expression.data_type() != field.data_type() {
                    return Err(EngineError::internal(format!(
                        "cột {} có kiểu {} nhưng biểu thức cho kiểu {}",
                        field.name(),
                        field.data_type(),
                        expression.data_type()
                    )));
                }
                let pick = *position.entry(index).or_insert_with(|| {
                    column.sources.push(index);
                    column.sources.len() - 1
                });
                column.pick.push(pick);
                if !visited[index] {
                    visited[index] = true;
                    if expression.can_raise() {
                        raising.push((index, number));
                    }
                }
            }
        }
        if visited.contains(&false) {
            return Err(EngineError::internal("Expand có biểu thức không được dùng"));
        }
        let program = Program {
            expressions,
            lists,
            columns,
            raising,
            keep_order,
            batch_size: batch_size.max(1),
        };
        Ok(Self {
            input,
            program: Arc::new(program),
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for ExpandExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "ExpandExec: projections={}, keep_order={}",
            self.program.lists.len(),
            self.program.keep_order
        )
    }
}

impl ExecutionPlan for ExpandExec {
    fn name(&self) -> &str {
        "ExpandExec"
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
                self.program.expressions.clone(),
                self.program.lists.clone(),
                self.program.keep_order,
                self.schema(),
                self.program.batch_size,
            )?)),
            _ => Err(EngineError::internal("ExpandExec cần đúng một toán tử con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        Ok(Box::pin(ExpandStream {
            schema: self.schema(),
            program: Arc::clone(&self.program),
            input: Some(self.input.execute(partition, context)?),
            batch: None,
            offset: 0,
            chunk: None,
            pending: None,
            metrics: BaselineMetrics::new(&self.metrics, partition),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

struct ExpandStream {
    schema: SchemaRef,
    program: Arc<Program>,
    /// Thành None khi đã hết dữ liệu hoặc đã có lỗi.
    input: Option<SendableRecordBatchStream>,
    /// Batch vào đang xử lý.
    batch: Option<RecordBatch>,
    /// Số dòng đã lấy từ batch vào.
    offset: usize,
    chunk: Option<Chunk>,
    /// Lỗi phải báo sau khi đã trả hết các dòng đứng trước.
    pending: Option<EngineError>,
    metrics: BaselineMetrics,
}

impl ExpandStream {
    /// Dừng stream sau lỗi.
    fn fail(&mut self, error: EngineError) -> Poll<Option<datafusion_common::Result<RecordBatch>>> {
        self.input = None;
        self.batch = None;
        self.chunk = None;
        Poll::Ready(Some(Err(error.into())))
    }
}

impl Stream for ExpandStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(chunk) = this.chunk.as_mut() {
                if chunk.cursor < chunk.total {
                    let timer = this.metrics.elapsed_compute().timer();
                    let result = this.program.emit(&this.schema, chunk);
                    timer.done();
                    return match result {
                        Ok(batch) => Poll::Ready(Some(Ok(batch.record_output(&this.metrics)))),
                        Err(error) => this.fail(error),
                    };
                }
                this.chunk = None;
            }
            if let Some(error) = this.pending.take() {
                return this.fail(error);
            }
            if let Some(batch) = this.batch.as_ref() {
                let remaining = batch.num_rows() - this.offset;
                if remaining > 0 {
                    // Giữ thứ tự thì cắt nhỏ đầu vào để không dựng quá nhiều dòng một lúc.
                    let rows = if this.program.keep_order {
                        let fit = this.program.batch_size / this.program.lists.len();
                        remaining.min(fit.max(1))
                    } else {
                        remaining
                    };
                    let part = batch.slice(this.offset, rows);
                    this.offset += rows;
                    let timer = this.metrics.elapsed_compute().timer();
                    let result = this.program.start(part);
                    timer.done();
                    match result {
                        Ok((chunk, error)) => {
                            if error.is_some() {
                                this.input = None;
                                this.batch = None;
                                this.pending = error;
                            }
                            this.chunk = Some(chunk);
                        }
                        Err(error) => return this.fail(error),
                    }
                    continue;
                }
                this.batch = None;
            }
            let Some(input) = this.input.as_mut() else {
                return Poll::Ready(None);
            };
            match ready!(input.poll_next_unpin(cx)) {
                Some(Ok(batch)) => {
                    this.batch = Some(batch);
                    this.offset = 0;
                }
                other => {
                    this.input = None;
                    return Poll::Ready(other);
                }
            }
        }
    }
}

impl RecordBatchStream for ExpandStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, AsArray, Int32Array};
    use arrow::datatypes::{DataType, Field, Int32Type, Schema};

    use super::*;
    use crate::exec::testing::{run, source};
    use crate::expr::{compile, CompileContext, SparkExpr};
    use crate::proto::literal::Value;

    type Row = (Option<i32>, Option<i32>);

    /// Trả về cột đầu vào, báo lỗi ở dòng âm đầu tiên.
    #[derive(Debug)]
    struct FailOnNegative {
        column: usize,
        id: u32,
    }

    impl SparkExpr for FailOnNegative {
        fn data_type(&self) -> &DataType {
            &DataType::Int32
        }

        fn can_raise(&self) -> bool {
            true
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            let column = batch.column(self.column);
            let values = column.as_primitive::<Int32Type>();
            match (0..values.len()).find(|&i| values.is_valid(i) && values.value(i) < 0) {
                Some(row) => Err(EngineError::at_row(self.id, row, &[column])),
                None => Ok(Arc::clone(column)),
            }
        }
    }

    fn schema(names: [&str; 2]) -> SchemaRef {
        let fields: Vec<_> = names
            .iter()
            .map(|name| Field::new(*name, DataType::Int32, true))
            .collect();
        Arc::new(Schema::new(fields))
    }

    fn input_batch(a: Vec<Option<i32>>, b: Vec<Option<i32>>) -> RecordBatch {
        let columns: Vec<ArrayRef> =
            vec![Arc::new(Int32Array::from(a)), Arc::new(Int32Array::from(b))];
        RecordBatch::try_new(schema(["a", "b"]), columns).unwrap()
    }

    fn values(a: &[i32], b: &[i32]) -> RecordBatch {
        let some = |v: &[i32]| v.iter().copied().map(Some).collect();
        input_batch(some(a), some(b))
    }

    fn int_proto(id: u32, kind: proto::expression::Kind) -> proto::Expression {
        let int = proto::data_type::Kind::Primitive(proto::PrimitiveType::Int.into());
        proto::Expression {
            id,
            r#type: Some(proto::DataType { kind: Some(int) }),
            kind: Some(kind),
        }
    }

    fn literal(value: Option<i64>) -> proto::expression::Kind {
        proto::expression::Kind::Literal(proto::Literal {
            value: value.map(Value::Integral),
        })
    }

    fn int_expr(kind: proto::expression::Kind) -> ExprRef {
        let input = schema(["a", "b"]);
        let context = CompileContext {
            input: &input,
            time_zone: "UTC",
            zone: None,
        };
        compile(&int_proto(1, kind), &context).unwrap()
    }

    /// (a, 0), (b, 1), (null, 2). Khi `raising` thì a và b báo lỗi nếu âm.
    fn three_lists(
        batches: Vec<RecordBatch>,
        raising: bool,
        keep_order: bool,
        batch_size: usize,
    ) -> Arc<dyn ExecutionPlan> {
        let key = |column: usize, id: u32| -> ExprRef {
            if raising {
                Arc::new(FailOnNegative { column, id })
            } else {
                int_expr(proto::expression::Kind::Column(column as u32))
            }
        };
        let expressions = vec![
            key(0, 7),
            int_expr(literal(Some(0))),
            key(1, 8),
            int_expr(literal(Some(1))),
            int_expr(literal(None)),
            int_expr(literal(Some(2))),
        ];
        let lists = vec![vec![0, 1], vec![2, 3], vec![4, 5]];
        let input = source(schema(["a", "b"]), batches);
        let output = schema(["x", "g"]);
        Arc::new(
            ExpandExec::new(input, expressions, lists, keep_order, output, batch_size).unwrap(),
        )
    }

    fn rows(batch: &RecordBatch) -> Vec<Row> {
        let x = batch.column(0).as_primitive::<Int32Type>();
        let g = batch.column(1).as_primitive::<Int32Type>();
        x.iter().zip(g.iter()).collect()
    }

    /// Mọi dòng ra và id biểu thức lỗi nếu có.
    fn collect(plan: &Arc<dyn ExecutionPlan>, batch_size: usize) -> (Vec<Row>, Option<u32>) {
        let mut output = Vec::new();
        let mut failed = None;
        for item in run(plan) {
            assert!(failed.is_none());
            match item {
                Ok(batch) => {
                    assert!(batch.num_rows() > 0 && batch.num_rows() <= batch_size);
                    output.extend(rows(&batch));
                }
                Err(EngineError::Row(error)) => failed = Some(error.expression_id),
                Err(other) => panic!("lỗi ngoài dự kiến: {other:?}"),
            }
        }
        (output, failed)
    }

    fn expected_rows(a: &[i32], b: &[i32]) -> Vec<Row> {
        a.iter()
            .zip(b)
            .flat_map(|(&a, &b)| [(Some(a), Some(0)), (Some(b), Some(1)), (None, Some(2))])
            .collect()
    }

    #[test]
    fn xen_ke_dung_thu_tu_voi_moi_co_batch() {
        // Gồm cả trường hợp số danh sách lớn hơn batch_size.
        for batch_size in [1, 2, 3, 4, 7, 1024] {
            let input = vec![values(&[1, 2, 3], &[4, 5, 6]), values(&[7], &[8])];
            let plan = three_lists(input, false, true, batch_size);
            let expected = expected_rows(&[1, 2, 3, 7], &[4, 5, 6, 8]);
            assert_eq!(collect(&plan, batch_size), (expected, None));
        }
    }

    #[test]
    fn dau_vao_co_null_va_da_slice() {
        let batch = input_batch(
            vec![Some(9), None, Some(2), Some(9)],
            vec![Some(9), Some(3), None, Some(9)],
        );
        let plan = three_lists(vec![batch.slice(1, 2)], true, true, 1024);
        let expected = vec![
            (None, Some(0)),
            (Some(3), Some(1)),
            (None, Some(2)),
            (Some(2), Some(0)),
            (None, Some(1)),
            (None, Some(2)),
        ];
        assert_eq!(collect(&plan, 1024), (expected, None));
    }

    #[test]
    fn batch_rong_khong_phat_gi() {
        for keep_order in [true, false] {
            let plan = three_lists(vec![values(&[], &[])], true, keep_order, 4);
            assert_eq!(run(&plan).len(), 0);
        }
    }

    #[test]
    fn loi_o_dong_dau() {
        for batch_size in [1, 1024] {
            let first = three_lists(vec![values(&[-1, 2], &[3, 4])], true, true, batch_size);
            assert_eq!(collect(&first, batch_size), (vec![], Some(7)));
            let second = three_lists(vec![values(&[1, 2], &[-3, 4])], true, true, batch_size);
            assert_eq!(
                collect(&second, batch_size),
                (vec![(Some(1), Some(0))], Some(8))
            );
        }
    }

    #[test]
    fn loi_tra_du_cac_dong_dung_truoc() {
        // Gồm a, b, số dòng ra trước lỗi và id biểu thức lỗi.
        type Case = (&'static [i32], &'static [i32], usize, u32);
        let cases: [Case; 4] = [
            // Danh sách thứ hai của một dòng giữa batch.
            (&[1, 2, 3], &[4, -5, 6], 4, 8),
            // Danh sách sau lỗi ở dòng sớm hơn danh sách trước.
            (&[1, 2, -3], &[4, -5, 6], 4, 8),
            // Danh sách trước lỗi ở dòng sớm hơn danh sách sau.
            (&[1, -2, 3], &[4, 5, -6], 3, 7),
            // Cùng dòng thì danh sách đứng trước.
            (&[1, -2, 3], &[4, -5, 6], 3, 7),
        ];
        for (a, b, emitted, id) in cases {
            for batch_size in [1, 2, 6, 1024] {
                let plan = three_lists(vec![values(a, b)], true, true, batch_size);
                let mut expected = expected_rows(a, b);
                expected.truncate(emitted);
                assert_eq!(collect(&plan, batch_size), (expected, Some(id)));
            }
        }
    }

    #[test]
    fn khong_giu_thu_tu_tra_tung_danh_sach_va_khong_chep_cot() {
        let batch = values(&[1, 2, 3], &[4, 5, 6]);
        let output = run(&three_lists(vec![batch.clone()], false, false, 1024));
        assert_eq!(output.len(), 3);
        for (list, item) in output.iter().take(2).enumerate() {
            let column = item.as_ref().unwrap().column(0);
            assert_eq!(
                column.to_data().buffers()[0].as_ptr(),
                batch.column(list).to_data().buffers()[0].as_ptr()
            );
        }
        assert_eq!(rows(output[2].as_ref().unwrap()), vec![(None, Some(2)); 3]);
    }

    #[test]
    fn khong_giu_thu_tu_van_cat_theo_batch_size_va_bao_dung_loi() {
        let plan = three_lists(vec![values(&[1, 2, 3], &[4, 5, 6])], true, false, 2);
        let (output, error) = collect(&plan, 2);
        assert_eq!((output.len(), error), (9, None));
        assert_eq!(output[2], (Some(3), Some(0)));
        assert_eq!(output[3], (Some(4), Some(1)));

        let plan = three_lists(vec![values(&[1, 2, -3], &[4, -5, 6])], true, false, 2);
        assert_eq!(collect(&plan, 2), (vec![], Some(8)));
    }

    #[test]
    fn gop_cot_va_hang_giong_nhau() {
        let column = proto::expression::Kind::Column(0);
        let projections = vec![
            proto::expand::Projection {
                expressions: vec![int_proto(1, column.clone()), int_proto(2, literal(None))],
            },
            proto::expand::Projection {
                expressions: vec![int_proto(3, literal(None)), int_proto(4, column)],
            },
        ];
        let (unique, lists) = share_expressions(&projections);
        assert_eq!(unique.len(), 2);
        assert_eq!(lists, vec![vec![0, 1], vec![1, 0]]);
    }

    #[test]
    fn ke_hoach_sai_bi_tu_choi() {
        let column = || int_expr(proto::expression::Kind::Column(0));
        for lists in [vec![], vec![vec![0]], vec![vec![0, 1]]] {
            let input = source(schema(["a", "b"]), vec![]);
            let output = schema(["x", "g"]);
            let result = ExpandExec::new(input, vec![column()], lists, true, output, 8);
            assert!(matches!(result, Err(EngineError::Internal(_))));
        }
    }
}
