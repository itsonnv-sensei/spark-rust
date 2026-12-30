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

//! Toán tử chọn và tính cột, tương ứng `ProjectExec` của Spark.

use std::fmt;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

use super::{batch_with_rows, plan_properties, UnaryStream};
use crate::error::{EngineError, Result};
use crate::expr::{evaluate_prefix, ExprRef, Positions};

/// Mỗi biểu thức cho ra một cột đầu ra.
#[derive(Debug)]
pub struct ProjectExec {
    input: Arc<dyn ExecutionPlan>,
    expressions: Vec<ExprRef>,
    /// Chỉ có khi biểu thức cần vị trí dòng trong partition.
    positions: Option<Positions>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl ProjectExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        expressions: Vec<ExprRef>,
        schema: SchemaRef,
    ) -> Result<Self> {
        if expressions.len() != schema.fields().len() {
            return Err(EngineError::internal(format!(
                "Project có {} biểu thức nhưng {} cột đầu ra",
                expressions.len(),
                schema.fields().len()
            )));
        }
        for (expression, field) in expressions.iter().zip(schema.fields()) {
            if expression.data_type() != field.data_type() {
                return Err(EngineError::internal(format!(
                    "cột {} có kiểu {} nhưng biểu thức cho kiểu {}",
                    field.name(),
                    field.data_type(),
                    expression.data_type()
                )));
            }
        }
        Ok(Self {
            input,
            expressions,
            positions: None,
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Biểu thức được dựng trên schema của `positions` thay cho schema của toán tử con.
    pub(crate) fn with_positions(mut self, positions: Positions) -> Self {
        self.positions = Some(positions);
        self
    }
}

/// Tính lần lượt từng biểu thức theo thứ tự, dừng ở lỗi đầu tiên.
fn project(
    expressions: &[ExprRef],
    schema: &SchemaRef,
    batch: &RecordBatch,
) -> Result<RecordBatch> {
    let columns = expressions
        .iter()
        .map(|expression| expression.evaluate(batch))
        .collect::<Result<Vec<_>>>()?;
    batch_with_rows(schema, columns, batch.num_rows())
}

impl DisplayAs for ProjectExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ProjectExec: columns={}", self.expressions.len())
    }
}

impl ExecutionPlan for ProjectExec {
    fn name(&self) -> &str {
        "ProjectExec"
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
            (Some(input), true) => {
                let mut plan = Self::new(input, self.expressions.clone(), self.schema())?;
                plan.positions = self.positions.as_ref().map(Positions::restart);
                Ok(Arc::new(plan))
            }
            _ => Err(EngineError::internal("ProjectExec cần đúng một toán tử con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let schema = self.schema();
        let output_schema = Arc::clone(&schema);
        let expressions = self.expressions.clone();
        let positions = self.positions.as_ref().map(Positions::restart);
        let apply = move |batch: &RecordBatch| {
            let evaluate = |rows: &RecordBatch| project(&expressions, &schema, rows);
            let Some(positions) = &positions else {
                return evaluate_prefix(batch, evaluate);
            };
            let result = evaluate_prefix(&positions.attach(batch)?, evaluate);
            if matches!(result, Err(EngineError::BatchTooLarge)) {
                positions.rewind(batch.num_rows());
            }
            result
        };
        Ok(Box::pin(UnaryStream::new(
            output_schema,
            input,
            metrics,
            apply,
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, ArrayRef, AsArray, Int32Array};
    use arrow::datatypes::{DataType, Field, Int32Type, Schema};

    use super::*;
    use crate::exec::testing::{int_batch, int_schema, run, source};
    use crate::expr::{compile, CompileContext, SparkExpr};
    use crate::proto;
    use crate::proto::literal::Value;

    /// Trả về cột đầu vào, báo lỗi ở dòng âm đầu tiên.
    #[derive(Debug)]
    struct FailOnNegative;

    impl SparkExpr for FailOnNegative {
        fn data_type(&self) -> &DataType {
            &DataType::Int32
        }

        fn can_raise(&self) -> bool {
            true
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            let column = batch.column(0);
            let values = column.as_primitive::<Int32Type>();
            match (0..values.len()).find(|&i| values.is_valid(i) && values.value(i) < 0) {
                Some(row) => Err(EngineError::at_row(7, row, &[column])),
                None => Ok(Arc::clone(column)),
            }
        }
    }

    fn int_expr(kind: proto::expression::Kind) -> ExprRef {
        let int = proto::data_type::Kind::Primitive(proto::PrimitiveType::Int.into());
        let expression = proto::Expression {
            id: 1,
            r#type: Some(proto::DataType { kind: Some(int) }),
            kind: Some(kind),
        };
        let schema = int_schema();
        let context = CompileContext {
            input: &schema,
            time_zone: "UTC",
            zone: None,
        };
        compile(&expression, &context).unwrap()
    }

    #[test]
    fn cot_va_hang_so() {
        let literal = proto::Literal {
            value: Some(Value::Integral(9)),
        };
        let expressions = vec![
            int_expr(proto::expression::Kind::Literal(literal)),
            int_expr(proto::expression::Kind::Column(0)),
        ];
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
        ]));
        let input = source(int_schema(), vec![int_batch(vec![Some(1), None])]);
        let plan = ProjectExec::new(input, expressions, Arc::clone(&schema)).unwrap();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(plan);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![9, 9])),
            Arc::new(Int32Array::from(vec![Some(1), None])),
        ];
        let expected = RecordBatch::try_new(schema, columns).unwrap();
        assert_eq!(run(&plan), vec![Ok(expected)]);
        assert_eq!(plan.metrics().unwrap().output_rows(), Some(2));
    }

    #[test]
    fn khong_cot_van_giu_so_dong() {
        let input = source(int_schema(), vec![int_batch(vec![Some(1), Some(2)])]);
        let plan = ProjectExec::new(input, vec![], Arc::new(Schema::empty())).unwrap();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(plan);
        let output = run(&plan).remove(0).unwrap();
        assert_eq!((output.num_columns(), output.num_rows()), (0, 2));
    }

    fn failing_plan(batches: Vec<RecordBatch>) -> Arc<dyn ExecutionPlan> {
        let input = source(int_schema(), batches);
        let expressions: Vec<ExprRef> = vec![Arc::new(FailOnNegative)];
        Arc::new(ProjectExec::new(input, expressions, int_schema()).unwrap())
    }

    #[test]
    fn cac_dong_truoc_dong_loi_van_duoc_tra_ra() {
        let plan = failing_plan(vec![
            int_batch(vec![Some(1), Some(2), Some(-3), Some(4)]),
            int_batch(vec![Some(5)]),
        ]);
        let output = run(&plan);
        assert_eq!(output.len(), 2);
        assert_eq!(output[0], Ok(int_batch(vec![Some(1), Some(2)])));
        assert!(matches!(&output[1], Err(EngineError::Row(e)) if e.expression_id == 7));
    }

    #[test]
    fn dong_dau_loi_thi_khong_phat_batch_rong() {
        let plan = failing_plan(vec![int_batch(vec![Some(-1), Some(2)])]);
        assert!(matches!(run(&plan)[..], [Err(EngineError::Row(_))]));
    }
}
