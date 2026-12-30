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

//! Toán tử lọc dòng, tương ứng `FilterExec` của Spark.

use std::fmt;
use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch};
use arrow::compute::filter_record_batch;
use arrow::datatypes::{DataType, SchemaRef};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

use super::{batch_with_rows, plan_properties, UnaryStream};
use crate::error::{EngineError, Result};
use crate::expr::{evaluate_prefix, ExprRef, Prefix, SparkExpr};

/// Chỉ giữ dòng có điều kiện là true.
#[derive(Debug)]
pub struct FilterExec {
    input: Arc<dyn ExecutionPlan>,
    condition: ExprRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl FilterExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        condition: ExprRef,
        schema: SchemaRef,
    ) -> Result<Self> {
        if condition.data_type() != &DataType::Boolean {
            return Err(EngineError::internal(format!(
                "điều kiện của Filter có kiểu {} thay vì Boolean",
                condition.data_type()
            )));
        }
        let child = input.schema();
        let same_types = child.fields().len() == schema.fields().len()
            && child
                .fields()
                .iter()
                .zip(schema.fields())
                .all(|(a, b)| a.data_type() == b.data_type());
        if !same_types {
            return Err(EngineError::internal(
                "cột đầu ra của Filter không khớp toán tử con",
            ));
        }
        Ok(Self {
            input,
            condition,
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

/// Lọc phần trước dòng lỗi. Giữ lại toàn bộ thì chỉ dùng lại mảng cũ, không chép.
fn filter(
    condition: &dyn SparkExpr,
    schema: &SchemaRef,
    batch: &RecordBatch,
) -> Result<Prefix<RecordBatch>> {
    let prefix = evaluate_prefix(batch, |rows| condition.evaluate(rows))?;
    let mask = prefix
        .value
        .as_boolean_opt()
        .ok_or_else(|| EngineError::internal("điều kiện của Filter không trả về Boolean"))?;
    let rows = batch.slice(0, mask.len());
    let kept = if mask.true_count() == mask.len() {
        rows
    } else {
        // Dòng null cũng bị loại.
        filter_record_batch(&rows, mask)?
    };
    let value = batch_with_rows(schema, kept.columns().to_vec(), kept.num_rows())?;
    Ok(Prefix {
        value,
        error: prefix.error,
    })
}

impl DisplayAs for FilterExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "FilterExec")
    }
}

impl ExecutionPlan for FilterExec {
    fn name(&self) -> &str {
        "FilterExec"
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
                Arc::clone(&self.condition),
                self.schema(),
            )?)),
            _ => Err(EngineError::internal("FilterExec cần đúng một toán tử con").into()),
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
        let condition = Arc::clone(&self.condition);
        let apply = move |batch: &RecordBatch| filter(condition.as_ref(), &schema, batch);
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
    use arrow::array::{Array, ArrayRef, BooleanArray, Int32Array};
    use arrow::datatypes::{Field, Int32Type, Schema};

    use super::*;
    use crate::exec::testing::{int_batch, int_schema, run, source};
    use crate::expr::{compile, CompileContext};
    use crate::proto;

    /// Giữ giá trị lẻ, báo lỗi ở dòng âm đầu tiên.
    #[derive(Debug)]
    struct OddOrFail;

    impl SparkExpr for OddOrFail {
        fn data_type(&self) -> &DataType {
            &DataType::Boolean
        }

        fn can_raise(&self) -> bool {
            true
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            let column = batch.column(0);
            let values = column.as_primitive::<Int32Type>();
            if let Some(row) = (0..values.len()).find(|&i| values.value(i) < 0) {
                return Err(EngineError::at_row(3, row, &[column]));
            }
            let odd: Vec<bool> = values.values().iter().map(|v| v % 2 == 1).collect();
            Ok(Arc::new(BooleanArray::from(odd)))
        }
    }

    fn odd_plan(batches: Vec<RecordBatch>) -> Arc<dyn ExecutionPlan> {
        let input = source(int_schema(), batches);
        Arc::new(FilterExec::new(input, Arc::new(OddOrFail), int_schema()).unwrap())
    }

    #[test]
    fn loc_theo_cot_boolean_co_null() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("keep", DataType::Boolean, true),
            Field::new("a", DataType::Int32, true),
        ]));
        let batch = |keep: Vec<Option<bool>>, a: Vec<i32>| {
            let columns: Vec<ArrayRef> = vec![
                Arc::new(BooleanArray::from(keep)),
                Arc::new(Int32Array::from(a)),
            ];
            RecordBatch::try_new(Arc::clone(&schema), columns).unwrap()
        };
        let boolean = proto::data_type::Kind::Primitive(proto::PrimitiveType::Boolean.into());
        let expression = proto::Expression {
            id: 1,
            r#type: Some(proto::DataType {
                kind: Some(boolean),
            }),
            kind: Some(proto::expression::Kind::Column(0)),
        };
        let context = CompileContext {
            input: &schema,
            time_zone: "UTC",
            zone: None,
        };
        let condition = compile(&expression, &context).unwrap();
        let input = source(
            Arc::clone(&schema),
            vec![
                batch(
                    vec![Some(true), None, Some(false), Some(true)],
                    vec![1, 2, 3, 4],
                ),
                batch(vec![Some(false), None], vec![5, 6]),
            ],
        );
        let plan = FilterExec::new(input, condition, Arc::clone(&schema)).unwrap();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(plan);
        let expected = batch(vec![Some(true), Some(true)], vec![1, 4]);
        assert_eq!(run(&plan), vec![Ok(expected)]);
    }

    #[test]
    fn giu_toan_bo_thi_khong_chep() {
        let batch = int_batch(vec![Some(1), Some(3)]);
        let output = run(&odd_plan(vec![batch.clone()])).remove(0).unwrap();
        assert_eq!(
            output.column(0).to_data().buffers()[0].as_ptr(),
            batch.column(0).to_data().buffers()[0].as_ptr()
        );
    }

    #[test]
    fn cac_dong_truoc_dong_loi_van_duoc_loc_va_tra_ra() {
        let plan = odd_plan(vec![
            int_batch(vec![Some(1), Some(2), Some(3), Some(-4), Some(5)]),
            int_batch(vec![Some(7)]),
        ]);
        let output = run(&plan);
        assert_eq!(output.len(), 2);
        assert_eq!(output[0], Ok(int_batch(vec![Some(1), Some(3)])));
        assert!(matches!(&output[1], Err(EngineError::Row(e)) if e.expression_id == 3));
    }

    #[test]
    fn phan_truoc_loc_het_thi_bao_loi_ngay() {
        let plan = odd_plan(vec![int_batch(vec![Some(2), Some(-1)])]);
        assert!(matches!(run(&plan)[..], [Err(EngineError::Row(_))]));
    }
}
