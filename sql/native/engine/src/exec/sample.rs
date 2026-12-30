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

//! Lấy mẫu không hoàn lại, tương ứng `SampleExec` với `BernoulliCellSampler` của Spark.

use std::fmt;
use std::sync::{Arc, Mutex};

use arrow::array::{BooleanArray, RecordBatch};
use arrow::compute::filter_record_batch;
use arrow::datatypes::SchemaRef;
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

use super::{batch_with_rows, plan_properties, UnaryStream};
use crate::error::{EngineError, Result};
use crate::expr::{Prefix, XorShift};

/// Giữ dòng khi số ngẫu nhiên của nó nằm trong `[lower, upper)`.
#[derive(Debug)]
pub struct SampleExec {
    input: Arc<dyn ExecutionPlan>,
    lower: f64,
    upper: f64,
    /// Hạt giống đã cộng số thứ tự partition.
    seed: i64,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl SampleExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        lower: f64,
        upper: f64,
        seed: i64,
        schema: SchemaRef,
    ) -> Result<Self> {
        let child = input.schema();
        let same_types = child.fields().len() == schema.fields().len()
            && child
                .fields()
                .iter()
                .zip(schema.fields())
                .all(|(a, b)| a.data_type() == b.data_type());
        if !same_types {
            return Err(EngineError::internal(
                "cột đầu ra của Sample không khớp toán tử con",
            ));
        }
        Ok(Self {
            input,
            lower,
            upper,
            seed,
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

/// Mỗi dòng vào rút đúng một số, khoảng rỗng thì không rút và không giữ dòng nào.
fn sample(
    random: &Mutex<XorShift>,
    lower: f64,
    upper: f64,
    schema: &SchemaRef,
    batch: &RecordBatch,
) -> Result<Prefix<RecordBatch>> {
    let empty = upper - lower <= 0.0;
    let mut random = random
        .lock()
        .map_err(|_| EngineError::internal("khoá của bộ sinh bị hỏng"))?;
    let kept: Vec<bool> = (0..batch.num_rows())
        .map(|_| {
            !empty && {
                let x = random.next_double();
                x >= lower && x < upper
            }
        })
        .collect();
    let rows = filter_record_batch(batch, &BooleanArray::from(kept))?;
    Ok(Prefix {
        value: batch_with_rows(schema, rows.columns().to_vec(), rows.num_rows())?,
        error: None,
    })
}

impl DisplayAs for SampleExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SampleExec: [{}, {})", self.lower, self.upper)
    }
}

impl ExecutionPlan for SampleExec {
    fn name(&self) -> &str {
        "SampleExec"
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
                self.lower,
                self.upper,
                self.seed,
                self.schema(),
            )?)),
            _ => Err(EngineError::internal("SampleExec cần đúng một toán tử con").into()),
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
        let random = Mutex::new(XorShift::new(self.seed));
        let (lower, upper) = (self.lower, self.upper);
        let apply = move |batch: &RecordBatch| sample(&random, lower, upper, &schema, batch);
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
    use arrow::array::AsArray;
    use arrow::datatypes::Int32Type;

    use super::*;
    use crate::exec::testing::{int_batch, int_schema, run, source};

    fn values(lower: f64, upper: f64, seed: i64, batches: Vec<Vec<i32>>) -> Vec<i32> {
        let batches = batches
            .into_iter()
            .map(|values| int_batch(values.into_iter().map(Some).collect()))
            .collect();
        let input = source(int_schema(), batches);
        let plan = SampleExec::new(input, lower, upper, seed, int_schema()).unwrap();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(plan);
        run(&plan)
            .into_iter()
            .flat_map(|batch| {
                let batch = batch.unwrap();
                batch
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    // rand(0) của Spark cho 0.7604953758285915 ở dòng đầu, cùng bộ sinh XORShiftRandom.
    #[test]
    fn dong_dau_theo_so_ngau_nhien_cua_spark() {
        assert_eq!(values(0.0, 0.77, 0, vec![vec![7]]), [7]);
        assert_eq!(values(0.0, 0.76, 0, vec![vec![7]]), Vec::<i32>::new());
        assert_eq!(values(0.76, 1.0, 0, vec![vec![7]]), [7]);
    }

    #[test]
    fn chia_batch_khong_doi_ket_qua_va_hai_khoang_bu_nhau() {
        let all: Vec<i32> = (0..200).collect();
        let whole = values(0.0, 0.3, 42, vec![all.clone()]);
        let split = values(0.0, 0.3, 42, vec![all[..7].to_vec(), all[7..].to_vec()]);
        assert_eq!(whole, split);
        let mut joined = values(0.3, 1.0, 42, vec![all.clone()]);
        joined.extend(whole);
        joined.sort_unstable();
        assert_eq!(joined, all);
        assert_eq!(values(0.5, 0.5, 42, vec![all]), Vec::<i32>::new());
    }
}
