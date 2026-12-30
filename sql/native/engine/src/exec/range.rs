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

//! Toán tử lá sinh dãy số của một partition, tương ứng `RangeExec` của Spark.

use std::fmt;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType, SchemaRef};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

use super::{batch_with_rows, plan_properties, Cancellation};
use crate::error::{EngineError, Result};
use crate::proto;

/// Dãy số của một partition: bắt đầu từ `first`, có `count` số cách nhau `step`.
#[derive(Debug)]
pub struct RangeSourceExec {
    first: i64,
    step: i64,
    count: u64,
    batch_size: usize,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

/// Số đầu và số lượng của một partition, theo đúng phép tính BigInteger trong `RangeExec`.
fn bounds(range: &proto::RangeSource, partition: i64) -> Result<(i64, u64)> {
    let slices = i64::from(range.slices);
    if range.step == 0 || partition < 0 || partition >= slices {
        return Err(EngineError::internal(format!(
            "Range không hợp lệ: bước {}, partition {partition} trên {slices}",
            range.step
        )));
    }
    let step = i128::from(range.step);
    // Chỉ số không quá 2^32 và số phần tử không quá 2^64 nên tích nằm gọn trong i128
    let edge = |index: i64| {
        let offset = i128::from(index) * i128::from(range.elements) / i128::from(slices);
        let value = offset
            .saturating_mul(step)
            .saturating_add(i128::from(range.start));
        value.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
    };
    let (first, end) = (edge(partition), edge(partition + 1));
    let distance = i128::from(end) - i128::from(first);
    let mut count = distance / step;
    if count < 0 {
        count = 0;
    } else if distance % step != 0 {
        count += 1;
    }
    let count = u64::try_from(count)
        .map_err(|_| EngineError::internal("Range có quá nhiều phần tử trong một partition"))?;
    Ok((first, count))
}

impl RangeSourceExec {
    pub fn new(
        range: &proto::RangeSource,
        partition: i64,
        batch_size: usize,
        schema: SchemaRef,
    ) -> Result<Self> {
        let is_long = matches!(
            schema.fields().first(),
            Some(field) if field.data_type() == &DataType::Int64
        );
        if schema.fields().len() != 1 || !is_long {
            return Err(EngineError::internal("Range cần đúng một cột BIGINT"));
        }
        let (first, count) = bounds(range, partition)?;
        Ok(Self {
            first,
            step: range.step,
            count,
            batch_size: batch_size.max(1),
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for RangeSourceExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "RangeSourceExec: first={}, step={}, count={}",
            self.first, self.step, self.count
        )
    }
}

impl ExecutionPlan for RangeSourceExec {
    fn name(&self) -> &str {
        "RangeSourceExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(EngineError::internal("Range không nhận toán tử con").into());
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let cancellation: Option<Arc<Cancellation>> = context.session_config().get_extension();
        let schema = self.schema();
        let output_schema = Arc::clone(&schema);
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let (step, batch_size) = (self.step, self.batch_size as u64);
        let mut next = self.first;
        let mut left = self.count;
        let batches = std::iter::from_fn(move || {
            if left == 0 {
                return None;
            }
            if cancellation.as_ref().is_some_and(|c| (c.0)()) {
                left = 0;
                return Some(Err(EngineError::Cancelled.into()));
            }
            let timer = metrics.elapsed_compute().timer();
            let rows = left.min(batch_size);
            // Mọi giá trị nằm trong dãy nên phép quay vòng chỉ xảy ra ở số kế tiếp sau dãy
            let values = (0..rows as i64).map(|i| next.wrapping_add(i.wrapping_mul(step)));
            let column: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
            next = next.wrapping_add((rows as i64).wrapping_mul(step));
            left -= rows;
            let batch = batch_with_rows(&schema, vec![column], rows as usize);
            timer.done();
            Some(
                batch
                    .map(|batch| batch.record_output(&metrics))
                    .map_err(Into::into),
            )
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            output_schema,
            futures::stream::iter(batches),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::AsArray;
    use arrow::datatypes::{Field, Int64Type, Schema};

    use super::*;
    use crate::exec::testing::run;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]))
    }

    fn source(start: i64, step: i64, elements: u64, slices: u32) -> proto::RangeSource {
        proto::RangeSource {
            start,
            step,
            elements,
            slices,
        }
    }

    /// Mọi giá trị của mọi partition theo thứ tự.
    fn values(range: proto::RangeSource, batch_size: usize) -> Vec<i64> {
        (0..i64::from(range.slices))
            .flat_map(|partition| {
                let plan = RangeSourceExec::new(&range, partition, batch_size, schema()).unwrap();
                let plan: Arc<dyn ExecutionPlan> = Arc::new(plan);
                run(&plan).into_iter().flat_map(move |batch| {
                    let batch = batch.unwrap();
                    assert!(batch.num_rows() <= batch_size);
                    batch
                        .column(0)
                        .as_primitive::<Int64Type>()
                        .values()
                        .to_vec()
                })
            })
            .collect()
    }

    // Giá trị mong đợi lấy từ DataFrameRangeSuite, test "SPARK-7150 range api".
    #[test]
    fn so_luong_va_tong_nhu_bo_test_spark() {
        assert_eq!(values(source(3, 3, 4, 2), 3), [3, 6, 9, 12]);
        assert_eq!(values(source(1, -2, 2, 6), 10), [1, -1]);
        assert_eq!(values(source(-3, -2, 3, 1), 2), [-3, -5, -7]);
        assert_eq!(values(source(-8, 2, 2, 1), 10), [-8, -6]);
    }

    // res8 và res9 của cùng test trên, bước gần bằng giới hạn BIGINT.
    #[test]
    fn buoc_cuc_lon_khong_tran() {
        let up = values(source(i64::MIN, i64::MAX, 3, 100), 10);
        assert_eq!(up, [i64::MIN, -1, i64::MAX - 1]);
        let down = values(source(i64::MAX, i64::MIN, 2, 100), 10);
        assert_eq!(down, [i64::MAX, -1]);
    }

    #[test]
    fn partition_ngoai_pham_vi_bi_tu_choi() {
        assert!(RangeSourceExec::new(&source(0, 1, 4, 2), 2, 10, schema()).is_err());
        assert!(RangeSourceExec::new(&source(0, 0, 4, 2), 0, 10, schema()).is_err());
    }
}
