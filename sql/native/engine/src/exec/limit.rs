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

//! `LocalLimitExec` và `GlobalLimitExec` của Spark trong một partition.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};

use super::{batch_with_rows, plan_properties};
use crate::error::{EngineError, Result};

/// Bỏ `offset` dòng đầu rồi trả tối đa `rows` dòng.
#[derive(Debug)]
pub struct LimitExec {
    input: Arc<dyn ExecutionPlan>,
    offset: u64,
    rows: Option<u64>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl LimitExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        offset: u64,
        rows: Option<u64>,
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
                "cột đầu ra của Limit không khớp toán tử con",
            ));
        }
        Ok(Self {
            input,
            offset,
            rows,
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

struct LimitStream {
    schema: SchemaRef,
    /// Thành None ngay khi đủ dòng để con được đóng, không đọc thêm.
    input: Option<SendableRecordBatchStream>,
    skip: u64,
    left: Option<u64>,
    metrics: BaselineMetrics,
}

impl Stream for LimitStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if this.left == Some(0) {
                this.input = None;
            }
            let Some(input) = this.input.as_mut() else {
                return Poll::Ready(None);
            };
            let batch = match ready!(input.poll_next_unpin(cx)) {
                Some(Ok(batch)) => batch,
                other => {
                    this.input = None;
                    return Poll::Ready(other);
                }
            };
            let total = batch.num_rows() as u64;
            let skipped = this.skip.min(total);
            this.skip -= skipped;
            let mut taken = total - skipped;
            if let Some(left) = this.left.as_mut() {
                taken = taken.min(*left);
                *left -= taken;
                if *left == 0 {
                    this.input = None;
                }
            }
            if taken == 0 {
                continue;
            }
            // Cả hai số đều không lớn hơn số dòng của batch.
            let part = batch.slice(skipped as usize, taken as usize);
            let columns = part.columns().to_vec();
            return Poll::Ready(Some(
                batch_with_rows(&this.schema, columns, part.num_rows())
                    .map(|batch| batch.record_output(&this.metrics))
                    .map_err(Into::into),
            ));
        }
    }
}

impl RecordBatchStream for LimitStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl DisplayAs for LimitExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "LimitExec: offset={}, rows={:?}", self.offset, self.rows)
    }
}

impl ExecutionPlan for LimitExec {
    fn name(&self) -> &str {
        "LimitExec"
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
                self.offset,
                self.rows,
                self.schema(),
            )?)),
            _ => Err(EngineError::internal("LimitExec cần đúng một toán tử con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        Ok(Box::pin(LimitStream {
            schema: self.schema(),
            input: Some(self.input.execute(partition, context)?),
            skip: self.offset,
            left: self.rows,
            metrics: BaselineMetrics::new(&self.metrics, partition),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{AsArray, RecordBatchIterator};
    use arrow::datatypes::Int32Type;
    use arrow::error::ArrowError;

    use super::*;
    use crate::exec::testing::{int_batch, int_schema, run, source};
    use crate::exec::InputExec;

    fn values(offset: u64, rows: Option<u64>) -> Vec<i32> {
        let data = vec![
            int_batch(vec![Some(1), Some(2), Some(3)]),
            int_batch(vec![Some(4), Some(5)]),
        ];
        let input = source(int_schema(), data);
        let plan = LimitExec::new(input, offset, rows, int_schema()).unwrap();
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

    #[test]
    fn bo_offset_roi_lay_toi_da_rows() {
        assert_eq!(values(0, Some(4)), [1, 2, 3, 4]);
        assert_eq!(values(2, Some(2)), [3, 4]);
        assert_eq!(values(4, None), [5]);
        assert_eq!(values(9, Some(1)), Vec::<i32>::new());
        assert_eq!(values(0, Some(0)), Vec::<i32>::new());
    }

    #[test]
    fn du_dong_thi_khong_doc_them() {
        // Batch thứ hai là lỗi, chỉ lộ ra nếu limit đọc thừa.
        let items = vec![
            Ok(int_batch(vec![Some(1), Some(2)])),
            Err(ArrowError::ComputeError("hỏng".to_string())),
        ];
        let reader = RecordBatchIterator::new(items, int_schema());
        let input = Arc::new(InputExec::new(0, Box::new(reader), int_schema()).unwrap());
        let plan = LimitExec::new(input, 0, Some(2), int_schema()).unwrap();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(plan);
        assert_eq!(run(&plan), vec![Ok(int_batch(vec![Some(1), Some(2)]))]);
    }
}
