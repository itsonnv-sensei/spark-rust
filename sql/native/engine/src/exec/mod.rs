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

//! Toán tử của engine. Mọi stream chạy ngay trên luồng đang poll, không tạo task hay channel.

mod filter;
mod input;
mod project;

use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow::datatypes::SchemaRef;
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream};
use datafusion_physical_expr::{EquivalenceProperties, Partitioning};
use datafusion_physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion_physical_plan::metrics::{BaselineMetrics, RecordOutput};
use datafusion_physical_plan::PlanProperties;
use futures::{Stream, StreamExt};

use crate::error::{EngineError, Result};
use crate::expr::Prefix;

pub use filter::FilterExec;
pub use input::InputExec;
pub use project::ProjectExec;

/// Mọi toán tử đều có đúng một partition và trả kết quả dần theo batch.
fn plan_properties(schema: SchemaRef) -> Arc<PlanProperties> {
    Arc::new(PlanProperties::new(
        EquivalenceProperties::new(schema),
        Partitioning::UnknownPartitioning(1),
        EmissionType::Incremental,
        Boundedness::Bounded,
    ))
}

/// Tạo batch có số dòng cho trước, nên batch không cột vẫn giữ đúng số dòng.
fn batch_with_rows(schema: &SchemaRef, columns: Vec<ArrayRef>, rows: usize) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &options,
    )?)
}

/// Stream của toán tử một con: trả phần trước dòng lỗi rồi mới báo lỗi ở lần poll kế tiếp.
struct UnaryStream<F> {
    schema: SchemaRef,
    /// Thành None khi đã hết dữ liệu hoặc đã có lỗi.
    input: Option<SendableRecordBatchStream>,
    pending: Option<EngineError>,
    metrics: BaselineMetrics,
    apply: F,
}

impl<F> UnaryStream<F>
where
    F: Fn(&RecordBatch) -> Result<Prefix<RecordBatch>>,
{
    fn new(
        schema: SchemaRef,
        input: SendableRecordBatchStream,
        metrics: BaselineMetrics,
        apply: F,
    ) -> Self {
        Self {
            schema,
            input: Some(input),
            pending: None,
            metrics,
            apply,
        }
    }
}

impl<F> Stream for UnaryStream<F>
where
    F: Fn(&RecordBatch) -> Result<Prefix<RecordBatch>> + Unpin,
{
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(error) = this.pending.take() {
                return Poll::Ready(Some(Err(error.into())));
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
            // Chỉ đo phần tính của toán tử này, không gồm thời gian đọc toán tử con.
            let timer = this.metrics.elapsed_compute().timer();
            let result = (this.apply)(&batch);
            timer.done();
            match result {
                Ok(Prefix { value, error }) => {
                    if error.is_some() {
                        this.input = None;
                        this.pending = error;
                    }
                    if value.num_rows() > 0 {
                        return Poll::Ready(Some(Ok(value.record_output(&this.metrics))));
                    }
                }
                Err(error) => {
                    this.input = None;
                    return Poll::Ready(Some(Err(error.into())));
                }
            }
        }
    }
}

impl<F> RecordBatchStream for UnaryStream<F>
where
    F: Fn(&RecordBatch) -> Result<Prefix<RecordBatch>> + Unpin,
{
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod testing {
    use arrow::array::{Int32Array, RecordBatchIterator};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_execution::TaskContext;
    use datafusion_physical_plan::ExecutionPlan;
    use futures::FutureExt;

    use super::*;

    pub fn int_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]))
    }

    pub fn int_batch(values: Vec<Option<i32>>) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int32Array::from(values));
        RecordBatch::try_new(int_schema(), vec![column]).unwrap()
    }

    pub fn source(schema: SchemaRef, batches: Vec<RecordBatch>) -> Arc<dyn ExecutionPlan> {
        let batches: Vec<_> = batches.into_iter().map(Ok).collect();
        let reader = RecordBatchIterator::new(batches, Arc::clone(&schema));
        Arc::new(InputExec::new(0, Box::new(reader), schema).unwrap())
    }

    /// Đọc hết stream. Mọi toán tử đều đồng bộ nên không cần runtime.
    pub fn run(plan: &Arc<dyn ExecutionPlan>) -> Vec<Result<RecordBatch>> {
        let stream = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
        let items: Vec<_> = stream.collect::<Vec<_>>().now_or_never().unwrap();
        items
            .into_iter()
            .map(|item| item.map_err(EngineError::from))
            .collect()
    }
}
