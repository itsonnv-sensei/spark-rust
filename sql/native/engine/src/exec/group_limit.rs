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

//! Giữ các dòng đầu theo hạng của mỗi nhóm, tương ứng `WindowGroupLimitExec` của Spark.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{BooleanArray, RecordBatch};
use arrow::compute::filter_record_batch;
use arrow::datatypes::SchemaRef;
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};

use super::window::Keys;
use super::{batch_with_rows, plan_properties};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;
use crate::proto::window_call::Function;

/// Đầu vào đã xếp theo khoá nhóm rồi khoá thứ tự.
#[derive(Debug)]
pub struct WindowGroupLimitExec {
    input: Arc<dyn ExecutionPlan>,
    partition: Vec<ExprRef>,
    order: Vec<ExprRef>,
    rank: Function,
    limit: u32,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl WindowGroupLimitExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        partition: Vec<ExprRef>,
        order: Vec<ExprRef>,
        rank: Function,
        limit: u32,
        schema: SchemaRef,
    ) -> Result<Self> {
        if !matches!(
            rank,
            Function::RowNumber | Function::Rank | Function::DenseRank
        ) {
            return Err(EngineError::internal(format!(
                "WindowGroupLimit không nhận hàm {rank:?}"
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
                "cột đầu ra của WindowGroupLimit không khớp toán tử con",
            ));
        }
        Ok(Self {
            input,
            partition,
            order,
            rank,
            limit,
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

/// Trạng thái hạng của nhóm hiện tại, đếm như các LimitIterator của Spark.
#[derive(Debug, Clone)]
pub(super) struct Ranks {
    function: Function,
    limit: u64,
    rank: u64,
    count: u64,
}

impl Ranks {
    pub(super) fn new(function: Function, limit: u32) -> Self {
        Self {
            function,
            limit: u64::from(limit),
            rank: 0,
            count: 0,
        }
    }

    /// Spark xét hạng của dòng trước rồi mới đọc dòng kế, nên RANK và DENSE_RANK dư một dòng.
    pub(super) fn keep(&mut self, start: bool, new_peer: bool) -> bool {
        if start {
            (self.rank, self.count) = (0, 0);
        }
        if self.rank >= self.limit {
            return false;
        }
        match self.function {
            Function::RowNumber => self.rank += 1,
            Function::Rank if self.count > 0 && new_peer => self.rank = self.count,
            Function::DenseRank if self.count > 0 && new_peer => self.rank += 1,
            _ => {}
        }
        self.count = self.count.saturating_add(1);
        true
    }
}

struct GroupLimitStream {
    schema: SchemaRef,
    /// Thành None khi đã hết hoặc không cần đọc thêm.
    input: Option<SendableRecordBatchStream>,
    partition: Keys,
    order: Keys,
    /// Không có khoá nhóm thì đủ dòng là dừng đọc.
    single_group: bool,
    ranks: Ranks,
    metrics: BaselineMetrics,
}

impl GroupLimitStream {
    fn apply(&mut self, batch: &RecordBatch) -> Result<RecordBatch> {
        let starts = self.partition.changes(batch)?;
        let peers = self.order.changes(batch)?;
        let mask: Vec<bool> = starts
            .iter()
            .zip(&peers)
            .map(|(&start, &peer)| self.ranks.keep(start, peer || start))
            .collect();
        let kept = if mask.iter().all(|&keep| keep) {
            batch.clone()
        } else {
            filter_record_batch(batch, &BooleanArray::from(mask))?
        };
        batch_with_rows(&self.schema, kept.columns().to_vec(), kept.num_rows())
    }
}

impl Stream for GroupLimitStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if this.single_group && this.ranks.rank >= this.ranks.limit {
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
            let timer = this.metrics.elapsed_compute().clone();
            let _timer = timer.timer();
            match this.apply(&batch) {
                Ok(kept) if kept.num_rows() > 0 => {
                    return Poll::Ready(Some(Ok(kept.record_output(&this.metrics))));
                }
                Ok(_) => {}
                Err(error) => {
                    this.input = None;
                    return Poll::Ready(Some(Err(error.into())));
                }
            }
        }
    }
}

impl RecordBatchStream for GroupLimitStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl DisplayAs for WindowGroupLimitExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "WindowGroupLimitExec: limit={}", self.limit)
    }
}

impl ExecutionPlan for WindowGroupLimitExec {
    fn name(&self) -> &str {
        "WindowGroupLimitExec"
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
                self.partition.clone(),
                self.order.clone(),
                self.rank,
                self.limit,
                self.schema(),
            )?)),
            _ => Err(EngineError::internal("WindowGroupLimitExec cần đúng một toán tử con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        Ok(Box::pin(GroupLimitStream {
            schema: self.schema(),
            input: Some(self.input.execute(partition, context)?),
            partition: Keys::new(self.partition.clone())?,
            order: Keys::new(self.order.clone())?,
            single_group: self.partition.is_empty(),
            ranks: Ranks::new(self.rank, self.limit),
            metrics: BaselineMetrics::new(&self.metrics, partition),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Hai nhóm hạng a, a, b, b với limit 1.
    fn kept(function: Function) -> Vec<bool> {
        let mut ranks = Ranks::new(function, 1);
        [
            (true, true),
            (false, false),
            (false, true),
            (false, false),
            (true, true),
        ]
        .into_iter()
        .map(|(start, peer)| ranks.keep(start, peer))
        .collect()
    }

    #[test]
    fn giu_dong_nhu_spark() {
        assert_eq!(kept(Function::RowNumber), [true, false, false, false, true]);
        assert_eq!(kept(Function::Rank), [true, true, true, false, true]);
        assert_eq!(kept(Function::DenseRank), [true, true, true, false, true]);
    }
}
