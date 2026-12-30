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

//! `UpdatingSessionsExec` của Spark: cột phiên của mỗi dòng nhận khoảng của cả phiên.

use std::collections::VecDeque;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StructArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, SchemaRef, TimeUnit, TimestampMicrosecondType};
use arrow::row::{RowConverter, SortField};
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};

use super::shuffled_join::reserve_step;
use super::{batch_with_rows, plan_properties, Cancellation};
use crate::error::{EngineError, Result};
use crate::memory::{Reservation, TaskMemory};
use crate::spill::{SpillDirectory, SpillFile, SpillReader, SpillWriter};

/// Các dòng phải giữ lại, trong bộ nhớ hoặc trọn trong một file tạm.
pub(super) struct RowStore {
    parts: Vec<RecordBatch>,
    /// Byte của các batch cha đang giữ.
    held: usize,
    writer: Option<SpillWriter>,
    file: Option<SpillFile>,
    reservation: Reservation,
}

impl RowStore {
    pub(super) fn new(reservation: Reservation) -> Self {
        Self {
            parts: Vec::new(),
            held: 0,
            writer: None,
            file: None,
            reservation,
        }
    }

    /// Mỗi batch cha chỉ được thêm một đoạn, nên cộng bộ nhớ không bị lặp.
    pub(super) fn add(
        &mut self,
        batch: &RecordBatch,
        start: usize,
        len: usize,
        directory: &SpillDirectory,
    ) -> Result<()> {
        let part = batch.slice(start, len);
        if let Some(writer) = &mut self.writer {
            return writer.write(&part);
        }
        let held = self.held.saturating_add(batch.get_array_memory_size());
        let wanted = reserve_step(held);
        if wanted == self.reservation.size() || self.reservation.try_resize(wanted) {
            self.held = held;
            self.parts.push(part);
            return Ok(());
        }
        let mut writer = directory.writer(part.schema())?;
        for part in self.parts.drain(..).chain([part]) {
            writer.write(&part)?;
        }
        self.writer = Some(writer);
        self.held = 0;
        self.reservation.free();
        Ok(())
    }

    /// Gọi sau dòng cuối, trước khi đọc lại.
    pub(super) fn finish(&mut self) -> Result<()> {
        if let Some(writer) = self.writer.take() {
            self.file = Some(writer.finish()?);
        }
        Ok(())
    }

    /// Đọc lại từ đầu theo đúng thứ tự thêm, gọi được nhiều lần.
    pub(super) fn chunks(&self) -> Result<Chunks> {
        Ok(match &self.file {
            Some(file) => Chunks::File(Box::new(file.open()?)),
            None => Chunks::Memory(self.parts.clone().into_iter()),
        })
    }
}

pub(super) enum Chunks {
    Memory(std::vec::IntoIter<RecordBatch>),
    File(Box<SpillReader>),
}

impl Iterator for Chunks {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Memory(parts) => parts.next().map(Ok),
            Self::File(reader) => reader.next(),
        }
    }
}

/// Phiên chưa đóng, các dòng của nó nằm trong `store`.
struct Open {
    key: Vec<u8>,
    start: i64,
    end: i64,
    store: RowStore,
}

enum Pending {
    Batch(RecordBatch),
    /// Một phiên đã đóng, mọi dòng nhận cùng khoảng. `_store` giữ file và bộ nhớ.
    Session {
        chunks: Chunks,
        start: i64,
        end: i64,
        _store: Box<RowStore>,
    },
}

/// Các dòng liền nhau của một phiên trong một batch.
struct Run {
    from: usize,
    start: i64,
    end: i64,
}

#[derive(Debug, Clone)]
struct Spec {
    /// Vị trí các cột khoá, không gồm cột phiên.
    keys: Vec<usize>,
    session: usize,
    schema: SchemaRef,
}

#[derive(Debug)]
pub struct UpdatingSessionsExec {
    input: Arc<dyn ExecutionPlan>,
    spec: Spec,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl UpdatingSessionsExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        keys: Vec<u32>,
        session: u32,
        schema: SchemaRef,
    ) -> Result<Self> {
        let fields = input.schema();
        let session = session as usize;
        let keys: Vec<usize> = keys.into_iter().map(|key| key as usize).collect();
        let same_types = fields.fields().len() == schema.fields().len()
            && fields
                .fields()
                .iter()
                .zip(schema.fields())
                .all(|(a, b)| a.data_type() == b.data_type());
        if !same_types || keys.iter().any(|&key| key >= fields.fields().len()) {
            return Err(EngineError::internal("cột của UpdatingSessions không khớp"));
        }
        let interval = match schema.fields().get(session).map(|field| field.data_type()) {
            Some(DataType::Struct(bounds)) => {
                bounds.len() == 2
                    && bounds.iter().all(|bound| {
                        matches!(
                            bound.data_type(),
                            DataType::Timestamp(TimeUnit::Microsecond, _)
                        )
                    })
            }
            _ => false,
        };
        if !interval {
            return Err(EngineError::internal("cột phiên phải là khoảng TIMESTAMP"));
        }
        Ok(Self {
            input,
            properties: plan_properties(Arc::clone(&schema)),
            spec: Spec {
                keys,
                session,
                schema,
            },
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for UpdatingSessionsExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "UpdatingSessionsExec: keys={:?}", self.spec.keys)
    }
}

impl ExecutionPlan for UpdatingSessionsExec {
    fn name(&self) -> &str {
        "UpdatingSessionsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        match <[_; 1]>::try_from(children) {
            Ok([input]) => Ok(Arc::new(Self {
                input,
                spec: self.spec.clone(),
                properties: Arc::clone(&self.properties),
                metrics: ExecutionPlanMetricsSet::new(),
            })),
            Err(_) => Err(EngineError::internal("UpdatingSessions cần đúng một con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let fields: Vec<SortField> = self
            .spec
            .keys
            .iter()
            .map(|&key| SortField::new(self.spec.schema.field(key).data_type().clone()))
            .collect();
        let converter = if fields.is_empty() {
            None
        } else {
            Some(RowConverter::new(fields).map_err(EngineError::from)?)
        };
        let cancellation = context.session_config().get_extension();
        let memory = TaskMemory::of(&context);
        let directory = SpillDirectory::of(&context);
        let input = self.input.execute(partition, context)?;
        Ok(Box::pin(SessionStream {
            spec: self.spec.clone(),
            input: Some(input),
            converter,
            open: None,
            queue: VecDeque::new(),
            memory,
            directory,
            cancellation,
            metrics: BaselineMetrics::new(&self.metrics, partition),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

struct SessionStream {
    spec: Spec,
    /// Thành None khi đã hết hoặc đã lỗi.
    input: Option<SendableRecordBatchStream>,
    converter: Option<RowConverter>,
    open: Option<Open>,
    queue: VecDeque<Pending>,
    memory: Arc<TaskMemory>,
    directory: Arc<SpillDirectory>,
    cancellation: Option<Arc<Cancellation>>,
    metrics: BaselineMetrics,
}

/// Thay cột phiên bằng các khoảng cho sẵn, giữ nguyên kiểu của hai trường.
fn with_sessions(
    spec: &Spec,
    batch: &RecordBatch,
    starts: Vec<i64>,
    ends: Vec<i64>,
) -> Result<RecordBatch> {
    let rows = batch.num_rows();
    let DataType::Struct(fields) = spec.schema.field(spec.session).data_type() else {
        return Err(EngineError::internal("cột phiên không phải STRUCT"));
    };
    let bounds = fields
        .iter()
        .zip([starts, ends])
        .map(|(field, values)| {
            let DataType::Timestamp(_, zone) = field.data_type() else {
                return Err(EngineError::internal("biên phiên không phải TIMESTAMP"));
            };
            let array = TimestampMicrosecondArray::from(values).with_timezone_opt(zone.clone());
            Ok(Arc::new(array) as ArrayRef)
        })
        .collect::<Result<Vec<_>>>()?;
    let mut columns = batch.columns().to_vec();
    columns[spec.session] = Arc::new(StructArray::try_new(fields.clone(), bounds, None)?);
    batch_with_rows(&spec.schema, columns, rows)
}

impl SessionStream {
    fn close(&mut self, mut open: Open) -> Result<()> {
        open.store.finish()?;
        self.queue.push_back(Pending::Session {
            chunks: open.store.chunks()?,
            start: open.start,
            end: open.end,
            _store: Box::new(open.store),
        });
        Ok(())
    }

    fn process(&mut self, batch: RecordBatch) -> Result<()> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        let keys = match &self.converter {
            Some(converter) => {
                let columns: Vec<ArrayRef> = self
                    .spec
                    .keys
                    .iter()
                    .map(|&key| Arc::clone(batch.column(key)))
                    .collect();
                Some(converter.convert_columns(&columns)?)
            }
            None => None,
        };
        let key_of = |row: usize| -> &[u8] {
            match &keys {
                Some(keys) => keys.row(row).data(),
                None => &[],
            }
        };
        let session = batch.column(self.spec.session).as_struct();
        let starts = session.column(0).as_primitive::<TimestampMicrosecondType>();
        let ends = session.column(1).as_primitive::<TimestampMicrosecondType>();
        if session.null_count() + starts.null_count() + ends.null_count() > 0 {
            return Err(EngineError::SparkInternal(
                "Grouping Session should not be null.",
            ));
        }

        let continued = self.open.is_some();
        let mut runs = Vec::new();
        if let Some(open) = &self.open {
            runs.push(Run {
                from: 0,
                start: open.start,
                end: open.end,
            });
        }
        for row in 0..rows {
            let (start, end) = (starts.value(row), ends.value(row));
            let same_key = match (row, &self.open) {
                (0, Some(open)) => open.key.as_slice() == key_of(0),
                (0, None) => false,
                _ => key_of(row - 1) == key_of(row),
            };
            match runs.last_mut() {
                Some(run) if same_key && start <= run.end => {
                    if start < run.start {
                        return Err(EngineError::internal("đầu vào chưa xếp theo phiên"));
                    }
                    run.end = run.end.max(end);
                }
                _ => runs.push(Run {
                    from: row,
                    start,
                    end,
                }),
            }
        }
        let Some(last) = runs.pop() else {
            return Err(EngineError::internal("batch không có phiên nào"));
        };

        if !runs.is_empty() {
            if continued {
                if let (Some(mut open), Some(first)) = (self.open.take(), runs.first()) {
                    open.start = first.start;
                    open.end = first.end;
                    self.close(open)?;
                }
            }
            if last.from > 0 {
                let mut session_starts = Vec::with_capacity(last.from);
                let mut session_ends = Vec::with_capacity(last.from);
                let nexts = runs.iter().skip(1).map(|run| run.from).chain([last.from]);
                for (run, next) in runs.iter().zip(nexts) {
                    session_starts.resize(next, run.start);
                    session_ends.resize(next, run.end);
                }
                let head = batch.slice(0, last.from);
                let head = with_sessions(&self.spec, &head, session_starts, session_ends)?;
                self.queue.push_back(Pending::Batch(head));
            }
        }

        // Phiên cuối còn mở
        let mut open = match self.open.take() {
            Some(open) => open,
            None => Open {
                key: key_of(last.from).to_vec(),
                start: last.start,
                end: last.end,
                store: RowStore::new(self.memory.reservation()),
            },
        };
        open.start = last.start;
        open.end = last.end;
        open.store
            .add(&batch, last.from, rows - last.from, &self.directory)?;
        self.open = Some(open);
        Ok(())
    }

    /// Batch kế tiếp đã sẵn sàng trong hàng đợi.
    fn pop(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            match self.queue.front_mut() {
                None => return Ok(None),
                Some(Pending::Batch(_)) => {
                    if let Some(Pending::Batch(batch)) = self.queue.pop_front() {
                        return Ok(Some(batch));
                    }
                }
                Some(Pending::Session {
                    chunks, start, end, ..
                }) => {
                    let (start, end) = (*start, *end);
                    match chunks.next().transpose()? {
                        Some(chunk) => {
                            let rows = chunk.num_rows();
                            let (starts, ends) = (vec![start; rows], vec![end; rows]);
                            return with_sessions(&self.spec, &chunk, starts, ends).map(Some);
                        }
                        None => {
                            self.queue.pop_front();
                        }
                    }
                }
            }
        }
    }

    fn fail(&mut self, error: EngineError) -> Poll<Option<datafusion_common::Result<RecordBatch>>> {
        self.input = None;
        self.open = None;
        self.queue.clear();
        Poll::Ready(Some(Err(error.into())))
    }
}

impl Stream for SessionStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if this.cancellation.as_ref().is_some_and(|c| (c.0)()) {
                return this.fail(EngineError::Cancelled);
            }
            match this.pop() {
                Ok(Some(batch)) => {
                    return Poll::Ready(Some(Ok(batch.record_output(&this.metrics))));
                }
                Ok(None) => {}
                Err(error) => return this.fail(error),
            }
            let Some(input) = this.input.as_mut() else {
                return Poll::Ready(None);
            };
            match ready!(input.poll_next_unpin(cx)) {
                Some(Ok(batch)) => {
                    let elapsed = this.metrics.elapsed_compute().clone();
                    let timer = elapsed.timer();
                    let result = this.process(batch);
                    timer.done();
                    if let Err(error) = result {
                        return this.fail(error);
                    }
                }
                Some(Err(error)) => return this.fail(error.into()),
                None => {
                    this.input = None;
                    if let Some(open) = this.open.take() {
                        if let Err(error) = this.close(open) {
                            return this.fail(error);
                        }
                    }
                }
            }
        }
    }
}

impl RecordBatchStream for SessionStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.spec.schema)
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::Int32Array;
    use arrow::datatypes::{Field, Fields, Int32Type, Schema};
    use datafusion_execution::config::SessionConfig;
    use futures::FutureExt;

    use super::*;
    use crate::exec::testing::source;

    fn bounds() -> Fields {
        let time = DataType::Timestamp(TimeUnit::Microsecond, None);
        Fields::from(vec![
            Field::new("c0", time.clone(), true),
            Field::new("c1", time, true),
        ])
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("s", DataType::Struct(bounds()), true),
        ]))
    }

    fn batch(rows: &[(i32, i64, i64)]) -> RecordBatch {
        let keys = Int32Array::from_iter_values(rows.iter().map(|r| r.0));
        let starts = TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.1));
        let ends = TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.2));
        let session = StructArray::new(bounds(), vec![Arc::new(starts), Arc::new(ends)], None);
        RecordBatch::try_new(schema(), vec![Arc::new(keys), Arc::new(session)]).unwrap()
    }

    // Quy tắc theo `UpdatingSessionsIterator`: cùng khoá và start <= end của phiên đang mở.
    #[test]
    fn gop_phien_qua_nhieu_batch_ca_khi_do_dia() {
        let rows = [
            (1, 0, 10),
            (1, 5, 8),
            (1, 10, 20),
            (1, 21, 30),
            (2, 0, 5),
            (2, 3, 9),
        ];
        let expected = [
            (1, 0, 20),
            (1, 0, 20),
            (1, 0, 20),
            (1, 21, 30),
            (2, 0, 9),
            (2, 0, 9),
        ];
        for size in [1, 2, 4, 6] {
            for limit in [usize::MAX, 0] {
                let batches = rows.chunks(size).map(batch).collect();
                let input = source(schema(), batches);
                let plan = UpdatingSessionsExec::new(input, vec![0], 1, schema()).unwrap();
                let config = SessionConfig::new().with_extension(TaskMemory::limited(limit));
                let context = TaskContext::default().with_session_config(config);
                let stream = plan.execute(0, Arc::new(context)).unwrap();
                let mut found = Vec::new();
                for output in stream.collect::<Vec<_>>().now_or_never().unwrap() {
                    let output = output.unwrap();
                    let keys = output.column(0).as_primitive::<Int32Type>();
                    let session = output.column(1).as_struct();
                    let starts = session.column(0).as_primitive::<TimestampMicrosecondType>();
                    let ends = session.column(1).as_primitive::<TimestampMicrosecondType>();
                    for row in 0..output.num_rows() {
                        found.push((keys.value(row), starts.value(row), ends.value(row)));
                    }
                }
                assert_eq!(found, expected, "batch {size}, bộ nhớ {limit}");
            }
        }
    }
}
