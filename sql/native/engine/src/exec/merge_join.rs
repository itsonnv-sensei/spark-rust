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

//! `SortMergeJoinExec` của Spark. Thứ tự đọc hai bên theo đúng mã Spark sinh ra.

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{Array, ArrayRef, RecordBatch};
use arrow::buffer::NullBuffer;
use arrow::datatypes::SchemaRef;
use arrow::row::{RowConverter, Rows, SortField};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

use super::plan_properties;
use super::shuffled_join::{
    check_join, reserve_step, Driver, DriverStream, Emitter, Feed, Output, Picks, Shape,
    ShuffledJoinSpec, STEPS,
};
use super::sort::normalize;
use crate::error::{EngineError, Result};
use crate::expr::Prefix;
use crate::memory::{Reservation, TaskMemory};
use crate::proto::JoinType;
use crate::spill::{SpillDirectory, SpillFile, SpillReader, SpillWriter};

/// Dưới số dòng này thì bitmap đánh dấu không đáng để xin bộ nhớ.
const UNTRACKED_MARKS: usize = 1 << 20;
/// Số thứ tự của batch đọc từ file, không trùng với batch của con.
const DISK_IDS: u64 = 1 << 63;

struct Head {
    id: u64,
    batch: RecordBatch,
    keys: Rows,
    nulls: Option<NullBuffer>,
}

/// Dòng hiện tại của một bên. Chỉ đọc batch mới khi thật sự cần dòng kế.
struct Cursor {
    feed: Feed,
    converter: Arc<RowConverter>,
    head: Option<Head>,
    row: usize,
    loaded: u64,
}

impl Cursor {
    fn new(feed: Feed, converter: Arc<RowConverter>) -> Self {
        Self {
            feed,
            converter,
            head: None,
            row: 0,
            loaded: 0,
        }
    }

    /// False khi bên này đã hết.
    fn fill(&mut self, cx: &mut Context<'_>) -> Poll<Result<bool>> {
        if let Some(head) = &self.head {
            if self.row < head.batch.num_rows() {
                return Poll::Ready(Ok(true));
            }
            self.head = None;
        }
        let Some((batch, columns)) = ready!(self.feed.poll(cx))? else {
            return Poll::Ready(Ok(false));
        };
        let columns: Vec<ArrayRef> = columns.into_iter().map(normalize).collect();
        let nulls = columns.iter().fold(None, |nulls, column| {
            NullBuffer::union(nulls.as_ref(), column.logical_nulls().as_ref())
        });
        let keys = self.converter.convert_columns(&columns)?;
        self.loaded += 1;
        self.row = 0;
        self.head = Some(Head {
            id: self.loaded,
            batch,
            keys,
            nulls,
        });
        Poll::Ready(Ok(true))
    }

    /// Dòng hiện tại có khoá null.
    fn is_null(&self) -> bool {
        self.head
            .as_ref()
            .and_then(|head| head.nulls.as_ref())
            .is_some_and(|nulls| nulls.is_null(self.row))
    }

    fn key(&self) -> &[u8] {
        match &self.head {
            Some(head) => head.keys.row(self.row).data(),
            None => &[],
        }
    }
}

struct Segment {
    id: u64,
    batch: RecordBatch,
    start: usize,
    len: usize,
}

/// Các dòng bên đệm cùng một khoá, trong bộ nhớ hoặc trọn trong một file tạm.
struct Group {
    key: Vec<u8>,
    segments: Vec<Segment>,
    writer: Option<SpillWriter>,
    file: Option<SpillFile>,
    /// Byte của các đoạn đang giữ trong bộ nhớ.
    held: usize,
    rows: usize,
}

impl Group {
    fn new(key: &[u8]) -> Self {
        Self {
            key: key.to_vec(),
            segments: Vec::new(),
            writer: None,
            file: None,
            held: 0,
            rows: 0,
        }
    }

    fn add(
        &mut self,
        segment: Segment,
        directory: &SpillDirectory,
        reservation: &mut Reservation,
    ) -> Result<()> {
        if let Some(writer) = &mut self.writer {
            return writer.write(&segment.batch.slice(segment.start, segment.len));
        }
        // Mỗi batch cha chỉ có một đoạn trong một nhóm
        let held = self.held + segment.batch.get_array_memory_size();
        let wanted = reserve_step(held);
        if wanted == reservation.size() || reservation.try_resize(wanted) {
            self.held = held;
            self.segments.push(segment);
            return Ok(());
        }
        let mut writer = directory.writer(segment.batch.schema())?;
        for part in self.segments.drain(..).chain([segment]) {
            writer.write(&part.batch.slice(part.start, part.len))?;
        }
        self.writer = Some(writer);
        self.held = 0;
        reservation.free();
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        if let Some(writer) = self.writer.take() {
            self.file = Some(writer.finish()?);
        }
        Ok(())
    }
}

/// Vị trí đang duyệt trong một nhóm.
#[derive(Default)]
struct Walk {
    segment: usize,
    offset: usize,
    /// Số thứ tự của dòng trong nhóm.
    index: usize,
    reader: Option<SpillReader>,
    loaded: Option<(u64, RecordBatch)>,
}

impl Walk {
    fn current<'a>(
        &'a mut self,
        group: &'a Group,
        next_id: &mut u64,
    ) -> Result<Option<(u64, &'a RecordBatch, usize)>> {
        let Some(file) = &group.file else {
            return Ok(group
                .segments
                .get(self.segment)
                .map(|segment| (segment.id, &segment.batch, segment.start + self.offset)));
        };
        while self
            .loaded
            .as_ref()
            .is_none_or(|(_, batch)| self.offset >= batch.num_rows())
        {
            let reader = match &mut self.reader {
                Some(reader) => reader,
                None => self.reader.insert(file.open()?),
            };
            let Some(batch) = reader.next() else {
                return Ok(None);
            };
            self.loaded = Some((*next_id, batch?));
            *next_id += 1;
            self.offset = 0;
        }
        Ok(self
            .loaded
            .as_ref()
            .map(|(id, batch)| (*id, batch, self.offset)))
    }

    fn advance(&mut self, group: &Group) {
        self.offset += 1;
        self.index += 1;
        if group.file.is_none()
            && group
                .segments
                .get(self.segment)
                .is_some_and(|segment| self.offset >= segment.len)
        {
            self.segment += 1;
            self.offset = 0;
        }
    }
}

enum Phase {
    /// Xét hai dòng đầu để chọn việc kế tiếp.
    Advance,
    /// Gom các dòng bên đệm cùng khoá.
    Collect,
    /// Ghép dòng quét hiện tại với nhóm.
    Join { walk: Walk, skip: bool },
    /// Trả các dòng trong nhóm chưa khớp, chỉ với FULL OUTER.
    Unmatched(Walk),
}

enum Next {
    Continue,
    Flush,
    Done,
}

fn broken() -> EngineError {
    EngineError::internal("trạng thái của SortMergeJoin không hợp lệ")
}

struct MergeDriver {
    stream: Cursor,
    buffered: Cursor,
    group: Option<Group>,
    phase: Phase,
    stream_picks: Picks,
    buffered_picks: Picks,
    emitter: Emitter,
    directory: Arc<SpillDirectory>,
    reservation: Reservation,
    marks: Reservation,
    disk_id: u64,
}

impl MergeDriver {
    fn full_outer(&self) -> bool {
        self.emitter.shape.outer_stream && self.emitter.shape.outer_build
    }

    /// Dòng quét hiện tại đã xét xong.
    fn finish_stream_row(&mut self, known: bool) {
        if self.emitter.shape.needs_end() {
            if let Some(head) = &self.stream.head {
                let stream = self
                    .stream_picks
                    .push(head.id, &head.batch, self.stream.row);
                let bytes = self.stream_picks.row_bytes(stream);
                self.emitter.end(stream, known, bytes);
            }
        }
        self.stream.row += 1;
        self.phase = Phase::Advance;
    }

    fn unmatched_buffered(&mut self) {
        if let Some(head) = &self.buffered.head {
            let build = self
                .buffered_picks
                .push(head.id, &head.batch, self.buffered.row);
            let bytes = self.buffered_picks.row_bytes(build);
            self.emitter.build_only(build, bytes);
        }
        self.buffered.row += 1;
    }

    fn begin_join(&mut self) {
        if self.emitter.needs_pairs() {
            self.phase = Phase::Join {
                walk: Walk::default(),
                skip: false,
            };
        } else {
            // Nhóm tồn tại là đủ biết dòng quét khớp
            self.finish_stream_row(true);
        }
    }

    fn collect_key(&mut self, key_of_stream: bool) {
        let key = if key_of_stream {
            self.stream.key()
        } else {
            self.buffered.key()
        };
        self.group = Some(Group::new(key));
        self.phase = Phase::Collect;
    }

    /// Mọi loại trừ FULL OUTER.
    fn one_side(&mut self, cx: &mut Context<'_>) -> Poll<Result<Next>> {
        if !ready!(self.stream.fill(cx))? {
            return Poll::Ready(Ok(Next::Done));
        }
        if self.stream.is_null() {
            self.finish_stream_row(false);
            return Poll::Ready(Ok(Next::Continue));
        }
        if self
            .group
            .as_ref()
            .is_some_and(|group| group.key == self.stream.key())
        {
            self.begin_join();
            return Poll::Ready(Ok(Next::Continue));
        }
        self.group = None;
        let mut exhausted = false;
        for _ in 0..STEPS {
            if !ready!(self.buffered.fill(cx))? {
                exhausted = true;
            } else if self.buffered.is_null() {
                self.buffered.row += 1;
                continue;
            } else {
                match self.stream.key().cmp(self.buffered.key()) {
                    Ordering::Greater => {
                        self.buffered.row += 1;
                        continue;
                    }
                    Ordering::Equal => {
                        self.collect_key(true);
                        return Poll::Ready(Ok(Next::Continue));
                    }
                    Ordering::Less => {}
                }
            }
            // INNER và SEMI: hết bên đệm thì Spark không đọc tiếp bên quét
            if exhausted && !self.emitter.shape.keeps_unmatched() {
                return Poll::Ready(Ok(Next::Done));
            }
            self.finish_stream_row(false);
            return Poll::Ready(Ok(Next::Continue));
        }
        Poll::Ready(Ok(Next::Flush))
    }

    fn both_sides(&mut self, cx: &mut Context<'_>) -> Poll<Result<Next>> {
        let left = ready!(self.stream.fill(cx))?;
        let right = ready!(self.buffered.fill(cx))?;
        if let Some(group) = &self.group {
            if left && !self.stream.is_null() && group.key == self.stream.key() {
                self.begin_join();
            } else if !self.emitter.is_empty() {
                // Phải tính xong mọi cặp mới biết dòng nào chưa khớp
                return Poll::Ready(Ok(Next::Flush));
            } else {
                self.phase = Phase::Unmatched(Walk::default());
            }
            return Poll::Ready(Ok(Next::Continue));
        }
        if left && (self.stream.is_null() || !right) {
            self.finish_stream_row(false);
        } else if right && (self.buffered.is_null() || !left) {
            self.unmatched_buffered();
        } else if left && right {
            match self.stream.key().cmp(self.buffered.key()) {
                Ordering::Less => self.finish_stream_row(false),
                Ordering::Greater => self.unmatched_buffered(),
                Ordering::Equal => self.collect_key(false),
            }
        } else {
            return Poll::Ready(Ok(Next::Done));
        }
        Poll::Ready(Ok(Next::Continue))
    }

    fn collect(&mut self, cx: &mut Context<'_>) -> Poll<Result<Next>> {
        let present = ready!(self.buffered.fill(cx))?;
        let keep = self.emitter.needs_pairs();
        let full = self.full_outer();
        let Some(group) = self.group.as_mut() else {
            return Poll::Ready(Err(broken()));
        };
        if present && group.key == self.buffered.key() {
            let Some(head) = &self.buffered.head else {
                return Poll::Ready(Err(broken()));
            };
            let start = self.buffered.row;
            let mut end = start + 1;
            while end < head.batch.num_rows() && head.keys.row(end).data() == group.key.as_slice() {
                end += 1;
            }
            if keep {
                let segment = Segment {
                    id: head.id,
                    batch: head.batch.clone(),
                    start,
                    len: end - start,
                };
                group.add(segment, &self.directory, &mut self.reservation)?;
            }
            group.rows += end - start;
            self.buffered.row = end;
            return Poll::Ready(Ok(Next::Continue));
        }
        group.finish()?;
        if full {
            if group.rows > UNTRACKED_MARKS {
                self.marks.resize(reserve_step(group.rows))?;
            }
            self.emitter.matched = vec![false; group.rows];
        }
        self.begin_join();
        Poll::Ready(Ok(Next::Continue))
    }

    fn join_row(&mut self) -> Result<Next> {
        let Phase::Join { walk, skip } = &mut self.phase else {
            return Err(broken());
        };
        let (Some(group), Some(head)) = (&self.group, &self.stream.head) else {
            return Err(broken());
        };
        if !*skip {
            if let Some((id, batch, row)) = walk.current(group, &mut self.disk_id)? {
                let stream = self
                    .stream_picks
                    .push(head.id, &head.batch, self.stream.row);
                let build = self.buffered_picks.push(id, batch, row);
                let bytes =
                    self.stream_picks.row_bytes(stream) + self.buffered_picks.row_bytes(build);
                self.emitter.pair(stream, build, walk.index, bytes);
                walk.advance(group);
                return Ok(Next::Continue);
            }
        }
        self.finish_stream_row(false);
        Ok(Next::Continue)
    }

    fn unmatched_in_group(&mut self) -> Result<Next> {
        let (Phase::Unmatched(walk), Some(group)) = (&mut self.phase, &self.group) else {
            return Err(broken());
        };
        // Đọc trước vì batch trả ra còn mượn walk
        let index = walk.index;
        if let Some((id, batch, row)) = walk.current(group, &mut self.disk_id)? {
            if !self.emitter.matched.get(index).copied().unwrap_or(true) {
                let build = self.buffered_picks.push(id, batch, row);
                let bytes = self.buffered_picks.row_bytes(build);
                self.emitter.build_only(build, bytes);
            }
            walk.advance(group);
        } else {
            self.group = None;
            self.phase = Phase::Advance;
        }
        Ok(Next::Continue)
    }
}

impl Driver for MergeDriver {
    fn advance(&mut self, cx: &mut Context<'_>) -> Poll<Result<bool>> {
        for _ in 0..STEPS {
            if self.emitter.full() {
                break;
            }
            let next = match self.phase {
                Phase::Advance if self.full_outer() => ready!(self.both_sides(cx))?,
                Phase::Advance => ready!(self.one_side(cx))?,
                Phase::Collect => ready!(self.collect(cx))?,
                Phase::Join { .. } => self.join_row()?,
                Phase::Unmatched(_) => self.unmatched_in_group()?,
            };
            match next {
                Next::Continue => {}
                Next::Flush => break,
                Next::Done => return Poll::Ready(Ok(true)),
            }
        }
        Poll::Ready(Ok(false))
    }

    fn flush(&mut self) -> Result<Prefix<RecordBatch>> {
        let result = self
            .emitter
            .resolve(&self.stream_picks, &self.buffered_picks);
        self.stream_picks.clear();
        self.buffered_picks.clear();
        if self.emitter.shape.output != Output::Pairs {
            if let Phase::Join { skip, .. } = &mut self.phase {
                *skip |= self.emitter.row_matched;
            }
        }
        result
    }
}

#[derive(Debug)]
struct MergePlan {
    spec: ShuffledJoinSpec,
    shape: Shape,
    pair_schema: SchemaRef,
    schema: SchemaRef,
    batch_size: usize,
}

/// Con thứ nhất là bên trái, con thứ hai là bên phải, mỗi bên đã xếp theo khoá.
#[derive(Debug)]
pub struct SortMergeJoinExec {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    plan: MergePlan,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl SortMergeJoinExec {
    pub fn new(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        spec: ShuffledJoinSpec,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        let shape = Shape::new(spec.join_type, spec.join_type != JoinType::JoinRightOuter)?;
        let pair_schema = check_join(
            &left.schema(),
            &right.schema(),
            &spec,
            shape,
            &schema,
            batch_size,
        )?;
        Ok(Self {
            left,
            right,
            properties: plan_properties(Arc::clone(&schema)),
            plan: MergePlan {
                spec,
                shape,
                pair_schema,
                schema,
                batch_size,
            },
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for SortMergeJoinExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SortMergeJoinExec: type={:?}", self.plan.spec.join_type)
    }
}

impl ExecutionPlan for SortMergeJoinExec {
    fn name(&self) -> &str {
        "SortMergeJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.left, &self.right]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        match <[_; 2]>::try_from(children) {
            Ok([left, right]) => Ok(Arc::new(Self::new(
                left,
                right,
                self.plan.spec.clone(),
                Arc::clone(&self.plan.schema),
                self.plan.batch_size,
            )?)),
            Err(_) => Err(EngineError::internal("phép nối cần đúng hai con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let plan = &self.plan;
        let cancellation = context.session_config().get_extension();
        let memory = TaskMemory::of(&context);
        let directory = SpillDirectory::of(&context);
        let fields = plan
            .spec
            .left_keys
            .iter()
            .map(|key| SortField::new(key.data_type().clone()))
            .collect();
        let converter = Arc::new(RowConverter::new(fields).map_err(EngineError::from)?);
        let left = (
            self.left.execute(partition, Arc::clone(&context))?,
            plan.spec.left_keys.clone(),
            self.left.schema(),
        );
        let right = (
            self.right.execute(partition, context)?,
            plan.spec.right_keys.clone(),
            self.right.schema(),
        );
        let (stream, buffered) = if plan.shape.stream_left {
            (left, right)
        } else {
            (right, left)
        };
        let driver = MergeDriver {
            stream: Cursor::new(Feed::new(stream.0, stream.1), Arc::clone(&converter)),
            buffered: Cursor::new(Feed::new(buffered.0, buffered.1), converter),
            group: None,
            phase: Phase::Advance,
            stream_picks: Picks::new(stream.2),
            buffered_picks: Picks::new(buffered.2),
            emitter: Emitter::new(
                plan.shape,
                plan.spec.condition.clone(),
                Arc::clone(&plan.pair_schema),
                Arc::clone(&plan.schema),
                plan.batch_size,
            ),
            directory,
            reservation: memory.reservation(),
            marks: memory.reservation(),
            disk_id: DISK_IDS,
        };
        Ok(Box::pin(DriverStream::new(
            Arc::clone(&plan.schema),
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
    use arrow::array::{AsArray, Float64Array, Int32Array};
    use arrow::datatypes::{DataType, Int32Type, Schema};
    use datafusion_execution::config::SessionConfig;
    use futures::{FutureExt, StreamExt};

    use super::*;
    use crate::exec::testing::{int_batch, int_schema, source};
    use crate::expr::SparkExpr;

    #[derive(Debug)]
    struct Key;

    impl SparkExpr for Key {
        fn data_type(&self) -> &DataType {
            &DataType::Int32
        }

        fn can_raise(&self) -> bool {
            false
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            Ok(Arc::clone(batch.column(0)))
        }
    }

    type Row = Vec<Option<i32>>;

    /// Mỗi bên chia batch 2 dòng. `limit` là bộ nhớ của task.
    fn join(join_type: JoinType, limit: usize) -> Vec<Row> {
        let side = |values: &[Option<i32>]| {
            let batches = values.chunks(2).map(|c| int_batch(c.to_vec())).collect();
            source(int_schema(), batches)
        };
        let left = side(&[None, Some(1), Some(1), Some(2), Some(4)]);
        let right = side(&[None, Some(1), Some(1), Some(1), Some(3), Some(4)]);
        let field = int_schema().fields()[0].clone();
        let pairs = !matches!(join_type, JoinType::JoinLeftSemi | JoinType::JoinLeftAnti);
        let fields = if pairs {
            vec![field.clone(), field]
        } else {
            vec![field]
        };
        let spec = ShuffledJoinSpec {
            join_type,
            left_keys: vec![Arc::new(Key)],
            right_keys: vec![Arc::new(Key)],
            condition: None,
        };
        let plan = SortMergeJoinExec::new(left, right, spec, Arc::new(Schema::new(fields)), 3);
        let config = SessionConfig::new().with_extension(TaskMemory::limited(limit));
        let context = TaskContext::default().with_session_config(config);
        let stream = plan.unwrap().execute(0, Arc::new(context)).unwrap();
        let mut rows = Vec::new();
        for batch in stream.collect::<Vec<_>>().now_or_never().unwrap() {
            let batch = batch.unwrap();
            for row in 0..batch.num_rows() {
                rows.push(
                    batch
                        .columns()
                        .iter()
                        .map(|c| {
                            c.is_valid(row)
                                .then(|| c.as_primitive::<Int32Type>().value(row))
                        })
                        .collect(),
                );
            }
        }
        rows
    }

    /// Số 0 trong test nghĩa là null.
    fn rows(values: &[[i32; 2]]) -> Vec<Row> {
        let value = |v: i32| (v != 0).then_some(v);
        values
            .iter()
            .map(|r| r.iter().map(|&v| value(v)).collect())
            .collect()
    }

    #[test]
    fn thu_tu_giong_spark_ca_khi_do_dia() {
        let ones = [[1, 1]; 6];
        let expect = |head: &[[i32; 2]], tail: &[[i32; 2]]| rows(&[head, &ones[..], tail].concat());
        let cases = [
            (JoinType::JoinInner, expect(&[], &[[4, 4]])),
            (
                JoinType::JoinLeftOuter,
                expect(&[[0, 0]], &[[2, 0], [4, 4]]),
            ),
            (
                JoinType::JoinRightOuter,
                expect(&[[0, 0]], &[[0, 3], [4, 4]]),
            ),
            (
                JoinType::JoinFullOuter,
                expect(&[[0, 0], [0, 0]], &[[2, 0], [0, 3], [4, 4]]),
            ),
        ];
        for (join_type, expected) in cases {
            for limit in [usize::MAX, 0] {
                assert_eq!(join(join_type, limit), expected, "{join_type:?} {limit}");
            }
        }
        let semi = join(JoinType::JoinLeftSemi, 0);
        assert_eq!(semi, [[Some(1)], [Some(1)], [Some(4)]]);
        let anti = join(JoinType::JoinLeftAnti, 0);
        assert_eq!(anti, [[None], [Some(2)]]);
    }

    #[test]
    fn so_thuc_duoc_chuan_hoa_truoc_khi_so() {
        let column: ArrayRef = Arc::new(Float64Array::from(vec![-0.0, 0.0, -f64::NAN, f64::NAN]));
        let converter = RowConverter::new(vec![SortField::new(DataType::Float64)]).unwrap();
        let keys = converter.convert_columns(&[normalize(column)]).unwrap();
        assert_eq!(keys.row(0), keys.row(1));
        assert_eq!(keys.row(2), keys.row(3));
        assert!(keys.row(1) < keys.row(2));
        let ints: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        assert_eq!(normalize(Arc::clone(&ints)).as_ref(), ints.as_ref());
    }
}
