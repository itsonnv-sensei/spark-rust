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

//! `ShuffledHashJoinExec` của Spark, cùng phần ghép cặp dùng chung với sort merge join.

use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{new_null_array, Array, ArrayRef, AsArray, BooleanArray, RecordBatch};
use arrow::compute::interleave;
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Field, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType,
};
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};

use super::join_table::{copy_batches, row_bytes, Builder, JoinTable, NO_ROW};
use super::loop_join::stopping_mask;
use super::{batch_with_rows, plan_properties, Cancellation};
use crate::error::{EngineError, Result};
use crate::expr::{evaluate_prefix, ExprRef, Prefix};
use crate::memory::{Reservation, TaskMemory};
use crate::proto::JoinType;

/// Byte chuỗi của một batch ra.
pub(super) const OUTPUT_BYTES: usize = 64 << 20;
/// Số bước tối đa giữa hai lần hỏi task có bị huỷ không.
pub(super) const STEPS: usize = 64 * 1024;
/// Bước xin bộ nhớ.
const MEMORY_STEP: usize = 1 << 20;
/// Cỡ khối gom batch bên dựng.
const CHUNK_TARGET: usize = 8 << 20;

pub(super) fn reserve_step(bytes: usize) -> usize {
    bytes.div_ceil(MEMORY_STEP).saturating_mul(MEMORY_STEP)
}

/// Phần của phép nối lấy từ kế hoạch.
#[derive(Debug, Clone)]
pub struct ShuffledJoinSpec {
    pub join_type: JoinType,
    pub left_keys: Vec<ExprRef>,
    pub right_keys: Vec<ExprRef>,
    /// Đọc mọi cột trái rồi mọi cột phải.
    pub condition: Option<ExprRef>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Output {
    Pairs,
    Semi,
    Anti,
    Existence,
}

/// Loại nối nhìn theo bên quét và bên đệm.
#[derive(Debug, Clone, Copy)]
pub(super) struct Shape {
    pub output: Output,
    /// Trả dòng quét không khớp kèm null.
    pub outer_stream: bool,
    /// Trả dòng bên đệm hoặc bên dựng không khớp kèm null.
    pub outer_build: bool,
    /// Bên quét là bên trái.
    pub stream_left: bool,
}

impl Shape {
    pub(super) fn new(join_type: JoinType, stream_left: bool) -> Result<Self> {
        let (output, outer_stream, outer_build) = match join_type {
            JoinType::JoinInner => (Output::Pairs, false, false),
            JoinType::JoinLeftOuter => (Output::Pairs, stream_left, !stream_left),
            JoinType::JoinRightOuter => (Output::Pairs, !stream_left, stream_left),
            JoinType::JoinFullOuter => (Output::Pairs, true, true),
            JoinType::JoinLeftSemi => (Output::Semi, false, false),
            JoinType::JoinLeftAnti => (Output::Anti, false, false),
            JoinType::JoinExistence => (Output::Existence, false, false),
            JoinType::Unspecified => return Err(EngineError::internal("loại nối rỗng")),
        };
        if output != Output::Pairs && !stream_left {
            return Err(EngineError::internal("phép nối này phải quét bên trái"));
        }
        Ok(Self {
            output,
            outer_stream,
            outer_build,
            stream_left,
        })
    }

    /// Dòng quét không khớp vẫn có kết quả, nên Spark đọc hết bên quét.
    pub(super) fn keeps_unmatched(&self) -> bool {
        self.outer_stream || matches!(self.output, Output::Anti | Output::Existence)
    }

    /// Cần biết khi nào một dòng quét đã xét xong.
    pub(super) fn needs_end(&self) -> bool {
        self.output != Output::Pairs || self.outer_stream
    }
}

/// Kiểm tra kế hoạch và trả schema cặp dòng mà điều kiện đọc.
pub(super) fn check_join(
    left: &SchemaRef,
    right: &SchemaRef,
    spec: &ShuffledJoinSpec,
    shape: Shape,
    schema: &SchemaRef,
    batch_size: usize,
) -> Result<SchemaRef> {
    fn types(schema: &Schema) -> impl Iterator<Item = &DataType> {
        schema.fields().iter().map(|field| field.data_type())
    }
    if batch_size == 0 {
        return Err(EngineError::internal(
            "batch_size của phép nối phải lớn hơn 0",
        ));
    }
    let left_types = spec.left_keys.iter().map(|key| key.data_type());
    let right_types = spec.right_keys.iter().map(|key| key.data_type());
    if spec.left_keys.is_empty()
        || spec.left_keys.len() != spec.right_keys.len()
        || !left_types.eq(right_types)
    {
        return Err(EngineError::internal(
            "khoá hai bên của phép nối không khớp",
        ));
    }
    if spec
        .condition
        .as_ref()
        .is_some_and(|c| c.data_type() != &DataType::Boolean)
    {
        return Err(EngineError::internal("điều kiện nối không phải Boolean"));
    }
    let expected: Vec<&DataType> = match shape.output {
        Output::Pairs => types(left).chain(types(right)).collect(),
        Output::Semi | Output::Anti => types(left).collect(),
        Output::Existence => types(left).chain([&DataType::Boolean]).collect(),
    };
    if !types(schema).eq(expected) {
        return Err(EngineError::internal("cột đầu ra của phép nối không khớp"));
    }
    let fields: Vec<Arc<Field>> = left
        .fields()
        .iter()
        .chain(right.fields())
        .cloned()
        .collect();
    Ok(Arc::new(Schema::new(fields)))
}

/// Một batch không rỗng cùng các cột khoá của nó.
type KeyedBatch = (RecordBatch, Vec<ArrayRef>);

/// Đọc một con, tính khoá và giữ lỗi khoá tới sau khi trả hết các dòng trước nó.
pub(super) struct Feed {
    input: Option<SendableRecordBatchStream>,
    keys: Vec<ExprRef>,
    error: Option<EngineError>,
}

impl Feed {
    pub(super) fn new(input: SendableRecordBatchStream, keys: Vec<ExprRef>) -> Self {
        Self {
            input: Some(input),
            keys,
            error: None,
        }
    }

    /// Batch kế tiếp không rỗng cùng các cột khoá.
    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<KeyedBatch>>> {
        loop {
            if let Some(error) = self.error.take() {
                self.input = None;
                return Poll::Ready(Err(error));
            }
            let Some(input) = self.input.as_mut() else {
                return Poll::Ready(Ok(None));
            };
            let batch = match ready!(input.poll_next_unpin(cx)) {
                Some(Ok(batch)) => batch,
                other => {
                    self.input = None;
                    return Poll::Ready(match other {
                        Some(Err(error)) => Err(error.into()),
                        _ => Ok(None),
                    });
                }
            };
            if batch.num_rows() == 0 {
                continue;
            }
            let keys = &self.keys;
            let prefix = evaluate_prefix(&batch, |rows| {
                let columns = keys
                    .iter()
                    .map(|key| key.evaluate(rows))
                    .collect::<Result<Vec<_>>>()?;
                Ok((rows.num_rows(), columns))
            });
            let Prefix { value, error } = match prefix {
                Ok(prefix) => prefix,
                Err(error) => return Poll::Ready(Err(error)),
            };
            self.error = error;
            let (rows, columns) = value;
            if rows > 0 {
                return Poll::Ready(Ok(Some((batch.slice(0, rows), columns))));
            }
        }
    }
}

/// Nguồn lấy cột theo tham chiếu dòng, NO_ROW cho dòng null.
pub(super) trait Take {
    fn take_rows(&self, refs: &[u32]) -> Result<Vec<ArrayRef>>;
}

impl Take for JoinTable {
    fn take_rows(&self, refs: &[u32]) -> Result<Vec<ArrayRef>> {
        self.take(refs)
    }
}

/// Các dòng được chọn từ nhiều batch, chỉ chép khi dựng kết quả.
pub(super) struct Picks {
    schema: SchemaRef,
    sources: Vec<RecordBatch>,
    ids: HashMap<u64, u32>,
    last: Option<(u64, u32)>,
    rows: Vec<(u32, u32)>,
}

impl Picks {
    pub(super) fn new(schema: SchemaRef) -> Self {
        Self {
            schema,
            sources: Vec::new(),
            ids: HashMap::new(),
            last: None,
            rows: Vec::new(),
        }
    }

    /// Cùng `id` phải là cùng một batch cho tới lần `clear`.
    pub(super) fn push(&mut self, id: u64, batch: &RecordBatch, row: usize) -> u32 {
        let source = match self.last {
            Some((last, source)) if last == id => source,
            _ => {
                let sources = &mut self.sources;
                let source = *self.ids.entry(id).or_insert_with(|| {
                    sources.push(batch.clone());
                    (sources.len() - 1) as u32
                });
                self.last = Some((id, source));
                source
            }
        };
        self.rows.push((source, row as u32));
        (self.rows.len() - 1) as u32
    }

    pub(super) fn row_bytes(&self, reference: u32) -> usize {
        self.rows
            .get(reference as usize)
            .map_or(0, |&(source, row)| {
                row_bytes(&self.sources[source as usize], row as usize)
            })
    }

    pub(super) fn clear(&mut self) {
        self.sources.clear();
        self.ids.clear();
        self.last = None;
        self.rows.clear();
    }
}

impl Take for Picks {
    fn take_rows(&self, refs: &[u32]) -> Result<Vec<ArrayRef>> {
        let null = self.sources.len();
        let positions: Vec<(usize, usize)> = refs
            .iter()
            .map(|&reference| match self.rows.get(reference as usize) {
                Some(&(source, row)) => (source as usize, row as usize),
                None => (null, 0),
            })
            .collect();
        // Các dòng liền nhau thì chỉ cắt
        if let Some(&(source, first)) = positions.first() {
            let contiguous = positions
                .iter()
                .enumerate()
                .all(|(i, &position)| position == (source, first + i));
            if source != null && contiguous {
                let columns = self.sources[source].columns().iter();
                return Ok(columns
                    .map(|column| column.slice(first, positions.len()))
                    .collect());
            }
        }
        self.schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let missing = new_null_array(field.data_type(), 1);
                let arrays: Vec<&dyn Array> = self
                    .sources
                    .iter()
                    .map(|batch| batch.column(index).as_ref())
                    .chain([missing.as_ref()])
                    .collect();
                Ok(interleave(&arrays, &positions)?)
            })
            .collect()
    }
}

#[derive(Debug, Clone, Copy)]
enum Event {
    /// Cặp ứng viên, `mark` là vị trí đánh dấu đã khớp của dòng bên đệm.
    Pair {
        stream: u32,
        build: u32,
        mark: usize,
    },
    /// Dòng quét đã xét xong, `known` là biết trước có khớp.
    End { stream: u32, known: bool },
    /// Dòng bên đệm không khớp.
    Build { build: u32 },
}

/// Gom các sự kiện theo thứ tự của Spark rồi tính điều kiện một lượt.
pub(super) struct Emitter {
    pub(super) shape: Shape,
    condition: Option<ExprRef>,
    pair_schema: SchemaRef,
    schema: SchemaRef,
    batch_size: usize,
    events: Vec<Event>,
    bytes: usize,
    /// Dòng quét đang xét đã có cặp thoả điều kiện.
    pub(super) row_matched: bool,
    /// Dòng bên đệm đã khớp, chỉ dùng khi outer_build.
    pub(super) matched: Vec<bool>,
    /// Mã lỗi của left single join.
    pub(super) single: Option<u32>,
}

impl Emitter {
    pub(super) fn new(
        shape: Shape,
        condition: Option<ExprRef>,
        pair_schema: SchemaRef,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Self {
        Self {
            shape,
            condition,
            pair_schema,
            schema,
            batch_size,
            events: Vec::new(),
            bytes: 0,
            row_matched: false,
            matched: Vec::new(),
            single: None,
        }
    }

    pub(super) fn needs_pairs(&self) -> bool {
        self.shape.output == Output::Pairs || self.condition.is_some()
    }

    pub(super) fn full(&self) -> bool {
        self.events.len() >= self.batch_size || self.bytes >= OUTPUT_BYTES
    }

    pub(super) fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    pub(super) fn pair(&mut self, stream: u32, build: u32, mark: usize, bytes: usize) {
        self.events.push(Event::Pair {
            stream,
            build,
            mark,
        });
        self.bytes = self.bytes.saturating_add(bytes);
    }

    pub(super) fn end(&mut self, stream: u32, known: bool, bytes: usize) {
        self.events.push(Event::End { stream, known });
        self.bytes = self.bytes.saturating_add(bytes);
    }

    pub(super) fn build_only(&mut self, build: u32, bytes: usize) {
        self.events.push(Event::Build { build });
        self.bytes = self.bytes.saturating_add(bytes);
    }

    fn columns(&self, stream: Vec<ArrayRef>, mut build: Vec<ArrayRef>) -> Vec<ArrayRef> {
        let mut stream = stream;
        if self.shape.stream_left {
            stream.append(&mut build);
            stream
        } else {
            build.append(&mut stream);
            build
        }
    }

    /// Đổi các sự kiện thành batch kết quả, kèm lỗi điều kiện nếu gặp.
    pub(super) fn resolve(
        &mut self,
        stream: &dyn Take,
        build: &dyn Take,
    ) -> Result<Prefix<RecordBatch>> {
        if self.events.is_empty() {
            return Ok(Prefix {
                value: RecordBatch::new_empty(Arc::clone(&self.schema)),
                error: None,
            });
        }
        let mut events = std::mem::take(&mut self.events);
        self.bytes = 0;

        let mut mask = BooleanArray::from(Vec::<bool>::new());
        let mut error = None;
        if let Some(condition) = &self.condition {
            let (streams, builds): (Vec<u32>, Vec<u32>) = events
                .iter()
                .filter_map(|event| match *event {
                    Event::Pair { stream, build, .. } => Some((stream, build)),
                    _ => None,
                })
                .unzip();
            if !streams.is_empty() {
                let columns = self.columns(stream.take_rows(&streams)?, build.take_rows(&builds)?);
                let pairs = batch_with_rows(&self.pair_schema, columns, streams.len())?;
                let prefix = if self.shape.output == Output::Pairs {
                    evaluate_prefix(&pairs, |pairs| condition.evaluate(pairs))?
                } else {
                    let mut group = 0;
                    let groups: Vec<u32> = events
                        .iter()
                        .filter_map(|event| match *event {
                            Event::Pair { .. } => Some(group),
                            Event::End { .. } => {
                                group += 1;
                                None
                            }
                            Event::Build { .. } => None,
                        })
                        .collect();
                    let carried = self.row_matched && groups.first() == Some(&0);
                    stopping_mask(&pairs, condition, &groups, carried)?
                };
                mask = prefix
                    .value
                    .as_boolean_opt()
                    .ok_or_else(|| EngineError::internal("điều kiện nối không trả Boolean"))?
                    .clone();
                error = prefix.error;
            }
        }

        let output = self.shape.output;
        let mut stream_refs = Vec::new();
        let mut build_refs = Vec::new();
        let mut exists = Vec::new();
        let mut evaluated = 0;
        for event in &events {
            match *event {
                Event::Pair {
                    stream,
                    build,
                    mark,
                } => {
                    let mut pass = true;
                    if self.condition.is_some() {
                        // Dừng ở cặp lỗi
                        if evaluated == mask.len() {
                            break;
                        }
                        pass = mask.is_valid(evaluated) && mask.value(evaluated);
                        evaluated += 1;
                    }
                    if pass {
                        // Dòng quét khớp lần hai thì dừng ở đây, như RowIterator của Spark
                        if let Some(id) = self.single.filter(|_| self.row_matched) {
                            error = Some(EngineError::at_row(id, 0, &[]));
                            break;
                        }
                        self.row_matched = true;
                        if let Some(flag) = self.matched.get_mut(mark) {
                            *flag = true;
                        }
                        if output == Output::Pairs {
                            stream_refs.push(stream);
                            build_refs.push(build);
                        }
                    }
                }
                Event::End { stream, known } => {
                    let matched = self.row_matched || known;
                    self.row_matched = false;
                    match output {
                        Output::Pairs if !matched => {
                            stream_refs.push(stream);
                            build_refs.push(NO_ROW);
                        }
                        Output::Semi if matched => stream_refs.push(stream),
                        Output::Anti if !matched => stream_refs.push(stream),
                        Output::Existence => {
                            stream_refs.push(stream);
                            exists.push(matched);
                        }
                        _ => {}
                    }
                }
                Event::Build { build } => {
                    stream_refs.push(NO_ROW);
                    build_refs.push(build);
                }
            }
        }
        events.clear();
        self.events = events;

        let rows = stream_refs.len();
        let mut columns = stream.take_rows(&stream_refs)?;
        match output {
            Output::Pairs => columns = self.columns(columns, build.take_rows(&build_refs)?),
            Output::Existence => columns.push(Arc::new(BooleanArray::from(exists))),
            Output::Semi | Output::Anti => {}
        }
        Ok(Prefix {
            value: batch_with_rows(&self.schema, columns, rows)?,
            error,
        })
    }
}

/// Phần riêng của từng phép nối trong stream chung.
pub(super) trait Driver: Send + Unpin {
    /// Gom sự kiện. True khi không còn gì để gom thêm.
    fn advance(&mut self, cx: &mut Context<'_>) -> Poll<Result<bool>>;
    /// Đổi các sự kiện đã gom thành batch.
    fn flush(&mut self) -> Result<Prefix<RecordBatch>>;
}

pub(super) struct DriverStream<D> {
    schema: SchemaRef,
    /// Thành None khi đã xong hoặc đã lỗi, để trả bộ nhớ và đóng các con.
    driver: Option<D>,
    pending: Option<EngineError>,
    cancellation: Option<Arc<Cancellation>>,
    metrics: BaselineMetrics,
}

impl<D: Driver> DriverStream<D> {
    pub(super) fn new(
        schema: SchemaRef,
        driver: D,
        cancellation: Option<Arc<Cancellation>>,
        metrics: BaselineMetrics,
    ) -> Self {
        Self {
            schema,
            driver: Some(driver),
            pending: None,
            cancellation,
            metrics,
        }
    }
}

impl<D: Driver> Stream for DriverStream<D> {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            let Some(driver) = this.driver.as_mut() else {
                return Poll::Ready(this.pending.take().map(|error| Err(error.into())));
            };
            if this.cancellation.as_ref().is_some_and(|c| (c.0)()) {
                this.driver = None;
                this.pending = Some(EngineError::Cancelled);
                continue;
            }
            let done = match ready!(driver.advance(cx)) {
                Ok(done) => done,
                Err(error) => {
                    // Kết quả của các dòng trước lỗi vẫn phải trả ra
                    this.pending = Some(error);
                    true
                }
            };
            let timer = this.metrics.elapsed_compute().timer();
            let result = driver.flush();
            timer.done();
            match result {
                Ok(Prefix { value, error }) => {
                    // Lỗi điều kiện thuộc cặp đứng trước lỗi đọc đang chờ
                    if error.is_some() {
                        this.pending = error;
                    }
                    if done || this.pending.is_some() {
                        this.driver = None;
                    }
                    if value.num_rows() > 0 {
                        return Poll::Ready(Some(Ok(value.record_output(&this.metrics))));
                    }
                }
                Err(error) => {
                    this.driver = None;
                    this.pending = Some(error);
                }
            }
        }
    }
}

impl<D: Driver> RecordBatchStream for DriverStream<D> {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// Spark nén nhiều khoá số nguyên vừa 8 byte thành một BIGINT.
fn packs_to_long(types: &[DataType]) -> bool {
    let width = |data_type: &DataType| match data_type {
        DataType::Int8 => Some(1),
        DataType::Int16 => Some(2),
        DataType::Int32 => Some(4),
        DataType::Int64 => Some(8),
        _ => None,
    };
    types
        .iter()
        .map(width)
        .sum::<Option<u32>>()
        .is_some_and(|total| total <= 8)
}

fn integer(column: &ArrayRef, row: usize) -> Result<(i64, u32)> {
    Ok(match column.data_type() {
        DataType::Int8 => (column.as_primitive::<Int8Type>().value(row).into(), 8),
        DataType::Int16 => (column.as_primitive::<Int16Type>().value(row).into(), 16),
        DataType::Int32 => (column.as_primitive::<Int32Type>().value(row).into(), 32),
        DataType::Int64 => (column.as_primitive::<Int64Type>().value(row), 64),
        other => {
            return Err(EngineError::internal(format!(
                "khoá {other} không nén được"
            )))
        }
    })
}

fn put_slot(out: &mut [u8], slot: usize, bytes: &[u8]) {
    out[slot..slot + bytes.len()].copy_from_slice(bytes);
}

/// Byte của khoá ở dạng UnsafeRow, dùng để tái tạo thứ tự của BytesToBytesMap.
fn unsafe_key(columns: &[ArrayRef], packed: bool, row: usize, out: &mut Vec<u8>) -> Result<()> {
    out.clear();
    if packed {
        out.resize(16, 0);
        if columns.iter().any(|column| column.is_null(row)) {
            out[0] = 1;
            return Ok(());
        }
        let mut value = 0_i64;
        for (index, column) in columns.iter().enumerate() {
            let (next, bits) = integer(column, row)?;
            value = if index == 0 {
                next
            } else {
                value.wrapping_shl(bits) | (next & ((1_i64.wrapping_shl(bits)) - 1))
            };
        }
        put_slot(out, 8, &value.to_le_bytes());
        return Ok(());
    }
    let null_bytes = columns.len().div_ceil(64) * 8;
    out.resize(null_bytes + columns.len() * 8, 0);
    for (index, column) in columns.iter().enumerate() {
        let slot = null_bytes + index * 8;
        let null = column.is_null(row);
        if null {
            out[index / 8] |= 1 << (index % 8);
        }
        match column.data_type() {
            // DECIMAL rộng luôn chiếm 16 byte ở vùng sau, kể cả khi null
            DataType::Decimal128(precision, _) if *precision > 18 => {
                let offset = out.len();
                out.resize(offset + 16, 0);
                let mut size = 0;
                if !null {
                    let bytes = column
                        .as_primitive::<Decimal128Type>()
                        .value(row)
                        .to_be_bytes();
                    // Số byte tối thiểu như BigInteger.toByteArray
                    let skip = bytes
                        .windows(2)
                        .take_while(|w| {
                            (w[0] == 0 && w[1] < 0x80) || (w[0] == 0xff && w[1] >= 0x80)
                        })
                        .count();
                    size = bytes.len() - skip;
                    out[offset..offset + size].copy_from_slice(&bytes[skip..]);
                }
                let word = ((offset as u64) << 32) | size as u64;
                put_slot(out, slot, &word.to_le_bytes());
            }
            _ if null => {}
            DataType::Binary => {
                let value = column.as_binary::<i32>().value(row);
                let offset = out.len();
                out.extend_from_slice(value);
                out.resize(offset + value.len().div_ceil(8) * 8, 0);
                let word = ((offset as u64) << 32) | value.len() as u64;
                put_slot(out, slot, &word.to_le_bytes());
            }
            DataType::Boolean => out[slot] = u8::from(column.as_boolean().value(row)),
            DataType::Int8 => {
                let value = column.as_primitive::<Int8Type>().value(row);
                put_slot(out, slot, &value.to_le_bytes());
            }
            DataType::Int16 => {
                let value = column.as_primitive::<Int16Type>().value(row);
                put_slot(out, slot, &value.to_le_bytes());
            }
            DataType::Int32 => {
                let value = column.as_primitive::<Int32Type>().value(row);
                put_slot(out, slot, &value.to_le_bytes());
            }
            DataType::Date32 => {
                let value = column.as_primitive::<Date32Type>().value(row);
                put_slot(out, slot, &value.to_le_bytes());
            }
            DataType::Int64 => {
                let value = column.as_primitive::<Int64Type>().value(row);
                put_slot(out, slot, &value.to_le_bytes());
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                let value = column.as_primitive::<TimestampMicrosecondType>().value(row);
                put_slot(out, slot, &value.to_le_bytes());
            }
            DataType::Float32 => {
                let value = column.as_primitive::<Float32Type>().value(row);
                put_slot(out, slot, &value.to_le_bytes());
            }
            DataType::Float64 => {
                let value = column.as_primitive::<Float64Type>().value(row);
                put_slot(out, slot, &value.to_le_bytes());
            }
            DataType::Decimal128(_, _) => {
                let value = column.as_primitive::<Decimal128Type>().value(row) as i64;
                put_slot(out, slot, &value.to_le_bytes());
            }
            other => {
                return Err(EngineError::internal(format!(
                    "khoá kiểu {other} chưa hỗ trợ"
                )))
            }
        }
    }
    Ok(())
}

/// Murmur3_x86_32.hashUnsafeWords với seed 42.
fn hash_words(bytes: &[u8]) -> u32 {
    let mut hash = 42_u32;
    for word in bytes.as_chunks::<4>().0 {
        let mut k = u32::from_le_bytes(*word);
        k = k
            .wrapping_mul(0xcc9e_2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b87_3593);
        hash = (hash ^ k)
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe654_6b64);
    }
    hash ^= bytes.len() as u32;
    hash ^= hash >> 16;
    hash = hash.wrapping_mul(0x85eb_ca6b);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(0xc2b2_ae35);
    hash ^ (hash >> 16)
}

/// Thứ tự duyệt `valuesWithKeyIndex` của Spark: theo ô băm, cùng khoá thì dòng mới trước.
struct SparkOrder {
    /// Số thứ tự khoá ở mỗi ô, NO_ROW là ô trống.
    slots: Vec<u32>,
    ids: HashMap<Box<[u8]>, u32>,
    hashes: Vec<u32>,
    heads: Vec<u32>,
    next: Vec<u32>,
    key_bytes: usize,
}

impl SparkOrder {
    fn new() -> Self {
        Self {
            // Sức chứa ban đầu của BytesToBytesMap với ước lượng 64 dòng
            slots: vec![NO_ROW; 128],
            ids: HashMap::new(),
            hashes: Vec::new(),
            heads: Vec::new(),
            next: Vec::new(),
            key_bytes: 0,
        }
    }

    fn push(&mut self, key: &[u8]) {
        let row = self.next.len() as u32;
        if let Some(&id) = self.ids.get(key) {
            self.next.push(self.heads[id as usize]);
            self.heads[id as usize] = row;
            return;
        }
        let id = self.heads.len() as u32;
        self.ids.insert(key.into(), id);
        self.key_bytes += key.len();
        self.hashes.push(hash_words(key));
        self.heads.push(row);
        self.next.push(NO_ROW);
        Self::place(&mut self.slots, self.hashes[id as usize], id);
        if self.heads.len() >= self.slots.len() / 2 {
            let mut grown = vec![NO_ROW; self.slots.len() * 2];
            for &id in self.slots.iter().filter(|&&id| id != NO_ROW) {
                Self::place(&mut grown, self.hashes[id as usize], id);
            }
            self.slots = grown;
        }
    }

    fn place(slots: &mut [u32], hash: u32, id: u32) {
        let mask = slots.len() - 1;
        let mut position = hash as usize & mask;
        let mut step = 1;
        while slots[position] != NO_ROW {
            position = (position + step) & mask;
            step += 1;
        }
        slots[position] = id;
    }

    fn bytes(&self) -> usize {
        self.key_bytes + self.heads.len() * 48 + self.next.len() * 8 + self.slots.len() * 4
    }

    fn finish(self) -> Vec<u32> {
        let mut order = Vec::with_capacity(self.next.len());
        for &id in self.slots.iter().filter(|&&id| id != NO_ROW) {
            let mut row = self.heads[id as usize];
            while row != NO_ROW {
                order.push(row);
                row = self.next[row as usize];
            }
        }
        order
    }
}

/// Bên dựng đang gom.
struct Building {
    builder: Builder,
    /// Schema của khối lưu trong bảng, rỗng khi không cần cột bên dựng.
    schema: SchemaRef,
    pending: Vec<RecordBatch>,
    pending_bytes: usize,
    order: Option<SparkOrder>,
    packed: bool,
    rows: usize,
}

impl Building {
    fn add(&mut self, batch: RecordBatch, keys: &[ArrayRef]) -> Result<()> {
        let rows = batch.num_rows();
        self.builder.add_keys(keys, rows)?;
        self.rows += rows;
        if let Some(order) = &mut self.order {
            let mut key = Vec::new();
            for row in 0..rows {
                unsafe_key(keys, self.packed, row, &mut key)?;
                order.push(&key);
            }
        }
        let batch = if self.schema.fields().is_empty() {
            batch_with_rows(&self.schema, vec![], rows)?
        } else {
            batch
        };
        self.pending_bytes += batch.get_array_memory_size();
        self.pending.push(batch);
        if self.pending_bytes >= CHUNK_TARGET {
            self.combine()?;
        }
        Ok(())
    }

    fn combine(&mut self) -> Result<()> {
        let chunk = match self.pending.len() {
            0 => return Ok(()),
            1 => self.pending.remove(0),
            _ => copy_batches(&self.schema, &self.pending)?,
        };
        self.pending.clear();
        self.pending_bytes = 0;
        self.builder.add_chunk(chunk)
    }

    fn bytes(&self) -> usize {
        self.builder.bytes() + self.pending_bytes + self.order.as_ref().map_or(0, |o| o.bytes())
    }
}

struct Probe {
    id: u64,
    batch: RecordBatch,
    /// Dòng dựng khớp đầu tiên của từng dòng quét.
    heads: Vec<u32>,
    row: usize,
}

struct HashDriver {
    build: Feed,
    stream: Feed,
    building: Option<Building>,
    table: Option<JoinTable>,
    /// Thứ tự trả dòng dựng không khớp.
    order: Vec<u32>,
    unmatched: usize,
    probe: Option<Probe>,
    /// Dòng dựng kế tiếp của dòng quét đang xét, None khi chưa bắt đầu.
    chain: Option<u32>,
    /// SEMI, ANTI, EXISTENCE đã khớp thì bỏ các cặp còn lại.
    skip: bool,
    stream_done: bool,
    next_id: u64,
    picks: Picks,
    emitter: Emitter,
    reservation: Reservation,
}

impl HashDriver {
    fn finish_build(&mut self) -> Result<()> {
        let Some(mut building) = self.building.take() else {
            return Ok(());
        };
        building.combine()?;
        let Building {
            builder,
            order,
            rows,
            ..
        } = building;
        self.order = order.map(SparkOrder::finish).unwrap_or_default();
        if self.emitter.shape.outer_build {
            self.emitter.matched = vec![false; rows];
        }
        self.table = Some(builder.finish(false, true)?);
        Ok(())
    }
}

impl Driver for HashDriver {
    fn advance(&mut self, cx: &mut Context<'_>) -> Poll<Result<bool>> {
        if let Some(building) = self.building.as_mut() {
            match ready!(self.build.poll(cx)) {
                Ok(Some((batch, keys))) => {
                    let added = building.add(batch, &keys).and_then(|()| {
                        let wanted = reserve_step(building.bytes());
                        self.reservation.resize(wanted)
                    });
                    // Trả ra sau mỗi batch để hỏi huỷ task
                    return Poll::Ready(added.map(|()| false));
                }
                Ok(None) => {
                    if let Err(error) = self.finish_build() {
                        return Poll::Ready(Err(error));
                    }
                }
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
        let Some(table) = self.table.as_ref() else {
            return Poll::Ready(Err(EngineError::internal("chưa dựng bảng của phép nối")));
        };
        let shape = self.emitter.shape;
        for _ in 0..STEPS {
            if self.stream_done || self.emitter.full() {
                break;
            }
            let Some(probe) = self.probe.as_mut() else {
                match ready!(self.stream.poll(cx)) {
                    Ok(Some((batch, keys))) => {
                        let heads = match table.lookup(&keys, batch.num_rows()) {
                            Ok(heads) => heads,
                            Err(error) => return Poll::Ready(Err(error)),
                        };
                        self.next_id += 1;
                        self.probe = Some(Probe {
                            id: self.next_id,
                            batch,
                            heads,
                            row: 0,
                        });
                    }
                    Ok(None) => self.stream_done = true,
                    Err(error) => return Poll::Ready(Err(error)),
                }
                continue;
            };
            let head = probe.heads[probe.row];
            let finished = match self.chain {
                None if head != NO_ROW && self.emitter.needs_pairs() => {
                    self.chain = Some(head);
                    false
                }
                Some(current) if current != NO_ROW && !self.skip => {
                    let stream = self.picks.push(probe.id, &probe.batch, probe.row);
                    let bytes = self.picks.row_bytes(stream) + table.row_bytes(current);
                    self.emitter.pair(stream, current, current as usize, bytes);
                    self.chain = Some(table.next_row(current));
                    false
                }
                chain => {
                    if shape.needs_end() {
                        let stream = self.picks.push(probe.id, &probe.batch, probe.row);
                        let bytes = self.picks.row_bytes(stream);
                        let known = chain.is_none() && head != NO_ROW;
                        self.emitter.end(stream, known, bytes);
                    }
                    true
                }
            };
            if finished {
                self.chain = None;
                self.skip = false;
                probe.row += 1;
                if probe.row >= probe.heads.len() {
                    self.probe = None;
                }
            }
        }
        if !self.stream_done {
            return Poll::Ready(Ok(false));
        }
        if !shape.outer_build {
            return Poll::Ready(Ok(true));
        }
        // Phải tính xong mọi cặp mới biết dòng dựng nào chưa khớp
        if self.unmatched == 0 && !self.emitter.is_empty() {
            return Poll::Ready(Ok(false));
        }
        while self.unmatched < self.order.len() && !self.emitter.full() {
            let row = self.order[self.unmatched];
            self.unmatched += 1;
            if !self.emitter.matched[row as usize] {
                self.emitter.build_only(row, table.row_bytes(row));
            }
        }
        Poll::Ready(Ok(self.unmatched >= self.order.len()))
    }

    fn flush(&mut self) -> Result<Prefix<RecordBatch>> {
        let Some(table) = self.table.as_ref() else {
            return self.emitter.resolve(&self.picks, &self.picks);
        };
        let result = self.emitter.resolve(&self.picks, table);
        self.picks.clear();
        if self.chain.is_some() && self.emitter.shape.output != Output::Pairs {
            self.skip |= self.emitter.row_matched;
        }
        result
    }
}

#[derive(Debug)]
struct HashPlan {
    spec: ShuffledJoinSpec,
    shape: Shape,
    build_left: bool,
    /// Biểu thức tạo lỗi của left single join.
    single: Option<u32>,
    pair_schema: SchemaRef,
    schema: SchemaRef,
    batch_size: usize,
}

/// Con thứ nhất là bên trái, con thứ hai là bên phải.
#[derive(Debug)]
pub struct ShuffledHashJoinExec {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    plan: HashPlan,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl ShuffledHashJoinExec {
    pub fn new(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        spec: ShuffledJoinSpec,
        build_left: bool,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        let shape = Shape::new(spec.join_type, !build_left)?;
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
            plan: HashPlan {
                spec,
                shape,
                build_left,
                single: None,
                pair_schema,
                schema,
                batch_size,
            },
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Left single join báo lỗi khi một dòng trái khớp hơn một dòng phải.
    pub fn with_single(mut self, expression_id: Option<u32>) -> Result<Self> {
        let outer = self.plan.spec.join_type == JoinType::JoinLeftOuter;
        if expression_id.is_some() && (!outer || self.plan.build_left) {
            return Err(EngineError::internal("left single join phải dựng bên phải"));
        }
        self.plan.single = expression_id;
        Ok(self)
    }
}

impl DisplayAs for ShuffledHashJoinExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "ShuffledHashJoinExec: type={:?}",
            self.plan.spec.join_type
        )
    }
}

impl ExecutionPlan for ShuffledHashJoinExec {
    fn name(&self) -> &str {
        "ShuffledHashJoinExec"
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
            Ok([left, right]) => Ok(Arc::new(
                Self::new(
                    left,
                    right,
                    self.plan.spec.clone(),
                    self.plan.build_left,
                    Arc::clone(&self.plan.schema),
                    self.plan.batch_size,
                )?
                .with_single(self.plan.single)?,
            )),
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
        let reservation = TaskMemory::of(&context).reservation();
        let left = self.left.execute(partition, Arc::clone(&context))?;
        let right = self.right.execute(partition, context)?;
        let (left_schema, right_schema) = (self.left.schema(), self.right.schema());
        let left = (left, plan.spec.left_keys.clone(), left_schema);
        let right = (right, plan.spec.right_keys.clone(), right_schema);
        let (build, stream) = if plan.build_left {
            (left, right)
        } else {
            (right, left)
        };
        let key_types: Vec<DataType> = build.1.iter().map(|key| key.data_type().clone()).collect();
        let mut emitter = Emitter::new(
            plan.shape,
            plan.spec.condition.clone(),
            Arc::clone(&plan.pair_schema),
            Arc::clone(&plan.schema),
            plan.batch_size,
        );
        emitter.single = plan.single;
        let schema = if emitter.needs_pairs() {
            build.2
        } else {
            Arc::new(Schema::empty())
        };
        let building = Building {
            builder: Builder::new(Arc::clone(&schema), key_types.clone())?,
            schema,
            pending: Vec::new(),
            pending_bytes: 0,
            order: plan.shape.outer_build.then(SparkOrder::new),
            packed: packs_to_long(&key_types),
            rows: 0,
        };
        let driver = HashDriver {
            build: Feed::new(build.0, build.1),
            stream: Feed::new(stream.0, stream.1),
            building: Some(building),
            table: None,
            order: Vec::new(),
            unmatched: 0,
            probe: None,
            chain: None,
            skip: false,
            stream_done: false,
            next_id: 0,
            picks: Picks::new(stream.2),
            emitter,
            reservation,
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
    use arrow::array::{Int32Array, Int64Array};

    use super::*;
    use crate::exec::testing::{int_batch, int_schema, run, source};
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

    fn join(join_type: JoinType, build_left: bool, left: Row, right: Row) -> Vec<Row> {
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
        let plan: Arc<dyn ExecutionPlan> = Arc::new(
            ShuffledHashJoinExec::new(
                source(int_schema(), vec![int_batch(left)]),
                source(int_schema(), vec![int_batch(right)]),
                spec,
                build_left,
                Arc::new(Schema::new(fields)),
                2,
            )
            .unwrap(),
        );
        let mut rows = Vec::new();
        for batch in run(&plan) {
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

    #[test]
    fn inner_va_semi_anti_theo_thu_tu_ben_quet() {
        let left = vec![Some(1), None, Some(2), Some(3)];
        let right = vec![Some(1), Some(3), Some(1)];
        let inner = join(JoinType::JoinInner, false, left.clone(), right.clone());
        let pair = |k| vec![Some(k), Some(k)];
        assert_eq!(inner, [pair(1), pair(1), pair(3)]);
        let semi = join(JoinType::JoinLeftSemi, false, left.clone(), right.clone());
        assert_eq!(semi, [vec![Some(1)], vec![Some(3)]]);
        let anti = join(JoinType::JoinLeftAnti, false, left, right);
        assert_eq!(anti, [vec![None], vec![Some(2)]]);
    }

    #[test]
    fn full_outer_tra_dong_dung_khong_khop_sau_cung() {
        let left = vec![Some(1), None, Some(2)];
        let right = vec![Some(2), Some(5), None];
        for build_left in [false, true] {
            let mut rows = join(
                JoinType::JoinFullOuter,
                build_left,
                left.clone(),
                right.clone(),
            );
            assert_eq!(rows.len(), 5);
            rows.sort();
            let expected = [
                vec![None, None],
                vec![None, None],
                vec![None, Some(5)],
                vec![Some(1), None],
                vec![Some(2), Some(2)],
            ];
            assert_eq!(rows, expected);
        }
    }

    #[test]
    fn khoa_nen_thanh_long_giong_spark() {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![-1])),
        ];
        let mut key = Vec::new();
        unsafe_key(&columns, true, 0, &mut key).unwrap();
        let expected: ArrayRef = Arc::new(Int64Array::from(vec![0x1_ffff_ffff_i64]));
        let mut plain = Vec::new();
        unsafe_key(&[expected], false, 0, &mut plain).unwrap();
        assert_eq!(key, plain);
    }

    // Theo `HashJoin.outerJoin` với `singleJoin`.
    #[test]
    fn left_single_bao_loi_khi_khop_hai_dong() {
        let failed = |right: Row| {
            let field = int_schema().fields()[0].clone();
            let spec = ShuffledJoinSpec {
                join_type: JoinType::JoinLeftOuter,
                left_keys: vec![Arc::new(Key)],
                right_keys: vec![Arc::new(Key)],
                condition: None,
            };
            let left = source(int_schema(), vec![int_batch(vec![Some(1), Some(2)])]);
            let right = source(int_schema(), vec![int_batch(right)]);
            let schema = Arc::new(Schema::new(vec![field.clone(), field]));
            let plan = ShuffledHashJoinExec::new(left, right, spec, false, schema, 2).unwrap();
            let plan: Arc<dyn ExecutionPlan> = Arc::new(plan.with_single(Some(7)).unwrap());
            run(&plan).into_iter().any(|batch| batch.is_err())
        };
        assert!(failed(vec![Some(1), Some(2), Some(2)]));
        assert!(!failed(vec![Some(1), Some(3)]));
    }
}
