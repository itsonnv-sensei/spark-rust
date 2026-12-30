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

//! Mã hoá batch thành file ORC phiên bản 0.12. JVM chỉ ghi byte nhận được.

mod calendar;
mod column;
mod rle;
mod stats;
mod stripe;

use std::collections::VecDeque;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BinaryArray, Int32Array, Int64Array, RecordBatch,
};
use arrow::compute::concat;
use arrow::datatypes::{DataType, SchemaRef};
use bytes::Bytes;
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};
use prost::Message;

use self::calendar::HybridCalendar;
use self::stats::Stats;
use self::stripe::{Codec, Compression, Layout};
use super::partition;
use crate::error::{EngineError, Result};
use crate::exec::{plan_properties, Cancellation};
use crate::memory::{Reservation, TaskMemory};
use crate::proto;
use crate::scan::orc::proto as orc;

/// Cỡ tối đa của một khúc byte trả về JVM.
const CHUNK: usize = 4 << 20;
/// Bước xin bộ nhớ.
const STEP: usize = 1 << 20;
/// Số dòng tối đa giữa hai lần kiểm tra huỷ.
const STEP_ROWS: usize = 4096;
/// Số byte thô tối đa giữ cho một stripe, để offset i32 không tràn.
const MAX_PENDING: usize = 256 << 20;
/// Số dòng tối đa của một stripe.
const MAX_STRIPE_ROWS: usize = 1 << 24;
/// Thiếu bộ nhớ thì ghi stripe sớm khi đã giữ từ chừng này.
const MIN_FLUSH: usize = 4 << 20;
/// Độ sâu tối đa của cây kiểu, bằng mức bộ đọc nhận.
const MAX_DEPTH: usize = 64;
/// Phiên bản writer ORC_14 của ORC Java.
const WRITER_VERSION: u32 = 9;
/// CalendarKind.JULIAN_GREGORIAN như file Spark ghi.
const HYBRID: i32 = 1;
const HEADER: &[u8] = b"ORC";

// Trùng với các mã status của ParquetWriteExec
const STATUS_CHUNK: i32 = 0;
const STATUS_LAST: i32 = 1;
const STATUS_PARTITION: i32 = 5;

/// Phần footer mà bộ đọc không khai báo đủ trường.
#[derive(Clone, PartialEq, ::prost::Message)]
struct Footer {
    #[prost(uint64, optional, tag = "1")]
    header_length: Option<u64>,
    #[prost(uint64, optional, tag = "2")]
    content_length: Option<u64>,
    #[prost(message, repeated, tag = "3")]
    stripes: Vec<orc::StripeInformation>,
    #[prost(message, repeated, tag = "4")]
    types: Vec<orc::Type>,
    #[prost(message, repeated, tag = "5")]
    metadata: Vec<orc::UserMetadataItem>,
    #[prost(uint64, optional, tag = "6")]
    number_of_rows: Option<u64>,
    #[prost(message, repeated, tag = "7")]
    statistics: Vec<orc::ColumnStatistics>,
    #[prost(uint32, optional, tag = "8")]
    row_index_stride: Option<u32>,
    #[prost(uint32, optional, tag = "9")]
    writer: Option<u32>,
    #[prost(int32, optional, tag = "11")]
    calendar: Option<i32>,
}

#[derive(Debug)]
struct Spec {
    /// Vị trí trong đầu vào của từng cột cần ghi.
    inputs: Vec<usize>,
    /// Vị trí trong đầu vào của các cột partition.
    partitions: Vec<usize>,
    /// 0 là không giới hạn.
    max_records: u64,
    types: proto::OrcWriteType,
    compression: Compression,
    stripe_size: usize,
    stride: u32,
    metadata: Vec<proto::OrcUserMetadata>,
    time_zone: String,
    calendar: HybridCalendar,
    schema: SchemaRef,
}

impl Spec {
    fn layout(&self) -> Layout<'_> {
        Layout {
            schema: &self.types,
            compression: self.compression,
            stride: self.stride as usize,
            calendar: &self.calendar,
            time_zone: &self.time_zone,
        }
    }
}

/// Ước lượng số byte thô của một mảng, chỉ tính phần mảng đang trỏ tới.
fn raw_size(array: &dyn Array) -> usize {
    let length = array.len();
    let span = |offsets: &[i32]| {
        let first = offsets.first().copied().unwrap_or(0) as usize;
        let last = offsets.last().copied().unwrap_or(0) as usize;
        (first, last.saturating_sub(first))
    };
    match array.data_type() {
        DataType::Binary => span(array.as_binary::<i32>().value_offsets()).1 + 4 * length,
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let (first, count) = span(list.value_offsets());
            raw_size(list.values().slice(first, count).as_ref()) + 4 * length
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let (first, count) = span(map.value_offsets());
            raw_size(&map.entries().slice(first, count)) + 4 * length
        }
        DataType::Struct(_) => {
            let columns = array.as_struct().columns();
            length + columns.iter().map(|c| raw_size(c.as_ref())).sum::<usize>()
        }
        other => other.primitive_width().unwrap_or(1) * length,
    }
}

/// Cây kiểu phẳng theo thứ tự trước như footer của ORC.
fn flatten(node: &proto::OrcWriteType, out: &mut Vec<orc::Type>) {
    let id = out.len();
    out.push(orc::Type::default());
    let mut subtypes = Vec::with_capacity(node.children.len());
    for child in &node.children {
        subtypes.push(out.len() as u32);
        flatten(child, out);
    }
    let decimal = node.kind == 14;
    out[id] = orc::Type {
        kind: Some(node.kind as i32),
        subtypes,
        field_names: node.field_names.clone(),
        maximum_length: None,
        precision: decimal.then_some(node.precision),
        scale: decimal.then_some(node.scale),
        attributes: node
            .attributes
            .iter()
            .map(|pair| orc::StringPair {
                key: Some(pair.key.clone()),
                value: Some(pair.value.clone()),
            })
            .collect(),
    };
}

fn depth_within(node: &proto::OrcWriteType, limit: usize) -> bool {
    limit > 0
        && node
            .children
            .iter()
            .all(|child| depth_within(child, limit - 1))
}

/// Trạng thái của một file đang ghi.
struct FileWriter {
    /// Các đoạn chưa ghi của từng cột.
    pending: Vec<Vec<ArrayRef>>,
    rows: usize,
    bytes: usize,
    /// Số byte file đã sinh ra.
    offset: u64,
    total_rows: u64,
    stripes: Vec<orc::StripeInformation>,
    stripe_statistics: Vec<orc::StripeStatistics>,
    statistics: Vec<Stats>,
}

impl FileWriter {
    fn start(spec: &Spec, out: &mut Vec<u8>) -> Self {
        out.extend_from_slice(HEADER);
        let mut statistics = Vec::new();
        stats_of(spec, &mut statistics);
        Self {
            pending: vec![Vec::new(); spec.inputs.len()],
            rows: 0,
            bytes: 0,
            offset: HEADER.len() as u64,
            total_rows: 0,
            stripes: Vec::new(),
            stripe_statistics: Vec::new(),
            statistics,
        }
    }

    fn push(
        &mut self,
        spec: &Spec,
        columns: Vec<ArrayRef>,
        rows: usize,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        let size: usize = columns.iter().map(|c| raw_size(c.as_ref())).sum();
        if self.rows > 0 && self.bytes.saturating_add(size) > MAX_PENDING {
            self.flush(spec, out)?;
        }
        for (pending, column) in self.pending.iter_mut().zip(columns) {
            pending.push(column);
        }
        self.rows += rows;
        self.bytes = self.bytes.saturating_add(size);
        if self.bytes >= spec.stripe_size || self.rows >= MAX_STRIPE_ROWS {
            self.flush(spec, out)?;
        }
        Ok(())
    }

    fn flush(&mut self, spec: &Spec, out: &mut Vec<u8>) -> Result<()> {
        if self.rows == 0 {
            return Ok(());
        }
        let columns = self
            .pending
            .iter_mut()
            .map(|parts| {
                let parts = std::mem::take(parts);
                let arrays: Vec<&dyn Array> = parts.iter().map(|part| part.as_ref()).collect();
                Ok(concat(&arrays)?)
            })
            .collect::<Result<Vec<_>>>()?;
        let before = out.len();
        let stripe = stripe::write(&spec.layout(), &columns, self.rows, self.offset, out)?;
        self.offset += (out.len() - before) as u64;
        for (total, part) in self.statistics.iter_mut().zip(&stripe.statistics) {
            total.merge(part);
        }
        self.stripe_statistics.push(orc::StripeStatistics {
            col_stats: stripe.statistics.iter().map(Stats::to_proto).collect(),
        });
        log::debug!("ghi stripe ORC {} dòng", self.rows);
        self.stripes.push(stripe.information);
        self.total_rows += self.rows as u64;
        self.rows = 0;
        self.bytes = 0;
        Ok(())
    }

    /// Ghi stripe cuối, metadata, footer và postscript.
    fn finish(mut self, spec: &Spec, out: &mut Vec<u8>) -> Result<()> {
        self.flush(spec, out)?;
        let compression = spec.compression;
        let metadata = compression.message(&orc::Metadata {
            stripe_stats: std::mem::take(&mut self.stripe_statistics),
        })?;
        let mut types = Vec::new();
        flatten(&spec.types, &mut types);
        let footer = compression.message(&Footer {
            header_length: Some(HEADER.len() as u64),
            content_length: Some(self.offset),
            stripes: self.stripes,
            types,
            metadata: spec
                .metadata
                .iter()
                .map(|item| orc::UserMetadataItem {
                    name: Some(item.name.clone()),
                    value: Some(item.value.clone()),
                })
                .collect(),
            number_of_rows: Some(self.total_rows),
            statistics: self.statistics.iter().map(Stats::to_proto).collect(),
            row_index_stride: Some(spec.stride),
            writer: Some(0),
            calendar: Some(HYBRID),
        })?;
        let postscript = orc::PostScript {
            footer_length: Some(footer.len() as u64),
            compression: Some(compression.codec.number()),
            compression_block_size: Some(compression.block_size as u64),
            version: vec![0, 12],
            metadata_length: Some(metadata.len() as u64),
            writer_version: Some(WRITER_VERSION),
            magic: Some("ORC".to_string()),
        }
        .encode_to_vec();
        let length = u8::try_from(postscript.len()).map_err(EngineError::internal)?;
        out.extend_from_slice(&metadata);
        out.extend_from_slice(&footer);
        out.extend_from_slice(&postscript);
        out.push(length);
        Ok(())
    }
}

fn stats_of(spec: &Spec, out: &mut Vec<Stats>) {
    column::empty_statistics(&spec.types, out);
}

/// Toán tử ghi nội dung file ORC của một task.
#[derive(Debug)]
pub struct OrcWriteExec {
    input: Arc<dyn ExecutionPlan>,
    spec: Arc<Spec>,
    write: proto::OrcWrite,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl OrcWriteExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        write: &proto::OrcWrite,
        schema: SchemaRef,
    ) -> Result<Self> {
        let input_schema = input.schema();
        let width = input_schema.fields().len();
        let position = |&index: &u32| {
            usize::try_from(index)
                .ok()
                .filter(|&index| index < width)
                .ok_or_else(|| EngineError::internal("OrcWrite trỏ ra ngoài đầu vào"))
        };
        let inputs = write
            .data_columns
            .iter()
            .map(position)
            .collect::<Result<Vec<_>>>()?;
        let partitions = write
            .partition_columns
            .iter()
            .map(position)
            .collect::<Result<Vec<_>>>()?;

        let types: Vec<_> = schema.fields().iter().map(|f| f.data_type()).collect();
        let fixed = [
            &DataType::Int32,
            &DataType::Binary,
            &DataType::Int64,
            &DataType::Int32,
        ];
        let keys = partitions
            .iter()
            .map(|&index| input_schema.field(index).data_type());
        if !types
            .iter()
            .copied()
            .eq(fixed.into_iter().chain(keys.clone()))
        {
            return Err(EngineError::internal(
                "đầu ra của OrcWrite phải là INT, BINARY, LONG, INT và các cột partition",
            ));
        }
        if !keys.clone().all(partition::supported) {
            return Err(EngineError::internal(
                "OrcWrite chưa chia partition theo kiểu này",
            ));
        }

        let root = write
            .schema
            .clone()
            .filter(|root| {
                root.kind == column::STRUCT
                    && root.children.len() == inputs.len()
                    && root.field_names.len() == inputs.len()
                    && !inputs.is_empty()
                    && depth_within(root, MAX_DEPTH)
            })
            .ok_or_else(|| EngineError::internal("cây kiểu của OrcWrite không hợp lệ"))?;
        let codec = Codec::from_number(write.compression)?;
        let block_size = usize::try_from(write.compression_block_size)
            .ok()
            .filter(|size| (1..1 << 23).contains(size))
            .ok_or_else(|| EngineError::internal("cỡ khối nén của OrcWrite không hợp lệ"))?;
        let spec = Spec {
            inputs,
            partitions,
            max_records: write.max_records_per_file,
            types: root,
            compression: Compression { codec, block_size },
            stripe_size: usize::try_from(write.stripe_size)
                .unwrap_or(MAX_PENDING)
                .min(MAX_PENDING),
            stride: write.row_index_stride,
            metadata: write.metadata.clone(),
            time_zone: write.jvm_time_zone.clone(),
            calendar: HybridCalendar::new(write)?,
            schema: Arc::clone(&schema),
        };
        Ok(Self {
            input,
            spec: Arc::new(spec),
            write: write.clone(),
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

/// Một dòng đầu ra đang chờ trả.
struct Chunk {
    file: i32,
    data: Bytes,
    rows: i64,
    status: i32,
    /// Giá trị partition, chỉ có ở dòng STATUS_PARTITION.
    keys: Option<Vec<ArrayRef>>,
}

struct WriteStream {
    spec: Arc<Spec>,
    /// Thành None khi đã đọc hết hoặc đã có lỗi.
    input: Option<SendableRecordBatchStream>,
    /// Phần chưa ghi của batch đang xử lý.
    current: Option<RecordBatch>,
    /// Byte chưa trả của file đang ghi.
    buffer: Vec<u8>,
    /// Giá trị partition của các dòng đang ghi.
    key: Option<Vec<ArrayRef>>,
    writer: Option<FileWriter>,
    file_rows: u64,
    /// Số file đã mở.
    files: i32,
    output: VecDeque<Chunk>,
    queued_bytes: usize,
    reservation: Reservation,
    cancellation: Option<Arc<Cancellation>>,
    metrics: BaselineMetrics,
}

impl WriteStream {
    fn cancelled(&self) -> Result<()> {
        match &self.cancellation {
            Some(cancellation) if (cancellation.0)() => Err(EngineError::Cancelled),
            _ => Ok(()),
        }
    }

    /// Bỏ mọi thứ đang giữ, file dở dang không được trả ra thêm.
    fn stop(&mut self) {
        self.input = None;
        self.current = None;
        self.buffer = Vec::new();
        self.key = None;
        self.writer = None;
        self.output.clear();
        self.queued_bytes = 0;
        self.reservation.free();
    }

    fn open_file(&mut self) -> Result<()> {
        if self.writer.is_none() {
            self.files = self
                .files
                .checked_add(1)
                .ok_or_else(|| EngineError::internal("quá nhiều file trong một task"))?;
            self.file_rows = 0;
            self.writer = Some(FileWriter::start(&self.spec, &mut self.buffer));
        }
        Ok(())
    }

    /// Đóng file của partition cũ rồi báo giá trị partition mới cho JVM.
    fn switch(&mut self, batch: &RecordBatch) -> Result<()> {
        self.finish_file()?;
        let key = partition::key(batch, &self.spec.partitions, 0)?;
        self.output.push_back(Chunk {
            file: self.files,
            data: Bytes::new(),
            rows: 0,
            status: STATUS_PARTITION,
            keys: Some(key.clone()),
        });
        self.key = Some(key);
        Ok(())
    }

    /// Ghi một đoạn đầu của batch, phần còn lại để lần sau.
    fn step(&mut self, batch: RecordBatch) -> Result<()> {
        let spec = Arc::clone(&self.spec);
        let rows = batch.num_rows();
        let mut limit = rows.min(STEP_ROWS);
        if spec.max_records > 0 {
            let written = if self.writer.is_some() {
                self.file_rows
            } else {
                0
            };
            let left = spec.max_records.saturating_sub(written);
            limit = limit.min(usize::try_from(left).unwrap_or(usize::MAX));
        }
        if !spec.partitions.is_empty() {
            let same = match &self.key {
                Some(key) => partition::prefix(&batch, &spec.partitions, key, limit)?,
                None => 0,
            };
            if same == 0 {
                self.switch(&batch)?;
                self.current = Some(batch);
                return Ok(());
            }
            limit = same;
        }
        self.open_file()?;
        let columns = spec
            .inputs
            .iter()
            .map(|&index| batch.column(index).slice(0, limit))
            .collect();
        if let Some(writer) = self.writer.as_mut() {
            writer.push(&spec, columns, limit, &mut self.buffer)?;
        }
        self.file_rows = self.file_rows.saturating_add(limit as u64);
        if limit < rows {
            self.current = Some(batch.slice(limit, rows - limit));
        }
        if spec.max_records > 0 && self.file_rows >= spec.max_records {
            return self.finish_file();
        }
        let pending = self.writer.as_ref().map_or(0, |writer| writer.bytes);
        let needed = self
            .buffer
            .capacity()
            .saturating_add(self.queued_bytes)
            .saturating_add(pending);
        // Thiếu bộ nhớ thì ghi stripe sớm và đẩy bớt dữ liệu cho JVM
        let short = !self.reserve(needed);
        if short && pending >= MIN_FLUSH {
            if let Some(writer) = self.writer.as_mut() {
                writer.flush(&spec, &mut self.buffer)?;
            }
        }
        if !self.buffer.is_empty() && (short || self.buffer.len() >= CHUNK) {
            let data = std::mem::take(&mut self.buffer);
            self.enqueue(data, STATUS_CHUNK, 0);
        }
        Ok(())
    }

    fn reserve(&mut self, bytes: usize) -> bool {
        let rounded = bytes.div_ceil(STEP).saturating_mul(STEP);
        rounded == self.reservation.size() || self.reservation.try_resize(rounded)
    }

    fn finish_file(&mut self) -> Result<()> {
        let Some(writer) = self.writer.take() else {
            return Ok(());
        };
        writer.finish(&self.spec, &mut self.buffer)?;
        let data = std::mem::take(&mut self.buffer);
        let rows = i64::try_from(self.file_rows).map_err(EngineError::internal)?;
        self.enqueue(data, STATUS_LAST, rows);
        Ok(())
    }

    /// Cắt data thành các khúc, chỉ khúc cuối mang status và rows đã cho.
    fn enqueue(&mut self, data: Vec<u8>, status: i32, rows: i64) {
        let mut data = Bytes::from(data);
        self.queued_bytes = self.queued_bytes.saturating_add(data.len());
        while data.len() > CHUNK {
            self.output.push_back(Chunk {
                file: self.files - 1,
                data: data.split_to(CHUNK),
                rows: 0,
                status: STATUS_CHUNK,
                keys: None,
            });
        }
        if !data.is_empty() || status == STATUS_LAST {
            self.output.push_back(Chunk {
                file: self.files - 1,
                data,
                rows,
                status,
                keys: None,
            });
        }
    }

    /// Hết đầu vào. Không chia partition mà không có dòng vẫn ra một file như Spark.
    fn finish(&mut self) -> Result<()> {
        if self.files == 0 && self.spec.partitions.is_empty() {
            self.open_file()?;
        }
        self.finish_file()
    }

    fn emit(&mut self, chunk: Chunk) -> Result<RecordBatch> {
        self.queued_bytes = self.queued_bytes.saturating_sub(chunk.data.len());
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![chunk.file])),
            Arc::new(BinaryArray::from_vec(vec![chunk.data.as_ref()])),
            Arc::new(Int64Array::from(vec![chunk.rows])),
            Arc::new(Int32Array::from(vec![chunk.status])),
        ];
        match chunk.keys {
            Some(keys) => columns.extend(keys),
            None => columns.extend(
                self.spec.schema.fields()[4..]
                    .iter()
                    .map(|field| new_null_array(field.data_type(), 1)),
            ),
        }
        Ok(RecordBatch::try_new(
            Arc::clone(&self.spec.schema),
            columns,
        )?)
    }
}

impl Stream for WriteStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let time = this.metrics.elapsed_compute().clone();
        loop {
            if let Some(chunk) = this.output.pop_front() {
                return match this.emit(chunk) {
                    Ok(batch) => Poll::Ready(Some(Ok(batch.record_output(&this.metrics)))),
                    Err(error) => {
                        this.stop();
                        Poll::Ready(Some(Err(error.into())))
                    }
                };
            }
            // Hết đầu vào thì finish đã đóng file, không còn gì để trả
            if this.input.is_none() && this.current.is_none() {
                this.reservation.free();
                return Poll::Ready(None);
            }
            if let Err(error) = this.cancelled() {
                this.stop();
                return Poll::Ready(Some(Err(error.into())));
            }
            let result = if let Some(batch) = this.current.take() {
                let timer = time.timer();
                let result = this.step(batch);
                timer.done();
                result
            } else if let Some(input) = this.input.as_mut() {
                match ready!(input.poll_next_unpin(cx)) {
                    Some(Ok(batch)) => {
                        this.current = (batch.num_rows() > 0).then_some(batch);
                        Ok(())
                    }
                    Some(Err(error)) => {
                        this.stop();
                        return Poll::Ready(Some(Err(error)));
                    }
                    None => {
                        this.input = None;
                        this.finish()
                    }
                }
            } else {
                Ok(())
            };
            if let Err(error) = result {
                this.stop();
                return Poll::Ready(Some(Err(error.into())));
            }
        }
    }
}

impl RecordBatchStream for WriteStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.spec.schema)
    }
}

impl DisplayAs for OrcWriteExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "OrcWriteExec: columns={}, partitions={}",
            self.spec.inputs.len(),
            self.spec.partitions.len()
        )
    }
}

impl ExecutionPlan for OrcWriteExec {
    fn name(&self) -> &str {
        "OrcWriteExec"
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
            (Some(input), true) => Ok(Arc::new(Self::new(input, &self.write, self.schema())?)),
            _ => Err(EngineError::internal("OrcWriteExec cần đúng một toán tử con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let reservation = TaskMemory::of(&context).reservation();
        let cancellation = context.session_config().get_extension();
        let input = self.input.execute(partition, context)?;
        Ok(Box::pin(WriteStream {
            spec: Arc::clone(&self.spec),
            input: Some(input),
            current: None,
            buffer: Vec::new(),
            key: None,
            writer: None,
            file_rows: 0,
            files: 0,
            output: VecDeque::new(),
            queued_bytes: 0,
            reservation,
            cancellation,
            metrics: BaselineMetrics::new(&self.metrics, partition),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests;
