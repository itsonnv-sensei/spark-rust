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

//! Ghi nội dung file Avro. JVM dựng tiêu đề, engine mã hoá dòng, chia block và nén.

mod encode;

use std::collections::hash_map::RandomState;
use std::collections::VecDeque;
use std::fmt;
use std::hash::BuildHasher;
use std::io::Write as _;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{new_null_array, ArrayRef, BinaryArray, Int32Array, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, SchemaRef};
use bytes::Bytes;
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use flate2::write::DeflateEncoder;
use flate2::Compression;
use futures::{Stream, StreamExt};

use self::encode::{long, Record, Violation};
use super::partition;
use crate::error::{EngineError, Result};
use crate::exec::{plan_properties, Cancellation};
use crate::memory::{Reservation, TaskMemory};
use crate::proto;

/// Cỡ tối đa của một khúc byte trả về JVM.
const CHUNK: usize = 4 << 20;
/// Bước xin bộ nhớ.
const STEP: usize = 1 << 20;
/// Số dòng tối đa giữa hai lần kiểm tra huỷ.
const STEP_ROWS: usize = 4096;
/// Bốn byte đầu của file Avro.
const MAGIC: &[u8] = b"Obj\x01";
/// Số byte của marker đồng bộ.
const SYNC: usize = 16;

// Trùng với các mã status của ParquetWriteExec
const STATUS_CHUNK: i32 = 0;
const STATUS_LAST: i32 = 1;
const STATUS_PARTITION: i32 = 5;
// Hai mã riêng của Avro, JVM dựng lỗi của Spark
const STATUS_NULL_FIELD: i32 = 6;
const STATUS_REBASE: i32 = 7;

/// Cách nén một block như các codec của Avro.
#[derive(Debug, Clone, Copy)]
enum Codec {
    Null,
    Deflate(u32),
    Snappy,
    Zstandard(i32),
}

impl Codec {
    fn new(write: &proto::AvroWrite) -> Result<Self> {
        Ok(match write.codec() {
            proto::AvroCodec::Null => Self::Null,
            // Mức -1 là mặc định của zlib, tức 6
            proto::AvroCodec::Deflate => {
                Self::Deflate(u32::try_from(write.level).map_or(6, |level| level.min(9)))
            }
            proto::AvroCodec::Snappy => Self::Snappy,
            proto::AvroCodec::Zstandard => Self::Zstandard(write.level),
            proto::AvroCodec::Unspecified => {
                return Err(EngineError::internal("AvroWrite thiếu codec"))
            }
        })
    }

    /// None là giữ nguyên dữ liệu.
    fn compress(self, data: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(match self {
            Self::Null => None,
            Self::Deflate(level) => {
                let mut encoder = DeflateEncoder::new(Vec::new(), Compression::new(level));
                encoder.write_all(data).map_err(EngineError::internal)?;
                Some(encoder.finish().map_err(EngineError::internal)?)
            }
            Self::Snappy => {
                let mut out = snap::raw::Encoder::new()
                    .compress_vec(data)
                    .map_err(EngineError::internal)?;
                // SnappyCodec nối CRC32 big endian của dữ liệu gốc
                out.extend_from_slice(&crc32fast::hash(data).to_be_bytes());
                Some(out)
            }
            Self::Zstandard(level) => {
                Some(zstd::stream::encode_all(data, level).map_err(EngineError::internal)?)
            }
        })
    }
}

#[derive(Debug)]
struct Spec {
    record: Record,
    /// Tiêu đề file, chưa gồm marker.
    header: Vec<u8>,
    codec: Codec,
    /// Dữ liệu chưa nén đạt mức này thì đóng block.
    sync_interval: usize,
    /// Vị trí trong đầu vào của từng cột cần ghi.
    inputs: Vec<usize>,
    /// Vị trí trong đầu vào của các cột partition.
    partitions: Vec<usize>,
    /// 0 là không giới hạn.
    max_records: u64,
    schema: SchemaRef,
}

impl Spec {
    fn columns(&self, batch: &RecordBatch) -> Vec<ArrayRef> {
        self.inputs
            .iter()
            .map(|&index| Arc::clone(batch.column(index)))
            .collect()
    }
}

/// Marker ngẫu nhiên, khoá của RandomState lấy từ hệ điều hành.
fn random_marker() -> [u8; SYNC] {
    let state = RandomState::new();
    let mut marker = [0; SYNC];
    for (index, part) in marker.as_chunks_mut::<8>().0.iter_mut().enumerate() {
        *part = state.hash_one(index).to_le_bytes();
    }
    marker
}

/// Toán tử ghi nội dung file Avro của một task.
#[derive(Debug)]
pub struct AvroWriteExec {
    input: Arc<dyn ExecutionPlan>,
    spec: Arc<Spec>,
    write: proto::AvroWrite,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl AvroWriteExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        write: &proto::AvroWrite,
        schema: SchemaRef,
    ) -> Result<Self> {
        let input_schema = input.schema();
        let width = input_schema.fields().len();
        let position = |&index: &u32| {
            usize::try_from(index)
                .ok()
                .filter(|&index| index < width)
                .ok_or_else(|| EngineError::internal("AvroWrite trỏ ra ngoài đầu vào"))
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
        if inputs.is_empty() {
            return Err(EngineError::internal("AvroWrite cần ít nhất một cột"));
        }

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
                "đầu ra của AvroWrite phải là INT, BINARY, LONG, INT và các cột partition",
            ));
        }
        if !keys.clone().all(partition::supported) {
            return Err(EngineError::internal(
                "AvroWrite chưa chia partition theo kiểu này",
            ));
        }

        let root = write
            .schema
            .as_ref()
            .ok_or_else(|| EngineError::internal("AvroWrite thiếu schema"))?;
        let data_types: Vec<&DataType> = inputs
            .iter()
            .map(|&index| input_schema.field(index).data_type())
            .collect();
        let header = write
            .header
            .len()
            .checked_sub(SYNC)
            .filter(|_| write.header.starts_with(MAGIC))
            .map(|end| write.header[..end].to_vec())
            .ok_or_else(|| EngineError::internal("tiêu đề Avro không hợp lệ"))?;
        let spec = Spec {
            record: Record::new(root, &data_types, write)?,
            header,
            codec: Codec::new(write)?,
            sync_interval: usize::try_from(write.sync_interval)
                .unwrap_or(usize::MAX)
                .max(1),
            inputs,
            partitions,
            max_records: write.max_records_per_file,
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
    /// Dữ liệu chưa nén của block đang gom.
    block: Vec<u8>,
    block_rows: u64,
    /// Marker của file đang ghi.
    marker: [u8; SYNC],
    /// Giá trị partition của các dòng đang ghi.
    key: Option<Vec<ArrayRef>>,
    /// Có file đang ghi dở.
    open: bool,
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
        self.block = Vec::new();
        self.block_rows = 0;
        self.key = None;
        self.open = false;
        self.output.clear();
        self.queued_bytes = 0;
        self.reservation.free();
    }

    /// Dò lỗi cả batch trước khi ghi. Có lỗi thì báo JVM rồi dừng vì task sẽ hỏng.
    fn accept(&mut self, batch: RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let spec = Arc::clone(&self.spec);
        if spec.record.needs_check() {
            let columns = spec.columns(&batch);
            let found = (0..batch.num_rows()).find_map(|row| spec.record.violation(&columns, row));
            if let Some(violation) = found {
                let (data, status) = match violation {
                    Violation::NullField(error) => {
                        (Bytes::copy_from_slice(error), STATUS_NULL_FIELD)
                    }
                    Violation::Rebase => (Bytes::new(), STATUS_REBASE),
                };
                let file = self.files;
                self.stop();
                self.output.push_back(Chunk {
                    file,
                    data,
                    rows: 0,
                    status,
                    keys: None,
                });
                return Ok(());
            }
        }
        self.current = Some(batch);
        Ok(())
    }

    /// Mở file mới gồm tiêu đề và marker riêng.
    fn open_file(&mut self) -> Result<()> {
        if !self.open {
            self.files = self
                .files
                .checked_add(1)
                .ok_or_else(|| EngineError::internal("quá nhiều file trong một task"))?;
            self.open = true;
            self.file_rows = 0;
            self.marker = random_marker();
            self.buffer.extend_from_slice(&self.spec.header);
            self.buffer.extend_from_slice(&self.marker);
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

    /// Ghi tối đa limit dòng đầu, dừng khi đủ một khúc. Trả số dòng đã ghi.
    fn encode(&mut self, batch: &RecordBatch, limit: usize) -> Result<usize> {
        let spec = Arc::clone(&self.spec);
        let columns = spec.columns(batch);
        let mut row = 0;
        while row < limit && self.buffer.len() < CHUNK {
            spec.record.write(&columns, row, &mut self.block)?;
            self.block_rows += 1;
            row += 1;
            // Như DataFileWriter, xét đầy block sau mỗi dòng
            if self.block.len() >= spec.sync_interval {
                self.flush_block()?;
            }
        }
        Ok(row)
    }

    /// Một block gồm số dòng, số byte, dữ liệu đã nén và marker.
    fn flush_block(&mut self) -> Result<()> {
        if self.block_rows == 0 {
            return Ok(());
        }
        let packed = self.spec.codec.compress(&self.block)?;
        let data = packed.as_deref().unwrap_or(&self.block);
        let rows = i64::try_from(self.block_rows).map_err(EngineError::internal)?;
        let size = i64::try_from(data.len()).map_err(EngineError::internal)?;
        long(rows, &mut self.buffer);
        long(size, &mut self.buffer);
        self.buffer.extend_from_slice(data);
        self.buffer.extend_from_slice(&self.marker);
        self.block.clear();
        self.block_rows = 0;
        Ok(())
    }

    /// Ghi một đoạn đầu của batch, phần còn lại để lần sau.
    fn step(&mut self, batch: RecordBatch) -> Result<()> {
        let spec = Arc::clone(&self.spec);
        let rows = batch.num_rows();
        let mut limit = rows.min(STEP_ROWS);
        if spec.max_records > 0 {
            let written = if self.open { self.file_rows } else { 0 };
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
        let written = self.encode(&batch, limit)?;
        self.file_rows = self.file_rows.saturating_add(written as u64);
        if written < rows {
            self.current = Some(batch.slice(written, rows - written));
        }
        if spec.max_records > 0 && self.file_rows >= spec.max_records {
            return self.finish_file();
        }
        let needed = self
            .buffer
            .capacity()
            .saturating_add(self.block.capacity())
            .saturating_add(self.queued_bytes);
        // Thiếu bộ nhớ thì đẩy bớt dữ liệu cho JVM
        if !self.reserve(needed) || self.buffer.len() >= CHUNK {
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
        if !self.open {
            return Ok(());
        }
        self.flush_block()?;
        let data = std::mem::take(&mut self.buffer);
        let rows = i64::try_from(self.file_rows).map_err(EngineError::internal)?;
        self.enqueue(data, STATUS_LAST, rows);
        self.open = false;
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
                    Some(Ok(batch)) => this.accept(batch),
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

impl DisplayAs for AvroWriteExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "AvroWriteExec: columns={}, partitions={}",
            self.spec.inputs.len(),
            self.spec.partitions.len()
        )
    }
}

impl ExecutionPlan for AvroWriteExec {
    fn name(&self) -> &str {
        "AvroWriteExec"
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
            _ => Err(EngineError::internal("AvroWriteExec cần đúng một toán tử con").into()),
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
            block: Vec::new(),
            block_rows: 0,
            marker: [0; SYNC],
            key: None,
            open: false,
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
mod tests {
    use std::io::Read;

    use arrow::array::{AsArray, Date32Array, Decimal128Array, RecordBatchIterator};
    use arrow::datatypes::{Field, Int32Type, Int64Type, Schema};
    use futures::FutureExt;

    use super::*;
    use crate::exec::InputExec;
    use crate::proto::avro_write_type::Kind;

    /// (file, data, rows, status) của từng dòng đầu ra.
    type Output = Vec<(i32, Vec<u8>, i64, i32)>;

    fn node(kind: Kind, nullable: bool) -> proto::AvroWriteType {
        proto::AvroWriteType {
            kind: kind as i32,
            nullable,
            ..Default::default()
        }
    }

    fn request(children: Vec<proto::AvroWriteType>) -> proto::AvroWrite {
        let mut root = node(Kind::Struct, false);
        let columns = children.len() as u32;
        root.children = children;
        // Tiêu đề có bảng metadata rỗng, 16 byte cuối là marker sẽ được thay
        let mut header = b"Obj\x01\x00".to_vec();
        header.extend_from_slice(&[0; SYNC]);
        proto::AvroWrite {
            schema: Some(root),
            data_columns: (0..columns).collect(),
            header,
            codec: proto::AvroCodec::Null as i32,
            sync_interval: 64000,
            ..Default::default()
        }
    }

    fn run(write: &proto::AvroWrite, columns: Vec<ArrayRef>) -> Output {
        let fields: Vec<Field> = columns
            .iter()
            .map(|c| Field::new("a", c.data_type().clone(), true))
            .collect();
        let keys: Vec<Field> = write
            .partition_columns
            .iter()
            .map(|&i| fields[i as usize].clone())
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let reader = RecordBatchIterator::new(vec![Ok(batch)], Arc::clone(&schema));
        let input = Arc::new(InputExec::new(0, Box::new(reader), schema).unwrap());
        let mut output = vec![
            Field::new("file", DataType::Int32, true),
            Field::new("data", DataType::Binary, true),
            Field::new("rows", DataType::Int64, true),
            Field::new("status", DataType::Int32, true),
        ];
        output.extend(keys);
        let plan = AvroWriteExec::new(input, write, Arc::new(Schema::new(output))).unwrap();
        let stream = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
        let items: Vec<_> = stream.collect::<Vec<_>>().now_or_never().unwrap();
        items
            .into_iter()
            .map(|item| {
                let batch = item.unwrap();
                (
                    batch.column(0).as_primitive::<Int32Type>().value(0),
                    batch.column(1).as_binary::<i32>().value(0).to_vec(),
                    batch.column(2).as_primitive::<Int64Type>().value(0),
                    batch.column(3).as_primitive::<Int32Type>().value(0),
                )
            })
            .collect()
    }

    fn read_long(input: &mut &[u8]) -> i64 {
        let mut value = 0u64;
        let mut shift = 0;
        loop {
            let byte = input[0];
            *input = &input[1..];
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                break;
            }
            shift += 7;
        }
        (value >> 1) as i64 ^ -((value & 1) as i64)
    }

    /// Tách file thành (số dòng, dữ liệu) của từng block, kiểm tiêu đề và marker.
    fn blocks(data: &[u8]) -> Vec<(i64, Vec<u8>)> {
        assert_eq!(&data[..5], b"Obj\x01\x00");
        let marker = &data[5..5 + SYNC];
        let mut rest = &data[5 + SYNC..];
        let mut blocks = Vec::new();
        while !rest.is_empty() {
            let count = read_long(&mut rest);
            let size = read_long(&mut rest) as usize;
            blocks.push((count, rest[..size].to_vec()));
            assert_eq!(&rest[size..size + SYNC], marker);
            rest = &rest[size + SYNC..];
        }
        blocks
    }

    fn unpack(codec: proto::AvroCodec, data: &[u8]) -> Vec<u8> {
        match codec {
            proto::AvroCodec::Deflate => {
                let mut out = Vec::new();
                flate2::read::DeflateDecoder::new(data)
                    .read_to_end(&mut out)
                    .unwrap();
                out
            }
            proto::AvroCodec::Snappy => {
                let (body, crc) = data.split_at(data.len() - 4);
                let out = snap::raw::Decoder::new().decompress_vec(body).unwrap();
                assert_eq!(crc, crc32fast::hash(&out).to_be_bytes());
                out
            }
            proto::AvroCodec::Zstandard => zstd::stream::decode_all(data).unwrap(),
            _ => data.to_vec(),
        }
    }

    fn ints(values: Vec<i32>) -> ArrayRef {
        Arc::new(Int32Array::from(values))
    }

    #[test]
    fn ghi_mot_record_nhieu_kieu() {
        // BinaryEncoder: zigzag, chỉ số nhánh union và fixed của DECIMAL
        let long_column: ArrayRef = Arc::new(Int64Array::from(vec![-1]));
        let text: ArrayRef = Arc::new(BinaryArray::from_vec(vec![b"hi".as_slice()]));
        let amount: ArrayRef = Arc::new(
            Decimal128Array::from(vec![-1])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        );
        let mut decimal = node(Kind::Decimal, false);
        decimal.size = 5;
        let write = request(vec![
            node(Kind::Int, true),
            node(Kind::Long, false),
            node(Kind::Bytes, true),
            decimal,
        ]);
        let output = run(&write, vec![ints(vec![1]), long_column, text, amount]);
        assert_eq!((output[0].2, output[0].3), (1, STATUS_LAST));
        let row = vec![
            0x00, 0x02, 0x01, 0x00, 0x04, b'h', b'i', 0xff, 0xff, 0xff, 0xff, 0xff,
        ];
        assert_eq!(blocks(&output[0].1), [(1, row)]);
    }

    #[test]
    fn du_sync_interval_thi_cat_block() {
        // DataFileWriter.writeIfBlockFull xét sau mỗi dòng
        let mut write = request(vec![node(Kind::Int, true)]);
        write.sync_interval = 3;
        let output = run(&write, vec![ints(vec![1, 2, 3])]);
        assert_eq!(
            blocks(&output[0].1),
            [(2, vec![0, 2, 0, 4]), (1, vec![0, 6])]
        );
    }

    #[test]
    fn nen_block_theo_tung_codec() {
        let column = ints((0..100).collect());
        let mut write = request(vec![node(Kind::Int, false)]);
        write.level = 3;
        let plain = blocks(&run(&write, vec![Arc::clone(&column)])[0].1)
            .remove(0)
            .1;
        let codecs = [
            proto::AvroCodec::Deflate,
            proto::AvroCodec::Snappy,
            proto::AvroCodec::Zstandard,
        ];
        for codec in codecs {
            write.codec = codec as i32;
            let output = run(&write, vec![Arc::clone(&column)]);
            let (count, packed) = blocks(&output[0].1).remove(0);
            assert_eq!(count, 100);
            assert_eq!(unpack(codec, &packed), plain);
        }
    }

    #[test]
    fn khong_co_dong_chi_ra_tieu_de() {
        // close chỉ ghi block khi có dòng
        let write = request(vec![node(Kind::Int, false)]);
        let output = run(&write, vec![ints(Vec::new())]);
        assert_eq!((output[0].2, output[0].3), (0, STATUS_LAST));
        assert!(blocks(&output[0].1).is_empty());
    }

    #[test]
    fn qua_so_dong_thi_sang_file_moi() {
        let mut write = request(vec![node(Kind::Int, false)]);
        write.max_records_per_file = 2;
        let output = run(&write, vec![ints(vec![1, 2, 3])]);
        assert_eq!(output.len(), 2);
        assert_eq!(
            (output[0].0, blocks(&output[0].1)),
            (0, vec![(2, vec![2, 4])])
        );
        assert_eq!((output[1].0, blocks(&output[1].1)), (1, vec![(1, vec![6])]));
    }

    #[test]
    fn moi_partition_mot_file() {
        let mut write = request(vec![node(Kind::Int, false)]);
        write.partition_columns = vec![1];
        let output = run(&write, vec![ints(vec![1, 2, 3]), ints(vec![7, 7, 8])]);
        let status: Vec<i32> = output.iter().map(|row| row.3).collect();
        assert_eq!(
            status,
            [STATUS_PARTITION, STATUS_LAST, STATUS_PARTITION, STATUS_LAST]
        );
        assert_eq!(blocks(&output[1].1), [(2, vec![2, 4])]);
        assert_eq!(blocks(&output[3].1), [(1, vec![6])]);
    }

    #[test]
    fn null_o_truong_bat_buoc_thi_bao_jvm() {
        // AVRO_CANNOT_WRITE_NULL_FIELD của AvroSerializer.newStructConverter
        let mut field = node(Kind::Int, false);
        field.field_name = "a".to_string();
        field.field_schema = "\"int\"".to_string();
        let write = request(vec![field]);
        let column: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
        let output = run(&write, vec![column]);
        assert_eq!(output, [(0, b"a\n\"int\"".to_vec(), 0, STATUS_NULL_FIELD)]);
    }

    #[test]
    fn ngay_cu_hon_moc_thi_bao_rebase() {
        // RebaseDateTime.lastSwitchGregorianDay là 1582-10-15, tức ngày -141427
        let mut write = request(vec![node(Kind::Date, false)]);
        write.min_date = Some(-141_427);
        let days = |day: i32| {
            let column: ArrayRef = Arc::new(Date32Array::from(vec![day]));
            run(&write, vec![column])
        };
        assert_eq!(days(-141_428), [(0, Vec::new(), 0, STATUS_REBASE)]);
        assert_eq!(days(-141_427)[0].3, STATUS_LAST);
    }
}
