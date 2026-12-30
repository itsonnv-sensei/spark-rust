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

//! Mã hoá batch thành nội dung TEXT, CSV, JSON chưa nén. JVM ghi tiêu đề và nén.

use std::collections::VecDeque;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BinaryArray, Int32Array, Int64Array, RecordBatch,
    StructArray,
};
use arrow::datatypes::{DataType, Field, Fields, SchemaRef};
use bytes::Bytes;
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};

use super::partition;
use crate::error::{EngineError, Result};
use crate::exec::{plan_properties, Cancellation};
use crate::expr::{CsvRows, JsonRows, TimeZone};
use crate::memory::{Reservation, TaskMemory};
use crate::proto;

/// Cỡ tối đa của một khúc byte trả về JVM.
const CHUNK: usize = 4 << 20;
/// Bước xin bộ nhớ.
const STEP: usize = 1 << 20;
/// Số dòng tối đa giữa hai lần kiểm tra huỷ.
const STEP_ROWS: usize = 4096;

// Trùng với các mã status của ParquetWriteExec
const STATUS_CHUNK: i32 = 0;
const STATUS_LAST: i32 = 1;
const STATUS_PARTITION: i32 = 5;

/// Cách đổi một dòng thành byte, chưa gồm dấu xuống dòng.
#[derive(Debug)]
enum Content {
    Text,
    Csv(Box<CsvRows>),
    Json(JsonRows),
}

#[derive(Debug)]
struct Spec {
    content: Content,
    line_separator: Vec<u8>,
    /// Vị trí trong đầu vào của từng cột cần ghi.
    inputs: Vec<usize>,
    /// Vị trí trong đầu vào của các cột partition.
    partitions: Vec<usize>,
    /// 0 là không giới hạn.
    max_records: u64,
    schema: SchemaRef,
}

/// Gói các cột dữ liệu thành STRUCT để ghi một đối tượng JSON mỗi dòng.
fn record(columns: &[&ArrayRef]) -> Result<StructArray> {
    let fields: Vec<Field> = columns
        .iter()
        .map(|column| Field::new("c", column.data_type().clone(), true))
        .collect();
    let arrays = columns.iter().map(|&column| Arc::clone(column)).collect();
    Ok(StructArray::try_new(Fields::from(fields), arrays, None)?)
}

impl Spec {
    /// Ghi tối đa limit dòng đầu, dừng khi đủ một khúc. Trả số dòng đã ghi.
    fn encode(&self, batch: &RecordBatch, limit: usize, out: &mut Vec<u8>) -> Result<usize> {
        let columns: Vec<&ArrayRef> = self.inputs.iter().map(|&i| batch.column(i)).collect();
        let record = match &self.content {
            Content::Json(_) => Some(record(&columns)?),
            _ => None,
        };
        let mut row = 0;
        let cells: Vec<&dyn Array> = columns.iter().map(|column| column.as_ref()).collect();
        while row < limit && out.len() < CHUNK {
            match (&self.content, &record) {
                (Content::Json(json), Some(record)) => json.write(record, row, out)?,
                (Content::Csv(csv), _) => {
                    let start = out.len();
                    csv.write(&cells, row, out)?;
                    // Univocity bỏ cả dòng rỗng nên không thêm dấu xuống dòng, số dòng vẫn tính
                    if out.len() == start {
                        row += 1;
                        continue;
                    }
                }
                // TextOutputWriter: null thành dòng rỗng, chuỗi ghi nguyên byte
                _ => {
                    if let Some(column) = columns.first().filter(|column| column.is_valid(row)) {
                        out.extend_from_slice(column.as_binary::<i32>().value(row));
                    }
                }
            }
            out.extend_from_slice(&self.line_separator);
            row += 1;
        }
        Ok(row)
    }
}

/// Toán tử ghi nội dung file TEXT, CSV, JSON của một task.
#[derive(Debug)]
pub struct TextWriteExec {
    input: Arc<dyn ExecutionPlan>,
    spec: Arc<Spec>,
    write: proto::TextWrite,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl TextWriteExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        write: &proto::TextWrite,
        schema: SchemaRef,
    ) -> Result<Self> {
        let input_schema = input.schema();
        let width = input_schema.fields().len();
        let position = |&index: &u32| {
            usize::try_from(index)
                .ok()
                .filter(|&index| index < width)
                .ok_or_else(|| EngineError::internal("TextWrite trỏ ra ngoài đầu vào"))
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
            return Err(EngineError::internal("TextWrite cần ít nhất một cột"));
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
                "đầu ra của TextWrite phải là INT, BINARY, LONG, INT và các cột partition",
            ));
        }
        if !keys.clone().all(partition::supported) {
            return Err(EngineError::internal(
                "TextWrite chưa chia partition theo kiểu này",
            ));
        }

        let data_types: Vec<&DataType> = inputs
            .iter()
            .map(|&index| input_schema.field(index).data_type())
            .collect();
        let content = match write.format() {
            proto::TextWriteFormat::Text if data_types == [&DataType::Binary] => Content::Text,
            proto::TextWriteFormat::Csv => {
                let zone = write.zone.as_ref().map(TimeZone::new).transpose()?;
                Content::Csv(Box::new(CsvRows::new(
                    &write.csv_settings,
                    &data_types,
                    zone.map(Arc::new),
                )?))
            }
            proto::TextWriteFormat::Json => {
                let fields: Vec<Field> = data_types
                    .iter()
                    .map(|&t| Field::new("c", t.clone(), true))
                    .collect();
                let record = DataType::Struct(Fields::from(fields));
                Content::Json(JsonRows::new(write, &record)?)
            }
            _ => {
                return Err(EngineError::internal(
                    "TextWrite có định dạng hoặc kiểu cột chưa hỗ trợ",
                ))
            }
        };
        let spec = Spec {
            content,
            line_separator: write.line_separator.clone(),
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
        self.key = None;
        self.open = false;
        self.output.clear();
        self.queued_bytes = 0;
        self.reservation.free();
    }

    fn open_file(&mut self) -> Result<()> {
        if !self.open {
            self.files = self
                .files
                .checked_add(1)
                .ok_or_else(|| EngineError::internal("quá nhiều file trong một task"))?;
            self.open = true;
            self.file_rows = 0;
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
        let written = spec.encode(&batch, limit, &mut self.buffer)?;
        self.file_rows = self.file_rows.saturating_add(written as u64);
        if written < rows {
            self.current = Some(batch.slice(written, rows - written));
        }
        if spec.max_records > 0 && self.file_rows >= spec.max_records {
            return self.finish_file();
        }
        let needed = self.buffer.capacity().saturating_add(self.queued_bytes);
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

impl DisplayAs for TextWriteExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "TextWriteExec: columns={}, partitions={}",
            self.spec.inputs.len(),
            self.spec.partitions.len()
        )
    }
}

impl ExecutionPlan for TextWriteExec {
    fn name(&self) -> &str {
        "TextWriteExec"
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
            _ => Err(EngineError::internal("TextWriteExec cần đúng một toán tử con").into()),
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
    use arrow::array::RecordBatchIterator;
    use arrow::datatypes::{Int32Type, Int64Type, Schema};
    use futures::FutureExt;

    use super::*;
    use crate::exec::InputExec;

    fn request(format: proto::TextWriteFormat, columns: u32) -> proto::TextWrite {
        proto::TextWrite {
            format: format as i32,
            data_columns: (0..columns).collect(),
            line_separator: b"\n".to_vec(),
            delimiter: b",".to_vec(),
            ..Default::default()
        }
    }

    /// Chạy toán tử, trả (file, data, rows, status) của từng dòng đầu ra.
    fn run(write: &proto::TextWrite, columns: Vec<ArrayRef>) -> Vec<(i32, Vec<u8>, i64, i32)> {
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
        let plan = TextWriteExec::new(input, write, Arc::new(Schema::new(output))).unwrap();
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

    fn text(values: Vec<Option<&str>>) -> ArrayRef {
        let bytes: Vec<Option<&[u8]>> = values.into_iter().map(|v| v.map(str::as_bytes)).collect();
        Arc::new(BinaryArray::from_opt_vec(bytes))
    }

    #[test]
    fn text_dong_null_thanh_dong_rong() {
        // TextOutputWriter.write chỉ ghi dấu xuống dòng khi giá trị null
        let write = request(proto::TextWriteFormat::Text, 1);
        let output = run(&write, vec![text(vec![Some("a"), None, Some("")])]);
        assert_eq!(output, vec![(0, b"a\n\n\n".to_vec(), 3, STATUS_LAST)]);
    }

    #[test]
    fn csv_o_null_de_trong_va_cat_file() {
        // UnivocityGenerator với nullValue rỗng, SingleDirectoryDataWriter cắt theo số dòng
        let mut write = request(proto::TextWriteFormat::Csv, 2);
        write.max_records_per_file = 2;
        write.csv_settings = concat!(
            "1:,",
            "1:\"",
            "1:\\",
            "1:\0",
            "1:#",
            "1:\n",
            "5:01110",
            "2:-1",
            "0:",
            "2:\"\"",
            "10:yyyy-MM-dd",
            "28:yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
            "27:yyyy-MM-dd'T'HH:mm:ss[.SSS]",
            "1:p",
            "1:p"
        )
        .to_string();
        let first: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        let second: ArrayRef = Arc::new(Int32Array::from(vec![None, None, Some(-4)]));
        let output = run(&write, vec![first, second]);
        assert_eq!(
            output,
            vec![
                (0, b"1,\n,\n".to_vec(), 2, STATUS_LAST),
                (1, b"3,-4\n".to_vec(), 1, STATUS_LAST),
            ]
        );
    }

    #[test]
    fn json_bo_truong_null_theo_tuy_chon() {
        // JacksonGenerator.writeFields với ignoreNullFields
        let number: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
        let columns = vec![number, text(vec![None, Some("x\"")])];
        let mut write = request(proto::TextWriteFormat::Json, 2);
        write.shape = "S2;1:ap1:bs".to_string();
        write.ignore_null_fields = true;
        let output = run(&write, columns.clone());
        assert_eq!(output[0].1, b"{\"a\":1}\n{\"b\":\"x\\\"\"}\n".to_vec());
        write.ignore_null_fields = false;
        let output = run(&write, columns);
        let wanted = b"{\"a\":1,\"b\":null}\n{\"a\":null,\"b\":\"x\\\"\"}\n";
        assert_eq!(output[0].1, wanted.to_vec());
    }

    #[test]
    fn json_xep_khoa_va_thoat_ky_tu_ngoai_ascii() {
        let number: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), Some(2)]));
        let columns = vec![number, text(vec![Some("é"), Some("x")])];
        let mut write = request(proto::TextWriteFormat::Json, 2);
        write.shape = "S2;1:bp1:as".to_string();
        write.sort_keys = true;
        write.escape_non_ascii = true;
        let output = run(&write, columns);
        let wanted = b"{\"a\":\"\\u00E9\",\"b\":1}\n{\"a\":\"x\",\"b\":2}\n";
        assert_eq!(output[0].1, wanted.to_vec());
    }

    #[test]
    fn khong_co_dong_van_ra_mot_file() {
        // SingleDirectoryDataWriter mở file ngay khi tạo
        let write = request(proto::TextWriteFormat::Text, 1);
        let output = run(&write, vec![text(vec![])]);
        assert_eq!(output, vec![(0, Vec::new(), 0, STATUS_LAST)]);
    }

    #[test]
    fn moi_partition_mot_file() {
        // DynamicPartitionDataSingleWriter đổi writer khi giá trị partition đổi
        let mut write = request(proto::TextWriteFormat::Text, 1);
        write.partition_columns = vec![1];
        let key: ArrayRef = Arc::new(Int32Array::from(vec![7, 7, 8]));
        let values = text(vec![Some("a"), Some("b"), Some("c")]);
        let output = run(&write, vec![values, key]);
        assert_eq!(
            output,
            vec![
                (0, Vec::new(), 0, STATUS_PARTITION),
                (0, b"a\nb\n".to_vec(), 2, STATUS_LAST),
                (1, Vec::new(), 0, STATUS_PARTITION),
                (1, b"c\n".to_vec(), 1, STATUS_LAST),
            ]
        );
    }
}
