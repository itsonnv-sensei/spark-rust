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

//! Đọc một đoạn file văn bản theo từng dòng, cắt đoạn như `LineRecordReader` của Hadoop.

use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use arrow::array::builder::BinaryBuilder;
use arrow::array::{Array, ArrayRef, BinaryArray, RecordBatch};
use arrow::datatypes::{DataType, SchemaRef};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

use super::csv::CsvParser;
use super::decompress::{self, Inflater};
use super::multiline::{self, WholeReader};
use super::{ScanFile, ScanInput};
use crate::error::{EngineError, Result};
use crate::exec::{batch_with_rows, next_input, plan_properties};
use crate::expr::JsonLines;
use crate::memory::TaskMemory;
use crate::plan::InputReader;
use crate::proto;
use crate::proto::text_scan::Format;
use crate::types::literal_array;

/// Số byte mỗi lần đọc file.
const BLOCK: u64 = 1024 * 1024;
/// Batch dừng nhận thêm dòng khi đã đủ số byte này.
const BATCH_BYTES: usize = 4 * 1024 * 1024;
/// Dòng dài nhất được đọc.
const MAX_LINE: usize = 256 * 1024 * 1024;
const BOM: &[u8] = &[0xEF, 0xBB, 0xBF];

/// Đổi các dòng thành cột. Lỗi `UnsupportedFile` nghĩa là Spark phải đọc từ batch này trở đi.
pub trait LineParser: Send {
    fn parse(&mut self, lines: &BinaryArray) -> Result<ParsedLines>;

    /// Đọc lại file từ đầu thì bỏ trạng thái đã ghi nhớ.
    fn rewind(&mut self) {}
}

/// Các cột đọc từ file của một batch dòng.
pub struct ParsedLines {
    pub columns: Vec<ArrayRef>,
    pub rows: usize,
}

/// Định dạng TEXT: nhiều nhất một cột `value` là nguyên dòng.
struct TextLines {
    columns: usize,
}

impl LineParser for TextLines {
    fn parse(&mut self, lines: &BinaryArray) -> Result<ParsedLines> {
        let columns = (0..self.columns)
            .map(|_| Arc::new(lines.clone()) as ArrayRef)
            .collect();
        Ok(ParsedLines {
            columns,
            rows: lines.len(),
        })
    }
}

/// Phần việc không đổi của một lần đọc.
struct Source {
    file: ScanFile,
    schema: SchemaRef,
    partitions: Vec<proto::Literal>,
    start: u64,
    end: u64,
    /// None là `\n`, `\r` hoặc `\r\n`.
    separator: Option<Vec<u8>>,
    /// Cách nén cả file, số của `decompress`.
    compression: u32,
    batch_size: usize,
}

fn too_long() -> EngineError {
    EngineError::UnsupportedFile("dòng quá dài".to_string())
}

struct LineReader {
    source: Arc<Source>,
    buffer: Vec<u8>,
    /// Vị trí chưa đọc trong `buffer`.
    head: usize,
    /// Vị trí trong file của `buffer[head]`.
    offset: u64,
    /// Vị trí trong file đã tải tới.
    loaded: u64,
    inflater: Option<Inflater>,
    /// Vị trí của dòng đầu tiên thuộc đoạn này và của dòng đầu batch gần nhất.
    first: u64,
    batch_start: u64,
}

impl LineReader {
    fn new(source: Arc<Source>) -> Result<Self> {
        let start = source.start;
        let inflater = (source.compression != decompress::NONE)
            .then(|| Inflater::new(&source.file, source.compression))
            .transpose()?;
        let mut reader = Self {
            source,
            buffer: Vec::new(),
            head: 0,
            offset: start,
            loaded: start,
            inflater,
            first: start,
            batch_start: start,
        };
        // Dòng đầu của đoạn giữa file thuộc đoạn trước
        if start != 0 {
            reader.take_line()?;
            reader.first = reader.offset;
            reader.batch_start = reader.offset;
        }
        Ok(reader)
    }

    /// Tải thêm một khối, false khi đã hết file.
    fn fill(&mut self) -> Result<bool> {
        if let Some(inflater) = &mut self.inflater {
            self.buffer.drain(..self.head);
            self.head = 0;
            return inflater.read_block(&mut self.buffer, BLOCK as usize);
        }
        let file = &self.source.file;
        if self.loaded >= file.size {
            return Ok(false);
        }
        let length = BLOCK.min(file.size - self.loaded);
        let data = file.read(self.loaded, length)?;
        self.buffer.drain(..self.head);
        self.head = 0;
        self.buffer
            .try_reserve(data.len())
            .map_err(|_| EngineError::OutOfMemory {
                requested: i64::try_from(data.len()).unwrap_or(i64::MAX),
                granted: 0,
            })?;
        self.buffer.extend_from_slice(&data);
        self.loaded += length;
        Ok(true)
    }

    /// Vị trí trong `buffer` của dòng kế tiếp, không gồm ký tự xuống dòng.
    fn take_line(&mut self) -> Result<Option<Range<usize>>> {
        let mut scanned = 0;
        loop {
            let rest = &self.buffer[self.head..];
            let tail = rest.get(scanned..).unwrap_or_default();
            let (found, width) = match &self.source.separator {
                None => (tail.iter().position(|&b| b == b'\n' || b == b'\r'), 1),
                Some(mark) => (
                    tail.windows(mark.len()).position(|w| w == mark.as_slice()),
                    mark.len(),
                ),
            };
            let length = rest.len();
            let (at, skip) = match found.map(|i| scanned + i) {
                Some(at) => {
                    let carriage = self.source.separator.is_none() && rest[at] == b'\r';
                    let next = rest.get(at + 1).copied();
                    // `\r` ở cuối khối phải xem byte sau mới biết có phải `\r\n`
                    if carriage && next.is_none() && self.fill()? {
                        scanned = at;
                        continue;
                    }
                    let pair = carriage && next == Some(b'\n');
                    (at, if pair { 2 } else { width })
                }
                None => {
                    if length > MAX_LINE {
                        return Err(too_long());
                    }
                    scanned = length.saturating_sub(width - 1);
                    if self.fill()? {
                        continue;
                    }
                    if length == 0 {
                        return Ok(None);
                    }
                    (length, 0)
                }
            };
            if at > MAX_LINE {
                return Err(too_long());
            }
            let line = self.head..self.head + at;
            self.head += at + skip;
            self.offset += (at + skip) as u64;
            return Ok(Some(line));
        }
    }

    /// Dòng kế tiếp thuộc đoạn này: bắt đầu ở vị trí không quá `end`.
    fn next_line(&mut self) -> Result<Option<Range<usize>>> {
        if self.offset > self.source.end {
            return Ok(None);
        }
        let first = self.offset == 0;
        let Some(mut line) = self.take_line()? else {
            return Ok(None);
        };
        if first && self.buffer[line.clone()].starts_with(BOM) {
            line.start += BOM.len();
            // File chỉ có BOM và không xuống dòng thì không có bản ghi
            if line.is_empty() && self.offset == BOM.len() as u64 {
                return Ok(None);
            }
        }
        Ok(Some(line))
    }

    fn batch(&mut self) -> Result<Option<BinaryArray>> {
        self.batch_start = self.offset;
        let mut builder = BinaryBuilder::new();
        let (mut rows, mut bytes) = (0, 0);
        while rows < self.source.batch_size.max(1) && bytes < BATCH_BYTES {
            let Some(line) = self.next_line()? else {
                break;
            };
            bytes += line.len();
            builder.append_value(&self.buffer[line]);
            rows += 1;
        }
        Ok((rows > 0).then(|| builder.finish()))
    }

    /// Byte cuối cùng trước batch gần nhất mà từ đó Spark tìm được đầu batch, None là đọc cả đoạn.
    fn resume_point(&self) -> Option<u64> {
        let width = self.source.separator.as_ref().map_or(1, Vec::len) as u64;
        (self.source.compression == decompress::NONE && self.batch_start > self.first)
            .then(|| self.batch_start.saturating_sub(width))
    }
}

/// Các dòng do Spark đọc. File nén phải đọc lại từ đầu nên bỏ đi những dòng engine đã trả.
struct SparkRows {
    reader: InputReader,
    skip: usize,
}

impl SparkRows {
    fn next_batch(&mut self, schema: &SchemaRef) -> Result<Option<RecordBatch>> {
        while let Some(batch) = next_input(0, schema, &mut self.reader) {
            let batch = batch?;
            let rows = batch.num_rows();
            let skipped = self.skip.min(rows);
            self.skip -= skipped;
            if skipped < rows {
                return Ok(Some(batch.slice(skipped, rows - skipped)));
            }
        }
        if self.skip > 0 {
            return Err(EngineError::internal(
                "Spark đọc file được ít dòng hơn engine đã trả",
            ));
        }
        Ok(None)
    }
}

struct Cursor {
    source: Arc<Source>,
    parser: Box<dyn LineParser>,
    reader: Option<LineReader>,
    whole: Option<WholeReader>,
    /// Số dòng đã trả của đoạn này.
    returned: usize,
    /// Dùng khi gặp dòng mà engine không chắc đọc giống Spark.
    fallback: Option<InputReader>,
    spark: Option<SparkRows>,
    /// File nén có bộ lọc đẩy xuống phải đọc thử hết trước khi trả dòng đầu.
    validate_first: bool,
    /// Đã đọc thử xong, lượt đọc thật mà lỗi thì không đếm dòng để giao cho Spark được.
    checked: bool,
    /// Batch duy nhất của file, giữ lại từ lượt đọc thử.
    held: Option<ParsedLines>,
}

impl Cursor {
    fn new(
        source: Arc<Source>,
        parser: Box<dyn LineParser>,
        fallback: Option<InputReader>,
    ) -> Self {
        Self {
            source,
            parser,
            reader: None,
            whole: None,
            returned: 0,
            fallback,
            spark: None,
            validate_first: false,
            checked: false,
            held: None,
        }
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        // Task huỷ phải được phát hiện ở mỗi batch
        if self.source.file.source.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        if self.spark.is_none() {
            match (self.own_batch(), self.fallback.take()) {
                (Err(EngineError::UnsupportedFile(reason)), Some(reader)) => {
                    let path = &self.source.file.path;
                    log::info!("Spark đọc nốt {path} từ dòng {}: {reason}", self.returned);
                    // Chưa trả dòng nào thì có thể chưa qua tiêu đề CSV, Spark phải đọc từ đầu
                    let resume = self
                        .reader
                        .take()
                        .and_then(|r| r.resume_point())
                        .filter(|&offset| offset > 0 && self.returned > 0);
                    // Luồng Spark đã lọc theo bộ lọc đẩy xuống nên không đếm dòng để bỏ được
                    let skip = match resume {
                        Some(offset) => {
                            let file = &self.source.file;
                            file.source
                                .resume_after(offset)
                                .map_err(|e| file.error(e))?;
                            0
                        }
                        None => self.returned,
                    };
                    self.spark = Some(SparkRows { reader, skip });
                }
                (result, fallback) => {
                    self.fallback = fallback;
                    if let Ok(Some(batch)) = &result {
                        self.returned += batch.num_rows();
                    }
                    return result;
                }
            }
        }
        match &mut self.spark {
            Some(spark) => spark.next_batch(&self.source.schema),
            None => Ok(None),
        }
    }

    /// Batch dòng kế tiếp đã đổi thành cột, chưa gồm cột phân vùng.
    fn next_lines(&mut self) -> Result<Option<ParsedLines>> {
        if let Some(whole) = &mut self.whole {
            return whole.next_lines(self.parser.as_mut());
        }
        if std::mem::take(&mut self.validate_first) {
            self.validate()?;
        }
        if let Some(lines) = self.held.take() {
            return Ok(Some(lines));
        }
        let lines = self.read_lines();
        lines.map_err(|error| match error {
            EngineError::UnsupportedFile(reason) if self.checked => {
                let path = &self.source.file.path;
                EngineError::File(format!("{path}: file đổi khi đang đọc: {reason}"))
            }
            other => other,
        })
    }

    fn read_lines(&mut self) -> Result<Option<ParsedLines>> {
        let reader = match &mut self.reader {
            Some(reader) => reader,
            None => self
                .reader
                .insert(LineReader::new(Arc::clone(&self.source))?),
        };
        match reader.batch()? {
            Some(lines) => self.parser.parse(&lines).map(Some),
            None => Ok(None),
        }
    }

    /// Đọc thử cả file. Nhiều batch thì đọc lại từ đầu, một batch thì giữ để trả.
    fn validate(&mut self) -> Result<()> {
        let first = self.read_lines()?;
        let mut more = false;
        while self.read_lines()?.is_some() {
            if self.source.file.source.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            more = true;
        }
        if more {
            self.reader = None;
            self.parser.rewind();
            self.checked = true;
        } else {
            self.held = first;
        }
        Ok(())
    }

    /// Batch kế tiếp do engine tự đọc.
    fn own_batch(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if self.source.file.source.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            let Some(ParsedLines { mut columns, rows }) = self.next_lines()? else {
                return Ok(None);
            };
            if rows == 0 {
                continue;
            }
            let schema = &self.source.schema;
            let from_file = schema.fields().len() - self.source.partitions.len();
            let partitions = schema.fields().iter().skip(from_file);
            for (field, value) in partitions.zip(&self.source.partitions) {
                columns.push(literal_array(value, field.data_type(), rows)?);
            }
            return batch_with_rows(schema, columns, rows).map(Some);
        }
    }
}

/// Toán tử lá đọc đúng một đoạn file văn bản.
pub struct TextScanExec {
    scan: Arc<Source>,
    cursor: Mutex<Option<Cursor>>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl TextScanExec {
    /// `schema` gồm các cột đọc từ file rồi tới các cột phân vùng. `fallback` là cùng đoạn file
    /// do Spark đọc, chỉ được mở khi gặp dòng khó.
    pub fn new(
        plan: &proto::TextScan,
        input: ScanInput,
        schema: SchemaRef,
        batch_size: usize,
        fallback: Option<InputReader>,
    ) -> Result<Self> {
        let ScanInput { split, source } = input;
        let (start, end, size) = match (
            u64::try_from(split.start),
            u64::try_from(split.length),
            u64::try_from(split.file_size),
        ) {
            (Ok(start), Ok(length), Ok(size))
                if start.checked_add(length).is_some_and(|end| end <= size) =>
            {
                (start, start + length, size)
            }
            _ => {
                return Err(EngineError::internal(format!(
                    "đoạn file không hợp lệ: {}+{} trên {}",
                    split.start, split.length, split.file_size
                )))
            }
        };
        if plan.whole_file && (start != 0 || end != size) {
            return Err(EngineError::internal("đọc nguyên file cần đoạn là cả file"));
        }
        let file_columns = plan.file_columns as usize;
        let compression = split.compression;
        // Spark cắt được file bzip2 nên đoạn bzip2 phải là cả file
        let partial = start != 0 || (compression == decompress::BZIP2 && end != size);
        if compression > decompress::LZ4 || (compression != decompress::NONE && partial) {
            return Err(EngineError::internal("đoạn file nén không hợp lệ"));
        }
        let fields = schema.fields();
        if fields.len().checked_sub(file_columns) != Some(split.partition_values.len()) {
            return Err(EngineError::internal(format!(
                "TextScan có {} cột, {file_columns} cột từ file, {} giá trị phân vùng",
                fields.len(),
                split.partition_values.len()
            )));
        }
        for (field, value) in fields
            .iter()
            .skip(file_columns)
            .zip(&split.partition_values)
        {
            literal_array(value, field.data_type(), 1)?;
        }
        let types: Vec<DataType> = fields
            .iter()
            .take(file_columns)
            .map(|field| field.data_type().clone())
            .collect();
        let parser: Box<dyn LineParser> = match &multiline::all_or_nothing(plan).format {
            Some(Format::Text(_)) if types.is_empty() || types == [DataType::Binary] => {
                Box::new(TextLines {
                    columns: file_columns,
                })
            }
            Some(Format::Json(json)) => Box::new(JsonLines::new(types, json)?),
            Some(Format::Csv(csv)) => Box::new(CsvParser::new(csv, &types, start == 0)?),
            _ => {
                return Err(EngineError::internal(
                    "TextScan có định dạng không đọc được",
                ))
            }
        };

        let parser = multiline::with_charset(parser, plan)?;

        // Dấu phân cách nhiều byte: chỉ nhận khi chắc cắt giống Hadoop
        let separator = (!plan.line_separator.is_empty()).then(|| plan.line_separator.clone());
        if let Some([first, others @ ..]) = separator.as_deref().filter(|_| !plan.whole_file) {
            let whole = start == 0 && end == size;
            if !others.is_empty() && (!whole || others.contains(first)) {
                return Err(EngineError::UnsupportedFile(
                    "dấu phân cách dòng cần Spark đọc".to_string(),
                ));
            }
        }

        let scan = Arc::new(Source {
            file: ScanFile {
                source,
                path: split.path,
                size,
            },
            schema: Arc::clone(&schema),
            partitions: split.partition_values,
            start,
            // Vị trí của dòng tính theo byte đã giải nén nên không so với cỡ file nén
            end: if compression == decompress::NONE {
                end
            } else {
                u64::MAX
            },
            separator,
            compression,
            batch_size,
        });
        let mut cursor = Cursor::new(Arc::clone(&scan), parser, fallback);
        if plan.whole_file {
            let reader = WholeReader::new(&scan.file, compression, plan, batch_size)?;
            cursor.whole = Some(reader);
        } else {
            cursor.validate_first = plan.validate_first && compression != decompress::NONE;
        }
        Ok(Self {
            scan,
            cursor: Mutex::new(Some(cursor)),
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl fmt::Debug for TextScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TextScanExec")
            .field("path", &self.scan.file.path)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for TextScanExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "TextScanExec: path={}", self.scan.file.path)
    }
}

impl ExecutionPlan for TextScanExec {
    fn name(&self) -> &str {
        "TextScanExec"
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
            return Err(EngineError::internal("TextScanExec không nhận toán tử con").into());
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        if partition != 0 {
            let message = format!("TextScanExec không có partition {partition}");
            return Err(EngineError::internal(message).into());
        }
        let cursor = self.cursor.lock().ok().and_then(|mut cursor| cursor.take());
        if cursor.is_none() {
            return Err(EngineError::internal("TextScanExec chỉ chạy một lần").into());
        }
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let mut cursor = cursor;
        if let Some(whole) = cursor.as_mut().and_then(|c| c.whole.as_mut()) {
            whole.set_memory(TaskMemory::of(&context).reservation());
        }
        let batches = std::iter::from_fn(move || {
            let timer = metrics.elapsed_compute().timer();
            let item = cursor.as_mut()?.next_batch();
            timer.done();
            match item {
                Ok(Some(batch)) => Some(Ok(batch.record_output(&metrics))),
                Ok(None) => {
                    cursor = None;
                    None
                }
                Err(error) => {
                    cursor = None;
                    Some(Err(error.into()))
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.scan.schema),
            futures::stream::iter(batches),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    use arrow::array::{Array, AsArray, Int32Array, RecordBatchIterator};
    use arrow::datatypes::{Field, Int32Type, Schema};
    use futures::{FutureExt, StreamExt};

    use super::*;
    use crate::scan::ByteSource;

    struct MemorySource {
        data: Vec<u8>,
        cancelled: AtomicBool,
        resumed: AtomicU64,
    }

    impl ByteSource for MemorySource {
        fn is_cancelled(&self) -> bool {
            self.cancelled.load(Ordering::Relaxed)
        }

        fn read_at(&self, offset: u64, buffer: &mut [u8]) -> std::result::Result<(), String> {
            let start = offset as usize;
            let data = self
                .data
                .get(start..start + buffer.len())
                .ok_or("đọc ngoài file")?;
            buffer.copy_from_slice(data);
            Ok(())
        }

        fn resume_after(&self, offset: u64) -> std::result::Result<(), String> {
            self.resumed.store(offset, Ordering::Relaxed);
            Ok(())
        }
    }

    fn source(data: &[u8]) -> Arc<MemorySource> {
        Arc::new(MemorySource {
            data: data.to_vec(),
            cancelled: AtomicBool::new(false),
            resumed: AtomicU64::new(0),
        })
    }

    fn open(
        source: Arc<MemorySource>,
        start: usize,
        length: usize,
        separator: &str,
        batch_size: usize,
    ) -> Result<TextScanExec> {
        let split = proto::FileSplit {
            path: "test.txt".to_string(),
            file_size: source.data.len() as i64,
            start: start as i64,
            length: length as i64,
            partition_values: vec![proto::Literal {
                value: Some(proto::literal::Value::Bytes(b"p".to_vec())),
            }],
            compression: 0,
        };
        let plan = proto::TextScan {
            file_columns: 1,
            line_separator: separator.as_bytes().to_vec(),
            format: Some(Format::Text(proto::TextFormat {})),
            ..Default::default()
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Binary, true),
            Field::new("p", DataType::Binary, true),
        ]));
        let input = ScanInput { split, source };
        TextScanExec::new(&plan, input, schema, batch_size, None)
    }

    fn lines(data: &[u8], start: usize, length: usize, separator: &str) -> Vec<String> {
        let exec = open(source(data), start, length, separator, 2).unwrap();
        let stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
        let batches = stream.collect::<Vec<_>>().now_or_never().unwrap();
        let mut found = Vec::new();
        for batch in batches {
            let batch = batch.unwrap();
            assert_eq!(batch.column(1).as_binary::<i32>().value(0), b"p");
            let column = batch.column(0).as_binary::<i32>();
            for i in 0..column.len() {
                found.push(String::from_utf8_lossy(column.value(i)).into_owned());
            }
        }
        found
    }

    /// Theo `TextSuite` phần dấu xuống dòng và `TestLineRecordReader` của Hadoop.
    #[test]
    fn moi_diem_cat_khong_trung_khong_sot_dong() {
        let data = b"a\nbb\r\nc\r\r\nd";
        let expected = ["a", "bb", "c", "", "d"];
        for cut in 0..=data.len() {
            let mut found = lines(data, 0, cut, "");
            if cut < data.len() {
                found.extend(lines(data, cut, data.len() - cut, ""));
            }
            // Đoạn đầu rỗng vẫn đọc dòng đầu, đoạn sau bắt đầu ở 0 đọc lại
            if cut > 0 {
                assert_eq!(found, expected, "cắt ở {cut}");
            }
        }
    }

    #[test]
    fn bom_va_dau_phan_cach_rieng() {
        assert_eq!(lines(b"\xEF\xBB\xBFa\n", 0, 5, ""), ["a"]);
        assert!(lines(b"\xEF\xBB\xBF", 0, 3, "").is_empty());
        assert_eq!(lines(b"a|b|\r\nc", 0, 7, "|"), ["a", "b", "\r\nc"]);
        assert_eq!(lines(b"a^!b", 0, 4, "^!"), ["a", "b"]);
        let split = open(source(b"a^!b"), 0, 2, "^!", 10);
        assert!(matches!(split, Err(EngineError::UnsupportedFile(_))));
    }

    /// Dòng khó nằm giữa file thì Spark đọc nốt, không trùng và không sót dòng.
    #[test]
    fn gap_dong_kho_thi_spark_doc_not() {
        let source = source(b"{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n\xff\n{\"a\":5}\n");
        let size = source.data.len() as i64;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let rows = |values: Vec<i32>| {
            let column = Arc::new(Int32Array::from(values)) as ArrayRef;
            RecordBatch::try_new(Arc::clone(&schema), vec![column])
        };
        // Spark chỉ đọc từ batch có dòng khó, là dòng thứ ba
        let batches = vec![rows(vec![3, 4]), rows(vec![5])];
        let spark = RecordBatchIterator::new(batches, Arc::clone(&schema));
        let field = proto::ParquetField {
            name: "a".to_string(),
            ..Default::default()
        };
        let plan = proto::TextScan {
            file_columns: 1,
            format: Some(Format::Json(proto::JsonFormat {
                fields: vec![field],
                ..Default::default()
            })),
            ..Default::default()
        };
        let split = proto::FileSplit {
            file_size: size,
            length: size,
            ..Default::default()
        };
        let input = ScanInput {
            split,
            source: Arc::clone(&source) as Arc<dyn ByteSource>,
        };
        let spark = Some(Box::new(spark) as InputReader);
        let exec = TextScanExec::new(&plan, input, Arc::clone(&schema), 2, spark).unwrap();
        let stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
        let batches = stream.collect::<Vec<_>>().now_or_never().unwrap();
        let found: Vec<i32> = batches
            .iter()
            .flat_map(|batch| {
                let column = batch.as_ref().unwrap().column(0);
                column.as_primitive::<Int32Type>().values().to_vec()
            })
            .collect();
        assert_eq!(found, [1, 2, 3, 4, 5]);
        // Ký tự xuống dòng cuối dòng thứ hai
        assert_eq!(source.resumed.load(Ordering::Relaxed), 15);
    }

    #[test]
    fn huy_task_giua_chung() {
        let source = source(b"a\nb\n");
        let exec = open(Arc::clone(&source), 0, 4, "", 1).unwrap();
        let mut stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
        assert!(stream.next().now_or_never().unwrap().unwrap().is_ok());
        source.cancelled.store(true, Ordering::Relaxed);
        let error = stream.next().now_or_never().unwrap().unwrap().unwrap_err();
        assert_eq!(EngineError::from(error), EngineError::Cancelled);
    }
}
