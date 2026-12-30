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

//! Đọc một đoạn của file Parquet theo mục 10 của `HO_TRO.md`.
//!
//! Mỗi lần đọc đồng bộ một row group, chỉ các cột cần.

mod avro;
mod avro_calendar;
mod avro_exec;
mod bloom;
mod bzip2;
mod calendar;
mod csv;
mod decompress;
mod field_id;
mod multiline;
pub(crate) mod orc;
mod orc_exec;
mod pages;
mod prune;
mod schema;
mod text;
mod values;
mod variant;
mod verify;

use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use arrow::array::{new_null_array, ArrayRef, Int64Array, RecordBatch};
use arrow::datatypes::{FieldRef, Schema, SchemaRef};
use bytes::buf::Reader;
use bytes::{Buf, Bytes};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder, RowSelection,
    RowSelectionPolicy,
};
use parquet::arrow::ProjectionMask;
use parquet::basic::{Compression, Type as PhysicalType};
use parquet::errors::ParquetError;
use parquet::file::metadata::{
    ColumnChunkMetaData, FooterTail, ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData,
};
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::serialized_reader::SerializedPageReader;

pub use avro_exec::AvroScanExec;
pub(crate) use csv::CsvParser;
pub use orc_exec::OrcScanExec;
pub use text::{LineParser, ParsedLines, TextScanExec};

use crate::error::{EngineError, Result};
use crate::exec::{batch_with_rows, plan_properties};
use crate::proto;
use crate::types::literal_array;

/// Số byte cuối file đọc trước để lấy footer.
const FOOTER_PREFETCH: u64 = 64 * 1024;
/// Hai đoạn cách nhau ít hơn mức này được đọc bằng một lời gọi.
const MERGE_GAP: u64 = 1024 * 1024;
/// Kích thước ước lượng tối đa của một batch.
const BATCH_BYTES: u64 = 64 * 1024 * 1024;
/// Kích thước tối đa của các chuỗi trong một batch, kể cả khi dòng nào cũng là chuỗi dài nhất.
const LONGEST_BATCH_BYTES: usize = 256 * 1024 * 1024;
/// Gồm 4 byte đầu file, độ dài footer và 4 byte cuối file.
const MIN_FILE_SIZE: u64 = 12;

/// Nguồn byte của một file.
pub trait ByteSource: Send + Sync {
    /// Đọc đúng `buffer.len()` byte từ `offset`. Lỗi mang mô tả nguyên nhân.
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> std::result::Result<(), String>;

    /// Báo cho Spark đọc tiếp đoạn file từ dòng đứng ngay sau dòng chứa byte `offset`.
    fn resume_after(&self, _offset: u64) -> std::result::Result<(), String> {
        Err("nguồn này không giao lại được cho Spark".to_string())
    }

    /// Task đã bị huỷ thì việc đọc phải dừng.
    fn is_cancelled(&self) -> bool {
        false
    }
}

/// Phần việc của một lần chạy, không nằm trong kế hoạch.
pub struct ScanInput {
    pub split: proto::FileSplit,
    pub source: Arc<dyn ByteSource>,
}

struct ScanFile {
    source: Arc<dyn ByteSource>,
    path: String,
    size: u64,
}

impl ScanFile {
    fn error(&self, message: impl fmt::Display) -> EngineError {
        EngineError::File(format!("{}: {message}", self.path))
    }

    /// Đọc một đoạn nằm trọn trong file. Kiểm tra biên trước khi cấp phát.
    fn read(&self, offset: u64, length: u64) -> Result<Vec<u8>> {
        if offset.checked_add(length).is_none_or(|end| end > self.size) {
            return Err(self.error(format!("đoạn {offset}+{length} vượt file {}", self.size)));
        }
        let length = usize::try_from(length).map_err(|e| self.error(e))?;
        let mut buffer = Vec::new();
        buffer
            .try_reserve_exact(length)
            .map_err(|_| EngineError::OutOfMemory {
                requested: i64::try_from(length).unwrap_or(i64::MAX),
                granted: 0,
            })?;
        buffer.resize(length, 0);
        if length > 0 {
            self.source
                .read_at(offset, &mut buffer)
                .map_err(|e| self.error(e))?;
        }
        Ok(buffer)
    }

    /// Tải các đoạn [đầu, cuối), đoạn gần nhau được gộp lại.
    fn load(&self, ranges: Vec<(u64, u64)>) -> Result<Segments> {
        let parts = merge_ranges(ranges)
            .into_iter()
            .map(|(start, end)| {
                let data = self.read(start, end - start);
                data.map(|data| (start, Bytes::from(data)))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Segments {
            file_size: self.size,
            parts,
        })
    }

    /// Trả về phần thrift của footer.
    fn read_footer(&self) -> Result<Vec<u8>> {
        if self.size < MIN_FILE_SIZE {
            return Err(self.error("file quá ngắn để là Parquet"));
        }
        let prefetch = self.size.min(FOOTER_PREFETCH);
        let mut tail = self.read(self.size - prefetch, prefetch)?;
        let last = tail
            .last_chunk::<8>()
            .ok_or_else(|| self.error("thiếu phần cuối file"))?;
        let footer = FooterTail::try_new(last).map_err(|e| self.error(e))?;
        if footer.is_encrypted_footer() {
            return Err(EngineError::UnsupportedFile("file mã hoá".to_string()));
        }
        let length = footer.metadata_length() as u64;
        if length > self.size - MIN_FILE_SIZE {
            return Err(self.error(format!("độ dài footer {length} vượt file")));
        }
        let total = length + 8;
        if total > prefetch {
            let mut head = self.read(self.size - total, total - prefetch)?;
            head.append(&mut tail);
            tail = head;
        }
        tail.truncate(tail.len() - 8);
        let start = tail.len() - length as usize;
        tail.drain(..start);
        Ok(tail)
    }
}

/// Đổi panic của bộ giải mã trên dữ liệu hỏng thành lỗi thường.
fn guard<T, E: fmt::Display>(
    body: impl FnOnce() -> std::result::Result<T, E>,
) -> std::result::Result<T, String> {
    match catch_unwind(AssertUnwindSafe(body)) {
        Ok(result) => result.map_err(|e| e.to_string()),
        Err(_) => Err("bộ giải mã Parquet bị panic".to_string()),
    }
}

/// Các đoạn byte đã tải của một file, đóng vai cả file đối với crate parquet.
#[derive(Clone)]
struct Segments {
    file_size: u64,
    parts: Vec<(u64, Bytes)>,
}

impl Segments {
    /// Phần đã tải bắt đầu từ `start`.
    fn tail(&self, start: u64) -> parquet::errors::Result<Bytes> {
        self.parts
            .iter()
            .find(|(offset, data)| start >= *offset && start - *offset <= data.len() as u64)
            .map(|(offset, data)| data.slice((start - *offset) as usize..))
            .ok_or_else(|| ParquetError::EOF(format!("vị trí {start} nằm ngoài cột đã tải")))
    }
}

impl Length for Segments {
    fn len(&self) -> u64 {
        self.file_size
    }
}

impl ChunkReader for Segments {
    type T = Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(self.tail(start)?.reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let data = self.tail(start)?;
        if length > data.len() {
            return Err(ParquetError::EOF(format!(
                "cần {length} byte ở vị trí {start} nhưng chỉ có {}",
                data.len()
            )));
        }
        Ok(data.slice(..length))
    }
}

/// Nguồn của một cột đầu ra.
#[derive(Debug)]
enum Source {
    /// Vị trí trong batch đọc từ file và cách ghép thành kiểu của kế hoạch.
    Read(usize, schema::Shape),
    /// Cột không có trong file.
    Null,
    /// Cột phân vùng hoặc giá trị mặc định của cột thêm sau.
    Constant(proto::Literal),
    /// Số thứ tự dòng trong file.
    RowIndex,
}

/// Nguồn của cột không đọc từ file: số thứ tự dòng, giá trị mặc định hoặc null.
fn missing_source(plan: &proto::ParquetScan, fields: &[FieldRef], at: usize) -> Result<Source> {
    let field = fields
        .get(at)
        .ok_or_else(|| EngineError::internal("thiếu cột"))?;
    if field.name() == schema::ROW_INDEX {
        return Ok(Source::RowIndex);
    }
    let Some(value) = plan.fields.get(at).and_then(|f| f.missing_value.as_ref()) else {
        return Ok(Source::Null);
    };
    literal_array(value, field.data_type(), 1)?;
    Ok(Source::Constant(value.clone()))
}

/// Kết quả kiểm tra file lúc mở.
struct Scan {
    file: ScanFile,
    metadata: ArrowReaderMetadata,
    schema: SchemaRef,
    columns: Vec<Source>,
    /// Cột lá cần đọc, tăng dần và không trùng.
    leaves: Vec<usize>,
    /// Có cột lồng nhau thì không bỏ trang.
    nested: bool,
    /// Row group phải đọc, theo thứ tự trong file.
    groups: Vec<usize>,
    batch_size: usize,
    /// Số byte mỗi dòng không tính theo metadata của file.
    fixed_row_bytes: u64,
    /// Điều kiện dùng để bỏ trang.
    filters: Vec<pages::Filter>,
    /// Số đo `skipped_row_groups`, còn tăng khi đang đọc.
    skipped_groups: Count,
}

/// Row group thuộc đoạn chứa điểm giữa của nó, như `filterFileMetaDataByMidpoint` của parquet-mr.
fn midpoint(group: &RowGroupMetaData) -> i128 {
    let start = group.columns().first().map_or(0, |column| {
        let data = column.data_page_offset();
        column
            .dictionary_page_offset()
            .map_or(data, |dictionary| dictionary.min(data))
    });
    let total: i128 = group
        .columns()
        .iter()
        .map(|column| i128::from(column.compressed_size()))
        .sum();
    i128::from(start) + total / 2
}

/// Đoạn byte [đầu, cuối) của một cột trong một row group.
fn chunk_range(column: &ColumnChunkMetaData, file_size: u64) -> Option<(u64, u64)> {
    let start = u64::try_from(schema::chunk_start(column)).ok()?;
    let length = u64::try_from(column.compressed_size()).ok()?;
    let end = start.checked_add(length)?;
    (end <= file_size).then_some((start, end))
}

/// Gộp các đoạn chồng nhau hoặc nằm sát nhau.
fn merge_ranges(mut ranges: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    ranges.sort_unstable();
    let mut merged: Vec<(u64, u64)> = Vec::with_capacity(ranges.len());
    for (start, end) in ranges {
        match merged.last_mut() {
            Some(last) if start < last.1.saturating_add(MERGE_GAP) => last.1 = last.1.max(end),
            _ => merged.push((start, end)),
        }
    }
    merged
}

/// Số dòng của một batch để kích thước ước lượng không quá `BATCH_BYTES`, ít nhất một dòng.
fn rows_per_batch(max_rows: usize, bytes: u64, rows: u64, fixed: u64) -> usize {
    let per_row = bytes.div_ceil(rows.max(1)).saturating_add(fixed).max(1);
    usize::try_from(BATCH_BYTES / per_row)
        .unwrap_or(usize::MAX)
        .clamp(1, max_rows.max(1))
}

fn check_codec(column: &ColumnChunkMetaData) -> Result<()> {
    let codec = column.compression();
    let supported = matches!(
        codec,
        Compression::UNCOMPRESSED
            | Compression::SNAPPY
            | Compression::GZIP(_)
            | Compression::ZSTD(_)
            | Compression::LZ4_RAW
    );
    if !supported || column.file_path().is_some() {
        return Err(EngineError::UnsupportedFile(format!(
            "cột nén bằng {codec} hoặc nằm ở file khác"
        )));
    }
    Ok(())
}

/// Chặn metadata làm crate hoặc các phép tính bên dưới đi ra ngoài biên.
fn check_row_groups(file: &ScanFile, metadata: &ParquetMetaData) -> Result<()> {
    let columns = metadata.file_metadata().schema_descr().num_columns();
    let valid = metadata.row_groups().iter().all(|group| {
        group.num_columns() == columns
            && group.num_rows() >= 0
            && group.columns().iter().all(|c| c.compressed_size() >= 0)
    });
    if valid {
        Ok(())
    } else {
        Err(file.error("metadata của row group không hợp lệ"))
    }
}

impl Scan {
    /// Trả về kèm số row group bị bỏ nhờ thống kê.
    fn open(
        plan: &proto::ParquetScan,
        input: ScanInput,
        declared: SchemaRef,
        batch_size: usize,
    ) -> Result<(Self, usize)> {
        let ScanInput { split, source } = input;
        let (start, length, size) = match (
            u64::try_from(split.start),
            u64::try_from(split.length),
            u64::try_from(split.file_size),
        ) {
            (Ok(start), Ok(length), Ok(size))
                if start.checked_add(length).is_some_and(|end| end <= size) =>
            {
                (start, length, size)
            }
            _ => {
                return Err(EngineError::internal(format!(
                    "đoạn file không hợp lệ: {}+{} trên {}",
                    split.start, split.length, split.file_size
                )))
            }
        };
        let file = ScanFile {
            source,
            path: split.path,
            size,
        };
        let file_columns = plan.file_columns as usize;
        let fields = declared.fields();
        if fields.len().checked_sub(file_columns) != Some(split.partition_values.len()) {
            return Err(EngineError::internal(format!(
                "ParquetScan có {} cột, {file_columns} cột từ file, {} giá trị phân vùng",
                fields.len(),
                split.partition_values.len()
            )));
        }
        let mut fixed_row_bytes = 8 * fields.len() as u64;
        for value in plan.fields.iter().filter_map(|f| f.missing_value.as_ref()) {
            if let Some(proto::literal::Value::Bytes(bytes)) = &value.value {
                fixed_row_bytes += bytes.len() as u64;
            }
        }
        for (field, value) in fields
            .iter()
            .skip(file_columns)
            .zip(&split.partition_values)
        {
            literal_array(value, field.data_type(), 1)?;
            if let Some(proto::literal::Value::Bytes(bytes)) = &value.value {
                fixed_row_bytes += bytes.len() as u64;
            }
        }

        let footer = file.read_footer()?;
        let encrypted =
            verify::check_footer(&footer).ok_or_else(|| file.error("footer không hợp lệ"))?;
        let original =
            guard(|| ParquetMetaDataReader::decode_metadata(&footer)).map_err(|e| file.error(e))?;
        if encrypted {
            return Err(EngineError::UnsupportedFile("file mã hoá".to_string()));
        }
        schema::check_writer(original.file_metadata().created_by())?;
        check_row_groups(&file, &original)?;

        let descriptor = original.file_metadata().schema_descr();
        if plan.require_field_ids && !field_id::any_id(descriptor.root_schema()) {
            return Err(EngineError::UnsupportedFile(
                "file không có field ID".to_string(),
            ));
        }
        let file_fields = &fields[..file_columns];
        let mut mapping = schema::map_columns(
            descriptor,
            file_fields,
            &plan.fields,
            plan.case_sensitive,
            plan.widen,
        )?;
        let dates = calendar::prepare(&original, plan, &mut mapping, file_fields)?;
        let pruned = dates.prunable(plan);
        let plan: &proto::ParquetScan = &pruned;
        let mut roots: Vec<usize> = mapping.columns.iter().flatten().map(|c| c.root).collect();
        roots.sort_unstable();
        roots.dedup();
        let mut leaves: Vec<usize> = mapping.leaves.iter().map(|leaf| leaf.index).collect();
        leaves.dedup();
        let int96: Vec<usize> = leaves
            .iter()
            .copied()
            .filter(|&leaf| descriptor.column(leaf).physical_type() == PhysicalType::INT96)
            .collect();
        // Bỏ trang thì không còn biết số thứ tự của dòng
        let numbered = file_fields.iter().any(|f| f.name() == schema::ROW_INDEX);
        let nested = numbered
            || mapping
                .shapes
                .iter()
                .flatten()
                .any(|shape| !shape.is_flat());

        let filters = pages::filters(plan, &original, &mapping.columns, &leaves, &declared);

        // Đầu ra luôn nullable như các toán tử khác, nullable của kế hoạch chỉ để kiểm tra file.
        let nullable = fields
            .iter()
            .map(|field| field.as_ref().clone().with_nullable(true));
        let schema: SchemaRef = Arc::new(Schema::new(nullable.collect::<Vec<_>>()));

        let range = i128::from(start)..i128::from(start) + i128::from(length);
        let mut groups = Vec::new();
        let mut skipped = 0;
        for (index, group) in original.row_groups().iter().enumerate() {
            if !range.contains(&midpoint(group)) {
                continue;
            }
            for &leaf in &leaves {
                let column = group.column(leaf);
                check_codec(column)?;
                chunk_range(column, size).ok_or_else(|| file.error("cột nằm ngoài file"))?;
            }
            if Self::may_match(plan, &original, group, &mapping.columns, &schema)?
                && bloom::may_match(plan, &file, group, &mapping, &schema)?
            {
                groups.push(index);
            } else {
                skipped += 1;
            }
        }

        let metadata = guard(|| schema::reader_metadata(&footer, &original, &int96))
            .map_err(|e| file.error(e))?;
        let columns = mapping
            .columns
            .into_iter()
            .zip(mapping.shapes)
            .enumerate()
            .map(|(at, (column, shape))| match column.zip(shape) {
                Some((column, shape)) => roots
                    .binary_search(&column.root)
                    .map(|position| Source::Read(position, shape))
                    .map_err(|_| EngineError::internal("thiếu cột cần đọc")),
                None => missing_source(plan, file_fields, at),
            })
            .chain(
                split
                    .partition_values
                    .into_iter()
                    .map(|value| Ok(Source::Constant(value))),
            )
            .collect::<Result<Vec<_>>>()?;
        log::debug!(
            "mở {}: đọc {} row group, bỏ {skipped}",
            file.path,
            groups.len()
        );
        let scan = Self {
            file,
            metadata,
            schema,
            columns,
            leaves,
            nested,
            groups,
            batch_size,
            fixed_row_bytes,
            filters,
            skipped_groups: Count::new(),
        };
        dates.verify(&scan)?;
        Ok((scan, skipped))
    }

    fn may_match(
        plan: &proto::ParquetScan,
        metadata: &ParquetMetaData,
        group: &RowGroupMetaData,
        mapped: &[Option<schema::Column>],
        schema: &SchemaRef,
    ) -> Result<bool> {
        let orders = metadata.file_metadata().column_orders();
        let rows = group.num_rows().unsigned_abs();
        for predicate in &plan.predicates {
            let index = predicate.column as usize;
            let column = mapped.get(index).ok_or_else(|| {
                EngineError::internal(format!("điều kiện trỏ tới cột {index} không đọc từ file"))
            })?;
            let Some(column) = column else {
                continue;
            };
            let matched = prune::may_match(
                predicate,
                schema.field(index).data_type(),
                group.column(column.leaf).statistics(),
                orders.and_then(|orders| orders.get(column.leaf)).copied(),
                rows,
            );
            if !matched {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Tải các cột cần của một row group và tạo bộ giải mã.
    fn open_group(&self, index: usize) -> Result<GroupCursor> {
        let group = self.metadata.metadata().row_group(index);
        let rows = usize::try_from(group.num_rows()).map_err(|e| self.file.error(e))?;
        let bytes = self.leaves.iter().fold(0_u64, |total, &leaf| {
            let column = group.column(leaf);
            // Cột mã hoá từ điển giải nén ra lớn hơn nhiều so với kích thước trong file.
            let decoded = column.unencoded_byte_array_data_bytes().unwrap_or(0);
            // Mỗi phần tử của ARRAY và MAP còn tốn offset trong bộ nhớ.
            let offsets = if column.column_descr().max_rep_level() > 0 {
                column.num_values().max(0).saturating_mul(4)
            } else {
                0
            };
            let size = column.uncompressed_size().max(decoded).max(0);
            total.saturating_add(size.saturating_add(offsets) as u64)
        });
        let batch_rows = rows_per_batch(self.batch_size, bytes, rows as u64, self.fixed_row_bytes);
        // Tính cả các row group bị bỏ qua hoặc thuộc đoạn khác.
        let before = self.metadata.metadata().row_groups().iter().take(index);
        let next_row = before.fold(0_i64, |n, g| n.saturating_add(g.num_rows()));
        let mut cursor = GroupCursor {
            reader: None,
            remaining: rows,
            next_row,
            batch_rows,
        };
        if self.leaves.is_empty() || rows == 0 {
            return Ok(cursor);
        }
        let selected = if self.nested {
            None
        } else {
            pages::select(self, group, rows)?
        };
        match selected {
            None => cursor.reader = Some(self.reader(index, group, batch_rows)?),
            Some(selected) if selected.rows == 0 => {
                self.skipped_groups.add(1);
                cursor.remaining = 0;
            }
            Some(selected) => {
                cursor.remaining = selected.rows;
                // Metadata của phần đã chọn chỉ có một row group.
                cursor.reader = Some(self.decoder(
                    selected.segments,
                    selected.metadata,
                    0,
                    batch_rows,
                    Some(selected.selection),
                )?);
            }
        }
        Ok(cursor)
    }

    /// Tải trọn các cột cần của một row group.
    fn reader(
        &self,
        index: usize,
        group: &RowGroupMetaData,
        batch_rows: usize,
    ) -> Result<ParquetRecordBatchReader> {
        let ranges = self
            .leaves
            .iter()
            .map(|&leaf| chunk_range(group.column(leaf), self.file.size))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| self.file.error("cột nằm ngoài file"))?;
        let segments = self.file.load(ranges.clone())?;
        for (&leaf, &(start, end)) in self.leaves.iter().zip(&ranges) {
            usize::try_from(end - start)
                .ok()
                .and_then(|length| segments.get_bytes(start, length).ok())
                .and_then(|chunk| verify::check_pages(&chunk, group.column(leaf)))
                .ok_or_else(|| self.file.error("page header không hợp lệ"))?;
        }
        self.decoder(segments, self.metadata.clone(), index, batch_rows, None)
    }

    /// Tạo bộ giải mã trên các đoạn byte đã tải và đã kiểm tra.
    fn decoder(
        &self,
        segments: Segments,
        metadata: ArrowReaderMetadata,
        index: usize,
        batch_rows: usize,
        selection: Option<RowSelection>,
    ) -> Result<ParquetRecordBatchReader> {
        let longest = self.longest_values(&segments, metadata.metadata(), index, &selection)?;
        let batch_rows = batch_rows.min(LONGEST_BATCH_BYTES / longest.max(1)).max(1);
        let leaves = self.leaves.iter().copied();
        let mask = ProjectionMask::leaves(self.metadata.parquet_schema(), leaves);
        guard(|| {
            let mut builder =
                ParquetRecordBatchReaderBuilder::new_with_metadata(segments, metadata)
                    .with_row_groups(vec![index])
                    .with_projection(mask)
                    .with_batch_size(batch_rows);
            if let Some(selection) = selection {
                // Kiểu mask đọc cả dòng bị bỏ nên sẽ đòi trang chưa tải.
                builder = builder
                    .with_row_selection(selection)
                    .with_row_selection_policy(RowSelectionPolicy::Selectors);
            }
            builder.build()
        })
        .map_err(|e| self.file.error(e))
    }

    /// Tổng độ dài của giá trị dài nhất ở từng cột, đồng thời từ chối trang khai sai.
    fn longest_values(
        &self,
        segments: &Segments,
        metadata: &ParquetMetaData,
        index: usize,
        selection: &Option<RowSelection>,
    ) -> Result<usize> {
        let segments = Arc::new(segments.clone());
        let group = metadata.row_group(index);
        let rows = usize::try_from(group.num_rows()).map_err(|e| self.file.error(e))?;
        let offsets = metadata.offset_index().and_then(|groups| groups.get(index));
        let mut total = 0_usize;
        for &leaf in &self.leaves {
            let column = group.column(leaf);
            let locations = offsets
                .and_then(|columns| columns.get(leaf))
                .map(|index| index.page_locations.clone());
            let wanted: Option<Vec<bool>> =
                selection.as_ref().zip(locations.as_ref()).map(|(s, l)| {
                    let ranges = s.scan_ranges(l);
                    let starts = l.iter().map(|location| location.offset as u64);
                    starts
                        .map(|start| ranges.iter().any(|range| range.contains(&start)))
                        .collect()
                });
            let longest = guard(|| {
                let mut pages =
                    SerializedPageReader::new(Arc::clone(&segments), column, rows, locations)?;
                values::longest_value(&mut pages, column, wanted.as_deref())
            })
            .map_err(|e| self.file.error(e))?
            .ok_or_else(|| self.file.error("thân trang không hợp lệ"))?;
            // Cột lặp có nhiều giá trị mỗi dòng, lấy số trung bình.
            let per_row = if column.column_descr().max_rep_level() > 0 {
                let values = usize::try_from(column.num_values()).unwrap_or(0);
                values.div_ceil(rows.max(1)).max(1)
            } else {
                1
            };
            total = total.saturating_add(longest.saturating_mul(per_row));
        }
        Ok(total)
    }

    /// Ghép cột đọc được, cột thiếu và cột phân vùng thành batch đầu ra.
    fn assemble(&self, read: &[ArrayRef], first_row: i64, rows: usize) -> Result<RecordBatch> {
        let columns = self
            .schema
            .fields()
            .iter()
            .zip(&self.columns)
            .map(|(field, source)| match source {
                Source::Read(position, shape) => read
                    .get(*position)
                    .and_then(|array| schema::convert(array, field.data_type(), shape))
                    .ok_or_else(|| {
                        self.file
                            .error(format!("cột {} giải mã ra sai kiểu", field.name()))
                    }),
                Source::Null => Ok(new_null_array(field.data_type(), rows)),
                Source::RowIndex => {
                    let numbers = Int64Array::from_iter_values((first_row..).take(rows));
                    Ok(Arc::new(numbers) as ArrayRef)
                }
                Source::Constant(value) => literal_array(value, field.data_type(), rows),
            })
            .collect::<Result<Vec<_>>>()?;
        batch_with_rows(&self.schema, columns, rows)
    }
}

/// Trạng thái đọc của một row group.
struct GroupCursor {
    /// None khi không cột nào phải đọc từ file.
    reader: Option<ParquetRecordBatchReader>,
    /// Số dòng được chọn còn phải trả ra.
    remaining: usize,
    /// Số thứ tự trong file của dòng sắp trả ra, chỉ đúng khi không bỏ trang.
    next_row: i64,
    batch_rows: usize,
}

struct ScanCursor {
    scan: Arc<Scan>,
    next_group: usize,
    group: Option<GroupCursor>,
}

impl ScanCursor {
    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            // Filter có thể loại hết dòng nên task huỷ phải được phát hiện ngay trong vòng đọc.
            if self.scan.file.source.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            if let Some(group) = self.group.as_mut().filter(|group| group.remaining > 0) {
                let file = &self.scan.file;
                let (columns, rows) = match group.reader.as_mut() {
                    Some(reader) => {
                        let batch = guard(|| reader.next().transpose())
                            .map_err(|e| file.error(e))?
                            .filter(|b| b.num_rows() > 0 && b.num_rows() <= group.remaining)
                            .ok_or_else(|| file.error("số dòng khác metadata của row group"))?;
                        (batch.columns().to_vec(), batch.num_rows())
                    }
                    None => (Vec::new(), group.batch_rows.min(group.remaining)),
                };
                group.remaining -= rows;
                let first_row = group.next_row;
                group.next_row = first_row.saturating_add(rows as i64);
                return self.scan.assemble(&columns, first_row, rows).map(Some);
            }
            // Giải phóng row group cũ trước khi tải row group mới.
            self.group = None;
            let Some(&index) = self.scan.groups.get(self.next_group) else {
                return Ok(None);
            };
            self.next_group += 1;
            self.group = Some(self.scan.open_group(index)?);
        }
    }
}

/// Toán tử lá đọc đúng một đoạn file.
pub struct ParquetScanExec {
    scan: Arc<Scan>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl ParquetScanExec {
    /// `schema` gồm các cột đọc từ file rồi tới các cột phân vùng, nullable theo kế hoạch.
    pub fn new(
        plan: &proto::ParquetScan,
        input: ScanInput,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        let (mut scan, skipped) = Scan::open(plan, input, schema, batch_size)?;
        let metrics = ExecutionPlanMetricsSet::new();
        scan.skipped_groups = MetricBuilder::new(&metrics).counter("skipped_row_groups", 0);
        scan.skipped_groups.add(skipped);
        Ok(Self {
            properties: plan_properties(Arc::clone(&scan.schema)),
            scan: Arc::new(scan),
            metrics,
        })
    }
}

impl fmt::Debug for ParquetScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParquetScanExec")
            .field("path", &self.scan.file.path)
            .field("groups", &self.scan.groups)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for ParquetScanExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ParquetScanExec: path={}", self.scan.file.path)
    }
}

impl ExecutionPlan for ParquetScanExec {
    fn name(&self) -> &str {
        "ParquetScanExec"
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
            return Err(EngineError::internal("ParquetScanExec không nhận toán tử con").into());
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        if partition != 0 {
            let message = format!("ParquetScanExec không có partition {partition}");
            return Err(EngineError::internal(message).into());
        }
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let mut cursor = Some(ScanCursor {
            scan: Arc::clone(&self.scan),
            next_group: 0,
            group: None,
        });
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
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use arrow::array::builder::{Int32Builder, MapBuilder};
    use arrow::array::{
        make_array, Array, AsArray, BinaryArray, BooleanArray, Date32Array, Decimal128Array,
        Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, ListArray,
        StructArray, TimestampMicrosecondArray,
    };
    use arrow::buffer::{NullBuffer, OffsetBuffer};
    use arrow::compute::concat_batches;
    use arrow::datatypes::{DataType, Field, Fields, Int32Type, Schema, TimeUnit};
    use futures::{FutureExt, StreamExt};
    use parquet::arrow::ArrowWriter;
    use parquet::data_type::{
        BoolType, ByteArray, ByteArrayType, DataType as PhysicalDataType, DoubleType,
        FixedLenByteArray, FixedLenByteArrayType, FloatType, Int32Type as ParquetInt32,
        Int64Type as ParquetInt64, Int96, Int96Type,
    };
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    use super::*;
    use crate::proto::column_predicate::Op;
    use crate::proto::literal::Value;
    use crate::types::{list_type, map_type, relabel, struct_type};

    /// File trong bộ nhớ, chỉ cho đọc thành công `limit` lần.
    struct MemorySource {
        data: Vec<u8>,
        reads: AtomicUsize,
        limit: usize,
        cancelled: AtomicBool,
    }

    impl ByteSource for MemorySource {
        fn is_cancelled(&self) -> bool {
            self.cancelled.load(Ordering::Relaxed)
        }

        fn read_at(&self, offset: u64, buffer: &mut [u8]) -> std::result::Result<(), String> {
            if self.reads.fetch_add(1, Ordering::Relaxed) >= self.limit {
                return Err("mất kết nối".to_string());
            }
            let start = offset as usize;
            let data = self
                .data
                .get(start..start + buffer.len())
                .ok_or("đọc ngoài file")?;
            buffer.copy_from_slice(data);
            Ok(())
        }
    }

    fn split_of(size: usize) -> proto::FileSplit {
        proto::FileSplit {
            path: "test.parquet".to_string(),
            file_size: size as i64,
            start: 0,
            length: size as i64,
            partition_values: vec![],
            compression: 0,
        }
    }

    fn scan_of(file_columns: u32) -> proto::ParquetScan {
        proto::ParquetScan {
            file_columns,
            case_sensitive: true,
            predicates: vec![],
            trust_datetime: true,
            trust_int96: true,
            fields: vec![],
            ..Default::default()
        }
    }

    fn schema_of(fields: &[(&str, DataType)]) -> SchemaRef {
        let fields: Vec<Field> = fields
            .iter()
            .map(|(name, data_type)| Field::new(*name, data_type.clone(), true))
            .collect();
        Arc::new(Schema::new(fields))
    }

    fn open_with(
        data: Vec<u8>,
        plan: &proto::ParquetScan,
        split: proto::FileSplit,
        schema: SchemaRef,
        batch_size: usize,
        limit: usize,
    ) -> Result<ParquetScanExec> {
        let source = Arc::new(MemorySource {
            data,
            reads: AtomicUsize::new(0),
            limit,
            cancelled: AtomicBool::new(false),
        });
        let input = ScanInput { split, source };
        ParquetScanExec::new(plan, input, schema, batch_size)
    }

    fn open(data: &[u8], plan: &proto::ParquetScan, schema: SchemaRef) -> Result<ParquetScanExec> {
        let split = split_of(data.len());
        open_with(data.to_vec(), plan, split, schema, 4096, usize::MAX)
    }

    fn batches(exec: &ParquetScanExec) -> Result<Vec<RecordBatch>> {
        let stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
        stream
            .collect::<Vec<_>>()
            .now_or_never()
            .unwrap()
            .into_iter()
            .map(|item| item.map_err(EngineError::from))
            .collect()
    }

    fn read(data: &[u8], fields: &[(&str, DataType)]) -> Result<Vec<RecordBatch>> {
        let plan = scan_of(fields.len() as u32);
        batches(&open(data, &plan, schema_of(fields))?)
    }

    fn row_counts(batches: &[RecordBatch]) -> Vec<usize> {
        batches.iter().map(RecordBatch::num_rows).collect()
    }

    fn ints(batches: &[RecordBatch]) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
            .collect()
    }

    fn batch_of(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let columns = columns.into_iter().map(|(name, array)| (name, array, true));
        RecordBatch::try_from_iter_with_nullable(columns).unwrap()
    }

    fn write(batch: &RecordBatch, properties: WriterProperties) -> Vec<u8> {
        let mut data = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut data, batch.schema(), Some(properties)).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        data
    }

    fn groups_of(rows: usize) -> WriterProperties {
        WriterProperties::builder()
            .set_max_row_group_row_count(Some(rows))
            .build()
    }

    fn int_column(values: Vec<i32>) -> RecordBatch {
        batch_of(vec![("a", Arc::new(Int32Array::from(values)))])
    }

    /// File một cột với kiểu vật lý và chú thích tuỳ ý.
    fn one_column<T: PhysicalDataType>(declaration: &str, values: &[T::T]) -> Vec<u8> {
        let message = format!("message m {{ optional {declaration}; }}");
        let schema = Arc::new(parse_message_type(&message).unwrap());
        let properties = Arc::new(WriterProperties::builder().build());
        let mut data = Vec::new();
        let mut writer = SerializedFileWriter::new(&mut data, schema, properties).unwrap();
        let mut group = writer.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let levels = vec![1_i16; values.len()];
        column
            .typed::<T>()
            .write_batch(values, Some(&levels), None)
            .unwrap();
        column.close().unwrap();
        group.close().unwrap();
        writer.close().unwrap();
        data
    }

    fn accepts<T: PhysicalDataType>(declaration: &str, values: &[T::T], expected: ArrayRef) {
        let data = one_column::<T>(declaration, values);
        let output = read(&data, &[("c", expected.data_type().clone())]).unwrap();
        assert_eq!(
            output[0].column(0).as_ref(),
            expected.as_ref(),
            "{declaration}"
        );
    }

    fn rejects<T: PhysicalDataType>(declaration: &str, values: &[T::T], target: DataType) {
        let data = one_column::<T>(declaration, values);
        let result = read(&data, &[("c", target.clone())]);
        assert!(
            matches!(result, Err(EngineError::UnsupportedFile(_))),
            "{declaration} sang {target}"
        );
    }

    #[test]
    fn so_nguyen_so_thuc_va_boolean() {
        let narrow = [1, 300, -129];
        accepts::<BoolType>(
            "boolean c",
            &[true],
            Arc::new(BooleanArray::from(vec![true])),
        );
        accepts::<ParquetInt32>(
            "int32 c",
            &narrow,
            Arc::new(Int8Array::from(vec![1, 44, 127])),
        );
        let shorts = Int16Array::from(vec![1, 300, -129]);
        accepts::<ParquetInt32>("int32 c (INTEGER(16,true))", &narrow, Arc::new(shorts));
        let values = Int32Array::from(narrow.to_vec());
        accepts::<ParquetInt32>("int32 c (INT_32)", &narrow, Arc::new(values));
        let longs = Int64Array::from(vec![i64::MIN]);
        accepts::<ParquetInt64>("int64 c", &[i64::MIN], Arc::new(longs.clone()));
        accepts::<ParquetInt64>("int64 c (INTEGER(64,true))", &[i64::MIN], Arc::new(longs));
        let floats = Arc::new(Float32Array::from(vec![-0.0]));
        accepts::<FloatType>("float c", &[-0.0], floats);
        let doubles = Arc::new(Float64Array::from(vec![f64::MAX]));
        accepts::<DoubleType>("double c", &[f64::MAX], doubles);
    }

    #[test]
    fn chuoi_khong_bi_kiem_tra_utf8() {
        let values = [ByteArray::from(vec![0xff_u8, 0xc3])];
        let expected: ArrayRef = Arc::new(BinaryArray::from(vec![&[0xff_u8, 0xc3][..]]));
        for declaration in ["binary c (UTF8)", "binary c", "binary c (JSON)"] {
            accepts::<ByteArrayType>(declaration, &values, Arc::clone(&expected));
        }
    }

    #[test]
    fn chuoi_dai_lap_lai_khong_lam_batch_qua_lon() {
        // Một mục từ điển 32 MiB dùng cho mọi dòng, kích thước trong file không lộ ra điều đó.
        let text = vec![b'x'; LONGEST_BATCH_BYTES / 8];
        let column = BinaryArray::from(vec![text.as_slice(); 9]);
        let properties = WriterProperties::builder()
            .set_dictionary_page_size_limit(LONGEST_BATCH_BYTES)
            .set_compression(Compression::SNAPPY)
            .set_statistics_enabled(EnabledStatistics::None)
            .build();
        let data = write(&batch_of(vec![("s", Arc::new(column))]), properties);
        let exec = open(&data, &scan_of(1), schema_of(&[("s", DataType::Binary)])).unwrap();
        let mut stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().now_or_never().unwrap() {
            rows.push(batch.unwrap().num_rows());
        }
        assert_eq!(rows, [8, 1]);
    }

    #[test]
    fn ngay_va_gio() {
        let date = Arc::new(Date32Array::from(vec![-1]));
        accepts::<ParquetInt32>("int32 c (DATE)", &[-1], date);
        let utc = TimestampMicrosecondArray::from(vec![5]).with_timezone("UTC");
        let utc: ArrayRef = Arc::new(utc);
        let local: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![5]));
        let declaration = "int64 c (TIMESTAMP(MICROS,true))";
        accepts::<ParquetInt64>(declaration, &[5], Arc::clone(&utc));
        accepts::<ParquetInt64>("int64 c (TIMESTAMP_MICROS)", &[5], utc);
        accepts::<ParquetInt64>("int64 c (TIMESTAMP(MICROS,false))", &[5], local);

        let mut value = Int96::new();
        // Ngày Julian 2440589 là 1970-01-02, cộng thêm 1000 nano giây.
        value.set_data(1000, 0, 2_440_589);
        let expected = TimestampMicrosecondArray::from(vec![86_400_000_001]);
        accepts::<Int96Type>("int96 c", &[value], Arc::new(expected.with_timezone("UTC")));
    }

    #[test]
    fn decimal_theo_kieu_vat_ly() {
        let decimal = |precision| {
            let array = Decimal128Array::from(vec![48]);
            Arc::new(array.with_precision_and_scale(precision, 2).unwrap()) as ArrayRef
        };
        accepts::<ParquetInt32>("int32 c (DECIMAL(9,2))", &[48], decimal(9));
        accepts::<ParquetInt64>("int64 c (DECIMAL(18,2))", &[48], decimal(18));
        let bytes = [ByteArray::from(vec![48_u8])];
        rejects::<ByteArrayType>(
            "binary c (DECIMAL(20,2))",
            &bytes,
            DataType::Decimal128(20, 2),
        );
        let fixed = [FixedLenByteArray::from(vec![0_u8, 0, 0, 48])];
        let declaration = "fixed_len_byte_array(4) c (DECIMAL(9,2))";
        accepts::<FixedLenByteArrayType>(declaration, &fixed, decimal(9));
    }

    #[test]
    fn cap_kieu_ngoai_bang_bi_tu_choi() {
        let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let local = DataType::Timestamp(TimeUnit::Microsecond, None);
        rejects::<ParquetInt32>("int32 c", &[1], DataType::Int64);
        rejects::<ParquetInt32>("int32 c", &[1], DataType::Date32);
        rejects::<ParquetInt32>("int32 c (DATE)", &[1], DataType::Int32);
        rejects::<ParquetInt32>("int32 c (INTEGER(32,false))", &[1], DataType::Int32);
        rejects::<ParquetInt32>("int32 c (DECIMAL(9,2))", &[1], DataType::Int32);
        rejects::<ParquetInt32>("int32 c (DECIMAL(9,2))", &[1], DataType::Decimal128(9, 3));
        rejects::<ParquetInt64>("int64 c", &[1], utc.clone());
        rejects::<ParquetInt64>("int64 c (TIMESTAMP(NANOS,true))", &[1], utc.clone());
        rejects::<ParquetInt64>("int64 c (TIMESTAMP(MICROS,false))", &[1], utc);
        rejects::<ParquetInt64>("int64 c (TIMESTAMP(MICROS,true))", &[1], local.clone());
        rejects::<Int96Type>("int96 c", &[Int96::new()], local);
        rejects::<FloatType>("float c", &[1.0], DataType::Float64);
        let bytes = [ByteArray::from(vec![1_u8])];
        rejects::<ByteArrayType>("binary c (DECIMAL(9,2))", &bytes, DataType::Binary);
    }

    #[test]
    fn null_duoc_giu_nguyen() {
        let batch = batch_of(vec![
            (
                "a",
                Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])),
            ),
            (
                "b",
                Arc::new(BinaryArray::from(vec![None, Some(&b""[..]), None])),
            ),
        ]);
        let data = write(&batch, WriterProperties::builder().build());
        let fields = [("a", DataType::Int32), ("b", DataType::Binary)];
        assert_eq!(read(&data, &fields).unwrap(), [batch]);
    }

    #[test]
    fn cot_thieu_cot_phan_vung_va_khong_cot_nao_tu_file() {
        let data = write(&int_column(vec![1, 2, 3]), groups_of(2));
        let schema = schema_of(&[
            ("moi", DataType::Int64),
            ("a", DataType::Int32),
            ("p", DataType::Binary),
        ]);
        let mut split = split_of(data.len());
        split.partition_values = vec![proto::Literal {
            value: Some(Value::Bytes(b"x".to_vec())),
        }];
        let exec = open_with(data.clone(), &scan_of(2), split, schema, 10, usize::MAX).unwrap();
        let output = batches(&exec).unwrap();
        assert_eq!(row_counts(&output), [2, 1]);
        assert_eq!(output[0].column(0).null_count(), 2);
        assert_eq!(
            output[1].column(1).as_primitive::<Int32Type>().values(),
            &[3]
        );
        assert_eq!(output[1].column(2).as_binary::<i32>().value(0), b"x");

        let empty = read(&data, &[]).unwrap();
        assert_eq!(row_counts(&empty), [2, 1]);
        let missing = read(&data, &[("moi", DataType::Int64)]).unwrap();
        assert_eq!(row_counts(&missing), [2, 1]);
    }

    #[test]
    fn hoa_thuong_va_trung_ten() {
        let one: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        let two: ArrayRef = Arc::new(Int32Array::from(vec![2]));
        let data = write(
            &batch_of(vec![("Ab", one), ("aB", two)]),
            WriterProperties::builder().build(),
        );
        let schema = schema_of(&[("aB", DataType::Int32)]);
        let exact = open(&data, &scan_of(1), Arc::clone(&schema)).unwrap();
        assert_eq!(ints(&batches(&exact).unwrap()), [2]);
        let mut plan = scan_of(1);
        plan.case_sensitive = false;
        assert!(matches!(
            open(&data, &plan, schema),
            Err(EngineError::UnsupportedFile(_))
        ));
        let data = write(&int_column(vec![7]), WriterProperties::builder().build());
        let upper = open(&data, &plan, schema_of(&[("A", DataType::Int32)])).unwrap();
        assert_eq!(ints(&batches(&upper).unwrap()), [7]);
    }

    #[test]
    fn cot_long_nhau_chi_bi_tu_choi_khi_can_doc() {
        let child: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        let field = Arc::new(Field::new("x", DataType::Int32, true));
        let nested: ArrayRef = Arc::new(StructArray::from(vec![(field, child)]));
        let plain: ArrayRef = Arc::new(Int32Array::from(vec![9]));
        let data = write(
            &batch_of(vec![("s", nested), ("a", plain)]),
            WriterProperties::builder().build(),
        );
        assert_eq!(ints(&read(&data, &[("a", DataType::Int32)]).unwrap()), [9]);
        assert!(matches!(
            read(&data, &[("s", DataType::Int32)]),
            Err(EngineError::UnsupportedFile(_))
        ));
    }

    fn name(name: &str, children: Vec<proto::ParquetField>) -> proto::ParquetField {
        proto::ParquetField {
            name: name.to_string(),
            children,
            ..Default::default()
        }
    }

    fn leaf(text: &str) -> proto::ParquetField {
        name(text, vec![])
    }

    /// Đọc các cột lồng nhau, `names` cho biết tên trường con.
    fn read_nested(
        data: &[u8],
        fields: &[(&str, DataType)],
        names: Vec<proto::ParquetField>,
    ) -> Result<RecordBatch> {
        let mut plan = scan_of(fields.len() as u32);
        plan.fields = names;
        let schema = schema_of(fields);
        let output = batches(&open(data, &plan, Arc::clone(&schema))?)?;
        Ok(concat_batches(&schema, &output).unwrap())
    }

    fn renamed(array: &ArrayRef, target: &DataType) -> ArrayRef {
        make_array(relabel(array.to_data(), target).unwrap())
    }

    fn struct_of(columns: Vec<(&str, ArrayRef)>, valid: Vec<bool>) -> ArrayRef {
        let fields: Fields = columns
            .iter()
            .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
            .collect();
        let arrays = columns.into_iter().map(|(_, array)| array).collect();
        let nulls = Some(NullBuffer::from(valid));
        Arc::new(StructArray::try_new(fields, arrays, nulls).unwrap())
    }

    fn int_lists(rows: Vec<Option<Vec<Option<i32>>>>) -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(rows))
    }

    /// Bốn dòng gồm struct null, struct toàn null, mảng null, rỗng và phần tử null.
    fn nested_sample() -> RecordBatch {
        let numbers: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, None, Some(4)]));
        let lists = int_lists(vec![
            Some(vec![Some(1), None]),
            None,
            Some(vec![]),
            Some(vec![Some(3)]),
        ]);
        let record = struct_of(
            vec![("x", numbers), ("y", Arc::clone(&lists))],
            vec![true, false, true, true],
        );
        let mut map = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
        map.keys().append_value(1);
        map.values().append_null();
        map.keys().append_value(2);
        map.values().append_value(20);
        map.append(true).unwrap();
        map.append(false).unwrap();
        map.append(true).unwrap();
        map.keys().append_value(3);
        map.values().append_value(30);
        map.append(true).unwrap();
        // Ba lớp: mảng của struct chứa mảng.
        let inner = struct_of(vec![("z", lists.clone())], vec![true, true, false, true]);
        let element = Field::new("element", inner.data_type().clone(), true);
        let offsets = OffsetBuffer::new(vec![0, 2, 2, 3, 4].into());
        let nulls = Some(NullBuffer::from(vec![true, false, true, true]));
        let deep = ListArray::try_new(Arc::new(element), offsets, inner, nulls).unwrap();
        batch_of(vec![
            ("s", record),
            ("l", lists),
            ("m", Arc::new(map.finish())),
            ("d", Arc::new(deep)),
        ])
    }

    fn sample_fields() -> Vec<(&'static str, DataType)> {
        let ints = || list_type(DataType::Int32);
        let inner = struct_type(vec![ints()]);
        vec![
            ("s", struct_type(vec![DataType::Int32, ints()])),
            ("l", ints()),
            ("m", map_type(DataType::Int32, DataType::Int32)),
            ("d", list_type(inner)),
        ]
    }

    fn sample_names() -> Vec<proto::ParquetField> {
        let list = |text: &str| name(text, vec![leaf("element")]);
        let inner = name("element", vec![list("z")]);
        vec![
            name("s", vec![leaf("x"), list("y")]),
            list("l"),
            name("m", vec![leaf("key"), leaf("value")]),
            name("d", vec![inner]),
        ]
    }

    /// Lặp mẫu nhiều lần để có nhiều trang và row group.
    fn repeated(batch: &RecordBatch, times: usize) -> RecordBatch {
        concat_batches(&batch.schema(), &vec![batch.clone(); times]).unwrap()
    }

    fn check_sample(batch: &RecordBatch, data: &[u8]) {
        let fields = sample_fields();
        let output = read_nested(data, &fields, sample_names()).unwrap();
        assert_eq!(output.num_rows(), batch.num_rows());
        for (index, (_, data_type)) in fields.iter().enumerate() {
            let expected = renamed(batch.column(index), data_type);
            assert_eq!(output.column(index).as_ref(), expected.as_ref(), "{index}");
        }
    }

    #[test]
    fn cot_long_nhau_qua_cac_loai_trang_va_row_group() {
        let batch = repeated(&nested_sample(), 500);
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for dictionary in [true, false] {
                let properties = WriterProperties::builder()
                    .set_writer_version(version)
                    .set_dictionary_enabled(dictionary)
                    .set_compression(Compression::SNAPPY)
                    .set_data_page_row_count_limit(100)
                    .set_write_batch_size(100)
                    .set_max_row_group_row_count(Some(700))
                    .build();
                check_sample(&batch, &write(&batch, properties));
            }
        }
    }

    #[test]
    fn struct_tia_truong_va_khac_thu_tu() {
        let ints = |values: Vec<i32>| Arc::new(Int32Array::from(values)) as ArrayRef;
        let record = struct_of(
            vec![
                ("a", ints(vec![1, 2])),
                ("b", ints(vec![3, 4])),
                ("c", ints(vec![5, 6])),
            ],
            vec![true, false],
        );
        let data = write(&batch_of(vec![("s", record)]), groups_of(10));
        let target = struct_type(vec![DataType::Int32, DataType::Int32]);
        let names = vec![name("s", vec![leaf("c"), leaf("a")])];
        let output = read_nested(&data, &[("s", target.clone())], names).unwrap();
        let expected = struct_of(
            vec![("c0", ints(vec![5, 6])), ("c1", ints(vec![1, 2]))],
            vec![true, false],
        );
        assert_eq!(output.column(0).as_ref(), expected.as_ref());

        let names = vec![name("s", vec![leaf("khac"), leaf("moi")])];
        let missing = read_nested(&data, &[("s", target)], names);
        assert!(matches!(missing, Err(EngineError::UnsupportedFile(_))));
    }

    /// Ghi một nhóm chỉ có một cột lá với level cho trước.
    fn one_leaf<T: PhysicalDataType>(
        declaration: &str,
        values: &[T::T],
        def: &[i16],
        rep: Option<&[i16]>,
    ) -> Vec<u8> {
        let message = format!("message m {{ {declaration} }}");
        let schema = Arc::new(parse_message_type(&message).unwrap());
        let properties = Arc::new(WriterProperties::builder().build());
        let mut data = Vec::new();
        let mut writer = SerializedFileWriter::new(&mut data, schema, properties).unwrap();
        let mut group = writer.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        column
            .typed::<T>()
            .write_batch(values, Some(def), rep)
            .unwrap();
        column.close().unwrap();
        group.close().unwrap();
        writer.close().unwrap();
        data
    }

    /// Dạng hai lớp của `ParquetSchemaSuite`, phần tử không null.
    #[test]
    fn mang_hai_lop_kieu_cu() {
        let data = one_leaf::<ParquetInt32>(
            "optional group l (LIST) { repeated int32 array; }",
            &[1, 2],
            &[2, 2, 0, 1],
            Some(&[0, 1, 0, 0]),
        );
        let names = vec![name("l", vec![leaf("element")])];
        let target = list_type(DataType::Int32);
        let output = read_nested(&data, &[("l", target.clone())], names).unwrap();
        let expected = int_lists(vec![Some(vec![Some(1), Some(2)]), None, Some(vec![])]);
        let expected = renamed(&expected, &target);
        assert_eq!(output.column(0).as_ref(), expected.as_ref());
    }

    #[test]
    fn int96_trong_struct() {
        let mut value = Int96::new();
        value.set_data(1000, 0, 2_440_589);
        let data = one_leaf::<Int96Type>(
            "optional group s { optional int96 t; }",
            &[value],
            &[2],
            None,
        );
        let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let fields = [("s", struct_type(vec![utc]))];
        let names = vec![name("s", vec![leaf("t")])];
        let output = read_nested(&data, &fields, names).unwrap();
        let time = output.column(0).as_struct().column(0);
        let expected = TimestampMicrosecondArray::from(vec![86_400_000_001]);
        let expected: ArrayRef = Arc::new(expected.with_timezone("UTC"));
        assert_eq!(time.as_ref(), expected.as_ref());
    }

    #[test]
    fn lich_cu_trong_struct() {
        let date: ArrayRef = Arc::new(Date32Array::from(vec![1]));
        let number: ArrayRef = Arc::new(Int32Array::from(vec![2]));
        let record = struct_of(vec![("d", date), ("a", number)], vec![true]);
        let version = KeyValue::new("org.apache.spark.version".to_string(), "2.4.0".to_string());
        let properties = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![version]))
            .build();
        let data = write(&batch_of(vec![("s", record)]), properties);
        let read_field = |child: &str, data_type: DataType| {
            let names = vec![name("s", vec![leaf(child)])];
            read_nested(&data, &[("s", struct_type(vec![data_type]))], names)
        };
        assert!(read_field("a", DataType::Int32).is_ok());
        assert!(matches!(
            read_field("d", DataType::Date32),
            Err(EngineError::UnsupportedFile(_))
        ));
    }

    #[test]
    fn file_long_nhau_hong_khong_gay_panic() {
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            let properties = WriterProperties::builder()
                .set_writer_version(version)
                .build();
            let data = write(&nested_sample(), properties);
            let fields = sample_fields();
            for at in 0..data.len() {
                // Kết quả đúng hay lỗi đều được, chỉ không được panic.
                let cut = read_nested(&data[..at], &fields, sample_names());
                assert!(cut.is_err(), "cắt ở {at}");
                for mask in [0x01, 0xff] {
                    let mut broken = data.clone();
                    broken[at] ^= mask;
                    let mut plan = scan_of(4);
                    plan.fields = sample_names();
                    if let Ok(exec) = open(&broken, &plan, schema_of(&fields)) {
                        drop(batches(&exec));
                    }
                }
            }
        }
    }

    #[test]
    fn moi_diem_cat_khong_trung_khong_sot_dong() {
        let data = write(&int_column((0..15).collect()), groups_of(3));
        let size = data.len() as i64;
        for cut in 0..=size {
            let mut rows = Vec::new();
            for (start, length) in [(0, cut), (cut, size - cut)] {
                let mut split = split_of(data.len());
                split.start = start;
                split.length = length;
                let schema = schema_of(&[("a", DataType::Int32)]);
                let exec =
                    open_with(data.clone(), &scan_of(1), split, schema, 100, usize::MAX).unwrap();
                rows.extend(ints(&batches(&exec).unwrap()));
            }
            assert_eq!(rows, (0..15).collect::<Vec<_>>(), "cắt ở {cut}");
        }
    }

    fn predicate(op: Op, values: Vec<Value>) -> proto::ColumnPredicate {
        proto::ColumnPredicate {
            column: 0,
            op: op.into(),
            values: values
                .into_iter()
                .map(|value| proto::Literal { value: Some(value) })
                .collect(),
        }
    }

    /// Số row group bị bỏ và số dòng đọc được.
    fn pruned(data: &[u8], data_type: DataType, op: Op, values: Vec<Value>) -> (usize, usize) {
        let mut plan = scan_of(1);
        plan.predicates = vec![predicate(op, values)];
        let exec = open(data, &plan, schema_of(&[("a", data_type)])).unwrap();
        let skipped = exec
            .metrics()
            .unwrap()
            .sum_by_name("skipped_row_groups")
            .map_or(0, |value| value.as_usize());
        (skipped, row_counts(&batches(&exec).unwrap()).iter().sum())
    }

    #[test]
    fn bo_row_group_theo_thong_ke() {
        let data = write(&int_column((0..30).collect()), groups_of(10));
        let check = |op, values: &[i64]| {
            let values = values.iter().map(|&v| Value::Integral(v)).collect();
            pruned(&data, DataType::Int32, op, values)
        };
        assert_eq!(check(Op::Equal, &[15]), (2, 10));
        assert_eq!(check(Op::LessThan, &[10]), (2, 10));
        assert_eq!(check(Op::LessThanOrEqual, &[10]), (1, 20));
        assert_eq!(check(Op::GreaterThan, &[29]), (3, 0));
        assert_eq!(check(Op::GreaterThanOrEqual, &[29]), (2, 10));
        assert_eq!(check(Op::In, &[1, 25]), (1, 20));
        assert_eq!(check(Op::IsNotNull, &[]), (0, 30));
        assert_eq!(check(Op::Equal, &[i64::MAX]), (3, 0));
    }

    #[test]
    fn bo_row_group_theo_chuoi() {
        let values: Vec<String> = (0..30).map(|i| format!("k{i:02}")).collect();
        let values: Vec<&[u8]> = values.iter().map(String::as_bytes).collect();
        let column: ArrayRef = Arc::new(BinaryArray::from(values));
        let data = write(&batch_of(vec![("a", column)]), groups_of(10));
        let wanted = vec![Value::Bytes(b"k15".to_vec())];
        assert_eq!(pruned(&data, DataType::Binary, Op::Equal, wanted), (2, 10));
    }

    #[test]
    fn row_group_phai_giu_khi_khong_chac_chan() {
        let properties = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::None)
            .set_max_row_group_row_count(Some(10))
            .build();
        let data = write(&int_column((0..30).collect()), properties);
        let value = vec![Value::Integral(100)];
        assert_eq!(pruned(&data, DataType::Int32, Op::Equal, value), (0, 30));

        // 300 đọc thành TINYINT là 44, nên thống kê [300, 301] không dùng được.
        let data = write(&int_column(vec![300, 301]), groups_of(10));
        let value = vec![Value::Integral(44)];
        assert_eq!(pruned(&data, DataType::Int8, Op::Equal, value), (0, 2));
    }

    #[test]
    fn row_group_toan_null_bi_bo() {
        let column: ArrayRef = Arc::new(Int32Array::from(vec![None, None]));
        let data = write(&batch_of(vec![("a", column)]), groups_of(10));
        let result = pruned(&data, DataType::Int32, Op::IsNotNull, vec![]);
        assert_eq!(result, (1, 0));
    }

    #[test]
    fn read_file_loi_luc_mo_va_giua_chung() {
        let data = write(&int_column(vec![1, 2]), groups_of(10));
        let schema = schema_of(&[("a", DataType::Int32)]);
        let split = split_of(data.len());
        let result = open_with(
            data.clone(),
            &scan_of(1),
            split.clone(),
            schema.clone(),
            10,
            0,
        );
        assert!(matches!(result, Err(EngineError::File(m)) if m.contains("mất kết nối")));
        // Lần đọc đầu lấy footer, lần thứ hai lấy dữ liệu.
        let exec = open_with(data, &scan_of(1), split, schema, 10, 1).unwrap();
        assert!(matches!(batches(&exec), Err(EngineError::File(_))));
    }

    #[test]
    fn footer_hong_va_file_ma_hoa() {
        let data = write(&int_column(vec![1]), groups_of(10));
        let fields = [("a", DataType::Int32)];
        let mut huge = data.clone();
        let at = huge.len() - 8;
        huge[at..at + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        for broken in [
            data[..data.len() - 1].to_vec(),
            b"PAR1".to_vec(),
            vec![0; 100],
            huge,
        ] {
            assert!(matches!(read(&broken, &fields), Err(EngineError::File(_))));
        }
        let mut encrypted = data;
        let at = encrypted.len() - 4;
        encrypted[at..].copy_from_slice(b"PARE");
        assert!(matches!(
            read(&encrypted, &fields),
            Err(EngineError::UnsupportedFile(_))
        ));
    }

    #[test]
    fn doan_file_am_hoac_vuot_file_bi_tu_choi() {
        let data = write(&int_column(vec![1]), groups_of(10));
        let size = data.len() as i64;
        for (file_size, start, length) in [(-1, 0, 0), (size, -1, 1), (size, 1, size)] {
            let mut split = split_of(data.len());
            split.file_size = file_size;
            split.start = start;
            split.length = length;
            let schema = schema_of(&[("a", DataType::Int32)]);
            let result = open_with(data.clone(), &scan_of(1), split, schema, 10, usize::MAX);
            assert!(matches!(result, Err(EngineError::Internal(_))));
        }
    }

    #[test]
    fn codec_duoc_ho_tro_va_khong_ho_tro() {
        let batch = int_column((0..100).collect());
        let written = |codec| {
            let properties = WriterProperties::builder().set_compression(codec).build();
            read(&write(&batch, properties), &[("a", DataType::Int32)])
        };
        for codec in [
            Compression::SNAPPY,
            Compression::GZIP(Default::default()),
            Compression::ZSTD(Default::default()),
            Compression::LZ4_RAW,
        ] {
            assert_eq!(ints(&written(codec).unwrap()), (0..100).collect::<Vec<_>>());
        }
        assert!(matches!(
            written(Compression::LZ4),
            Err(EngineError::UnsupportedFile(_))
        ));
    }

    #[test]
    fn batch_size_la_tran() {
        let data = write(&int_column((0..10).collect()), groups_of(100));
        let schema = schema_of(&[("a", DataType::Int32)]);
        let split = split_of(data.len());
        let exec = open_with(data, &scan_of(1), split, schema, 4, usize::MAX).unwrap();
        assert_eq!(row_counts(&batches(&exec).unwrap()), [4, 4, 2]);
    }

    #[test]
    fn batch_tu_giam_khi_chuoi_lon() {
        let large = vec![b'x'; 1 << 20];
        let column: ArrayRef = Arc::new(BinaryArray::from(vec![large.as_slice(); 70]));
        let properties = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::None)
            .build();
        let data = write(&batch_of(vec![("a", column)]), properties);
        let counts = row_counts(&read(&data, &[("a", DataType::Binary)]).unwrap());
        assert!(counts.len() > 1 && counts.iter().all(|&rows| rows < 64));
        assert_eq!(counts.iter().sum::<usize>(), 70);

        assert_eq!(rows_per_batch(4096, 0, 0, 0), 4096);
        assert_eq!(rows_per_batch(4096, BATCH_BYTES, 64, 0), 64);
        assert_eq!(rows_per_batch(4096, 10 * BATCH_BYTES, 2, 0), 1);
    }

    #[test]
    fn lich_cu_chi_xet_khi_can_cot_ngay() {
        let date: ArrayRef = Arc::new(Date32Array::from(vec![1]));
        let number: ArrayRef = Arc::new(Int32Array::from(vec![2]));
        let batch = batch_of(vec![("a", number), ("d", date)]);
        let version = KeyValue::new("org.apache.spark.version".to_string(), "2.4.0".to_string());
        let properties = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![version]))
            .build();
        let old = write(&batch, properties);
        assert_eq!(ints(&read(&old, &[("a", DataType::Int32)]).unwrap()), [2]);
        assert!(matches!(
            read(&old, &[("d", DataType::Date32)]),
            Err(EngineError::UnsupportedFile(_))
        ));

        let unknown = write(&batch, WriterProperties::builder().build());
        let mut plan = scan_of(1);
        plan.trust_datetime = false;
        assert!(matches!(
            open(&unknown, &plan, schema_of(&[("d", DataType::Date32)])),
            Err(EngineError::UnsupportedFile(_))
        ));
        assert!(read(&unknown, &[("d", DataType::Date32)]).is_ok());
    }

    #[test]
    fn doan_byte_gan_nhau_duoc_gop() {
        let far = 12 + MERGE_GAP;
        let ranges = vec![(far, far + 1), (4, 10), (0, 5), (11, 12)];
        assert_eq!(merge_ranges(ranges), [(0, 12), (far, far + 1)]);
    }

    #[test]
    fn decimal_dai_hon_16_byte_bi_tu_choi() {
        let values = [FixedLenByteArray::from(vec![0_u8; 17])];
        let declaration = "fixed_len_byte_array(17) c (DECIMAL(38,2))";
        let target = DataType::Decimal128(38, 2);
        rejects::<FixedLenByteArrayType>(declaration, &values, target);
    }

    #[test]
    fn cot_not_null_thieu_bi_tu_choi() {
        let data = write(&int_column(vec![1]), groups_of(10));
        let declared = |name: &str| -> SchemaRef {
            let field = Field::new(name, DataType::Int32, false);
            Arc::new(Schema::new(vec![field]))
        };
        let missing = open(&data, &scan_of(1), declared("moi"));
        assert!(matches!(missing, Err(EngineError::UnsupportedFile(_))));
        let exec = open(&data, &scan_of(1), declared("a")).unwrap();
        let output = batches(&exec).unwrap();
        assert!(output[0].schema().field(0).is_nullable());
        assert_eq!(ints(&output), [1]);
    }

    #[test]
    fn file_do_parquet_mr_cu_ghi_bi_tu_choi() {
        let written = |created_by: &str| {
            let properties = WriterProperties::builder()
                .set_created_by(created_by.to_string())
                .build();
            let data = write(&int_column(vec![1]), properties);
            read(&data, &[("a", DataType::Int32)])
        };
        assert!(written("parquet-mr version 1.8.0 (build abc)").is_ok());
        assert!(matches!(
            written("parquet-mr version 1.6.0 (build abc)"),
            Err(EngineError::UnsupportedFile(_))
        ));
    }

    #[test]
    fn footer_khai_so_luong_khong_lo_thanh_loi_file() {
        // Danh sách schema khai 2^31 - 1 phần tử.
        let footer = [0x29, 0xfc, 0xff, 0xff, 0xff, 0xff, 0x07, 0x00];
        let mut data = b"PAR1".to_vec();
        data.extend(footer);
        data.extend((footer.len() as u32).to_le_bytes());
        data.extend(b"PAR1");
        let result = read(&data, &[("a", DataType::Int32)]);
        assert!(matches!(result, Err(EngineError::File(_))));
    }

    #[test]
    fn trang_v1_v2_co_tu_dien_va_nen_deu_qua_kiem_tra() {
        let numbers: Vec<Option<i32>> = (0..5000).map(|i| (i % 7 != 0).then_some(i % 9)).collect();
        let empty: Vec<Option<i32>> = vec![None; 5000];
        let batch = batch_of(vec![
            ("a", Arc::new(Int32Array::from(numbers))),
            ("b", Arc::new(Int32Array::from(empty))),
        ]);
        let fields = [("a", DataType::Int32), ("b", DataType::Int32)];
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for codec in [Compression::UNCOMPRESSED, Compression::SNAPPY] {
                let properties = WriterProperties::builder()
                    .set_writer_version(version)
                    .set_compression(codec)
                    .set_data_page_row_count_limit(100)
                    .set_write_batch_size(100)
                    .build();
                let output = read(&write(&batch, properties), &fields).unwrap();
                assert_eq!(row_counts(&output).iter().sum::<usize>(), 5000);
            }
        }
    }

    #[test]
    fn huy_task_giua_chung() {
        let data = write(&int_column((0..10).collect()), groups_of(5));
        let split = split_of(data.len());
        let source = Arc::new(MemorySource {
            data,
            reads: AtomicUsize::new(0),
            limit: usize::MAX,
            cancelled: AtomicBool::new(false),
        });
        let input = ScanInput {
            split,
            source: source.clone(),
        };
        let schema = schema_of(&[("a", DataType::Int32)]);
        let exec = ParquetScanExec::new(&scan_of(1), input, schema, 2).unwrap();
        let mut stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
        assert!(stream.next().now_or_never().unwrap().unwrap().is_ok());
        source.cancelled.store(true, Ordering::Relaxed);
        let error = stream.next().now_or_never().unwrap().unwrap().unwrap_err();
        assert_eq!(EngineError::from(error), EngineError::Cancelled);
        assert!(stream.next().now_or_never().unwrap().is_none());
    }
}
