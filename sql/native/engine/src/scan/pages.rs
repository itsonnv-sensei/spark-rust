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

//! Bỏ qua trang nhờ chỉ mục trang, mục 10.3 của `HO_TRO.md`.
//! Index không đáng tin thì đọc cả row group.

use std::ops::Range;
use std::slice;
use std::sync::Arc;

use arrow::datatypes::{DataType, SchemaRef};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, RowSelection};
use parquet::basic::ColumnOrder;
use parquet::data_type::ByteArray;
use parquet::file::metadata::{
    ColumnChunkMetaData, ParquetMetaData, ParquetMetaDataBuilder, RowGroupMetaData,
};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
// Hai hàm này là API công khai duy nhất giải mã được index của riêng từng cột.
#[allow(deprecated)]
use parquet::file::page_index::index_reader::{read_columns_indexes, read_offset_indexes};
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use parquet::file::reader::ChunkReader;
use parquet::file::statistics::Statistics;

use super::{chunk_range, guard, prune, schema, verify, Scan, Segments};
use crate::error::Result;
use crate::proto;

/// Index dài hơn mức này thì không dùng, tránh cấp phát lớn vì độ dài khai sai.
const MAX_INDEX_BYTES: u64 = 32 * 1024 * 1024;

/// Điều kiện trên một cột có trong file.
pub(super) struct Filter {
    predicate: proto::ColumnPredicate,
    /// Vị trí của cột trong `Scan::leaves`.
    position: usize,
    data_type: DataType,
    order: Option<ColumnOrder>,
}

/// Phần phải đọc của một row group có trang bị bỏ.
pub(super) struct Selected {
    /// Số dòng được chọn, 0 khi bỏ cả row group.
    pub(super) rows: usize,
    pub(super) segments: Segments,
    /// Chỉ có một row group, kèm `OffsetIndex` của các cột phải đọc.
    pub(super) metadata: ArrowReaderMetadata,
    pub(super) selection: RowSelection,
}

/// Một trang dữ liệu theo `OffsetIndex`.
struct Page {
    /// Đoạn byte [đầu, cuối).
    bytes: (u64, u64),
    rows: Range<usize>,
}

/// Vùng byte của trang từ điển và các trang cần đọc của một cột.
type WantedPages<'a> = (Option<(u64, u64)>, Vec<&'a Page>);

/// Các trang của một cột trong một row group.
struct Layout {
    dictionary: Option<(u64, u64)>,
    pages: Vec<Page>,
}

/// Ghép điều kiện của kế hoạch với cột của file. Cột không có trong file thì bỏ qua.
pub(super) fn filters(
    plan: &proto::ParquetScan,
    metadata: &ParquetMetaData,
    mapped: &[Option<schema::Column>],
    leaves: &[usize],
    fields: &SchemaRef,
) -> Vec<Filter> {
    let orders = metadata.file_metadata().column_orders();
    plan.predicates
        .iter()
        .filter_map(|predicate| {
            let index = predicate.column as usize;
            let column = mapped.get(index).copied().flatten()?;
            Some(Filter {
                predicate: predicate.clone(),
                position: leaves.iter().position(|&leaf| leaf == column.leaf)?,
                data_type: fields.fields().get(index)?.data_type().clone(),
                order: orders.and_then(|orders| orders.get(column.leaf)).copied(),
            })
        })
        .collect()
}

/// `None` khi phải đọc cả row group.
pub(super) fn select(
    scan: &Scan,
    group: &RowGroupMetaData,
    rows: usize,
) -> Result<Option<Selected>> {
    let size = scan.file.size;
    let columns: Vec<&ColumnChunkMetaData> =
        scan.leaves.iter().map(|&leaf| group.column(leaf)).collect();

    let mut filtered = Vec::new();
    for filter in &scan.filters {
        let Some(&column) = columns.get(filter.position) else {
            return Ok(None);
        };
        let (offset, length) = (column.column_index_offset(), column.column_index_length());
        if offset.is_none() || length.is_none() {
            continue;
        }
        let Some(range) = index_range(offset, length, size) else {
            return Ok(None);
        };
        filtered.push((filter, column, range));
    }
    if filtered.is_empty() {
        return Ok(None);
    }
    let offset_ranges = columns
        .iter()
        .map(|column| {
            let (offset, length) = (column.offset_index_offset(), column.offset_index_length());
            index_range(offset, length, size)
        })
        .collect::<Option<Vec<_>>>();
    let Some(offset_ranges) = offset_ranges else {
        return Ok(None);
    };

    let ranges = filtered.iter().map(|&(_, _, range)| range);
    let indexes = scan
        .file
        .load(ranges.chain(offset_ranges.iter().copied()).collect())?;

    let mut offsets = Vec::with_capacity(columns.len());
    let mut layouts = Vec::with_capacity(columns.len());
    for (&column, &range) in columns.iter().zip(&offset_ranges) {
        let decoded = offset_index(&indexes, column, range).and_then(|index| {
            let layout = layout(&index, chunk_range(column, size)?, rows)?;
            Some((index, layout))
        });
        let Some((index, layout)) = decoded else {
            return Ok(None);
        };
        offsets.push(index);
        layouts.push(layout);
    }

    // Các đoạn dòng còn giữ, tăng dần và không chồng nhau.
    let mut kept: Vec<Range<usize>> = std::iter::once(0..rows).collect();
    for (filter, column, range) in filtered {
        let matched = column_index(&indexes, column, range)
            .zip(layouts.get(filter.position))
            .and_then(|(index, layout)| matching(filter, &index, &layout.pages));
        let Some(matched) = matched else {
            return Ok(None);
        };
        kept = intersect(&kept, &matched);
    }
    let selected: usize = kept.iter().map(ExactSizeIterator::len).sum();
    if selected == rows {
        return Ok(None);
    }
    log::debug!(
        "{}: chỉ mục trang giữ {selected}/{rows} dòng",
        scan.file.path
    );

    // Trang từ điển và các trang có dòng được chọn của từng cột.
    let wanted: Vec<WantedPages> = if selected == 0 {
        Vec::new()
    } else {
        layouts
            .iter()
            .map(|layout| {
                let pages = layout.pages.iter();
                let pages = pages.filter(|page| overlaps(&kept, &page.rows));
                (layout.dictionary, pages.collect())
            })
            .collect()
    };
    let ranges = wanted.iter().flat_map(|(dictionary, pages)| {
        let pages = pages.iter().map(|page| page.bytes);
        dictionary.iter().copied().chain(pages)
    });
    let segments = scan.file.load(ranges.collect())?;
    for (&column, (dictionary, pages)) in columns.iter().zip(&wanted) {
        let slice = |(start, end): (u64, u64)| {
            let length = usize::try_from(end - start).ok()?;
            segments.get_bytes(start, length).ok()
        };
        let dictionary_valid = dictionary.is_none_or(|range| {
            slice(range)
                .and_then(|bytes| verify::check_dictionary_page(&bytes, column))
                .is_some()
        });
        let pages_valid = pages.iter().all(|page| {
            slice(page.bytes)
                .and_then(|bytes| verify::check_data_page(&bytes, column, page.rows.len()))
                .is_some()
        });
        // Vị trí trong index không trỏ đúng trang, để đường đọc cả cột phán quyết.
        if !dictionary_valid || !pages_valid {
            return Ok(None);
        }
    }

    // Crate tra index theo số thứ tự cột lá, cột không đọc để trống.
    let empty = OffsetIndexMetaData {
        page_locations: Vec::new(),
        unencoded_byte_array_data_bytes: None,
    };
    let mut by_leaf = vec![empty; group.num_columns()];
    for (&leaf, index) in scan.leaves.iter().zip(offsets) {
        if let Some(slot) = by_leaf.get_mut(leaf) {
            *slot = index;
        }
    }
    let file_metadata = scan.metadata.metadata().file_metadata().clone();
    let metadata = ParquetMetaDataBuilder::new(file_metadata)
        .set_row_groups(vec![group.clone()])
        .set_offset_index(Some(vec![by_leaf]))
        .build();
    let options = ArrowReaderOptions::new()
        .with_skip_arrow_metadata(true)
        .with_schema(Arc::clone(scan.metadata.schema()));
    let metadata = guard(|| ArrowReaderMetadata::try_new(Arc::new(metadata), options))
        .map_err(|e| scan.file.error(e))?;
    Ok(Some(Selected {
        rows: selected,
        segments,
        metadata,
        selection: RowSelection::from_consecutive_ranges(kept.into_iter(), rows),
    }))
}

/// Đoạn byte [đầu, cuối) của một index, `None` khi khai sai.
fn index_range(offset: Option<i64>, length: Option<i32>, file_size: u64) -> Option<(u64, u64)> {
    let start = u64::try_from(offset?).ok()?;
    let length = u64::try_from(length?).ok()?;
    let end = start.checked_add(length)?;
    ((1..=MAX_INDEX_BYTES).contains(&length) && end <= file_size).then_some((start, end))
}

#[allow(deprecated)]
fn offset_index(
    segments: &Segments,
    column: &ColumnChunkMetaData,
    (start, end): (u64, u64),
) -> Option<OffsetIndexMetaData> {
    let length = usize::try_from(end - start).ok()?;
    verify::check_offset_index(&segments.get_bytes(start, length).ok()?)?;
    guard(|| read_offset_indexes(segments, slice::from_ref(column)))
        .ok()??
        .pop()
}

#[allow(deprecated)]
fn column_index(
    segments: &Segments,
    column: &ColumnChunkMetaData,
    (start, end): (u64, u64),
) -> Option<ColumnIndexMetaData> {
    let length = usize::try_from(end - start).ok()?;
    verify::check_column_index(&segments.get_bytes(start, length).ok()?)?;
    guard(|| read_columns_indexes(segments, slice::from_ref(column)))
        .ok()??
        .pop()
}

/// Trang phải nối tiếp nhau đến hết cột và `first_row_index` tăng dần từ 0.
fn layout(index: &OffsetIndexMetaData, (start, end): (u64, u64), rows: usize) -> Option<Layout> {
    let locations = &index.page_locations;
    let first = locations.first()?;
    let data_start = u64::try_from(first.offset).ok()?;
    if first.first_row_index != 0 || data_start < start {
        return None;
    }
    // Crate giữ độ dài trang từ điển bằng i32.
    i32::try_from(data_start - start).ok()?;
    let mut pages = Vec::with_capacity(locations.len());
    let mut position = data_start;
    for (number, location) in locations.iter().enumerate() {
        let offset = u64::try_from(location.offset).ok()?;
        let length = u64::try_from(location.compressed_page_size).ok()?;
        let first_row = usize::try_from(location.first_row_index).ok()?;
        let end_row = match locations.get(number + 1) {
            Some(next) => usize::try_from(next.first_row_index).ok()?,
            None => rows,
        };
        if offset != position || length == 0 || first_row >= end_row || end_row > rows {
            return None;
        }
        position = offset.checked_add(length)?;
        pages.push(Page {
            bytes: (offset, position),
            rows: first_row..end_row,
        });
    }
    (position == end).then_some(Layout {
        dictionary: (data_start > start).then_some((start, data_start)),
        pages,
    })
}

/// Các đoạn dòng của những trang có thể thoả điều kiện, `None` khi hai index lệch số trang.
fn matching(
    filter: &Filter,
    index: &ColumnIndexMetaData,
    pages: &[Page],
) -> Option<Vec<Range<usize>>> {
    if index.num_pages() != pages.len() as u64 {
        return None;
    }
    let matched = pages.iter().enumerate().filter(|(number, page)| {
        let rows = page.rows.len() as u64;
        prune::may_match(
            &filter.predicate,
            &filter.data_type,
            statistics(index, *number, rows).as_ref(),
            filter.order,
            rows,
        )
    });
    Some(matched.map(|(_, page)| page.rows.clone()).collect())
}

/// Thống kê của một trang dưới dạng thống kê row group để dùng chung quy tắc so sánh.
fn statistics(index: &ColumnIndexMetaData, page: usize, rows: u64) -> Option<Statistics> {
    let counted = index
        .null_count(page)
        .and_then(|count| u64::try_from(count).ok());
    let nulls = if index.is_null_page(page) {
        // Hai thông tin mâu thuẫn thì không tin.
        if counted.is_some_and(|count| count != rows) {
            return None;
        }
        Some(rows)
    } else {
        counted
    };
    Some(match index {
        ColumnIndexMetaData::INT32(index) => Statistics::int32(
            index.min_value(page).copied(),
            index.max_value(page).copied(),
            None,
            nulls,
            false,
        ),
        ColumnIndexMetaData::INT64(index) => Statistics::int64(
            index.min_value(page).copied(),
            index.max_value(page).copied(),
            None,
            nulls,
            false,
        ),
        ColumnIndexMetaData::BYTE_ARRAY(index) => Statistics::byte_array(
            index.min_value(page).map(|v| ByteArray::from(v.to_vec())),
            index.max_value(page).map(|v| ByteArray::from(v.to_vec())),
            None,
            nulls,
            false,
        ),
        _ => return None,
    })
}

/// Giao của hai dãy đoạn tăng dần và không chồng nhau.
fn intersect(left: &[Range<usize>], right: &[Range<usize>]) -> Vec<Range<usize>> {
    let (mut i, mut j) = (0, 0);
    let mut result = Vec::new();
    while let (Some(a), Some(b)) = (left.get(i), right.get(j)) {
        let range = a.start.max(b.start)..a.end.min(b.end);
        if !range.is_empty() {
            result.push(range);
        }
        if a.end <= b.end {
            i += 1;
        } else {
            j += 1;
        }
    }
    result
}

/// Trang có chứa dòng nào được giữ hay không.
fn overlaps(kept: &[Range<usize>], rows: &Range<usize>) -> bool {
    let first = kept.partition_point(|range| range.end <= rows.start);
    kept.get(first).is_some_and(|range| range.start < rows.end)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::array::{
        Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Int32Array, RecordBatch,
    };
    use arrow::compute::{concat_batches, filter_record_batch};
    use arrow::datatypes::{Field, Int32Type, Schema};
    use bytes::Bytes;
    use datafusion_execution::TaskContext;
    use datafusion_physical_plan::ExecutionPlan;
    use futures::{FutureExt, StreamExt};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::page_index::offset_index::PageLocation;
    use parquet::file::properties::{WriterProperties, WriterVersion};

    use super::super::{ByteSource, ParquetScanExec, ScanInput};
    use super::*;
    use crate::proto::column_predicate::Op;
    use crate::proto::literal::Value;

    /// File trong bộ nhớ, đếm số byte đã đọc.
    struct CountingSource {
        data: Vec<u8>,
        bytes: AtomicUsize,
    }

    impl ByteSource for CountingSource {
        fn read_at(&self, offset: u64, buffer: &mut [u8]) -> std::result::Result<(), String> {
            let start = offset as usize;
            let data = self
                .data
                .get(start..start + buffer.len())
                .ok_or("đọc ngoài file")?;
            buffer.copy_from_slice(data);
            self.bytes.fetch_add(buffer.len(), Ordering::Relaxed);
            Ok(())
        }
    }

    /// Kết quả đọc, số row group bị bỏ và số byte đã đọc.
    fn scan(data: &[u8], predicates: &[proto::ColumnPredicate]) -> (RecordBatch, usize, usize) {
        // File bị sửa index vẫn giữ nguyên footer nên lấy được tên và kiểu cột.
        let fields: Vec<Field> =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(data.to_vec()))
                .unwrap()
                .schema()
                .fields()
                .iter()
                .map(|field| Field::new(field.name(), field.data_type().clone(), true))
                .collect();
        let schema: SchemaRef = Arc::new(Schema::new(fields));
        let plan = proto::ParquetScan {
            file_columns: schema.fields().len() as u32,
            case_sensitive: true,
            predicates: predicates.to_vec(),
            trust_datetime: true,
            trust_int96: true,
            fields: vec![],
            ..Default::default()
        };
        let source = Arc::new(CountingSource {
            data: data.to_vec(),
            bytes: AtomicUsize::new(0),
        });
        let input = ScanInput {
            split: proto::FileSplit {
                compression: 0,
                path: "test.parquet".to_string(),
                file_size: data.len() as i64,
                start: 0,
                length: data.len() as i64,
                partition_values: vec![],
            },
            source: source.clone(),
        };
        let exec = ParquetScanExec::new(&plan, input, Arc::clone(&schema), 128).unwrap();
        let stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
        let batches: Vec<RecordBatch> = stream
            .collect::<Vec<_>>()
            .now_or_never()
            .unwrap()
            .into_iter()
            .map(|batch| batch.unwrap())
            .collect();
        let skipped = exec
            .metrics()
            .unwrap()
            .sum_by_name("skipped_row_groups")
            .map_or(0, |value| value.as_usize());
        let output = concat_batches(&schema, &batches).unwrap();
        (output, skipped, source.bytes.load(Ordering::Relaxed))
    }

    fn matches(array: &ArrayRef, row: usize, predicate: &proto::ColumnPredicate) -> bool {
        if array.is_null(row) {
            return false;
        }
        let op = Op::try_from(predicate.op).unwrap();
        if op == Op::IsNotNull {
            return true;
        }
        predicate.values.iter().any(|literal| {
            let order = match literal.value.as_ref().unwrap() {
                Value::Integral(v) => {
                    i64::from(array.as_primitive::<Int32Type>().value(row)).cmp(v)
                }
                Value::Bytes(v) => array.as_binary::<i32>().value(row).cmp(v.as_slice()),
                _ => panic!("kiểu hằng không dùng trong test"),
            };
            match op {
                Op::Equal | Op::In => order.is_eq(),
                Op::LessThan => order.is_lt(),
                Op::LessThanOrEqual => order.is_le(),
                Op::GreaterThan => order.is_gt(),
                Op::GreaterThanOrEqual => order.is_ge(),
                Op::IsNotNull | Op::Unspecified => true,
            }
        })
    }

    /// Lọc như toán tử Filter nằm trên ParquetScan.
    fn filtered(batch: &RecordBatch, predicates: &[proto::ColumnPredicate]) -> RecordBatch {
        let mask: BooleanArray = (0..batch.num_rows())
            .map(|row| {
                let all = predicates
                    .iter()
                    .all(|p| matches(batch.column(p.column as usize), row, p));
                Some(all)
            })
            .collect();
        filter_record_batch(batch, &mask).unwrap()
    }

    fn predicate(column: u32, op: Op, values: Vec<Value>) -> proto::ColumnPredicate {
        proto::ColumnPredicate {
            column,
            op: op.into(),
            values: values
                .into_iter()
                .map(|value| proto::Literal { value: Some(value) })
                .collect(),
        }
    }

    fn integers(column: u32, op: Op, values: &[i64]) -> proto::ColumnPredicate {
        let values = values.iter().map(|&v| Value::Integral(v)).collect();
        predicate(column, op, values)
    }

    fn text(number: i32) -> Vec<u8> {
        format!("key-{number:08}-suffix").into_bytes()
    }

    fn batch_of(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let columns = columns.into_iter().map(|(name, array)| (name, array, true));
        RecordBatch::try_from_iter_with_nullable(columns).unwrap()
    }

    /// `a` và `s` tăng dần, `d` ít giá trị, `n` có nhiều trang toàn null.
    fn sample(rows: i32) -> RecordBatch {
        let strings: Vec<Vec<u8>> = (0..rows).map(text).collect();
        let strings: Vec<&[u8]> = strings.iter().map(Vec::as_slice).collect();
        let few = Int32Array::from_iter_values((0..rows).map(|i| i / 300));
        let nullable: Vec<Option<i32>> =
            (0..rows).map(|i| (i / 250 % 2 == 0).then_some(i)).collect();
        batch_of(vec![
            ("a", Arc::new(Int32Array::from_iter_values(0..rows))),
            ("s", Arc::new(BinaryArray::from(strings))),
            ("d", Arc::new(few)),
            ("n", Arc::new(Int32Array::from(nullable))),
        ])
    }

    fn write(batch: &RecordBatch, version: WriterVersion, dictionary: bool) -> Vec<u8> {
        let properties = WriterProperties::builder()
            .set_writer_version(version)
            .set_dictionary_enabled(dictionary)
            .set_max_row_group_row_count(Some(1000))
            .set_data_page_row_count_limit(100)
            .set_write_batch_size(100)
            .set_column_index_truncate_length(Some(11))
            .build();
        let mut data = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut data, batch.schema(), Some(properties)).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        data
    }

    fn conditions() -> Vec<Vec<proto::ColumnPredicate>> {
        let string = |op, number| predicate(1, op, vec![Value::Bytes(text(number))]);
        vec![
            vec![integers(0, Op::Equal, &[1234])],
            vec![integers(0, Op::LessThan, &[5])],
            vec![integers(0, Op::LessThanOrEqual, &[100])],
            vec![integers(0, Op::GreaterThan, &[2990])],
            vec![integers(0, Op::GreaterThanOrEqual, &[2999])],
            vec![integers(0, Op::In, &[1, 1550, 2999])],
            vec![integers(0, Op::GreaterThan, &[100_000])],
            vec![string(Op::Equal, 1234)],
            vec![string(Op::LessThan, 3)],
            vec![string(Op::GreaterThanOrEqual, 2950)],
            vec![integers(2, Op::Equal, &[3])],
            vec![integers(3, Op::Equal, &[2100])],
            vec![integers(3, Op::IsNotNull, &[])],
            vec![
                integers(0, Op::GreaterThan, &[450]),
                integers(0, Op::LessThan, &[720]),
            ],
            vec![
                integers(0, Op::LessThan, &[600]),
                integers(3, Op::IsNotNull, &[]),
            ],
            vec![integers(2, Op::Equal, &[1]), string(Op::GreaterThan, 550)],
        ]
    }

    #[test]
    fn ket_qua_giong_ban_doc_ca_row_group() {
        let batch = sample(3000);
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for dictionary in [false, true] {
                let data = write(&batch, version, dictionary);
                let (full, _, _) = scan(&data, &[]);
                for condition in conditions() {
                    let (output, _, _) = scan(&data, &condition);
                    assert_eq!(
                        filtered(&output, &condition),
                        filtered(&full, &condition),
                        "{condition:?} {version:?} {dictionary}"
                    );
                }
                // Điều kiện hẹp chỉ còn đúng một trang.
                let (output, _, _) = scan(&data, &[integers(0, Op::Equal, &[1234])]);
                assert_eq!(output.num_rows(), 100);
            }
        }
    }

    #[test]
    fn bo_ca_row_group_nho_chi_muc_trang() {
        let values = Int32Array::from_iter_values((0..100).chain(1000..1100));
        let batch = batch_of(vec![("a", Arc::new(values))]);
        let data = write(&batch, WriterVersion::PARQUET_1_0, false);
        let (output, skipped, _) = scan(&data, &[integers(0, Op::Equal, &[500])]);
        assert_eq!((output.num_rows(), skipped), (0, 1));
    }

    #[test]
    fn dieu_kien_hep_doc_it_byte_hon_han() {
        let rows = 5000;
        let large = vec![b'x'; 1024];
        let strings = BinaryArray::from(vec![large.as_slice(); rows as usize]);
        let batch = batch_of(vec![
            ("a", Arc::new(Int32Array::from_iter_values(0..rows))),
            ("s", Arc::new(strings)),
        ]);
        let data = write_one_group(&batch);
        let condition = [integers(0, Op::Equal, &[4000])];
        let (output, _, read) = scan(&data, &condition);
        assert_eq!(filtered(&output, &condition).num_rows(), 1);
        assert!(read < data.len() / 4, "đọc {read} trên {}", data.len());
    }

    fn write_one_group(batch: &RecordBatch) -> Vec<u8> {
        let properties = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_data_page_row_count_limit(100)
            .set_write_batch_size(100)
            .build();
        let mut data = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut data, batch.schema(), Some(properties)).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        data
    }

    /// Đoạn byte của mọi `ColumnIndex` hoặc `OffsetIndex` trong file.
    fn index_regions(data: &[u8], offset_index: bool) -> Vec<Range<usize>> {
        let footer_end = data.len() - 8;
        let length = u32::from_le_bytes(data[footer_end..footer_end + 4].try_into().unwrap());
        let footer = &data[footer_end - length as usize..footer_end];
        let metadata = ParquetMetaDataReader::decode_metadata(footer).unwrap();
        metadata
            .row_groups()
            .iter()
            .flat_map(|group| group.columns())
            .map(|column| {
                let (offset, length) = if offset_index {
                    (column.offset_index_offset(), column.offset_index_length())
                } else {
                    (column.column_index_offset(), column.column_index_length())
                };
                let start = offset.unwrap() as usize;
                start..start + length.unwrap() as usize
            })
            .collect()
    }

    #[test]
    fn index_hong_van_ra_dung_ket_qua() {
        let data = write(&sample(600), WriterVersion::PARQUET_1_0, true);
        let condition = [integers(0, Op::Equal, &[234])];
        let expected = filtered(&scan(&data, &[]).0, &condition);
        let check = |broken: &[u8], what: String| {
            let (output, _, _) = scan(broken, &condition);
            assert_eq!(filtered(&output, &condition), expected, "{what}");
        };
        for offset_index in [false, true] {
            for filler in [0x00, 0xff] {
                let mut broken = data.clone();
                for region in index_regions(&data, offset_index) {
                    broken[region].fill(filler);
                }
                check(&broken, format!("{offset_index} {filler}"));
            }
        }
        // Đổi từng byte của OffsetIndex. ColumnIndex khai sai min max thì không phát hiện được.
        for position in index_regions(&data, true).into_iter().flatten() {
            for bits in [0x01, 0x02, 0x80] {
                let mut broken = data.clone();
                broken[position] ^= bits;
                check(&broken, format!("byte {position} xor {bits}"));
            }
        }
    }

    #[test]
    fn offset_index_khong_nhat_quan_bi_bo() {
        let index = |pages: &[(i64, i32, i64)]| OffsetIndexMetaData {
            page_locations: pages
                .iter()
                .map(
                    |&(offset, compressed_page_size, first_row_index)| PageLocation {
                        offset,
                        compressed_page_size,
                        first_row_index,
                    },
                )
                .collect(),
            unencoded_byte_array_data_bytes: None,
        };
        let check = |pages: &[(i64, i32, i64)]| layout(&index(pages), (10, 40), 8);
        let good = check(&[(20, 10, 0), (30, 10, 4)]).unwrap();
        assert_eq!(good.dictionary, Some((10, 20)));
        assert_eq!(good.pages[1].rows, 4..8);
        let broken: [&[(i64, i32, i64)]; 9] = [
            &[],
            &[(20, 10, 1), (30, 10, 4)],
            &[(20, 10, 0), (30, 10, 0)],
            &[(20, 10, 0), (30, 10, 8)],
            &[(30, 10, 0), (20, 10, 4)],
            &[(20, 10, 0), (30, 11, 4)],
            &[(20, 10, 0)],
            &[(5, 35, 0)],
            &[(20, -1, 0)],
        ];
        for pages in broken {
            assert!(check(pages).is_none(), "{pages:?}");
        }
    }

    #[test]
    fn giao_cac_doan_dong() {
        let wide = 5..25;
        let matched = intersect(&[0..10, 20..30], slice::from_ref(&wide));
        assert_eq!(matched, [5..10, 20..25]);
        assert!(intersect(&[0..2, 3..5], &[5..9, 11..12]).is_empty());
        assert!(overlaps(&[0..5, 9..12], &(10..20)));
        assert!(!overlaps(&[0..5, 9..12], &(5..9)));
    }
}
