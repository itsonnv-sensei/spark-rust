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

//! Xét thân trang sau khi giải nén, phần mà page header không cho biết.
//!
//! Số giá trị ở đầu dãy delta và chuỗi được dùng lại đều phải kiểm soát.

use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::{Page, PageReader};
use parquet::file::metadata::ColumnChunkMetaData;

use super::verify::Compact;

/// Số giá trị tối đa của một khối nhỏ trong dãy delta. Các writer dùng 32 hoặc 64.
const MAX_MINIBLOCK: usize = 4096;
/// Số giá trị tối đa của một dãy delta, dù trang khai nhiều hơn. Các writer dừng ở vài chục nghìn.
const MAX_LENGTHS: usize = 1 << 24;

/// Trang phải đọc cả thân mới biết là an toàn.
fn has_lengths(column: &ColumnChunkMetaData) -> bool {
    column.encodings().any(|encoding| {
        matches!(
            encoding,
            Encoding::DELTA_LENGTH_BYTE_ARRAY | Encoding::DELTA_BYTE_ARRAY
        )
    })
}

/// Độ dài của giá trị dùng lại dài nhất, `None` khi có trang khai sai.
///
/// Chỉ đọc một phần cột thì `wanted` cho biết trang dữ liệu nào đã được tải.
pub(super) fn longest_value(
    pages: &mut dyn PageReader,
    column: &ColumnChunkMetaData,
    wanted: Option<&[bool]>,
) -> parquet::errors::Result<Option<usize>> {
    let scans_data = has_lengths(column);
    if !scans_data && column.column_type() != PhysicalType::BYTE_ARRAY {
        return Ok(Some(0));
    }
    let mut longest = 0;
    let mut wanted = wanted.map(|wanted| wanted.iter().copied());
    loop {
        if let Some(wanted) = wanted.as_mut() {
            match pages.peek_next_page()? {
                Some(next) if !next.is_dict && !(scans_data && wanted.next() == Some(true)) => {
                    pages.skip_next_page()?;
                    continue;
                }
                _ => {}
            }
        }
        let Some(page) = pages.get_next_page()? else {
            return Ok(Some(longest));
        };
        let Some(length) = page_length(&page, column) else {
            return Ok(None);
        };
        longest = longest.max(length);
        // Trang từ điển luôn đứng đầu cột.
        if !scans_data {
            return Ok(Some(longest));
        }
    }
}

/// Số byte của một dãy level ở đầu trang v1.
fn level_bytes(body: &[u8], encoding: Encoding, max_level: i16, values: u32) -> Option<usize> {
    if max_level <= 0 {
        return Some(0);
    }
    if encoding == Encoding::RLE {
        let length = u32::from_le_bytes(*body.first_chunk()?);
        return usize::try_from(length).ok()?.checked_add(4);
    }
    // Kiểu BIT_PACKED dùng đủ số bit để chứa level lớn nhất.
    let width = (i16::BITS - max_level.leading_zeros()) as usize;
    Some((values as usize).checked_mul(width)?.div_ceil(8))
}

fn page_length(page: &Page, column: &ColumnChunkMetaData) -> Option<usize> {
    let (body, encoding) = match page {
        Page::DictionaryPage { buf, .. } => {
            let strings = column.column_type() == PhysicalType::BYTE_ARRAY;
            return Some(if strings { longest_plain(buf) } else { 0 });
        }
        Page::DataPage {
            buf,
            num_values,
            encoding,
            def_level_encoding,
            rep_level_encoding,
            ..
        } => {
            // Level lặp đứng trước level định nghĩa.
            let max_rep = column.column_descr().max_rep_level();
            let repetition = level_bytes(buf, *rep_level_encoding, max_rep, *num_values)?;
            let rest = buf.get(repetition..)?;
            let max_def = column.column_descr().max_def_level();
            let definition = level_bytes(rest, *def_level_encoding, max_def, *num_values)?;
            (rest.get(definition..)?, encoding)
        }
        Page::DataPageV2 {
            buf,
            encoding,
            def_levels_byte_len,
            rep_levels_byte_len,
            ..
        } => {
            let levels = def_levels_byte_len.checked_add(*rep_levels_byte_len)?;
            (buf.get(levels as usize..)?, encoding)
        }
    };
    let limit = page.num_values() as usize;
    match encoding {
        // Trang toàn null có thể không có dãy nào.
        Encoding::DELTA_LENGTH_BYTE_ARRAY if !body.is_empty() => {
            DeltaHeader::read(body, limit).map(|_| 0)
        }
        Encoding::DELTA_BYTE_ARRAY if !body.is_empty() => longest_delta(body, limit),
        _ => Some(0),
    }
}

/// Giá trị dài nhất của trang PLAIN. Phần sai cú pháp để crate báo lỗi.
fn longest_plain(mut body: &[u8]) -> usize {
    let mut longest = 0;
    while let Some((length, rest)) = body.split_first_chunk() {
        let length = u32::from_le_bytes(*length) as usize;
        let Some(rest) = rest.get(length..) else {
            break;
        };
        longest = longest.max(length);
        body = rest;
    }
    longest
}

/// Mỗi giá trị gồm phần đầu lấy lại của giá trị đứng trước rồi tới phần đuôi.
fn longest_delta(body: &[u8], limit: usize) -> Option<usize> {
    let (prefixes, end) = lengths(body, limit)?;
    let (suffixes, _) = lengths(body.get(end..)?, limit)?;
    if prefixes.len() != suffixes.len() {
        return None;
    }
    let (mut longest, mut previous) = (0, 0_usize);
    for (prefix, suffix) in prefixes.into_iter().zip(suffixes) {
        previous = previous.min(prefix).checked_add(suffix)?;
        longest = longest.max(previous);
    }
    Some(longest)
}

struct DeltaHeader {
    miniblocks: usize,
    /// Số giá trị của mỗi khối nhỏ.
    values: usize,
    total: usize,
    first: i64,
    /// Vị trí byte sau phần đầu.
    end: usize,
}

impl DeltaHeader {
    /// `None` khi dãy khai nhiều hơn `limit` giá trị hoặc sai cú pháp.
    fn read(bytes: &[u8], limit: usize) -> Option<Self> {
        let mut reader = Compact::new(bytes);
        let block = usize::try_from(reader.varint()?).ok()?;
        let miniblocks = usize::try_from(reader.varint()?).ok()?;
        let total = usize::try_from(reader.varint()?).ok()?;
        let first = reader.zigzag()?;
        let values = block.checked_div(miniblocks)?;
        let valid = (1..=MAX_MINIBLOCK).contains(&values)
            && block % miniblocks == 0
            && values % 32 == 0
            && total <= limit.min(MAX_LENGTHS);
        valid.then_some(Self {
            miniblocks,
            values,
            total,
            first,
            end: reader.position,
        })
    }
}

/// Giải mã một dãy delta chứa độ dài, kèm vị trí byte sau dãy.
fn lengths(bytes: &[u8], limit: usize) -> Option<(Vec<usize>, usize)> {
    let header = DeltaHeader::read(bytes, limit)?;
    let mut lengths = Vec::new();
    if header.total == 0 {
        return Some((lengths, header.end));
    }
    let mut reader = Compact::new(bytes);
    reader.position = header.end;
    // Phép cộng quay vòng theo 32 bit như crate.
    let mut last = i32::try_from(header.first).ok()?;
    lengths.push(usize::try_from(last).ok()?);
    while lengths.len() < header.total {
        let smallest = i32::try_from(reader.zigzag()?).ok()?;
        for &width in reader.take(header.miniblocks)? {
            // Các khối nhỏ thừa ở cuối không chiếm chỗ.
            let wanted = header.values.min(header.total - lengths.len());
            if wanted == 0 {
                break;
            }
            let width = usize::from(width);
            if width > 32 {
                return None;
            }
            let packed = reader.take(width * header.values / 8)?;
            for index in 0..wanted {
                let delta = unpack(packed, width, index);
                last = last.wrapping_add(smallest).wrapping_add(delta as i32);
                lengths.push(usize::try_from(last).ok()?);
            }
        }
    }
    Some((lengths, reader.position))
}

/// Số thứ `index` trong dãy bit, mỗi số rộng tối đa 32 bit.
fn unpack(packed: &[u8], width: usize, index: usize) -> u32 {
    let bit = index * width;
    let mut window = [0; 8];
    let tail = packed.get(bit / 8..).unwrap_or_default();
    for (target, &byte) in window.iter_mut().zip(tail) {
        *target = byte;
    }
    let mask = (1_u64 << width) - 1;
    ((u64::from_le_bytes(window) >> (bit % 8)) & mask) as u32
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::builder::{BinaryBuilder, ListBuilder};
    use arrow::array::{ArrayRef, BinaryArray, RecordBatch};
    use bytes::Bytes;
    use parquet::arrow::ArrowWriter;
    use parquet::basic::Compression;
    use parquet::file::properties::{WriterProperties, WriterVersion};
    use parquet::file::reader::{FileReader, SerializedFileReader};

    use super::*;

    fn write_column(column: ArrayRef, properties: WriterProperties) -> Vec<u8> {
        let batch = RecordBatch::try_from_iter_with_nullable([("s", column, true)]).unwrap();
        let mut data = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut data, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        data
    }

    fn write(values: &[Option<Vec<u8>>], properties: WriterProperties) -> Vec<u8> {
        write_column(Arc::new(BinaryArray::from_iter(values)), properties)
    }

    fn longest(data: Vec<u8>) -> parquet::errors::Result<Option<usize>> {
        let file = SerializedFileReader::new(Bytes::from(data)).unwrap();
        let group = file.get_row_group(0).unwrap();
        let mut pages = group.get_column_page_reader(0).unwrap();
        longest_value(pages.as_mut(), group.metadata().column(0), None)
    }

    fn delta(
        encoding: Encoding,
        version: WriterVersion,
        compression: Compression,
    ) -> WriterProperties {
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_encoding(encoding)
            .set_writer_version(version)
            .set_compression(compression)
            .set_data_page_row_count_limit(700)
            .set_write_batch_size(100)
            .build()
    }

    /// Chuỗi dài ngắn khác nhau, nhiều chuỗi có chung phần đầu và có null.
    fn samples() -> Vec<Option<Vec<u8>>> {
        (0..3000_usize)
            .map(|i| match i % 7 {
                0 => None,
                1 => Some(Vec::new()),
                _ => Some([vec![b'a'; i * 31 % 257], i.to_string().into_bytes()].concat()),
            })
            .collect()
    }

    #[test]
    fn do_dung_chuoi_dai_nhat() {
        let values = samples();
        let expected = values.iter().flatten().map(Vec::len).max();
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for compression in [Compression::UNCOMPRESSED, Compression::SNAPPY] {
                let shared = delta(Encoding::DELTA_BYTE_ARRAY, version, compression);
                assert_eq!(longest(write(&values, shared)).unwrap(), expected);
                // Chuỗi không được dùng lại nên không cần đo.
                let separate = delta(Encoding::DELTA_LENGTH_BYTE_ARRAY, version, compression);
                assert_eq!(longest(write(&values, separate)).unwrap(), Some(0));
            }
        }
        let dictionary = WriterProperties::builder().build();
        assert_eq!(longest(write(&values, dictionary)).unwrap(), expected);
        let nulls = vec![None; 10];
        let shared = delta(
            Encoding::DELTA_BYTE_ARRAY,
            WriterVersion::PARQUET_1_0,
            Compression::SNAPPY,
        );
        assert_eq!(longest(write(&nulls, shared)).unwrap(), Some(0));
    }

    /// Trang của cột ARRAY có level lặp đứng trước level định nghĩa.
    #[test]
    fn do_chuoi_trong_mang() {
        let values = samples();
        let expected = values.iter().flatten().map(Vec::len).max();
        let mut builder = ListBuilder::new(BinaryBuilder::new());
        for (index, value) in values.iter().enumerate() {
            builder.values().append_option(value.as_deref());
            if index % 3 == 2 {
                builder.append(index % 5 != 0);
            }
        }
        let column: ArrayRef = Arc::new(builder.finish());
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            let shared = delta(Encoding::DELTA_BYTE_ARRAY, version, Compression::SNAPPY);
            let data = write_column(Arc::clone(&column), shared);
            let found = longest(data).unwrap().unwrap();
            // Phần tử của mảng null không được ghi nên có thể thiếu chuỗi dài nhất.
            assert!(found > 200 && Some(found) <= expected, "{found}");
        }
    }

    #[test]
    fn do_dai_level_bit_packed() {
        assert_eq!(level_bytes(&[], Encoding::RLE, 0, 9), Some(0));
        assert_eq!(level_bytes(&[2, 0, 0, 0], Encoding::RLE, 1, 9), Some(6));
        assert_eq!(level_bytes(&[2, 0], Encoding::RLE, 1, 9), None);
        #[allow(deprecated)]
        let packed = Encoding::BIT_PACKED;
        assert_eq!(level_bytes(&[], packed, 1, 9), Some(2));
        assert_eq!(level_bytes(&[], packed, 3, 9), Some(3));
    }

    #[test]
    fn day_delta_khai_qua_nhieu_gia_tri_bi_tu_choi() {
        let values: Vec<_> = (0..300_usize).map(|i| Some(vec![b'a'; i])).collect();
        for encoding in [
            Encoding::DELTA_BYTE_ARRAY,
            Encoding::DELTA_LENGTH_BYTE_ARRAY,
        ] {
            let properties = delta(
                encoding,
                WriterVersion::PARQUET_1_0,
                Compression::UNCOMPRESSED,
            );
            let mut data = write(&values, properties);
            // Khối 128 giá trị, 4 khối nhỏ, tổng 300 giá trị.
            let header = [0x80, 0x01, 0x04, 0xac, 0x02];
            let start = data.windows(5).position(|w| w == header).unwrap();
            assert!(longest(data.clone()).unwrap().is_some());
            data[start + 4] = 0x7f;
            assert_eq!(longest(data).unwrap(), None, "{encoding}");
        }
    }

    #[test]
    fn dau_day_delta_sai_cu_phap() {
        assert!(DeltaHeader::read(&[0x80, 0x01, 0x04, 0x05, 0x00], 5).is_some());
        for broken in [
            &[0x80, 0x01, 0x04, 0x05][..],
            &[0x80, 0x01, 0x00, 0x05, 0x00],
            &[0x80, 0x01, 0x03, 0x05, 0x00],
            &[0x80, 0x01, 0x08, 0x05, 0x00],
            &[0x80, 0x01, 0x04, 0x06, 0x00],
            &[0x80, 0x80, 0x80, 0x01, 0x04, 0x05, 0x00],
        ] {
            assert!(DeltaHeader::read(broken, 5).is_none(), "{broken:?}");
        }
        // Tổng 2^25 vượt trần tuyệt đối dù trang cũng khai như vậy.
        let huge = [0x80, 0x01, 0x04, 0x80, 0x80, 0x80, 0x10, 0x00];
        assert!(DeltaHeader::read(&huge, usize::MAX).is_none());
        // Khối nhỏ rộng hơn 32 bit hoặc thiếu dữ liệu.
        for widths in [[33, 0, 0, 0], [8, 0, 0, 0]] {
            let mut bytes = vec![0x80, 0x01, 0x04, 0x05, 0x00, 0x00];
            bytes.extend(widths);
            assert!(lengths(&bytes, 5).is_none());
        }
    }
}
