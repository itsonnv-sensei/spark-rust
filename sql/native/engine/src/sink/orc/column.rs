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

//! Mã hoá một cột của một stripe thành các stream, mỗi mục chỉ mục bắt đầu bằng một run mới.

use std::ops::Range;

use arrow::array::{Array, ArrayRef, AsArray, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use hashbrown::HashMap;

use super::calendar::{hybrid_day, HybridCalendar};
use super::rle::{byte_rle, int_rle, signed_varint};
use super::stats::{Detail, Stats};
use crate::error::{EngineError, Result};
use crate::proto;

// Số của Type.Kind trong orc_proto
const BOOLEAN: u32 = 0;
const BYTE: u32 = 1;
const SHORT: u32 = 2;
const INT: u32 = 3;
const LONG: u32 = 4;
const FLOAT: u32 = 5;
const DOUBLE: u32 = 6;
const STRING: u32 = 7;
const BINARY: u32 = 8;
const TIMESTAMP: u32 = 9;
const LIST: u32 = 10;
const MAP: u32 = 11;
pub(super) const STRUCT: u32 = 12;
const DECIMAL: u32 = 14;
const DATE: u32 = 15;

// Số của Stream.Kind
const PRESENT: i32 = 0;
const DATA: i32 = 1;
const LENGTH: i32 = 2;
const DICTIONARY_DATA: i32 = 3;
const SECONDARY: i32 = 5;

// Số của ColumnEncoding.Kind
pub(super) const DIRECT: i32 = 0;
const DIRECT_V2: i32 = 2;
const DICTIONARY_V2: i32 = 3;

/// Số chuỗi đầu cột dùng để đoán có nên dựng từ điển không, bằng bước chỉ mục của ORC.
const DICTIONARY_PROBE: usize = 10_000;

/// Vị trí đầu một mục chỉ mục trong stream chưa nén.
#[derive(Debug, Clone, Copy)]
pub(super) struct Mark {
    pub offset: usize,
    /// Stream run length cần thêm số giá trị đã dùng của run, ở đây luôn là 0.
    pub run: bool,
    /// Số bit đã dùng trong byte của stream boolean.
    pub bit: Option<u64>,
}

pub(super) struct Raw {
    pub kind: i32,
    pub data: Vec<u8>,
    /// Rỗng với stream từ điển vì không có vị trí trong chỉ mục.
    pub marks: Vec<Mark>,
}

pub(super) struct Encoded {
    pub encoding: i32,
    pub dictionary_size: Option<u32>,
    pub streams: Vec<Raw>,
    /// Thống kê của từng mục chỉ mục.
    pub groups: Vec<Stats>,
}

fn detail(node: &proto::OrcWriteType) -> Detail {
    match node.kind {
        BOOLEAN => Detail::Boolean { trues: 0 },
        BYTE | SHORT | INT | LONG => Detail::Integer {
            range: None,
            sum: Some(0),
        },
        FLOAT | DOUBLE => Detail::Double {
            range: None,
            sum: 0.0,
        },
        STRING => Detail::Text {
            range: None,
            sum: 0,
        },
        BINARY => Detail::Binary { sum: 0 },
        TIMESTAMP => Detail::Timestamp { range: None },
        LIST | MAP => Detail::Collection {
            range: None,
            total: 0,
        },
        DECIMAL => Detail::Decimal {
            range: None,
            sum: Some(0),
            scale: node.scale,
        },
        DATE => Detail::Date { range: None },
        _ => Detail::Plain,
    }
}

/// Thống kê rỗng của cả cây kiểu theo thứ tự số cột.
pub(super) fn empty_statistics(node: &proto::OrcWriteType, out: &mut Vec<Stats>) {
    out.push(Stats::new(detail(node)));
    for child in &node.children {
        empty_statistics(child, out);
    }
}

/// Stream chia theo mục chỉ mục, `write` ghi trọn run cho một đoạn giá trị.
fn grouped(
    kind: i32,
    at: &[usize],
    run: bool,
    mut write: impl FnMut(Range<usize>, &mut Vec<u8>),
) -> Raw {
    let mut data = Vec::new();
    let marks = at
        .windows(2)
        .map(|pair| {
            let offset = data.len();
            write(pair[0]..pair[1], &mut data);
            Mark {
                offset,
                run,
                bit: None,
            }
        })
        .collect();
    Raw { kind, data, marks }
}

/// Bit cao đứng trước. Run của byte bị cắt ngay trước byte chứa bit đầu của mỗi mục.
fn booleans(kind: i32, values: &[bool], at: &[usize]) -> Raw {
    let bytes: Vec<u8> = values
        .chunks(8)
        .map(|chunk| {
            chunk
                .iter()
                .enumerate()
                .fold(0, |byte, (i, &value)| byte | u8::from(value) << (7 - i))
        })
        .collect();
    let mut data = Vec::new();
    let mut done = 0;
    let marks = at[..at.len() - 1]
        .iter()
        .map(|&start| {
            byte_rle(&bytes[done..start / 8], &mut data);
            done = start / 8;
            Mark {
                offset: data.len(),
                run: true,
                bit: Some(start as u64 % 8),
            }
        })
        .collect();
    byte_rle(&bytes[done..], &mut data);
    Raw { kind, data, marks }
}

fn integer_stream(kind: i32, values: &[i64], signed: bool, at: &[usize]) -> Raw {
    grouped(kind, at, true, |range, out| {
        int_rle(&values[range], signed, out)
    })
}

/// Cập nhật thống kê của từng mục theo vị trí giá trị trong mục đó.
fn each(at: &[usize], groups: &mut [Stats], mut update: impl FnMut(&mut Stats, usize)) {
    for (stats, pair) in groups.iter_mut().zip(at.windows(2)) {
        for index in pair[0]..pair[1] {
            update(stats, index);
        }
    }
}

fn select(child: &ArrayRef, rows: impl Iterator<Item = usize>) -> Result<ArrayRef> {
    let rows = rows
        .map(|row| u32::try_from(row).map_err(|_| EngineError::BatchTooLarge))
        .collect::<Result<Vec<_>>>()?;
    Ok(take(child.as_ref(), &UInt32Array::from(rows), None)?)
}

fn mismatch(data_type: &DataType) -> EngineError {
    EngineError::internal(format!("OrcWrite không ghi được cột {data_type}"))
}

/// Giá trị của cột số nguyên, DATE, TIMESTAMP ở các dòng khác null.
#[allow(clippy::useless_conversion)]
fn integers(array: &dyn Array, valid: &[usize]) -> Result<Vec<i64>> {
    macro_rules! widen {
        ($type:ty) => {{
            let values = array
                .as_primitive_opt::<$type>()
                .ok_or_else(|| mismatch(array.data_type()))?;
            valid
                .iter()
                .map(|&row| i64::from(values.value(row)))
                .collect()
        }};
    }
    Ok(match array.data_type() {
        DataType::Int8 => widen!(Int8Type),
        DataType::Int16 => widen!(Int16Type),
        DataType::Int32 => widen!(Int32Type),
        DataType::Int64 => widen!(Int64Type),
        DataType::Date32 => widen!(Date32Type),
        DataType::Timestamp(TimeUnit::Microsecond, _) => widen!(TimestampMicrosecondType),
        other => return Err(mismatch(other)),
    })
}

/// Từ điển xếp tăng dần kèm vị trí của từng giá trị. None khi hơn 80% giá trị khác nhau, theo
/// mặc định của orc.dictionary.key.threshold.
fn dictionary<'a>(values: &[&'a [u8]]) -> Option<(Vec<&'a [u8]>, Vec<i64>)> {
    let crowded = |entries: usize, seen: usize| entries * 5 > seen * 4;
    let mut known: HashMap<&[u8], usize> = HashMap::new();
    let mut entries: Vec<&[u8]> = Vec::new();
    let mut indices = Vec::with_capacity(values.len());
    for (seen, &value) in values.iter().enumerate() {
        if seen == DICTIONARY_PROBE && crowded(entries.len(), seen) {
            return None;
        }
        indices.push(*known.entry(value).or_insert_with(|| {
            entries.push(value);
            entries.len() - 1
        }));
    }
    if entries.is_empty() || crowded(entries.len(), values.len()) {
        return None;
    }
    let mut order: Vec<usize> = (0..entries.len()).collect();
    order.sort_unstable_by_key(|&index| entries[index]);
    let mut ranks = vec![0; entries.len()];
    for (rank, &index) in (0..).zip(&order) {
        ranks[index] = rank;
    }
    let sorted = order.iter().map(|&index| entries[index]).collect();
    Some((
        sorted,
        indices.into_iter().map(|index| ranks[index]).collect(),
    ))
}

/// Nano giây nén số 0 ở cuối theo đặc tả ORC.
fn format_nanos(nanos: u64) -> u64 {
    if nanos == 0 || !nanos.is_multiple_of(100) {
        return nanos << 3;
    }
    let mut value = nanos / 100;
    let mut zeros = 1;
    while value.is_multiple_of(10) && zeros < 7 {
        value /= 10;
        zeros += 1;
    }
    value << 3 | zeros
}

/// Giây và nano như TimestampTreeWriter. Giây được cắt về 0 từ mili giây, kể cả số âm.
fn split_micros(micros: i64, base: i64) -> (i64, i64) {
    let seconds = micros.div_euclid(1000) / 1000 - base;
    let nanos = micros.rem_euclid(1_000_000) as u64 * 1000;
    (seconds, format_nanos(nanos) as i64)
}

/// Ghi một cột cùng các cột con. `bounds` là dòng đầu của từng mục và số dòng của mảng.
pub(super) fn encode(
    node: &proto::OrcWriteType,
    array: &dyn Array,
    bounds: &[usize],
    calendar: &HybridCalendar,
    out: &mut Vec<Encoded>,
) -> Result<()> {
    let rows = array.len();
    let valid: Vec<usize> = (0..rows).filter(|&row| array.is_valid(row)).collect();
    // Vị trí đầu từng mục tính theo số giá trị khác null
    let at: Vec<usize> = bounds
        .iter()
        .map(|&bound| valid.partition_point(|&row| row < bound))
        .collect();
    let mut groups: Vec<Stats> = bounds
        .windows(2)
        .zip(at.windows(2))
        .map(|(bound, values)| {
            let mut stats = Stats::new(detail(node));
            stats.count = (values[1] - values[0]) as u64;
            stats.has_null = values[1] - values[0] < bound[1] - bound[0];
            stats
        })
        .collect();
    let mut streams = Vec::new();
    if valid.len() < rows {
        let present: Vec<bool> = (0..rows).map(|row| array.is_valid(row)).collect();
        streams.push(booleans(PRESENT, &present, bounds));
    }
    let wrong = || mismatch(array.data_type());
    let mut encoding = DIRECT_V2;
    let mut dictionary_size = None;
    // Cột con cần ghi sau cột này, kèm mốc của từng mục
    let mut children: Vec<(ArrayRef, Vec<usize>)> = Vec::new();

    match node.kind {
        BOOLEAN => {
            encoding = DIRECT;
            let column = array.as_boolean_opt().ok_or_else(wrong)?;
            let values: Vec<bool> = valid.iter().map(|&row| column.value(row)).collect();
            each(&at, &mut groups, |stats, i| stats.boolean(values[i]));
            streams.push(booleans(DATA, &values, &at));
        }
        BYTE => {
            encoding = DIRECT;
            let values = integers(array, &valid)?;
            each(&at, &mut groups, |stats, i| stats.integer(values[i]));
            let bytes: Vec<u8> = values.iter().map(|&value| value as u8).collect();
            streams.push(grouped(DATA, &at, true, |range, out| {
                byte_rle(&bytes[range], out)
            }));
        }
        SHORT | INT | LONG | DATE => {
            let mut values = integers(array, &valid)?;
            if node.kind == DATE {
                values.iter_mut().for_each(|day| *day = hybrid_day(*day));
            }
            each(&at, &mut groups, |stats, i| stats.integer(values[i]));
            streams.push(integer_stream(DATA, &values, true, &at));
        }
        FLOAT => {
            encoding = DIRECT;
            let column = array.as_primitive_opt::<Float32Type>().ok_or_else(wrong)?;
            let values: Vec<f32> = valid.iter().map(|&row| column.value(row)).collect();
            each(&at, &mut groups, |stats, i| {
                stats.double(f64::from(values[i]))
            });
            streams.push(grouped(DATA, &at, false, |range, out| {
                out.extend(values[range].iter().flat_map(|v| v.to_le_bytes()))
            }));
        }
        DOUBLE => {
            encoding = DIRECT;
            let column = array.as_primitive_opt::<Float64Type>().ok_or_else(wrong)?;
            let values: Vec<f64> = valid.iter().map(|&row| column.value(row)).collect();
            each(&at, &mut groups, |stats, i| stats.double(values[i]));
            streams.push(grouped(DATA, &at, false, |range, out| {
                out.extend(values[range].iter().flat_map(|v| v.to_le_bytes()))
            }));
        }
        STRING | BINARY => {
            let column = array.as_binary_opt::<i32>().ok_or_else(wrong)?;
            let values: Vec<&[u8]> = valid.iter().map(|&row| column.value(row)).collect();
            each(&at, &mut groups, |stats, i| stats.bytes(values[i]));
            let repeated = (node.kind == STRING).then(|| dictionary(&values)).flatten();
            if let Some((entries, indices)) = repeated {
                encoding = DICTIONARY_V2;
                dictionary_size =
                    Some(u32::try_from(entries.len()).map_err(|_| EngineError::BatchTooLarge)?);
                streams.push(integer_stream(DATA, &indices, false, &at));
                streams.push(Raw {
                    kind: DICTIONARY_DATA,
                    data: entries.concat(),
                    marks: Vec::new(),
                });
                let lengths: Vec<i64> = entries.iter().map(|e| e.len() as i64).collect();
                let mut data = Vec::new();
                int_rle(&lengths, false, &mut data);
                streams.push(Raw {
                    kind: LENGTH,
                    data,
                    marks: Vec::new(),
                });
            } else {
                streams.push(grouped(DATA, &at, false, |range, out| {
                    values[range]
                        .iter()
                        .for_each(|value| out.extend_from_slice(value))
                }));
                let lengths: Vec<i64> = values.iter().map(|v| v.len() as i64).collect();
                streams.push(integer_stream(LENGTH, &lengths, false, &at));
            }
        }
        DECIMAL => {
            let column = array
                .as_primitive_opt::<Decimal128Type>()
                .ok_or_else(wrong)?;
            let values: Vec<i128> = valid.iter().map(|&row| column.value(row)).collect();
            each(&at, &mut groups, |stats, i| stats.decimal(values[i]));
            streams.push(grouped(DATA, &at, false, |range, out| {
                values[range]
                    .iter()
                    .for_each(|&value| signed_varint(value, out))
            }));
            let scales = vec![i64::from(node.scale); values.len()];
            streams.push(integer_stream(SECONDARY, &scales, true, &at));
        }
        TIMESTAMP => {
            let (values, walls): (Vec<i64>, Vec<i64>) = integers(array, &valid)?
                .into_iter()
                .map(|micros| calendar.timestamp(micros))
                .unzip();
            each(&at, &mut groups, |stats, i| stats.integer(walls[i]));
            let (seconds, nanos): (Vec<i64>, Vec<i64>) = values
                .iter()
                .map(|&micros| split_micros(micros, calendar.base()))
                .unzip();
            streams.push(integer_stream(DATA, &seconds, true, &at));
            streams.push(integer_stream(SECONDARY, &nanos, false, &at));
        }
        LIST | MAP => {
            let (offsets, parts) = if node.kind == LIST {
                let list = array.as_list_opt::<i32>().ok_or_else(wrong)?;
                (list.value_offsets(), vec![list.values()])
            } else {
                let map = array.as_map_opt().ok_or_else(wrong)?;
                (map.value_offsets(), vec![map.keys(), map.values()])
            };
            let span = |row: usize| offsets[row] as usize..offsets[row + 1] as usize;
            let lengths: Vec<i64> = valid.iter().map(|&row| span(row).len() as i64).collect();
            each(&at, &mut groups, |stats, i| {
                stats.collection(lengths[i] as u64)
            });
            streams.push(integer_stream(LENGTH, &lengths, false, &at));
            let marks: Vec<usize> = at
                .iter()
                .map(|&end| lengths[..end].iter().sum::<i64>() as usize)
                .collect();
            for part in parts {
                let child = select(part, valid.iter().flat_map(|&row| span(row)))?;
                children.push((child, marks.clone()));
            }
        }
        STRUCT => {
            encoding = DIRECT;
            let parts = array.as_struct_opt().ok_or_else(wrong)?;
            for column in parts.columns() {
                let child = if valid.len() == rows {
                    ArrayRef::clone(column)
                } else {
                    select(column, valid.iter().copied())?
                };
                children.push((child, at.clone()));
            }
        }
        other => {
            return Err(EngineError::internal(format!(
                "OrcWrite chưa ghi kiểu ORC số {other}"
            )))
        }
    }
    if children.len() != node.children.len() {
        return Err(EngineError::internal(
            "cây kiểu của OrcWrite không khớp dữ liệu",
        ));
    }
    out.push(Encoded {
        encoding,
        dictionary_size,
        streams,
        groups,
    });
    for (child, (array, bounds)) in node.children.iter().zip(children) {
        encode(child, array.as_ref(), &bounds, calendar, out)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nano_va_giay_nhu_orc() {
        // Đặc tả ORC v1: 1000 ghi là 0x0a, 100000 ghi là 0x0c
        assert_eq!((format_nanos(1000), format_nanos(100_000)), (0x0a, 0x0c));
        assert_eq!(format_nanos(7), 7 << 3);
        // Cùng quy ước đọc với timestamp_micros của scan/orc/column.rs
        assert_eq!(split_micros(-1_500_000, 10).0, -11);
        assert_eq!(split_micros(-999_999, 10).0, -11);
        assert_eq!(split_micros(0, 10).0, -10);
    }

    #[test]
    fn tu_dien_xep_tang_dan() {
        let values: Vec<&[u8]> = vec![b"b", b"a", b"b", b"c", b"a"];
        let (entries, indices) = dictionary(&values).unwrap();
        assert_eq!(entries, [b"a", b"b", b"c"]);
        assert_eq!(indices, [1, 0, 1, 2, 0]);
        assert!(dictionary(&values[1..4]).is_none());
        assert!(dictionary(&[]).is_none());
    }

    #[test]
    fn run_boolean_cat_theo_muc() {
        // 20 bit đúng, mục thứ hai bắt đầu ở bit 2 của byte 1
        let stream = booleans(DATA, &[true; 20], &[0, 10, 20]);
        assert_eq!(stream.data, [0xff, 0xff, 0xfe, 0xff, 0xf0]);
        let positions: Vec<_> = stream.marks.iter().map(|m| (m.offset, m.bit)).collect();
        assert_eq!(positions, [(0, Some(0)), (2, Some(2))]);
    }
}
