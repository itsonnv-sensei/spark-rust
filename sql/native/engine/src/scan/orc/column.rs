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

//! Giải mã một cột thành mảng Arrow. Giá trị được giải theo đoạn rồi mới rải về đúng dòng.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    new_null_array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, ListArray, MapArray,
    PrimitiveArray, StructArray, TimestampMicrosecondArray,
};
use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type,
};

use super::compression::{ByteStream, Positions};
use super::corrupt;
use super::proto::RowIndex;
use super::rle::{read_big_varint, BoolRle, ByteRle, IntRle};
use crate::error::{EngineError, Result};

/// Số phần tử tối đa của một mảng con trong một batch.
const MAX_ELEMENTS: usize = 1 << 24;
/// Số byte chuỗi tối đa của một cột trong một batch.
const MAX_STRING_BYTES: usize = 256 * 1024 * 1024;
/// Số byte chỉ cấp trước tới mức này vì độ dài khai trong file hỏng có thể rất lớn.
pub(super) const PREALLOCATE: usize = 16 * 1024 * 1024;
/// Số độ dài cấp trước tối đa.
const PREALLOCATE_LENGTHS: usize = 1 << 16;
/// Mục từ điển không dài hơn mức này được chép cả khối rồi cắt phần thừa.
const SHORT: usize = 32;

/// Giới hạn độ dài của CHAR và VARCHAR.
#[derive(Debug, Clone, Copy)]
pub(super) struct Limit {
    /// Số ký tự tối đa.
    pub length: usize,
    /// CHAR bị cắt dấu cách ở cuối.
    pub trim: bool,
}

impl Limit {
    /// Số byte được giữ lại của một giá trị.
    fn keep(&self, value: &[u8]) -> usize {
        let mut end = char_prefix(value, self.length);
        if self.trim {
            while end > 0 && value[end - 1] == b' ' {
                end -= 1;
            }
        }
        end
    }
}

/// Số byte của `length` ký tự UTF-8 đầu tiên.
fn char_prefix(bytes: &[u8], length: usize) -> usize {
    bytes
        .iter()
        .enumerate()
        .filter(|(_, byte)| (**byte & 0xc0) != 0x80)
        .nth(length)
        .map_or(bytes.len(), |(index, _)| index)
}

/// Cắt từng giá trị CHAR hoặc VARCHAR rồi dồn lại, `lengths` nhận độ dài mới.
fn apply_limit(lengths: &mut [usize], bytes: &mut Vec<u8>, limit: Limit) {
    let (mut read, mut write) = (0, 0);
    for length in lengths {
        let keep = limit.keep(&bytes[read..read + *length]);
        bytes.copy_within(read..read + keep, write);
        read += *length;
        write += keep;
        *length = keep;
    }
    bytes.truncate(write);
}

/// Đọc `count` độ dài không âm có tổng không quá `limit`.
pub(super) fn read_lengths(
    rle: &mut IntRle,
    count: usize,
    limit: usize,
) -> Result<(Vec<usize>, usize)> {
    let mut lengths = Vec::with_capacity(count.min(PREALLOCATE_LENGTHS));
    let mut total = 0_usize;
    rle.read(count, |run| {
        for &value in run {
            let length = usize::try_from(value).map_err(|_| corrupt("độ dài không hợp lệ"))?;
            total = total
                .checked_add(length)
                .filter(|&total| total <= limit)
                .ok_or(EngineError::BatchTooLarge)?;
            lengths.push(length);
        }
        Ok(())
    })?;
    Ok((lengths, total))
}

/// Từ điển của một stripe, dựng một lần và dùng cho mọi batch.
pub(super) struct Dictionary {
    /// Một mốc đầu cho mỗi mục và một mốc cuối.
    offsets: Vec<u32>,
    /// Byte của mọi mục, thêm `SHORT` byte 0 ở cuối.
    bytes: Vec<u8>,
}

impl Dictionary {
    /// `lengths` là độ dài từng mục trong `bytes`, tổng không quá `u32::MAX`.
    pub fn new(mut lengths: Vec<usize>, mut bytes: Vec<u8>, limit: Option<Limit>) -> Self {
        if let Some(limit) = limit {
            apply_limit(&mut lengths, &mut bytes, limit);
        }
        let mut offsets = Vec::with_capacity(lengths.len() + 1);
        let mut end = 0_u32;
        offsets.push(0);
        offsets.extend(lengths.iter().map(|&length| {
            end += length as u32;
            end
        }));
        bytes.resize(bytes.len() + SHORT, 0);
        Self { offsets, bytes }
    }

    pub fn memory(&self) -> usize {
        self.bytes.len() + self.offsets.len() * std::mem::size_of::<u32>()
    }

    /// Vị trí đầu và độ dài của một mục.
    fn entry(&self, index: i64) -> Option<(u32, u32)> {
        let index = usize::try_from(index).ok()?;
        let &[start, end] = self.offsets.get(index..)?.first_chunk::<2>()?;
        Some((start, end - start))
    }

    /// Ghép byte của các mục theo thứ tự, `total` là tổng độ dài.
    fn gather(&self, entries: &[(u32, u32)], total: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(total + SHORT);
        for &(start, length) in entries {
            let (start, length) = (start as usize, length as usize);
            match self.bytes[start..].first_chunk::<SHORT>() {
                Some(chunk) if length <= SHORT => {
                    let end = bytes.len() + length;
                    bytes.extend_from_slice(chunk);
                    bytes.truncate(end);
                }
                _ => bytes.extend_from_slice(&self.bytes[start..start + length]),
            }
        }
        bytes
    }
}

#[derive(Clone)]
pub(super) enum Decoder {
    Boolean(BoolRle),
    Byte(ByteRle),
    Integer(IntRle),
    Float(ByteStream),
    Double(ByteStream),
    Direct {
        data: ByteStream,
        lengths: IntRle,
        limit: Option<Limit>,
    },
    Dictionary {
        indices: IntRle,
        dictionary: Arc<Dictionary>,
    },
    Decimal {
        data: ByteStream,
        scales: IntRle,
    },
    Timestamp {
        seconds: IntRle,
        nanos: IntRle,
        /// Giây của 2015-01-01 00:00 theo múi giờ lúc ghi file.
        base: i64,
    },
    /// None là trường không có trong file.
    Struct(Vec<Option<Column>>),
    List {
        lengths: IntRle,
        element: Box<Column>,
    },
    Map {
        lengths: IntRle,
        key: Box<Column>,
        value: Box<Column>,
    },
}

#[derive(Clone)]
pub(super) struct Column {
    /// Số thứ tự cột ORC.
    pub id: u32,
    /// None khi mọi giá trị đều có mặt.
    pub present: Option<BoolRle>,
    pub data_type: DataType,
    pub decoder: Decoder,
}

fn wrong_type(data_type: &DataType) -> EngineError {
    EngineError::internal(format!("cột ORC không đọc được thành {data_type}"))
}

fn nulls(valid: Option<&[bool]>) -> Option<NullBuffer> {
    valid.map(NullBuffer::from)
}

/// Bitmap null khi thêm các giá trị bị tràn, `overflow` là thứ tự trong các giá trị có mặt.
fn without(valid: Option<&[bool]>, rows: usize, overflow: &[usize]) -> Option<NullBuffer> {
    if overflow.is_empty() {
        return nulls(valid);
    }
    let mut mask = valid.map_or_else(|| vec![true; rows], <[bool]>::to_vec);
    let present: Vec<usize> = (0..rows).filter(|&row| mask[row]).collect();
    for &at in overflow {
        mask[present[at]] = false;
    }
    Some(NullBuffer::from(mask))
}

/// Rải các giá trị liền nhau về đúng dòng, dòng null nhận giá trị mặc định.
fn spread<T: Copy + Default>(mut values: Vec<T>, valid: Option<&[bool]>) -> Vec<T> {
    let Some(valid) = valid else {
        return values;
    };
    let mut next = values.len();
    values.resize(valid.len(), T::default());
    // Đi từ cuối nên giá trị chưa chuyển không bị ghi đè
    for (at, &present) in valid.iter().enumerate().rev() {
        values[at] = if present {
            next -= 1;
            values[next]
        } else {
            T::default()
        };
    }
    values
}

/// Thêm các số của file vào `values`, lỗi khi có số không vừa kiểu đích.
fn narrow<N: TryFrom<i64> + Default>(
    values: &mut Vec<N>,
    run: impl Iterator<Item = i64>,
) -> Result<()> {
    let mut fits = true;
    values.extend(run.map(|value| {
        N::try_from(value).unwrap_or_else(|_| {
            fits = false;
            N::default()
        })
    }));
    if fits {
        Ok(())
    } else {
        Err(EngineError::internal(
            "số nguyên của file không vừa kiểu cần đọc",
        ))
    }
}

/// Nơi lấy số nguyên của cột.
enum Numbers<'a> {
    Byte(&'a mut ByteRle),
    Run(&'a mut IntRle),
}

fn integers<T: ArrowPrimitiveType>(
    source: Numbers,
    dense: usize,
    rows: usize,
    valid: Option<&[bool]>,
) -> Result<ArrayRef>
where
    T::Native: TryFrom<i64>,
{
    let mut values: Vec<T::Native> = Vec::with_capacity(rows);
    match source {
        Numbers::Run(rle) => {
            rle.read(dense, |run| narrow(&mut values, run.iter().copied()))?;
        }
        Numbers::Byte(rle) => {
            let mut bytes = Vec::with_capacity(dense);
            rle.read(dense, &mut bytes)?;
            narrow(&mut values, bytes.iter().map(|&b| i64::from(b as i8)))?;
        }
    }
    let values = spread(values, valid);
    Ok(Arc::new(PrimitiveArray::<T>::new(
        values.into(),
        nulls(valid),
    )))
}

fn integer_array(
    data_type: &DataType,
    source: Numbers,
    dense: usize,
    rows: usize,
    valid: Option<&[bool]>,
) -> Result<ArrayRef> {
    match data_type {
        DataType::Int8 => integers::<Int8Type>(source, dense, rows, valid),
        DataType::Int16 => integers::<Int16Type>(source, dense, rows, valid),
        DataType::Int32 => integers::<Int32Type>(source, dense, rows, valid),
        DataType::Int64 => integers::<Int64Type>(source, dense, rows, valid),
        DataType::Date32 => integers::<Date32Type>(source, dense, rows, valid),
        other => Err(wrong_type(other)),
    }
}

/// Số thực ghi liền nhau theo little endian.
fn reals<const N: usize, T: Copy + Default>(
    data: &mut ByteStream,
    dense: usize,
    rows: usize,
    valid: Option<&[bool]>,
    convert: impl Fn([u8; N]) -> T,
) -> Result<Vec<T>> {
    let mut values = Vec::with_capacity(rows);
    data.fixed(dense, &mut values, convert)?;
    Ok(spread(values, valid))
}

/// Offset của mọi dòng, dòng null dài 0. Tổng độ dài đã được chặn dưới mức tối đa của i32.
fn offset_buffer(
    mut lengths: impl Iterator<Item = usize>,
    rows: usize,
    valid: Option<&[bool]>,
) -> OffsetBuffer<i32> {
    let mut offsets = Vec::with_capacity(rows + 1);
    offsets.push(0_i32);
    let mut end = 0_usize;
    offsets.extend((0..rows).map(|row| {
        if valid.is_none_or(|valid| valid[row]) {
            end += lengths.next().unwrap_or(0);
        }
        end as i32
    }));
    OffsetBuffer::new(offsets.into())
}

/// Mảng Binary từ độ dài các dòng có giá trị và byte ghép liền của chúng.
fn binary(
    lengths: impl Iterator<Item = usize>,
    bytes: Vec<u8>,
    rows: usize,
    valid: Option<&[bool]>,
) -> Result<ArrayRef> {
    let offsets = offset_buffer(lengths, rows, valid);
    let array = BinaryArray::try_new(offsets, Buffer::from_vec(bytes), nulls(valid))?;
    Ok(Arc::new(array))
}

impl Column {
    /// Đọc `count` dòng. Dòng mà cha null thì không tốn giá trị nào trong stream của cột.
    pub fn read(&mut self, count: usize, parent: Option<&[bool]>) -> Result<ArrayRef> {
        let own = match self.present.as_mut() {
            None => None,
            Some(present) => {
                let wanted = parent.map_or(count, |rows| rows.iter().filter(|&&row| row).count());
                let mut bits = Vec::with_capacity(count);
                present.read(wanted, &mut bits)?;
                Some(match parent {
                    None => bits,
                    Some(parent) => {
                        let mut bits = bits.into_iter();
                        parent
                            .iter()
                            .map(|&row| row && bits.next().unwrap_or(false))
                            .collect()
                    }
                })
            }
        };
        // None khi mọi dòng đều có giá trị
        let valid = own
            .as_deref()
            .or(parent)
            .filter(|rows| rows.contains(&false));
        let dense = valid.map_or(count, |rows| rows.iter().filter(|&&row| row).count());
        let array: ArrayRef = match &mut self.decoder {
            Decoder::Boolean(rle) => {
                let mut values = Vec::with_capacity(count);
                rle.read(dense, &mut values)?;
                let values = BooleanBuffer::from(spread(values, valid));
                Arc::new(BooleanArray::new(values, nulls(valid)))
            }
            Decoder::Byte(rle) => {
                integer_array(&self.data_type, Numbers::Byte(rle), dense, count, valid)?
            }
            Decoder::Integer(rle) => {
                integer_array(&self.data_type, Numbers::Run(rle), dense, count, valid)?
            }
            Decoder::Float(data) => {
                let values = reals(data, dense, count, valid, f32::from_le_bytes)?;
                Arc::new(PrimitiveArray::<Float32Type>::new(
                    values.into(),
                    nulls(valid),
                ))
            }
            Decoder::Double(data) => {
                let values = reals(data, dense, count, valid, f64::from_le_bytes)?;
                Arc::new(PrimitiveArray::<Float64Type>::new(
                    values.into(),
                    nulls(valid),
                ))
            }
            Decoder::Direct {
                data,
                lengths,
                limit,
            } => {
                let (mut sizes, total) = read_lengths(lengths, dense, MAX_STRING_BYTES)?;
                let mut bytes = Vec::with_capacity(total.min(PREALLOCATE));
                data.append(&mut bytes, total)?;
                if let Some(limit) = *limit {
                    apply_limit(&mut sizes, &mut bytes, limit);
                }
                binary(sizes.into_iter(), bytes, count, valid)?
            }
            Decoder::Dictionary {
                indices,
                dictionary,
            } => {
                let mut entries = Vec::with_capacity(dense);
                let mut total = 0_usize;
                indices.read(dense, |run| {
                    for &index in run {
                        let (start, length) = dictionary
                            .entry(index)
                            .ok_or_else(|| corrupt("chỉ số từ điển ngoài phạm vi"))?;
                        total = total.saturating_add(length as usize);
                        if total > MAX_STRING_BYTES {
                            return Err(EngineError::BatchTooLarge);
                        }
                        entries.push((start, length));
                    }
                    Ok(())
                })?;
                let bytes = dictionary.gather(&entries, total);
                let sizes = entries.iter().map(|&(_, length)| length as usize);
                binary(sizes, bytes, count, valid)?
            }
            Decoder::Decimal { data, scales } => {
                let DataType::Decimal128(precision, scale) = self.data_type else {
                    return Err(wrong_type(&self.data_type));
                };
                let mut from = Vec::with_capacity(dense);
                scales.read(dense, |run| {
                    from.extend_from_slice(run);
                    Ok(())
                })?;
                let mut values = Vec::with_capacity(count);
                let mut overflow = Vec::new();
                for (at, &from) in from.iter().enumerate() {
                    let unscaled = read_big_varint(data)?;
                    let value = rescale(unscaled, from, precision, scale);
                    if value.is_none() {
                        overflow.push(at);
                    }
                    values.push(value.unwrap_or(0));
                }
                let values = spread(values, valid);
                let array = Decimal128Array::new(values.into(), without(valid, count, &overflow));
                Arc::new(array.with_precision_and_scale(precision, scale)?)
            }
            Decoder::Timestamp {
                seconds,
                nanos,
                base,
            } => {
                let DataType::Timestamp(_, zone) = &self.data_type else {
                    return Err(wrong_type(&self.data_type));
                };
                let base = *base;
                let mut whole = Vec::with_capacity(dense);
                seconds.read(dense, |run| {
                    whole.extend_from_slice(run);
                    Ok(())
                })?;
                let mut values = Vec::with_capacity(count);
                let mut next = whole.iter();
                nanos.read(dense, |run| {
                    for (&nano, &second) in run.iter().zip(&mut next) {
                        values.push(timestamp_micros(base, second, nano as u64)?);
                    }
                    Ok(())
                })?;
                let values = spread(values, valid);
                let array = TimestampMicrosecondArray::new(values.into(), nulls(valid));
                Arc::new(array.with_timezone_opt(zone.clone()))
            }
            Decoder::Struct(children) => {
                let DataType::Struct(fields) = &self.data_type else {
                    return Err(wrong_type(&self.data_type));
                };
                let arrays = children
                    .iter_mut()
                    .zip(fields)
                    .map(|(child, field)| match child {
                        Some(child) => child.read(count, valid),
                        None => Ok(new_null_array(field.data_type(), count)),
                    })
                    .collect::<Result<Vec<_>>>()?;
                let array =
                    StructArray::try_new_with_length(fields.clone(), arrays, nulls(valid), count)?;
                Arc::new(array)
            }
            Decoder::List { lengths, element } => {
                let DataType::List(field) = &self.data_type else {
                    return Err(wrong_type(&self.data_type));
                };
                let (sizes, total) = read_lengths(lengths, dense, MAX_ELEMENTS)?;
                let offsets = offset_buffer(sizes.into_iter(), count, valid);
                let values = element.read(total, None)?;
                let array = ListArray::try_new(Arc::clone(field), offsets, values, nulls(valid))?;
                Arc::new(array)
            }
            Decoder::Map {
                lengths,
                key,
                value,
            } => {
                let DataType::Map(field, sorted) = &self.data_type else {
                    return Err(wrong_type(&self.data_type));
                };
                let DataType::Struct(fields) = field.data_type() else {
                    return Err(wrong_type(&self.data_type));
                };
                let (sizes, total) = read_lengths(lengths, dense, MAX_ELEMENTS)?;
                let offsets = offset_buffer(sizes.into_iter(), count, valid);
                let arrays = vec![key.read(total, None)?, value.read(total, None)?];
                let entries =
                    StructArray::try_new_with_length(fields.clone(), arrays, None, total)?;
                let array =
                    MapArray::try_new(Arc::clone(field), offsets, entries, nulls(valid), *sorted)?;
                Arc::new(array)
            }
        };
        Ok(array)
    }

    /// Đặt cột và mọi cột con về đầu row group `group`.
    pub fn seek(&mut self, group: usize, indexes: &HashMap<u32, RowIndex>) -> Result<()> {
        let entry = indexes
            .get(&self.id)
            .and_then(|index| index.entry.get(group))
            .ok_or_else(|| corrupt("thiếu chỉ mục dòng"))?;
        let positions = &mut Positions::new(&entry.positions);
        if let Some(present) = self.present.as_mut() {
            present.seek(positions)?;
        }
        match &mut self.decoder {
            Decoder::Boolean(rle) => rle.seek(positions)?,
            Decoder::Byte(rle) => rle.seek(positions)?,
            Decoder::Integer(rle) => rle.seek(positions)?,
            Decoder::Float(data) | Decoder::Double(data) => data.seek(positions)?,
            Decoder::Direct { data, lengths, .. } => {
                data.seek(positions)?;
                lengths.seek(positions)?;
            }
            Decoder::Dictionary { indices, .. } => indices.seek(positions)?,
            Decoder::Decimal { data, scales } => {
                data.seek(positions)?;
                scales.seek(positions)?;
            }
            Decoder::Timestamp { seconds, nanos, .. } => {
                seconds.seek(positions)?;
                nanos.seek(positions)?;
            }
            Decoder::Struct(children) => {
                for child in children.iter_mut().flatten() {
                    child.seek(group, indexes)?;
                }
            }
            Decoder::List { lengths, element } => {
                lengths.seek(positions)?;
                element.seek(group, indexes)?;
            }
            Decoder::Map {
                lengths,
                key,
                value,
            } => {
                lengths.seek(positions)?;
                key.seek(group, indexes)?;
                value.seek(group, indexes)?;
            }
        }
        if !positions.finished() {
            return Err(corrupt("chỉ mục dòng thừa vị trí"));
        }
        Ok(())
    }
}

/// Giải nén số 0 ở cuối phần nano giây.
fn parse_nanos(encoded: u64) -> Result<i64> {
    let zeros = (encoded & 7) as u32;
    let mut nanos = encoded >> 3;
    if zeros != 0 {
        nanos = nanos.saturating_mul(10_u64.pow(zeros + 1));
    }
    i64::try_from(nanos)
        .ok()
        .filter(|&nanos| nanos <= 999_999_999)
        .ok_or_else(|| corrupt("nano giây không hợp lệ"))
}

/// Micro giây từ 1970. Giây âm được chỉnh sau khi cộng gốc như `TimestampTreeReader` của ORC.
fn timestamp_micros(base: i64, seconds: i64, encoded_nanos: u64) -> Result<i64> {
    let nanos = parse_nanos(encoded_nanos)?;
    let overflow = || corrupt("timestamp vượt giới hạn");
    let mut seconds = seconds.checked_add(base).ok_or_else(overflow)?;
    if seconds < 0 && nanos > 999_999 {
        seconds -= 1;
    }
    seconds
        .checked_mul(1_000_000)
        .and_then(|micros| micros.checked_add(nanos / 1000))
        .ok_or_else(overflow)
}

/// Đổi scale và làm tròn HALF_UP, None khi không vừa precision như `HiveDecimal`.
fn rescale(value: i128, from: i64, precision: u8, to: i8) -> Option<i128> {
    let shift = i64::from(to).checked_sub(from)?;
    let result = if shift >= 0 {
        if value == 0 {
            0
        } else {
            let factor = 10_i128.checked_pow(u32::try_from(shift).ok()?)?;
            value.checked_mul(factor)?
        }
    } else {
        // Chia cho số lớn hơn 10^38 thì kết quả luôn làm tròn về 0.
        match u32::try_from(shift.checked_neg()?)
            .ok()
            .and_then(|digits| 10_i128.checked_pow(digits))
        {
            Some(divisor) => {
                let quotient = value / divisor;
                let remainder = (value % divisor).unsigned_abs();
                if remainder >= divisor.unsigned_abs() / 2 {
                    quotient + value.signum()
                } else {
                    quotient
                }
            }
            None => 0,
        }
    };
    let bound = 10_u128.checked_pow(u32::from(precision))?;
    (result.unsigned_abs() < bound).then_some(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nano_giay_theo_dac_ta() {
        // Đặc tả ORC v1: 1000 ghi là 0x0a, 100000 ghi là 0x0c.
        assert_eq!(parse_nanos(0x0a).unwrap(), 1000);
        assert_eq!(parse_nanos(0x0c).unwrap(), 100_000);
        assert!(parse_nanos(u64::MAX).is_err());
    }

    #[test]
    fn timestamp_truoc_1970() {
        // 2015-01-01 00:00 UTC
        let base = 1_420_070_400;
        let seconds = -base - 1;
        // Nửa giây, nano là 5 kèm 8 số 0.
        let half = 5 << 3 | 7;
        assert_eq!(timestamp_micros(base, seconds, half).unwrap(), -1_500_000);
        assert_eq!(timestamp_micros(base, seconds, 0x0a).unwrap(), -999_999);
        assert_eq!(timestamp_micros(base, -base, half).unwrap(), 500_000);
    }

    #[test]
    fn decimal_doi_scale() {
        assert_eq!(rescale(12345, 3, 10, 2), Some(1235));
        assert_eq!(rescale(-12345, 3, 10, 2), Some(-1235));
        assert_eq!(rescale(12344, 3, 10, 2), Some(1234));
        assert_eq!(rescale(12, 0, 4, 2), Some(1200));
        assert_eq!(rescale(123, 0, 4, 2), None);
        assert_eq!(rescale(i128::MAX, 60, 38, 2), Some(0));
    }

    // CHAR bỏ dấu cách cuối, cắt theo ký tự như `CharTreeReader` của ORC.
    #[test]
    fn char_bo_dau_cach_cuoi() {
        let mut bytes = "áb   x  ".as_bytes().to_vec();
        let limit = Limit {
            length: 4,
            trim: true,
        };
        let mut lengths = [6, 3];
        apply_limit(&mut lengths, &mut bytes, limit);
        assert_eq!(lengths, [3, 1]);
        assert_eq!(bytes, "ábx".as_bytes());
        assert_eq!(char_prefix("áàả".as_bytes(), 2), 4);
    }

    #[test]
    fn tu_dien_ghep_muc_ngan_va_dai() {
        let long = "x".repeat(40);
        let bytes = format!("ab{long}").into_bytes();
        let dictionary = Dictionary::new(vec![2, 0, 40], bytes, None);
        let entries: Vec<_> = [2, 0, 1, 0]
            .into_iter()
            .filter_map(|index| dictionary.entry(index))
            .collect();
        let gathered = dictionary.gather(&entries, 44);
        assert_eq!(gathered, format!("{long}abab").into_bytes());
        assert!(dictionary.entry(3).is_none());
        assert!(dictionary.entry(-1).is_none());
    }

    #[test]
    fn rai_gia_tri_ve_dung_dong() {
        let valid = [false, true, false, true, true];
        assert_eq!(spread(vec![1, 2, 3], Some(&valid)), [0, 1, 0, 2, 3]);
        assert_eq!(spread(vec![1, 2], None), [1, 2]);
        let nulls = without(Some(&valid), 5, &[1]).unwrap();
        assert_eq!(
            nulls,
            NullBuffer::from(vec![false, true, false, false, true])
        );
    }
}
