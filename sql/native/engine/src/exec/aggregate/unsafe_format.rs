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

//! Ghi và đọc `UnsafeRow`, `UnsafeArrayData` của Spark.
//! Nội dung: kiểu cố định là byte little-endian, kiểu còn lại là dữ liệu chưa đệm.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, BinaryArray, BooleanArray, ListArray,
    PrimitiveArray, StructArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use crate::error::{EngineError, Result};

const NULL: u32 = u32::MAX;
/// Offset của Arrow và của `UnsafeRow` đều là i32.
const MAX_BYTES: usize = i32::MAX as usize;

fn corrupt() -> EngineError {
    EngineError::internal("vùng đệm của hàm gộp không đúng định dạng")
}

fn unsupported(data_type: &DataType) -> EngineError {
    EngineError::internal(format!("vùng đệm chưa nhận kiểu {data_type}"))
}

/// Dãy giá trị dạng nội dung, có thể null.
#[derive(Debug, Default)]
pub(super) struct Items {
    data: Vec<u8>,
    /// Vị trí và độ dài trong `data`, độ dài `NULL` nghĩa là null.
    spans: Vec<(u32, u32)>,
}

impl Items {
    pub fn len(&self) -> usize {
        self.spans.len()
    }

    pub fn get(&self, index: usize) -> Option<&[u8]> {
        let (start, length) = self.spans[index];
        (length != NULL).then(|| &self.data[start as usize..][..length as usize])
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = Option<&[u8]>> {
        (0..self.len()).map(|index| self.get(index))
    }

    pub fn push(&mut self, value: Option<&[u8]>) -> Result<()> {
        let start = self.data.len();
        match value {
            Some(value) => {
                if value.len() > MAX_BYTES - start {
                    return Err(EngineError::BatchTooLarge);
                }
                self.data.extend_from_slice(value);
                self.spans.push((start as u32, value.len() as u32));
            }
            None => self.spans.push((start as u32, NULL)),
        }
        Ok(())
    }

    /// Thêm giá trị ở dòng `row` của mảng Arrow.
    pub fn push_value(&mut self, array: &dyn Array, row: usize) -> Result<()> {
        if array.is_null(row) {
            return self.push(None);
        }
        let start = self.data.len();
        encode_value(array, row, &mut self.data)?;
        if self.data.len() > MAX_BYTES {
            return Err(EngineError::BatchTooLarge);
        }
        let length = self.data.len() - start;
        self.spans.push((start as u32, length as u32));
        Ok(())
    }

    /// Bộ nhớ đã cấp.
    pub fn size(&self) -> usize {
        self.data.capacity() + self.spans.capacity() * std::mem::size_of::<(u32, u32)>()
    }
}

/// Số byte của kiểu độ rộng cố định, None là kiểu độ dài thay đổi.
fn width(data_type: &DataType) -> Option<usize> {
    match data_type {
        DataType::Boolean | DataType::Int8 => Some(1),
        DataType::Int16 => Some(2),
        DataType::Int32 | DataType::Float32 | DataType::Date32 => Some(4),
        DataType::Int64 | DataType::Float64 | DataType::Timestamp(_, _) => Some(8),
        DataType::Decimal128(precision, _) if *precision <= 18 => Some(8),
        _ => None,
    }
}

fn wide_decimal(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Decimal128(precision, _) if *precision > 18)
}

/// Byte bù hai ngắn nhất, cao trước, như `BigInteger.toByteArray`.
fn push_big_endian(value: i128, out: &mut Vec<u8>) {
    let bytes = value.to_be_bytes();
    let mut start = 0;
    while start < 15 {
        let sign = if bytes[start + 1] & 0x80 == 0 {
            0x00
        } else {
            0xff
        };
        if bytes[start] != sign {
            break;
        }
        start += 1;
    }
    out.extend_from_slice(&bytes[start..]);
}

/// Đọc DECIMAL từ nội dung.
pub(super) fn decimal_value(precision: u8, bytes: &[u8]) -> Result<i128> {
    if precision <= 18 {
        return Ok(i128::from(i64::from_le_bytes(fixed(bytes)?)));
    }
    let Some(first) = bytes.first() else {
        return Err(corrupt());
    };
    if bytes.len() > 16 {
        return Err(corrupt());
    }
    let mut full = [if first & 0x80 == 0 { 0 } else { 0xff }; 16];
    full[16 - bytes.len()..].copy_from_slice(bytes);
    Ok(i128::from_be_bytes(full))
}

pub(super) fn fixed<const N: usize>(bytes: &[u8]) -> Result<[u8; N]> {
    bytes.try_into().map_err(|_| corrupt())
}

/// Ghi nội dung của giá trị khác null ở dòng `row`.
pub(super) fn encode_value(array: &dyn Array, row: usize, out: &mut Vec<u8>) -> Result<()> {
    macro_rules! native {
        ($type:ty) => {
            out.extend_from_slice(&array.as_primitive::<$type>().value(row).to_le_bytes())
        };
    }
    match array.data_type() {
        DataType::Boolean => out.push(u8::from(array.as_boolean().value(row))),
        DataType::Int8 => native!(Int8Type),
        DataType::Int16 => native!(Int16Type),
        DataType::Int32 => native!(Int32Type),
        DataType::Int64 => native!(Int64Type),
        DataType::Float32 => native!(Float32Type),
        DataType::Float64 => native!(Float64Type),
        DataType::Date32 => native!(Date32Type),
        DataType::Timestamp(TimeUnit::Microsecond, _) => native!(TimestampMicrosecondType),
        &DataType::Decimal128(precision, _) => {
            let value = array.as_primitive::<Decimal128Type>().value(row);
            if precision <= 18 {
                out.extend_from_slice(&(value as i64).to_le_bytes());
            } else {
                push_big_endian(value, out);
            }
        }
        DataType::Binary => out.extend_from_slice(array.as_binary::<i32>().value(row)),
        DataType::List(_) => {
            let values = array.as_list::<i32>().value(row);
            let mut items = Items::default();
            for index in 0..values.len() {
                items.push_value(values.as_ref(), index)?;
            }
            write_array(values.data_type(), items.iter(), out)?;
        }
        DataType::Struct(_) => {
            let columns = array.as_struct().columns();
            let mut items = Items::default();
            for column in columns {
                items.push_value(column.as_ref(), row)?;
            }
            let types: Vec<&DataType> = columns.iter().map(|c| c.data_type()).collect();
            write_row(&types, items.iter(), out)?;
        }
        other => return Err(unsupported(other)),
    }
    Ok(())
}

fn pad(out: &mut Vec<u8>, start: usize) {
    let length = out.len() - start;
    out.resize(start + length.div_ceil(8) * 8, 0);
}

fn set_bit(out: &mut [u8], base: usize, index: usize) {
    out[base + index / 8] |= 1 << (index % 8);
}

fn put_slot(out: &mut [u8], at: usize, offset: usize, size: usize) -> Result<()> {
    if offset > MAX_BYTES || size > MAX_BYTES {
        return Err(EngineError::BatchTooLarge);
    }
    let slot = ((offset as u64) << 32) | size as u64;
    out[at..at + 8].copy_from_slice(&slot.to_le_bytes());
    Ok(())
}

/// Nối một `UnsafeArrayData` vào cuối `out`.
pub(super) fn write_array<'a>(
    element: &DataType,
    items: impl ExactSizeIterator<Item = Option<&'a [u8]>>,
    out: &mut Vec<u8>,
) -> Result<()> {
    let count = items.len();
    let start = out.len();
    let header = 8 + count.div_ceil(64) * 8;
    let fixed_width = width(element);
    let step = fixed_width.unwrap_or(8);
    let region = count
        .checked_mul(step)
        .filter(|&bytes| bytes <= MAX_BYTES)
        .ok_or(EngineError::BatchTooLarge)?
        .div_ceil(8)
        * 8;
    out.resize(start + header + region, 0);
    out[start..start + 8].copy_from_slice(&(count as u64).to_le_bytes());
    for (index, item) in items.enumerate() {
        let slot = start + header + index * step;
        match item {
            None => set_bit(out, start + 8, index),
            Some(value) if fixed_width.is_some() => {
                if value.len() != step {
                    return Err(corrupt());
                }
                out[slot..slot + step].copy_from_slice(value);
            }
            Some(value) => {
                let offset = out.len() - start;
                out.extend_from_slice(value);
                pad(out, start);
                put_slot(out, slot, offset, value.len())?;
            }
        }
    }
    Ok(())
}

/// Nối một `UnsafeRow` vào cuối `out`.
pub(super) fn write_row<'a>(
    types: &[&DataType],
    items: impl Iterator<Item = Option<&'a [u8]>>,
    out: &mut Vec<u8>,
) -> Result<()> {
    let start = out.len();
    let bitset = types.len().div_ceil(64) * 8;
    out.resize(start + bitset + 8 * types.len(), 0);
    for (index, (data_type, item)) in types.iter().zip(items).enumerate() {
        let slot = start + bitset + index * 8;
        if item.is_none() {
            set_bit(out, start, index);
        }
        if wide_decimal(data_type) {
            // Spark giữ sẵn 16 byte cho DECIMAL rộng, kể cả khi null.
            let value = item.unwrap_or_default();
            if value.len() > 16 {
                return Err(corrupt());
            }
            let offset = out.len() - start;
            out.extend_from_slice(value);
            out.resize(start + offset + 16, 0);
            put_slot(out, slot, offset, value.len())?;
            continue;
        }
        let Some(value) = item else {
            continue;
        };
        match width(data_type) {
            Some(size) => {
                if value.len() != size {
                    return Err(corrupt());
                }
                out[slot..slot + size].copy_from_slice(value);
            }
            None => {
                let offset = out.len() - start;
                out.extend_from_slice(value);
                pad(out, start);
                put_slot(out, slot, offset, value.len())?;
            }
        }
    }
    Ok(())
}

/// `UnsafeArrayData` của một mảng byte, là khoá của `collect_set` trên BINARY.
pub(super) fn write_byte_array(bytes: &[u8], out: &mut Vec<u8>) -> Result<()> {
    if bytes.len() > MAX_BYTES / 2 {
        return Err(EngineError::BatchTooLarge);
    }
    let start = out.len();
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.resize(start + 8 + bytes.len().div_ceil(64) * 8, 0);
    out.extend_from_slice(bytes);
    pad(out, start);
    Ok(())
}

fn element_count(bytes: &[u8]) -> Result<(usize, usize)> {
    let count = bytes.get(..8).ok_or_else(corrupt)?;
    let count = u64::from_le_bytes(fixed(count)?);
    // Mỗi phần tử tốn ít nhất một bit null, chặn số quá lớn trước khi cấp bộ nhớ.
    if count > (bytes.len() as u64).saturating_mul(8) {
        return Err(corrupt());
    }
    let count = count as usize;
    Ok((count, 8 + count.div_ceil(64) * 8))
}

/// Nội dung các byte của mảng byte do `write_byte_array` ghi.
pub(super) fn read_byte_array(bytes: &[u8]) -> Result<&[u8]> {
    let (count, header) = element_count(bytes)?;
    let rest = bytes.get(header..).and_then(|rest| rest.get(..count));
    rest.ok_or_else(corrupt)
}

fn is_null(bytes: &[u8], base: usize, index: usize) -> bool {
    bytes[base + index / 8] & (1 << (index % 8)) != 0
}

/// Phần độ dài thay đổi mà ô `slot` trỏ tới, tính từ đầu cấu trúc.
fn variable<'a>(bytes: &'a [u8], slot: &[u8]) -> Result<&'a [u8]> {
    let slot = u64::from_le_bytes(fixed(slot)?);
    let (offset, size) = ((slot >> 32) as usize, (slot & 0xffff_ffff) as usize);
    let end = offset.checked_add(size).ok_or_else(corrupt)?;
    bytes.get(offset..end).ok_or_else(corrupt)
}

/// Các phần tử của một `UnsafeArrayData`.
pub(super) fn read_array<'a>(bytes: &'a [u8], element: &DataType) -> Result<Vec<Option<&'a [u8]>>> {
    let (count, header) = element_count(bytes)?;
    let fixed_width = width(element);
    let step = fixed_width.unwrap_or(8);
    let end = count.checked_mul(step).and_then(|n| n.checked_add(header));
    if end.is_none_or(|end| end > bytes.len()) {
        return Err(corrupt());
    }
    let mut items = Vec::with_capacity(count);
    for index in 0..count {
        if is_null(bytes, 8, index) {
            items.push(None);
            continue;
        }
        let slot = &bytes[header + index * step..][..step];
        items.push(Some(match fixed_width {
            Some(_) => slot,
            None => variable(bytes, slot)?,
        }));
    }
    Ok(items)
}

/// Các trường của một `UnsafeRow`.
pub(super) fn read_row<'a>(bytes: &'a [u8], types: &[&DataType]) -> Result<Vec<Option<&'a [u8]>>> {
    let bitset = types.len().div_ceil(64) * 8;
    if bytes.len() < bitset + 8 * types.len() {
        return Err(corrupt());
    }
    types
        .iter()
        .enumerate()
        .map(|(index, data_type)| {
            if is_null(bytes, 0, index) {
                return Ok(None);
            }
            let slot = &bytes[bitset + index * 8..][..8];
            Ok(Some(match width(data_type) {
                Some(size) => &slot[..size],
                None => variable(bytes, slot)?,
            }))
        })
        .collect()
}

fn primitive<T: ArrowPrimitiveType, const N: usize>(
    items: &[Option<&[u8]>],
    data_type: &DataType,
    read: fn([u8; N]) -> T::Native,
) -> Result<ArrayRef> {
    let values = items
        .iter()
        .map(|item| item.map(|bytes| fixed(bytes).map(read)).transpose())
        .collect::<Result<Vec<Option<T::Native>>>>()?;
    let array: PrimitiveArray<T> = values.into_iter().collect();
    Ok(Arc::new(array.with_data_type(data_type.clone())))
}

fn validity(items: &[Option<&[u8]>]) -> NullBuffer {
    NullBuffer::from(items.iter().map(Option::is_some).collect::<Vec<bool>>())
}

/// Dựng mảng Arrow kiểu `data_type` từ nội dung của từng phần tử.
pub(super) fn decode(data_type: &DataType, items: &[Option<&[u8]>]) -> Result<ArrayRef> {
    Ok(match data_type {
        DataType::Boolean => {
            let values = items
                .iter()
                .map(|item| {
                    item.map(|bytes| fixed::<1>(bytes).map(|b| b[0] != 0))
                        .transpose()
                })
                .collect::<Result<Vec<_>>>()?;
            Arc::new(BooleanArray::from(values))
        }
        DataType::Int8 => primitive::<Int8Type, 1>(items, data_type, i8::from_le_bytes)?,
        DataType::Int16 => primitive::<Int16Type, 2>(items, data_type, i16::from_le_bytes)?,
        DataType::Int32 => primitive::<Int32Type, 4>(items, data_type, i32::from_le_bytes)?,
        DataType::Int64 => primitive::<Int64Type, 8>(items, data_type, i64::from_le_bytes)?,
        DataType::Float32 => primitive::<Float32Type, 4>(items, data_type, f32::from_le_bytes)?,
        DataType::Float64 => primitive::<Float64Type, 8>(items, data_type, f64::from_le_bytes)?,
        DataType::Date32 => primitive::<Date32Type, 4>(items, data_type, i32::from_le_bytes)?,
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            primitive::<TimestampMicrosecondType, 8>(items, data_type, i64::from_le_bytes)?
        }
        &DataType::Decimal128(precision, _) => {
            let values = items
                .iter()
                .map(|item| item.map(|b| decimal_value(precision, b)).transpose())
                .collect::<Result<Vec<Option<i128>>>>()?;
            let array: PrimitiveArray<Decimal128Type> = values.into_iter().collect();
            Arc::new(array.with_data_type(data_type.clone()))
        }
        DataType::Binary => {
            let total: usize = items.iter().flatten().map(|bytes| bytes.len()).sum();
            if total > MAX_BYTES {
                return Err(EngineError::BatchTooLarge);
            }
            Arc::new(BinaryArray::from(items.to_vec()))
        }
        DataType::List(field) => {
            let mut children = Vec::new();
            let mut offsets = Vec::with_capacity(items.len() + 1);
            offsets.push(0_i32);
            for item in items {
                if let Some(bytes) = item {
                    children.extend(read_array(bytes, field.data_type())?);
                }
                let end = i32::try_from(children.len()).map_err(|_| EngineError::BatchTooLarge)?;
                offsets.push(end);
            }
            let values = decode(field.data_type(), &children)?;
            Arc::new(ListArray::try_new(
                Arc::clone(field),
                OffsetBuffer::new(offsets.into()),
                values,
                Some(validity(items)),
            )?)
        }
        DataType::Struct(fields) if !fields.is_empty() => {
            let types: Vec<&DataType> = fields.iter().map(|f| f.data_type()).collect();
            let mut columns = vec![Vec::with_capacity(items.len()); types.len()];
            for item in items {
                match item {
                    Some(bytes) => {
                        let row = read_row(bytes, &types)?;
                        columns.iter_mut().zip(row).for_each(|(c, v)| c.push(v));
                    }
                    None => columns.iter_mut().for_each(|c| c.push(None)),
                }
            }
            let arrays = types
                .iter()
                .zip(&columns)
                .map(|(data_type, column)| decode(data_type, column))
                .collect::<Result<Vec<_>>>()?;
            let nulls = Some(validity(items));
            Arc::new(StructArray::try_new(fields.clone(), arrays, nulls)?)
        }
        other => return Err(unsupported(other)),
    })
}

#[cfg(test)]
mod tests {
    use arrow::array::{Decimal128Array, Int32Array};

    use super::*;
    use crate::types::{list_type, struct_type};

    fn long(value: u64) -> [u8; 8] {
        value.to_le_bytes()
    }

    // Bố cục theo chú thích đầu UnsafeArrayData.java và UnsafeArrayWriter.initialize.
    #[test]
    fn mang_int_co_null() {
        let one = 1_i32.to_le_bytes();
        let two = 2_i32.to_le_bytes();
        let items = [Some(&one[..]), None, Some(&two[..])];
        let mut out = Vec::new();
        write_array(&DataType::Int32, items.into_iter(), &mut out).unwrap();
        let mut expected = Vec::new();
        expected.extend(long(3));
        expected.extend(long(0b010));
        expected.extend([1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(out, expected);
        assert_eq!(read_array(&out, &DataType::Int32).unwrap(), items.to_vec());
    }

    // Offset của chuỗi tính từ đầu mảng, phần dữ liệu đệm đủ 8 byte.
    #[test]
    fn mang_chuoi() {
        let items = [Some(&b"a"[..]), None];
        let mut out = vec![7; 8];
        write_array(&DataType::Binary, items.into_iter(), &mut out).unwrap();
        let mut expected = vec![7; 8];
        expected.extend(long(2));
        expected.extend(long(0b10));
        expected.extend(long((32 << 32) | 1));
        expected.extend(long(0));
        expected.extend([b'a', 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(out, expected);
        assert_eq!(
            read_array(&out[8..], &DataType::Binary).unwrap(),
            items.to_vec()
        );
    }

    // UnsafeRowWriter.write(Decimal) giữ 16 byte cho DECIMAL trên 18 chữ số.
    #[test]
    fn dong_co_decimal_rong_null() {
        let decimal = DataType::Decimal128(38, 0);
        let mut out = Vec::new();
        write_row(&[&decimal], [None].into_iter(), &mut out).unwrap();
        let mut expected = Vec::new();
        expected.extend(long(1));
        expected.extend(long(16 << 32));
        expected.extend([0; 16]);
        assert_eq!(out, expected);
    }

    // BigInteger.toByteArray trả dạng bù hai ngắn nhất.
    #[test]
    fn decimal_byte_ngan_nhat() {
        for (value, bytes) in [
            (0_i128, vec![0]),
            (-1, vec![0xff]),
            (127, vec![0x7f]),
            (128, vec![0x00, 0x80]),
            (-128, vec![0x80]),
            (-129, vec![0xff, 0x7f]),
        ] {
            let mut out = Vec::new();
            push_big_endian(value, &mut out);
            assert_eq!(out, bytes);
            assert_eq!(decimal_value(38, &out).unwrap(), value);
        }
    }

    #[test]
    fn mang_byte() {
        let mut out = Vec::new();
        write_byte_array(&[1, 2], &mut out).unwrap();
        let mut expected = Vec::new();
        expected.extend(long(2));
        expected.extend(long(0));
        expected.extend([1, 2, 0, 0, 0, 0, 0, 0]);
        assert_eq!(out, expected);
        assert_eq!(read_byte_array(&out).unwrap(), &[1, 2]);
    }

    #[test]
    fn struct_long_nhau_doc_lai_dung() {
        let decimal = DataType::Decimal128(38, 2);
        let numbers = Decimal128Array::from(vec![Some(-12345), None]);
        let numbers: ArrayRef = Arc::new(numbers.with_data_type(decimal.clone()));
        let ints: ArrayRef = Arc::new(Int32Array::from(vec![None, Some(5)]));
        let data_type = struct_type(vec![decimal, DataType::Int32]);
        let DataType::Struct(fields) = &data_type else {
            unreachable!()
        };
        let array = StructArray::try_new(fields.clone(), vec![numbers, ints], None).unwrap();
        let mut items = Items::default();
        items.push_value(&array, 0).unwrap();
        items.push_value(&array, 1).unwrap();
        let mut out = Vec::new();
        write_array(&data_type, items.iter(), &mut out).unwrap();
        let decoded = decode(&list_type(data_type.clone()), &[Some(&out[..])]).unwrap();
        let values = decoded.as_list::<i32>().value(0);
        assert_eq!(values.len(), 2);
        assert_eq!(values.as_struct().columns(), array.columns());
    }

    #[test]
    fn byte_hong_bi_tu_choi() {
        assert!(read_array(&[1, 0, 0], &DataType::Int32).is_err());
        assert!(read_array(&long(u64::MAX), &DataType::Int32).is_err());
        let mut slot = Vec::new();
        slot.extend(long(0));
        slot.extend(long((999 << 32) | 4));
        assert!(read_row(&slot, &[&DataType::Binary]).is_err());
    }
}
