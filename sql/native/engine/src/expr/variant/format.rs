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

//! Định dạng nhị phân của VARIANT, port từ VariantUtil.java.

use super::{VariantError, VariantResult};

pub(crate) const BASIC_TYPE_BITS: u8 = 2;
pub(crate) const BASIC_TYPE_MASK: u8 = 0x3;
pub(crate) const TYPE_INFO_MASK: u8 = 0x3F;
pub(crate) const MAX_SHORT_STR_SIZE: usize = 0x3F;

pub(crate) const PRIMITIVE: u8 = 0;
pub(crate) const SHORT_STR: u8 = 1;
pub(crate) const OBJECT: u8 = 2;
pub(crate) const ARRAY: u8 = 3;

pub(crate) const NULL: u8 = 0;
pub(crate) const TRUE: u8 = 1;
pub(crate) const FALSE: u8 = 2;
pub(crate) const INT1: u8 = 3;
pub(crate) const INT2: u8 = 4;
pub(crate) const INT4: u8 = 5;
pub(crate) const INT8: u8 = 6;
pub(crate) const DOUBLE: u8 = 7;
pub(crate) const DECIMAL4: u8 = 8;
pub(crate) const DECIMAL8: u8 = 9;
pub(crate) const DECIMAL16: u8 = 10;
pub(crate) const DATE: u8 = 11;
pub(crate) const TIMESTAMP: u8 = 12;
pub(crate) const TIMESTAMP_NTZ: u8 = 13;
pub(crate) const FLOAT: u8 = 14;
pub(crate) const BINARY: u8 = 15;
pub(crate) const LONG_STR: u8 = 16;
pub(crate) const UUID: u8 = 20;

pub(crate) const VERSION: u8 = 1;
pub(crate) const VERSION_MASK: u8 = 0x0F;

pub(crate) const U8_MAX: usize = 0xFF;
pub(crate) const U16_MAX: usize = 0xFFFF;
pub(crate) const U24_MAX: usize = 0xFF_FFFF;
pub(crate) const U32_SIZE: usize = 4;

/// Spark khi chạy test hạ giới hạn này xuống 16 MiB, ở đây dùng giá trị chạy thật.
pub(crate) const SIZE_LIMIT: usize = 128 * 1024 * 1024;

pub(crate) const MAX_DECIMAL4_PRECISION: u32 = 9;
pub(crate) const MAX_DECIMAL8_PRECISION: u32 = 18;
pub(crate) const MAX_DECIMAL16_PRECISION: u32 = 38;

/// Kiểu giá trị, nhiều mã nhị phân có thể chung một kiểu.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Type {
    Object,
    Array,
    Null,
    Boolean,
    Long,
    String,
    Double,
    Decimal,
    Date,
    Timestamp,
    TimestampNtz,
    Float,
    Binary,
    Uuid,
}

pub(crate) fn primitive_header(type_info: u8) -> u8 {
    type_info << BASIC_TYPE_BITS | PRIMITIVE
}

/// size phải không quá MAX_SHORT_STR_SIZE.
pub(crate) fn short_str_header(size: usize) -> u8 {
    (size as u8) << BASIC_TYPE_BITS | SHORT_STR
}

pub(crate) fn object_header(large_size: bool, id_size: usize, offset_size: usize) -> u8 {
    (u8::from(large_size) << (BASIC_TYPE_BITS + 4))
        | ((id_size as u8 - 1) << (BASIC_TYPE_BITS + 2))
        | ((offset_size as u8 - 1) << BASIC_TYPE_BITS)
        | OBJECT
}

pub(crate) fn array_header(large_size: bool, offset_size: usize) -> u8 {
    (u8::from(large_size) << (BASIC_TYPE_BITS + 2))
        | ((offset_size as u8 - 1) << BASIC_TYPE_BITS)
        | ARRAY
}

pub(crate) fn byte_at(value: &[u8], pos: usize) -> VariantResult<u8> {
    value.get(pos).copied().ok_or(VariantError::Malformed)
}

/// Đoạn length byte từ start, ngoài biên là dữ liệu hỏng.
pub(crate) fn slice(value: &[u8], start: usize, length: usize) -> VariantResult<&[u8]> {
    start
        .checked_add(length)
        .and_then(|end| value.get(start..end))
        .ok_or(VariantError::Malformed)
}

/// Số có dấu little endian dài từ 1 tới 8 byte.
pub(crate) fn read_long(bytes: &[u8], pos: usize, num_bytes: usize) -> VariantResult<i64> {
    if !(1..=8).contains(&num_bytes) {
        return Err(VariantError::Malformed);
    }
    let mut buffer = [0_u8; 8];
    buffer[..num_bytes].copy_from_slice(slice(bytes, pos, num_bytes)?);
    let shift = 64 - 8 * num_bytes as u32;
    Ok((i64::from_le_bytes(buffer) << shift) >> shift)
}

/// Số không dấu dài từ 1 tới 4 byte, phải vừa int không âm của Java.
pub(crate) fn read_unsigned(bytes: &[u8], pos: usize, num_bytes: usize) -> VariantResult<usize> {
    if !(1..=4).contains(&num_bytes) {
        return Err(VariantError::Malformed);
    }
    let mut buffer = [0_u8; 4];
    buffer[..num_bytes].copy_from_slice(slice(bytes, pos, num_bytes)?);
    let result = i32::from_le_bytes(buffer);
    usize::try_from(result).map_err(|_| VariantError::Malformed)
}

/// Kiểu cơ bản và thông tin kiểu trong byte đầu.
fn header(value: &[u8], pos: usize) -> VariantResult<(u8, u8)> {
    let byte = byte_at(value, pos)?;
    let type_info = (byte >> BASIC_TYPE_BITS) & TYPE_INFO_MASK;
    Ok((byte & BASIC_TYPE_MASK, type_info))
}

pub(crate) fn get_type(value: &[u8], pos: usize) -> VariantResult<Type> {
    let (basic_type, type_info) = header(value, pos)?;
    Ok(match basic_type {
        SHORT_STR => Type::String,
        OBJECT => Type::Object,
        ARRAY => Type::Array,
        _ => match type_info {
            NULL => Type::Null,
            TRUE | FALSE => Type::Boolean,
            INT1 | INT2 | INT4 | INT8 => Type::Long,
            DOUBLE => Type::Double,
            DECIMAL4 | DECIMAL8 | DECIMAL16 => Type::Decimal,
            DATE => Type::Date,
            TIMESTAMP => Type::Timestamp,
            TIMESTAMP_NTZ => Type::TimestampNtz,
            FLOAT => Type::Float,
            BINARY => Type::Binary,
            LONG_STR => Type::String,
            UUID => Type::Uuid,
            other => return Err(VariantError::UnknownPrimitiveType(other)),
        },
    })
}

/// Số byte của giá trị bắt đầu ở pos.
pub(crate) fn value_size(value: &[u8], pos: usize) -> VariantResult<usize> {
    let (basic_type, type_info) = header(value, pos)?;
    Ok(match basic_type {
        SHORT_STR => 1 + usize::from(type_info),
        OBJECT => {
            let object = handle_object(value, pos)?;
            object.data_start - pos + object.offset(value, object.size)?
        }
        ARRAY => {
            let array = handle_array(value, pos)?;
            array.data_start - pos + array.offset(value, array.size)?
        }
        _ => match type_info {
            NULL | TRUE | FALSE => 1,
            INT1 => 2,
            INT2 => 3,
            INT4 | DATE | FLOAT => 5,
            INT8 | DOUBLE | TIMESTAMP | TIMESTAMP_NTZ => 9,
            DECIMAL4 => 6,
            DECIMAL8 => 10,
            DECIMAL16 => 18,
            BINARY | LONG_STR => 1 + U32_SIZE + read_unsigned(value, pos + 1, U32_SIZE)?,
            UUID => 17,
            other => return Err(VariantError::UnknownPrimitiveType(other)),
        },
    })
}

/// Thông tin kiểu của giá trị nguyên thuỷ.
fn primitive_info(value: &[u8], pos: usize) -> VariantResult<u8> {
    match header(value, pos)? {
        (PRIMITIVE, type_info) => Ok(type_info),
        _ => Err(VariantError::Malformed),
    }
}

fn expect_primitive(value: &[u8], pos: usize, expected: u8) -> VariantResult<()> {
    if primitive_info(value, pos)? != expected {
        return Err(VariantError::Malformed);
    }
    Ok(())
}

pub(crate) fn get_boolean(value: &[u8], pos: usize) -> VariantResult<bool> {
    match primitive_info(value, pos)? {
        TRUE => Ok(true),
        FALSE => Ok(false),
        _ => Err(VariantError::Malformed),
    }
}

/// Dùng cho LONG, DATE, TIMESTAMP và TIMESTAMP_NTZ.
pub(crate) fn get_long(value: &[u8], pos: usize) -> VariantResult<i64> {
    let size = match primitive_info(value, pos)? {
        INT1 => 1,
        INT2 => 2,
        INT4 | DATE => 4,
        INT8 | TIMESTAMP | TIMESTAMP_NTZ => 8,
        _ => return Err(VariantError::Malformed),
    };
    read_long(value, pos + 1, size)
}

pub(crate) fn get_double(value: &[u8], pos: usize) -> VariantResult<f64> {
    expect_primitive(value, pos, DOUBLE)?;
    Ok(f64::from_bits(read_long(value, pos + 1, 8)? as u64))
}

pub(crate) fn get_float(value: &[u8], pos: usize) -> VariantResult<f32> {
    expect_primitive(value, pos, FLOAT)?;
    Ok(f32::from_bits(read_long(value, pos + 1, 4)? as u32))
}

/// Số chữ số của phần nguyên chưa chia scale, số 0 tính là một chữ số.
pub(crate) fn digit_count(unscaled: i128) -> u32 {
    unscaled
        .unsigned_abs()
        .checked_ilog10()
        .map_or(1, |n| n + 1)
}

/// Trả về số chưa chia scale và scale gốc.
fn get_decimal_with_original_scale(value: &[u8], pos: usize) -> VariantResult<(i128, u8)> {
    let scale = byte_at(value, pos + 1)?;
    let (unscaled, max_precision) = match primitive_info(value, pos)? {
        DECIMAL4 => (
            i128::from(read_long(value, pos + 2, 4)?),
            MAX_DECIMAL4_PRECISION,
        ),
        DECIMAL8 => (
            i128::from(read_long(value, pos + 2, 8)?),
            MAX_DECIMAL8_PRECISION,
        ),
        DECIMAL16 => {
            let mut bytes = [0_u8; 16];
            bytes.copy_from_slice(slice(value, pos + 2, 16)?);
            (i128::from_le_bytes(bytes), MAX_DECIMAL16_PRECISION)
        }
        _ => return Err(VariantError::Malformed),
    };
    if digit_count(unscaled) > max_precision || u32::from(scale) > max_precision {
        return Err(VariantError::Malformed);
    }
    Ok((unscaled, scale))
}

/// Bỏ số 0 cuối phần thập phân. Scale dừng ở 0 vì chuỗi viết ra giống scale âm của Java.
pub(crate) fn get_decimal(value: &[u8], pos: usize) -> VariantResult<(i128, u8)> {
    let (mut unscaled, mut scale) = get_decimal_with_original_scale(value, pos)?;
    if unscaled == 0 {
        return Ok((0, 0));
    }
    while scale > 0 && unscaled % 10 == 0 {
        unscaled /= 10;
        scale -= 1;
    }
    Ok((unscaled, scale))
}

/// Nội dung có tiền tố độ dài 4 byte.
fn sized(value: &[u8], pos: usize) -> VariantResult<&[u8]> {
    let length = read_unsigned(value, pos + 1, U32_SIZE)?;
    slice(value, pos + 1 + U32_SIZE, length)
}

pub(crate) fn get_binary(value: &[u8], pos: usize) -> VariantResult<&[u8]> {
    expect_primitive(value, pos, BINARY)?;
    sized(value, pos)
}

/// Byte UTF-8 của chuỗi, chưa kiểm tra mã hoá.
pub(crate) fn get_string(value: &[u8], pos: usize) -> VariantResult<&[u8]> {
    match header(value, pos)? {
        (SHORT_STR, length) => slice(value, pos + 1, usize::from(length)),
        (PRIMITIVE, LONG_STR) => sized(value, pos),
        _ => Err(VariantError::Malformed),
    }
}

/// 16 byte theo thứ tự big endian.
pub(crate) fn get_uuid(value: &[u8], pos: usize) -> VariantResult<&[u8]> {
    expect_primitive(value, pos, UUID)?;
    slice(value, pos + 1, 16)
}

/// Các vị trí trong phần đầu của object.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ObjectHeader {
    pub(crate) size: usize,
    pub(crate) id_size: usize,
    pub(crate) offset_size: usize,
    pub(crate) id_start: usize,
    pub(crate) offset_start: usize,
    pub(crate) data_start: usize,
}

impl ObjectHeader {
    pub(crate) fn id(&self, value: &[u8], index: usize) -> VariantResult<usize> {
        read_unsigned(value, self.id_start + self.id_size * index, self.id_size)
    }

    pub(crate) fn offset(&self, value: &[u8], index: usize) -> VariantResult<usize> {
        let pos = self.offset_start + self.offset_size * index;
        read_unsigned(value, pos, self.offset_size)
    }

    /// Vị trí giá trị của trường thứ index.
    pub(crate) fn element(&self, value: &[u8], index: usize) -> VariantResult<usize> {
        Ok(self.data_start + self.offset(value, index)?)
    }
}

/// Các vị trí trong phần đầu của array.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ArrayHeader {
    pub(crate) size: usize,
    pub(crate) offset_size: usize,
    pub(crate) offset_start: usize,
    pub(crate) data_start: usize,
}

impl ArrayHeader {
    pub(crate) fn offset(&self, value: &[u8], index: usize) -> VariantResult<usize> {
        let pos = self.offset_start + self.offset_size * index;
        read_unsigned(value, pos, self.offset_size)
    }

    /// Vị trí của phần tử thứ index.
    pub(crate) fn element(&self, value: &[u8], index: usize) -> VariantResult<usize> {
        Ok(self.data_start + self.offset(value, index)?)
    }
}

pub(crate) fn handle_object(value: &[u8], pos: usize) -> VariantResult<ObjectHeader> {
    let (basic_type, type_info) = header(value, pos)?;
    if basic_type != OBJECT {
        return Err(VariantError::Malformed);
    }
    let size_bytes = if (type_info >> 4) & 0x1 != 0 {
        U32_SIZE
    } else {
        1
    };
    let size = read_unsigned(value, pos + 1, size_bytes)?;
    let id_size = usize::from((type_info >> 2) & 0x3) + 1;
    let offset_size = usize::from(type_info & 0x3) + 1;
    let id_start = pos + 1 + size_bytes;
    let offset_start = id_start + size * id_size;
    Ok(ObjectHeader {
        size,
        id_size,
        offset_size,
        id_start,
        offset_start,
        data_start: offset_start + (size + 1) * offset_size,
    })
}

pub(crate) fn handle_array(value: &[u8], pos: usize) -> VariantResult<ArrayHeader> {
    let (basic_type, type_info) = header(value, pos)?;
    if basic_type != ARRAY {
        return Err(VariantError::Malformed);
    }
    let size_bytes = if (type_info >> 2) & 0x1 != 0 {
        U32_SIZE
    } else {
        1
    };
    let size = read_unsigned(value, pos + 1, size_bytes)?;
    let offset_size = usize::from(type_info & 0x3) + 1;
    let offset_start = pos + 1 + size_bytes;
    Ok(ArrayHeader {
        size,
        offset_size,
        offset_start,
        data_start: offset_start + (size + 1) * offset_size,
    })
}

/// Byte của khoá thứ id trong metadata.
pub(crate) fn get_metadata_key(metadata: &[u8], id: usize) -> VariantResult<&[u8]> {
    let offset_size = usize::from((byte_at(metadata, 0)? >> 6) & 0x3) + 1;
    let dict_size = read_unsigned(metadata, 1, offset_size)?;
    if id >= dict_size {
        return Err(VariantError::Malformed);
    }
    let string_start = 1 + (dict_size + 2) * offset_size;
    if string_start > metadata.len() {
        return Err(VariantError::Malformed);
    }
    let offset = read_unsigned(metadata, 1 + (id + 1) * offset_size, offset_size)?;
    let next = read_unsigned(metadata, 1 + (id + 2) * offset_size, offset_size)?;
    if offset > next {
        return Err(VariantError::Malformed);
    }
    slice(metadata, string_start + offset, next - offset)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Byte lấy từ VariantExpressionSuite, test to_json malformed.
    #[test]
    fn du_lieu_hong_khong_panic() {
        let int8 = [primitive_header(INT8), 0, 0, 0, 0, 0, 0, 0];
        assert_eq!(get_long(&int8, 0), Err(VariantError::Malformed));
        let mut decimal = [0_u8; 17];
        decimal[0] = primitive_header(DECIMAL16);
        assert_eq!(get_decimal(&decimal, 0), Err(VariantError::Malformed));
        let short = [short_str_header(2), b'x'];
        assert_eq!(get_string(&short, 0), Err(VariantError::Malformed));
        let long = [primitive_header(LONG_STR), 1, 0, 0, 0];
        assert_eq!(get_string(&long, 0), Err(VariantError::Malformed));
        let array = [array_header(true, 1), 0, 0];
        assert!(handle_array(&array, 0).is_err());
        assert_eq!(
            get_metadata_key(&[VERSION, 0, 0], 0),
            Err(VariantError::Malformed)
        );
        assert_eq!(value_size(&[], 0), Err(VariantError::Malformed));
    }

    /// 1e38 có 39 chữ số, theo cùng test trên.
    #[test]
    fn decimal_vuot_do_chinh_xac() {
        let mut value = vec![primitive_header(DECIMAL16), 0];
        value.extend_from_slice(&10_i128.pow(38).to_le_bytes());
        assert_eq!(get_decimal(&value, 0), Err(VariantError::Malformed));
    }

    #[test]
    fn so_nguyen_giu_dau() {
        assert_eq!(read_long(&[0xFF], 0, 1), Ok(-1));
        assert_eq!(read_long(&[0x02, 0x01], 0, 2), Ok(258));
        assert_eq!(
            read_unsigned(&[0, 0, 0, 0x80], 0, 4),
            Err(VariantError::Malformed)
        );
        // Kiểu 21 chưa được định nghĩa trong VariantUtil
        let unknown = [primitive_header(21)];
        assert_eq!(
            get_type(&unknown, 0),
            Err(VariantError::UnknownPrimitiveType(21))
        );
    }
}
