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

//! Đọc một giá trị VARIANT và in JSON, port từ Variant.java.

use std::cmp::Ordering;
use std::io::Write;

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;

use super::format::*;
use super::{check_depth, utf8, VariantError, VariantResult};
use crate::expr::cast::write_date;
use crate::expr::function::{java_double, java_float, write_json_string};
use crate::expr::TimeZone;

const MICROS: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;

/// Chuỗi JSON dài hơn mức này thì để Spark, vì offset của cột chỉ 32 bit.
const MAX_JSON: usize = 1 << 28;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Variant<'a> {
    pub(super) value: &'a [u8],
    pub(super) metadata: &'a [u8],
    pub(super) pos: usize,
}

impl<'a> Variant<'a> {
    pub(crate) fn new(value: &'a [u8], metadata: &'a [u8]) -> VariantResult<Self> {
        let version = metadata.first().map(|b| b & VERSION_MASK);
        if version != Some(VERSION) {
            return Err(VariantError::Malformed);
        }
        if metadata.len() > SIZE_LIMIT || value.len() > SIZE_LIMIT {
            return Err(VariantError::ConstructorSizeLimit);
        }
        Ok(Self {
            value,
            metadata,
            pos: 0,
        })
    }

    fn at(&self, pos: usize) -> Self {
        Self { pos, ..*self }
    }

    /// Byte của riêng giá trị này.
    pub(crate) fn get_value(&self) -> VariantResult<&'a [u8]> {
        if self.pos == 0 {
            return Ok(self.value);
        }
        slice(self.value, self.pos, value_size(self.value, self.pos)?)
    }

    pub(crate) fn get_metadata(&self) -> &'a [u8] {
        self.metadata
    }

    pub(crate) fn get_type(&self) -> VariantResult<Type> {
        get_type(self.value, self.pos)
    }

    pub(crate) fn get_boolean(&self) -> VariantResult<bool> {
        get_boolean(self.value, self.pos)
    }

    pub(crate) fn get_long(&self) -> VariantResult<i64> {
        get_long(self.value, self.pos)
    }

    pub(crate) fn get_double(&self) -> VariantResult<f64> {
        get_double(self.value, self.pos)
    }

    pub(crate) fn get_float(&self) -> VariantResult<f32> {
        get_float(self.value, self.pos)
    }

    pub(crate) fn get_decimal(&self) -> VariantResult<(i128, u8)> {
        get_decimal(self.value, self.pos)
    }

    pub(crate) fn get_binary(&self) -> VariantResult<&'a [u8]> {
        get_binary(self.value, self.pos)
    }

    pub(crate) fn get_string(&self) -> VariantResult<&'a [u8]> {
        get_string(self.value, self.pos)
    }

    pub(crate) fn get_uuid(&self) -> VariantResult<&'a [u8]> {
        get_uuid(self.value, self.pos)
    }

    pub(crate) fn object_size(&self) -> VariantResult<usize> {
        Ok(handle_object(self.value, self.pos)?.size)
    }

    pub(crate) fn array_size(&self) -> VariantResult<usize> {
        Ok(handle_array(self.value, self.pos)?.size)
    }

    fn key(&self, id: usize) -> VariantResult<&'a str> {
        utf8(get_metadata_key(self.metadata, id)?)
    }

    /// Tìm nhị phân theo thứ tự UTF-8, rồi theo thứ tự UTF-16 của Spark cũ.
    pub(crate) fn get_field_by_key(&self, key: &str) -> VariantResult<Option<Self>> {
        let object = handle_object(self.value, self.pos)?;
        let attempts = if key.encode_utf16().any(|unit| unit >= 0xD800) {
            2
        } else {
            1
        };
        for attempt in 0..attempts {
            let (mut low, mut high) = (0, object.size);
            while low < high {
                let mid = low + (high - low) / 2;
                let mid_key = self.key(object.id(self.value, mid)?)?;
                let order = if attempt == 0 {
                    mid_key.cmp(key)
                } else {
                    mid_key.encode_utf16().cmp(key.encode_utf16())
                };
                match order {
                    Ordering::Less => low = mid + 1,
                    Ordering::Greater => high = mid,
                    Ordering::Equal => {
                        return Ok(Some(self.at(object.element(self.value, mid)?)));
                    }
                }
            }
        }
        Ok(None)
    }

    pub(crate) fn get_field_at_index(
        &self,
        index: usize,
    ) -> VariantResult<Option<(&'a str, Self)>> {
        let object = handle_object(self.value, self.pos)?;
        if index >= object.size {
            return Ok(None);
        }
        let id = object.id(self.value, index)?;
        let element = object.element(self.value, index)?;
        Ok(Some((self.key(id)?, self.at(element))))
    }

    pub(crate) fn get_element_at_index(&self, index: usize) -> VariantResult<Option<Self>> {
        let array = handle_array(self.value, self.pos)?;
        if index >= array.size {
            return Ok(None);
        }
        Ok(Some(self.at(array.element(self.value, index)?)))
    }

    /// Chuỗi JSON giống từng byte bản Java.
    pub(crate) fn to_json(self, zone: &TimeZone) -> VariantResult<String> {
        let mut out = Vec::new();
        self.write_json(&mut out, zone)?;
        String::from_utf8(out).map_err(|_| VariantError::NeedsSpark)
    }

    /// Ghi nối vào bộ đệm có sẵn.
    pub(crate) fn write_json(&self, out: &mut Vec<u8>, zone: &TimeZone) -> VariantResult<()> {
        let limit = out.len().saturating_add(MAX_JSON);
        self.write_value(out, zone, limit, 0)
    }

    fn write_value(
        &self,
        out: &mut Vec<u8>,
        zone: &TimeZone,
        limit: usize,
        depth: usize,
    ) -> VariantResult<()> {
        check_depth(depth)?;
        // Offset dùng chung có thể làm kết quả phình rất to
        if out.len() > limit {
            return Err(VariantError::NeedsSpark);
        }
        match self.get_type()? {
            Type::Object => {
                let object = handle_object(self.value, self.pos)?;
                out.push(b'{');
                for i in 0..object.size {
                    let key = self.key(object.id(self.value, i)?)?;
                    let element = self.at(object.element(self.value, i)?);
                    if i != 0 {
                        out.push(b',');
                    }
                    write_json_string(out, key.as_bytes());
                    out.push(b':');
                    element.write_value(out, zone, limit, depth + 1)?;
                }
                out.push(b'}');
            }
            Type::Array => {
                let array = handle_array(self.value, self.pos)?;
                out.push(b'[');
                for i in 0..array.size {
                    let element = self.at(array.element(self.value, i)?);
                    if i != 0 {
                        out.push(b',');
                    }
                    element.write_value(out, zone, limit, depth + 1)?;
                }
                out.push(b']');
            }
            Type::Null => out.extend_from_slice(b"null"),
            Type::Boolean => {
                let text: &[u8] = if self.get_boolean()? {
                    b"true"
                } else {
                    b"false"
                };
                out.extend_from_slice(text);
            }
            Type::Long => out.extend_from_slice(self.get_long()?.to_string().as_bytes()),
            Type::String => write_json_string(out, utf8(self.get_string()?)?.as_bytes()),
            Type::Double => {
                let value = self.get_double()?;
                if value.is_finite() {
                    out.extend_from_slice(java_double(value).as_bytes());
                } else if value.is_nan() {
                    out.extend_from_slice(b"\"NaN\"");
                } else if value > 0.0 {
                    out.extend_from_slice(b"\"Infinity\"");
                } else {
                    out.extend_from_slice(b"\"-Infinity\"");
                }
            }
            Type::Float => {
                let value = self.get_float()?;
                let text = java_float(value);
                if value.is_finite() {
                    out.extend_from_slice(text.as_bytes());
                } else {
                    write_json_string(out, text.as_bytes());
                }
            }
            Type::Decimal => {
                let (unscaled, scale) = self.get_decimal()?;
                out.extend_from_slice(plain_decimal(unscaled, scale).as_bytes());
            }
            Type::Date => {
                out.push(b'"');
                // Java ép long về int trước khi đổi thành ngày
                write_date(out, self.get_long()? as i32).map_err(|_| VariantError::NeedsSpark)?;
                out.push(b'"');
            }
            Type::Timestamp => write_timestamp(out, self.get_long()?, Some(zone))?,
            Type::TimestampNtz => write_timestamp(out, self.get_long()?, None)?,
            Type::Binary => {
                write_json_string(out, STANDARD.encode(self.get_binary()?).as_bytes());
            }
            Type::Uuid => write_uuid(out, self.get_uuid()?),
        }
        Ok(())
    }
}

/// BigDecimal.toPlainString với scale không âm.
fn plain_decimal(unscaled: i128, scale: u8) -> String {
    let sign = if unscaled < 0 { "-" } else { "" };
    let digits = unscaled.unsigned_abs().to_string();
    let scale = usize::from(scale);
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let width = scale + 1;
    let padded = format!("{digits:0>width$}");
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    format!("{sign}{whole}.{fraction}")
}

/// Mẫu ngày giờ ISO cách bằng khoảng trắng, zone None là TIMESTAMP_NTZ.
fn write_timestamp(out: &mut Vec<u8>, micros: i64, zone: Option<&TimeZone>) -> VariantResult<()> {
    let failed = |_| VariantError::NeedsSpark;
    let seconds = micros.div_euclid(MICROS);
    let offset = zone.map_or(0, |z| z.offset_at(seconds));
    let local = seconds + offset;
    out.push(b'"');
    write_date(out, local.div_euclid(SECONDS_PER_DAY) as i32).map_err(failed)?;
    let time = local.rem_euclid(SECONDS_PER_DAY);
    let (hour, minute, second) = (time / 3600, time / 60 % 60, time % 60);
    write!(out, " {hour:02}:{minute:02}:{second:02}").map_err(failed)?;
    let fraction = micros.rem_euclid(MICROS);
    if fraction != 0 {
        let digits = format!("{fraction:06}");
        write!(out, ".{}", digits.trim_end_matches('0')).map_err(failed)?;
    }
    if zone.is_some() {
        // Mẫu HH:MM bỏ phần giây, giờ và phút đều 0 thì luôn viết dấu cộng
        let total = offset.unsigned_abs();
        let (hours, minutes) = (total / 3600, total / 60 % 60);
        let negative = offset < 0 && (hours, minutes) != (0, 0);
        let sign = if negative { '-' } else { '+' };
        write!(out, "{sign}{hours:02}:{minutes:02}").map_err(failed)?;
    }
    out.push(b'"');
    Ok(())
}

/// Dạng chữ thường của java.util.UUID.
fn write_uuid(out: &mut Vec<u8>, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    for (i, &byte) in bytes.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            out.push(b'-');
        }
        out.push(HEX[usize::from(byte >> 4)]);
        out.push(HEX[usize::from(byte & 15)]);
    }
    out.push(b'"');
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto;

    fn json(value: &[u8]) -> VariantResult<String> {
        Variant::new(value, &[VERSION, 0, 0])?.to_json(&TimeZone::utc())
    }

    fn long_value(type_info: u8, value: i64) -> Vec<u8> {
        let mut bytes = vec![primitive_header(type_info)];
        bytes.extend_from_slice(&value.to_le_bytes());
        bytes
    }

    /// Lấy từ VariantExpressionSuite, test to_json with large offsets and sizes.
    #[test]
    fn mang_va_object_theo_bo_test_cua_spark() {
        let array = [
            array_header(false, 1),
            3,
            0,
            1,
            4,
            5,
            primitive_header(FALSE),
            primitive_header(INT2),
            2,
            1,
            primitive_header(NULL),
        ];
        assert_eq!(json(&array).as_deref(), Ok("[false,258,null]"));
        let metadata = [VERSION, 3, 0, 1, 2, 3, b'a', b'b', b'c'];
        let object = [
            object_header(false, 1, 1),
            3,
            0,
            1,
            2,
            0,
            2,
            4,
            6,
            primitive_header(INT1),
            1,
            primitive_header(INT1),
            2,
            short_str_header(1),
            b'3',
        ];
        let variant = Variant::new(&object, &metadata).unwrap();
        let text = variant.to_json(&TimeZone::utc());
        assert_eq!(text.as_deref(), Ok(r#"{"a":1,"b":2,"c":"3"}"#));
        let field = variant.get_field_by_key("b").unwrap().unwrap();
        assert_eq!(field.get_long(), Ok(2));
        assert!(variant.get_field_by_key("d").unwrap().is_none());
    }

    /// Lấy từ VariantExpressionSuite, test to_json valid input và to_json malformed.
    #[test]
    fn phien_ban_metadata() {
        for header in [VERSION | 1 << 4, VERSION | 1 << 5] {
            assert!(Variant::new(&[primitive_header(TRUE)], &[header, 0, 0]).is_ok());
        }
        for header in [2, 3] {
            let error = Variant::new(&[primitive_header(TRUE)], &[header, 0, 0]).err();
            assert_eq!(error, Some(VariantError::Malformed));
        }
    }

    /// Định dạng theo TIMESTAMP_FORMATTER trong Variant.java.
    #[test]
    fn ngay_gio_va_mui_gio() {
        let ntz = long_value(TIMESTAMP_NTZ, 1_500_000);
        assert_eq!(json(&ntz).as_deref(), Ok("\"1970-01-01 00:00:01.5\""));
        let utc = long_value(TIMESTAMP, -1);
        assert_eq!(
            json(&utc).as_deref(),
            Ok("\"1969-12-31 23:59:59.999999+00:00\"")
        );
        let zone = TimeZone::new(&proto::TimeZoneRules {
            transitions: vec![],
            offsets: vec![-16_200],
            repeats: false,
        })
        .unwrap();
        let value = long_value(TIMESTAMP, 0);
        let variant = Variant::new(&value, &[VERSION, 0, 0]).unwrap();
        assert_eq!(
            variant.to_json(&zone).as_deref(),
            Ok("\"1969-12-31 19:30:00-04:30\"")
        );
    }

    #[test]
    fn decimal_viet_thang() {
        for (unscaled, scale, wanted) in [
            (110, 2, "1.1"),
            (-100, 2, "-1"),
            (0, 5, "0"),
            (5, 3, "0.005"),
            (100, 0, "100"),
        ] {
            let mut value = vec![primitive_header(DECIMAL4), scale];
            value.extend_from_slice(&i32::to_le_bytes(unscaled));
            assert_eq!(json(&value).as_deref(), Ok(wanted));
        }
    }
}
