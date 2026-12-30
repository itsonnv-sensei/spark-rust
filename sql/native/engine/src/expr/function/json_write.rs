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

//! `to_json` theo `JacksonGenerator` và `WriterBasedJsonGenerator`.

use std::cmp::Ordering;
use std::io::{self, Write};

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;

use super::csv_text::{parts, timestamp_pattern, Offset};
use super::encoding::{java_text, strings};
use super::json::java_double;
use super::json_parse::{parse_shape, Shape};
use super::time_format::WritePattern;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::cast::write_date;
use crate::expr::decimal_cast::write_decimal;
use crate::expr::time_zone::TimeZone;
use crate::expr::ExprRef;
use crate::proto;
use crate::proto::EvalMode;

const MICROS: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;

#[derive(Debug)]
enum Node {
    Boolean,
    Byte,
    Short,
    Int,
    Long,
    Float,
    Double,
    Decimal(u32),
    Date,
    /// true khi là TIMESTAMP có múi giờ.
    Timestamp(bool),
    Text,
    Binary,
    List(Box<Node>),
    Map(Box<Node>, Box<Node>),
    /// Vị trí cột, tên đã thoát ký tự gồm cả hai dấu nháy, theo thứ tự ghi.
    Struct(Vec<(usize, Vec<u8>, Node)>),
}

impl Node {
    fn new(data_type: &DataType, shape: &Shape, sort_keys: bool) -> Option<Self> {
        Some(match (data_type, shape) {
            (DataType::Boolean, Shape::Leaf(b'p')) => Self::Boolean,
            (DataType::Int8, Shape::Leaf(b'p')) => Self::Byte,
            (DataType::Int16, Shape::Leaf(b'p')) => Self::Short,
            (DataType::Int32, Shape::Leaf(b'p')) => Self::Int,
            (DataType::Int64, Shape::Leaf(b'p')) => Self::Long,
            (DataType::Float32, Shape::Leaf(b'p')) => Self::Float,
            (DataType::Float64, Shape::Leaf(b'p')) => Self::Double,
            (&DataType::Decimal128(_, s), Shape::Leaf(b'p')) => {
                Self::Decimal(u32::try_from(s).ok()?)
            }
            (DataType::Date32, Shape::Leaf(b'p')) => Self::Date,
            (DataType::Timestamp(TimeUnit::Microsecond, zone), Shape::Leaf(b'p')) => {
                Self::Timestamp(zone.is_some())
            }
            (DataType::Binary, Shape::Leaf(b's')) => Self::Text,
            (DataType::Binary, Shape::Leaf(b'x')) => Self::Binary,
            (DataType::List(field), Shape::List(element)) => {
                Self::List(Box::new(Self::new(field.data_type(), element, sort_keys)?))
            }
            (DataType::Map(entries, _), Shape::Map(key, value)) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return None;
                };
                let key = Self::new(fields.first()?.data_type(), key, sort_keys)?;
                let value = Self::new(fields.get(1)?.data_type(), value, sort_keys)?;
                Self::Map(Box::new(key), Box::new(value))
            }
            (DataType::Struct(fields), Shape::Struct(names)) if fields.len() == names.len() => {
                let mut order: Vec<usize> = (0..names.len()).collect();
                // writeFields xếp ổn định chỉ số cột theo tên
                if sort_keys {
                    order.sort_by(|&a, &b| utf16_order(&names[a].0, &names[b].0));
                }
                let fields = order
                    .into_iter()
                    .map(|i| {
                        let (name, shape) = &names[i];
                        let mut quoted = Vec::new();
                        write_string(&mut quoted, name.as_bytes());
                        Some((
                            i,
                            quoted,
                            Self::new(fields[i].data_type(), shape, sort_keys)?,
                        ))
                    })
                    .collect::<Option<Vec<_>>>()?;
                Self::Struct(fields)
            }
            _ => return None,
        })
    }
}

/// Chuỗi JSON của Jackson: chỉ thoát ký tự điều khiển, nháy kép và gạch chéo ngược.
pub(crate) fn write_string(out: &mut Vec<u8>, text: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    out.push(b'"');
    for &byte in text {
        let short = match byte {
            0x08 => Some(b'b'),
            0x09 => Some(b't'),
            0x0A => Some(b'n'),
            0x0C => Some(b'f'),
            0x0D => Some(b'r'),
            b'"' | b'\\' => Some(byte),
            _ => None,
        };
        if let Some(short) = short {
            out.extend_from_slice(&[b'\\', short]);
        } else if byte < 0x20 {
            let digits = [HEX[usize::from(byte >> 4)], HEX[usize::from(byte & 15)]];
            out.extend_from_slice(b"\\u00");
            out.extend_from_slice(&digits);
        } else {
            out.push(byte);
        }
    }
    out.push(b'"');
}

/// `String.compareTo` của Java so theo đơn vị UTF-16.
fn utf16_order(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// Jackson với setHighestNonEscapedChar(0x7F): ký tự ngoài ASCII thành mã theo đơn vị UTF-16.
fn escape_non_ascii(json: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    if json.is_ascii() {
        return;
    }
    let mut escaped = Vec::with_capacity(json.len() * 2);
    let mut units = [0; 2];
    for c in java_text(json).chars() {
        if c.is_ascii() {
            escaped.push(c as u8);
            continue;
        }
        for &unit in c.encode_utf16(&mut units).iter() {
            escaped.extend_from_slice(b"\\u");
            for shift in [12, 8, 4, 0] {
                escaped.push(HEX[usize::from(unit >> shift & 15)]);
            }
        }
    }
    *json = escaped;
}

/// `Float.toString` của Java 19 trở lên.
pub(crate) fn java_float(value: f32) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    let sign = if value.is_sign_negative() { "-" } else { "" };
    let magnitude = value.abs();
    if magnitude.is_infinite() {
        return format!("{sign}Infinity");
    }
    if magnitude == 0.0 {
        return format!("{sign}0.0");
    }
    let split = |text: &str| {
        let (mantissa, power) = text.split_once('e')?;
        Some((mantissa.replace('.', ""), power.parse::<i32>().ok()?))
    };
    let (mut digits, mut exponent) = split(&format!("{magnitude:e}")).unwrap_or_default();
    if digits.len() == 1 {
        // Java chọn cách viết hai chữ số gần giá trị nhất nếu đọc lại đúng
        let two = format!("{magnitude:.1e}");
        if two.parse::<f32>() == Ok(magnitude) {
            (digits, exponent) = split(&two).unwrap_or((digits, exponent));
        }
    } else if let Some(even) = even_tie(magnitude, &digits, exponent) {
        digits = even;
    }
    let digits = digits.trim_end_matches('0');
    if (1e-3..1e7).contains(&f64::from(magnitude)) {
        if exponent < 0 {
            let zeros = "0".repeat((-exponent - 1) as usize);
            format!("{sign}0.{zeros}{digits}")
        } else {
            let point = exponent as usize + 1;
            let padded = format!("{digits:0<point$}");
            let (whole, fraction) = padded.split_at(point);
            let fraction = if fraction.is_empty() { "0" } else { fraction };
            format!("{sign}{whole}.{fraction}")
        }
    } else {
        let (first, rest) = digits.split_at(1);
        let rest = if rest.is_empty() { "0" } else { rest };
        format!("{sign}{first}.{rest}E{exponent}")
    }
}

/// Giá trị nằm đúng giữa hai cách viết ngắn nhất thì Java chọn chữ số cuối chẵn.
fn even_tie(value: f32, digits: &str, exponent: i32) -> Option<String> {
    let number: u64 = digits.parse().ok()?;
    if number.is_multiple_of(2) {
        return None;
    }
    // 120 chữ số đủ để viết chính xác mọi giá trị FLOAT
    let exact = format!("{value:.120e}");
    let mantissa = exact.split('e').next()?;
    let mut rest = mantissa.bytes().filter(u8::is_ascii_digit);
    let lower = rest
        .by_ref()
        .take(digits.len())
        .fold(0_u64, |sum, d| sum * 10 + u64::from(d - b'0'));
    if rest.next() != Some(b'5') || rest.any(|d| d != b'0') {
        return None;
    }
    let even = (lower + lower % 2).to_string();
    let power = exponent + 1 - digits.len() as i32;
    (even.len() == digits.len() && format!("{even}e{power}").parse::<f32>() == Ok(value))
        .then_some(even)
}

/// Phần lệch múi giờ theo mẫu `XXX`, hoặc `XXXXX` khi `seconds`.
pub(super) fn write_offset(out: &mut Vec<u8>, offset: i64, seconds: bool) -> io::Result<()> {
    let total = offset.unsigned_abs();
    let (hours, minutes, rest) = (total / 3600, total / 60 % 60, total % 60);
    let rest = if seconds { rest } else { 0 };
    if hours == 0 && minutes == 0 && rest == 0 {
        out.push(b'Z');
        return Ok(());
    }
    let sign = if offset < 0 { '-' } else { '+' };
    write!(out, "{sign}{hours:02}:{minutes:02}")?;
    if rest != 0 {
        write!(out, ":{rest:02}")?;
    }
    Ok(())
}

/// Mẫu theo option dateFormat, timestampFormat, timestampNTZFormat, None là mặc định.
#[derive(Debug, Default)]
struct Formats {
    date: Option<WritePattern>,
    timestamp: Option<(WritePattern, Option<Offset>)>,
    ntz: Option<WritePattern>,
}

impl Formats {
    /// Ba phần `<số byte>:<mẫu>`, chuỗi rỗng là không có option nào.
    fn parse(text: &str) -> Option<Self> {
        if text.is_empty() {
            return Some(Self::default());
        }
        let &[date, timestamp, ntz] = parts(text)?.as_slice() else {
            return None;
        };
        let mut formats = Self::default();
        if !date.is_empty() {
            formats.date = Some(WritePattern::new(date.as_bytes())?);
        }
        if !timestamp.is_empty() {
            formats.timestamp = Some(timestamp_pattern(timestamp, true)?);
        }
        if !ntz.is_empty() {
            formats.ntz = Some(timestamp_pattern(ntz, false)?.0);
        }
        Some(formats)
    }
}

#[derive(Debug)]
struct ToJson {
    root: Node,
    ignore_null: bool,
    offset_seconds: bool,
    sort_keys: bool,
    ascii: bool,
    zone: TimeZone,
    formats: Formats,
}

impl ToJson {
    /// Mẫu `yyyy-MM-dd'T'HH:mm:ss[.SSS][XXX]`, phần nghìn giây bị cắt chứ không làm tròn.
    fn write_timestamp(&self, out: &mut Vec<u8>, micros: i64, zoned: bool) -> io::Result<()> {
        let seconds = micros.div_euclid(MICROS);
        let offset = if zoned {
            self.zone.offset_at(seconds)
        } else {
            0
        };
        let local = seconds + offset;
        let custom = if zoned {
            self.formats
                .timestamp
                .as_ref()
                .map(|(p, style)| (p, *style))
        } else {
            self.formats.ntz.as_ref().map(|p| (p, None))
        };
        if let Some((pattern, style)) = custom {
            let mut text = Vec::new();
            pattern.write(&mut text, local, micros.rem_euclid(MICROS) * 1_000);
            if let Some(style) = style {
                write_offset(&mut text, offset, style == Offset::Seconds)?;
            }
            write_string(out, &text);
            return Ok(());
        }
        out.push(b'"');
        write_date(out, local.div_euclid(SECONDS_PER_DAY) as i32)?;
        let time = local.rem_euclid(SECONDS_PER_DAY);
        let (hour, minute, second) = (time / 3600, time / 60 % 60, time % 60);
        let millis = micros.rem_euclid(MICROS) / 1000;
        write!(out, "T{hour:02}:{minute:02}:{second:02}.{millis:03}")?;
        if zoned {
            write_offset(out, offset, self.offset_seconds)?;
        }
        out.push(b'"');
        Ok(())
    }

    /// Ghi giá trị khác null ở dòng `row`.
    fn write(&self, node: &Node, array: &dyn Array, row: usize, out: &mut Vec<u8>) -> Result<()> {
        let failed = EngineError::internal;
        match node {
            Node::Boolean => {
                let value = array.as_boolean().value(row);
                out.extend_from_slice(if value { b"true" } else { b"false" });
            }
            Node::Byte => {
                let value = array.as_primitive::<Int8Type>().value(row);
                write!(out, "{value}").map_err(failed)?;
            }
            Node::Short => {
                let value = array.as_primitive::<Int16Type>().value(row);
                write!(out, "{value}").map_err(failed)?;
            }
            Node::Int => {
                let value = array.as_primitive::<Int32Type>().value(row);
                write!(out, "{value}").map_err(failed)?;
            }
            Node::Long => {
                let value = array.as_primitive::<Int64Type>().value(row);
                write!(out, "{value}").map_err(failed)?;
            }
            Node::Float => {
                let value = array.as_primitive::<Float32Type>().value(row);
                let text = java_float(value);
                if value.is_finite() {
                    out.extend_from_slice(text.as_bytes());
                } else {
                    write_string(out, text.as_bytes());
                }
            }
            Node::Double => {
                let value = array.as_primitive::<Float64Type>().value(row);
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
            &Node::Decimal(scale) => {
                let value = array.as_primitive::<Decimal128Type>().value(row);
                write_decimal(out, value, scale, false).map_err(failed)?;
            }
            Node::Date => {
                out.push(b'"');
                let days = array.as_primitive::<Date32Type>().value(row);
                match &self.formats.date {
                    Some(pattern) => {
                        // Chữ trong mẫu có thể cần thoát nên bỏ nháy đã ghi rồi ghi lại
                        out.pop();
                        let mut text = Vec::new();
                        pattern.write(&mut text, i64::from(days) * SECONDS_PER_DAY, 0);
                        write_string(out, &text);
                        out.pop();
                    }
                    None => write_date(out, days).map_err(failed)?,
                }
                out.push(b'"');
            }
            &Node::Timestamp(zoned) => {
                let micros = array.as_primitive::<TimestampMicrosecondType>().value(row);
                self.write_timestamp(out, micros, zoned).map_err(failed)?;
            }
            Node::Text => {
                let value = array.as_binary::<i32>().value(row);
                write_string(out, java_text(value).as_bytes());
            }
            Node::Binary => {
                let value = array.as_binary::<i32>().value(row);
                write_string(out, STANDARD.encode(value).as_bytes());
            }
            Node::List(element) => {
                let list = array.as_list::<i32>();
                let offsets = list.value_offsets();
                let values = list.values().as_ref();
                out.push(b'[');
                let (start, end) = (offsets[row] as usize, offsets[row + 1] as usize);
                for i in start..end {
                    if i > start {
                        out.push(b',');
                    }
                    self.write_nullable(element, values, i, out)?;
                }
                out.push(b']');
            }
            Node::Map(key, value) => {
                let map = array.as_map();
                let offsets = map.value_offsets();
                let (keys, values) = (map.keys().as_ref(), map.values().as_ref());
                let (start, end) = (offsets[row] as usize, offsets[row + 1] as usize);
                let mut order: Vec<usize> = Vec::new();
                // Spark đặt tên mọi khoá rồi xếp ổn định theo tên
                if self.sort_keys && end - start > 1 {
                    let names = (start..end)
                        .map(|i| self.key_text(key, keys, i))
                        .collect::<Result<Vec<_>>>()?;
                    let names: Vec<_> = names.iter().map(|name| java_text(name)).collect();
                    order.extend(start..end);
                    order.sort_by(|&a, &b| utf16_order(&names[a - start], &names[b - start]));
                }
                out.push(b'{');
                for at in start..end {
                    if at > start {
                        out.push(b',');
                    }
                    let i = order.get(at - start).copied().unwrap_or(at);
                    self.write_key(key, keys, i, out)?;
                    out.push(b':');
                    self.write_nullable(value, values, i, out)?;
                }
                out.push(b'}');
            }
            Node::Struct(fields) => {
                let columns = array.as_struct().columns();
                out.push(b'{');
                let mut written = false;
                for (index, name, node) in fields {
                    let column = &columns[*index];
                    if column.is_null(row) && self.ignore_null {
                        continue;
                    }
                    if written {
                        out.push(b',');
                    }
                    written = true;
                    out.extend_from_slice(name);
                    out.push(b':');
                    self.write_nullable(node, column.as_ref(), row, out)?;
                }
                out.push(b'}');
            }
        }
        Ok(())
    }

    fn write_nullable(
        &self,
        node: &Node,
        array: &dyn Array,
        row: usize,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        if array.is_null(row) {
            out.extend_from_slice(b"null");
            return Ok(());
        }
        self.write(node, array, row, out)
    }

    fn write_key(
        &self,
        node: &Node,
        keys: &dyn Array,
        row: usize,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        // Hai kiểu này ghi giá trị JSON là chuỗi nên dùng lại được
        if matches!(node, Node::Text | Node::Binary) {
            return self.write(node, keys, row, out);
        }
        write_string(out, &self.key_text(node, keys, row)?);
        Ok(())
    }

    /// Tên trường của khoá MAP là `toString` của giá trị bên trong Spark, chưa thoát ký tự.
    fn key_text(&self, node: &Node, keys: &dyn Array, row: usize) -> Result<Vec<u8>> {
        let mut text = Vec::new();
        match node {
            Node::Text => text.extend_from_slice(keys.as_binary::<i32>().value(row)),
            Node::Binary => {
                let value = keys.as_binary::<i32>().value(row);
                text.extend_from_slice(STANDARD.encode(value).as_bytes());
            }
            // Khoá là số ngày và số micro giây, không theo định dạng
            Node::Date => {
                let days = keys.as_primitive::<Date32Type>().value(row);
                write!(text, "{days}").map_err(EngineError::internal)?;
            }
            Node::Timestamp(_) => {
                let micros = keys.as_primitive::<TimestampMicrosecondType>().value(row);
                write!(text, "{micros}").map_err(EngineError::internal)?;
            }
            Node::Float => {
                let value = keys.as_primitive::<Float32Type>().value(row);
                text.extend_from_slice(java_float(value).as_bytes());
            }
            Node::Double => {
                let value = keys.as_primitive::<Float64Type>().value(row);
                if value.is_finite() {
                    text.extend_from_slice(java_double(value).as_bytes());
                } else if value.is_nan() {
                    text.extend_from_slice(b"NaN");
                } else if value > 0.0 {
                    text.extend_from_slice(b"Infinity");
                } else {
                    text.extend_from_slice(b"-Infinity");
                }
            }
            Node::List(_) | Node::Map(_, _) | Node::Struct(_) => {
                return Err(EngineError::internal(
                    "to_json không nhận khoá MAP lồng nhau",
                ));
            }
            _ => self.write(node, keys, row, &mut text)?,
        }
        Ok(text)
    }
}

impl Kernel for ToJson {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("to_json thiếu đối số"))?;
        strings(input.len(), nulls, |row, out| {
            self.write(&self.root, input.as_ref(), row, out)?;
            if self.ascii {
                escape_non_ascii(out);
            }
            Ok(true)
        })
    }
}

/// Ghi từng dòng STRUCT thành một đối tượng JSON, dùng khi ghi file.
#[derive(Debug)]
pub(crate) struct JsonRows(ToJson);

impl JsonRows {
    pub(crate) fn new(write: &proto::TextWrite, data_type: &DataType) -> Result<Self> {
        let mut text = write.shape.as_str();
        let root = parse_shape(&mut text)
            .and_then(|shape| Node::new(data_type, &shape, write.sort_keys))
            .ok_or_else(|| EngineError::internal("cây kiểu JSON không khớp dữ liệu"))?;
        let formats = Formats::parse(&write.json_formats)
            .ok_or_else(|| EngineError::internal("mẫu ngày giờ JSON không hợp lệ"))?;
        let zone = match &write.zone {
            Some(rules) => TimeZone::new(rules)?,
            None => TimeZone::utc(),
        };
        Ok(Self(ToJson {
            root,
            ignore_null: write.ignore_null_fields,
            offset_seconds: write.second_offset,
            sort_keys: write.sort_keys,
            ascii: write.escape_non_ascii,
            zone,
            formats,
        }))
    }

    /// Ghi dòng row, giá trị STRUCT ở dòng đó không null.
    pub(crate) fn write(&self, rows: &dyn Array, row: usize, out: &mut Vec<u8>) -> Result<()> {
        if !self.0.ascii {
            return self.0.write(&self.0.root, rows, row, out);
        }
        let mut line = Vec::new();
        self.0.write(&self.0.root, rows, row, &mut line)?;
        escape_non_ascii(&mut line);
        out.append(&mut line);
        Ok(())
    }
}

/// `pattern` là cây tên trường. Các bit của `index`: 0 bỏ trường null, 1 in giây của múi giờ,
/// 2 xếp khoá theo tên, 3 thoát ký tự ngoài ASCII.
pub(super) fn compile(call: Call, zones: &[proto::TimeZoneRules]) -> Result<ExprRef> {
    let mut text = call.pattern.as_str();
    let sort_keys = call.index & 4 != 0;
    let root = match (call.arg_types().as_slice(), parse_shape(&mut text)) {
        ([data_type], Some(shape)) => Node::new(data_type, &shape, sort_keys),
        _ => None,
    };
    let root = root
        .filter(|_| call.data_type == DataType::Binary && call.mode == EvalMode::Legacy)
        .ok_or_else(|| call.unsupported())?;
    let zone = match zones {
        [rules] => TimeZone::new(rules)?,
        // Không có TIMESTAMP thì không cần quy tắc
        _ => TimeZone::utc(),
    };
    let formats = Formats::parse(&call.unit).ok_or_else(|| call.unsupported())?;
    let kernel = ToJson {
        formats,
        root,
        ignore_null: call.index & 1 != 0,
        offset_seconds: call.index & 2 != 0,
        sort_keys,
        ascii: call.index & 8 != 0,
        zone,
    };
    Ok(call.null_intolerant(false, kernel))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Ba phần theo JsonSerde.writeOptions, mẫu sai thì bị từ chối.
    #[test]
    fn mau_theo_option() {
        assert!(Formats::parse("").unwrap().date.is_none());
        let formats = Formats::parse("10:dd/MM/yyyy0:0:").unwrap();
        assert!(formats.date.is_some() && formats.timestamp.is_none());
        assert!(Formats::parse("1:a").is_none());
    }

    /// JacksonGenerator gọi setHighestNonEscapedChar(0x7F) khi bật writeNonAsciiCharacterAsCodePoint.
    #[test]
    fn ky_tu_ngoai_ascii_thanh_ma() {
        let mut out = "\"a\u{7f}é😀\"".as_bytes().to_vec();
        escape_non_ascii(&mut out);
        assert_eq!(out, b"\"a\x7f\\u00E9\\uD83D\\uDE00\"");
    }

    /// Giá trị theo javadoc của `Float.toString`.
    #[test]
    fn float_viet_nhu_java() {
        for (value, wanted) in [
            (1.0_f32, "1.0"),
            (-0.0, "-0.0"),
            (0.1, "0.1"),
            (1.0e7, "1.0E7"),
            (0.001, "0.001"),
            (f32::MAX, "3.4028235E38"),
            (f32::from_bits(1), "1.4E-45"),
            (f32::NEG_INFINITY, "-Infinity"),
            (1_048_576.2, "1048576.2"),
        ] {
            assert_eq!(java_float(value), wanted);
        }
    }

    #[test]
    fn chuoi_va_mui_gio_thoat_nhu_jackson() {
        let mut out = Vec::new();
        write_string(&mut out, "a\"\\/\u{1}\u{1f}\n\u{7f}é".as_bytes());
        assert_eq!(out, "\"a\\\"\\\\/\\u0001\\u001F\\n\u{7f}é\"".as_bytes());
        for (offset, seconds, wanted) in [
            (0, false, "Z"),
            (25_200, false, "+07:00"),
            (-16_200, false, "-04:30"),
            (25_590, false, "+07:06"),
            (25_590, true, "+07:06:30"),
        ] {
            let mut out = Vec::new();
            write_offset(&mut out, offset, seconds).unwrap();
            assert_eq!(out, wanted.as_bytes());
        }
    }
}
