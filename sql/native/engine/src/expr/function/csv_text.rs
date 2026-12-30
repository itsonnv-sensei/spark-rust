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

//! Một dòng CSV như `CsvWriter.processRow` của Univocity 2.9.1 với cấu hình ghi của Spark.
//! Chuỗi cấu hình do `CsvSerde.settings` phía JVM dựng.

use std::io::Write;
use std::sync::Arc;

use arrow::array::{Array, AsArray};
use arrow::datatypes::{
    DataType, Date32Type, Int32Type, Int64Type, TimeUnit, TimestampMicrosecondType,
};
use base64::engine::general_purpose::STANDARD_NO_PAD;
use base64::Engine as _;

use super::csv_write::{supported, write_field};
use super::encoding::java_text;
use super::interval::{day_time_text, year_month_text};
use super::json_write::write_offset;
use super::time_format::WritePattern;
use crate::error::{EngineError, Result};
use crate::expr::TimeZone;

const MICROS: i64 = 1_000_000;
const NANOS: i64 = 1_000_000_000;
const SECONDS_PER_DAY: i64 = 86_400;

/// Cách viết BINARY theo `spark.sql.binaryOutputStyle`.
#[derive(Debug, Clone, Copy)]
enum BinaryStyle {
    /// Mặc định, dạng `[0A FF]`.
    Spaced,
    Basic,
    Base64,
    Hex,
}

/// Mẫu của chênh lệch múi giờ ở cuối TIMESTAMP.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Offset {
    /// `XXX`, bỏ phần giây.
    Minutes,
    /// `XXXXX`, thêm phần giây khi khác 0.
    Seconds,
}

/// Cách đổi một ô khác null thành chuỗi như `UnivocityGenerator.makeConverter`.
#[derive(Debug)]
enum Kind {
    /// BOOLEAN, số, DECIMAL và DATE theo mẫu mặc định.
    Plain,
    Date(WritePattern),
    /// STRING, và BINARY kiểu UTF8.
    Text,
    Binary(BinaryStyle),
    /// Chênh lệch múi giờ viết ở cuối, None nếu mẫu không có.
    Timestamp(WritePattern, Option<Offset>),
    TimestampNtz(WritePattern),
    /// TIME theo mẫu mặc định.
    Time,
    YearMonth(i32, i32),
    DayTime(i32, i32),
}

/// Bộ đệm của một ô như `WriterCharAppender`.
#[derive(Debug, Default)]
struct Cell {
    buffer: Vec<u8>,
    /// Số ký tự trắng cuối bị ẩn, `whitespaceCount` của Univocity.
    hidden: usize,
}

impl Cell {
    fn clear(&mut self) {
        self.buffer.clear();
        self.hidden = 0;
    }

    fn is_empty(&self) -> bool {
        self.buffer.len() <= self.hidden
    }

    /// Chép phần không bị ẩn sang dòng. `hidden` đếm theo ký tự UTF-16 của Java.
    fn append_to(&mut self, out: &mut Vec<u8>) {
        let mut units = self.hidden;
        while units > 0 {
            let Some(start) = self.buffer.iter().rposition(|&b| b & 0xC0 != 0x80) else {
                break;
            };
            let size = if self.buffer[start] >= 0xF0 { 2 } else { 1 };
            self.buffer.truncate(start);
            if size > units {
                // Java mã hoá nửa cặp thay thế thành dấu hỏi
                self.buffer.push(b'?');
                break;
            }
            units -= size;
        }
        out.extend_from_slice(&self.buffer);
    }
}

/// Phần của `CsvWriterSettings` mà `processRow` dùng tới.
#[derive(Debug)]
struct Format {
    delimiter: Vec<u8>,
    quote: u8,
    escape: u8,
    /// `charToEscapeQuoteEscaping`, 0 là không có.
    escape_escape: u8,
    comment: u8,
    line_separator: Vec<u8>,
    /// Ký tự được đổi thành `lineSep`, Univocity lấy luôn `lineSep` khi nó dài một ký tự.
    newline: u8,
    quote_all: bool,
    ignore_leading: bool,
    ignore_trailing: bool,
    /// Null được đưa vào Univocity dưới dạng chuỗi `nullValue`.
    null_as_string: bool,
    /// Ký tự lớn hơn mốc này và không quá dấu cách là ký tự trắng.
    whitespace_start: i16,
    null_value: Vec<u8>,
    empty_value: Vec<u8>,
    /// Byte khiến ô phải đặt trong ngoặc kép.
    triggers: [bool; 256],
}

impl Format {
    fn is_space(&self, byte: u8) -> bool {
        byte <= b' ' && self.whitespace_start < i16::from(byte)
    }

    fn skip_leading(&self, element: &[u8]) -> usize {
        element
            .iter()
            .position(|&b| !self.is_space(b))
            .unwrap_or(element.len())
    }

    /// `updateWhitespace` khi ký tự cuối đã xét là ký tự trắng.
    fn trim(&self, cell: &mut Cell, last: u8) {
        if self.ignore_trailing && self.is_space(last) {
            cell.hidden = cell
                .buffer
                .iter()
                .rev()
                .take_while(|&&b| self.is_space(b))
                .count();
        }
    }

    /// `WriterCharAppender.append(char)` đổi ký tự xuống dòng thành `lineSep`.
    fn push(&self, cell: &mut Cell, byte: u8) {
        if byte == self.newline {
            cell.buffer.extend_from_slice(&self.line_separator);
        } else {
            cell.buffer.push(byte);
        }
    }

    fn is_delimiter_at(&self, element: &[u8], at: usize) -> bool {
        element
            .get(at..)
            .is_some_and(|rest| rest.starts_with(&self.delimiter))
    }

    /// `getStringValue`, cờ đúng khi chuỗi trả về là giá trị thay cho null hay chuỗi rỗng.
    fn string_value<'a>(&'a self, value: &'a [u8]) -> (&'a [u8], bool) {
        let blank =
            value.is_empty() || (self.ignore_leading && self.skip_leading(value) == value.len());
        if blank {
            (&self.empty_value, true)
        } else {
            (value, false)
        }
    }

    /// `CsvWriter.append`, trả về ô có cần ngoặc kép bao ngoài hay không.
    fn append(
        &self,
        cell: &mut Cell,
        index: usize,
        quoted: bool,
        element: &[u8],
        substituted: bool,
    ) -> bool {
        let start = if self.ignore_leading {
            self.skip_leading(element)
        } else {
            0
        };
        let quoted = quoted
            || element.get(start).is_some_and(|&first| {
                first == self.quote || (index == 0 && element.first() == Some(&self.comment))
            });
        if quoted {
            let wrapped = element.len() >= 2
                && element.first() == Some(&self.quote)
                && element.last() == Some(&self.quote);
            if substituted && wrapped {
                cell.buffer.extend_from_slice(element);
                return false;
            }
            self.append_quoted(cell, start, element);
            return true;
        }
        let rest = element.get(start..).unwrap_or_default();
        let last = rest.last().copied().unwrap_or(0);
        for (offset, &byte) in rest.iter().enumerate() {
            let at = start + offset;
            let special = byte == self.quote || byte == self.escape;
            let trigger = self.triggers[usize::from(byte)];
            if !(special || trigger || self.is_delimiter_at(element, at)) {
                continue;
            }
            cell.buffer.extend_from_slice(&rest[..offset]);
            let tail = &rest[offset..];
            // Ngoặc kép hay ký tự thoát đứng một mình thì ghi nguyên
            let needs_quotes = !special
                || tail
                    .iter()
                    .enumerate()
                    .any(|(i, &b)| self.triggers[usize::from(b)] || self.is_delimiter_at(tail, i));
            if needs_quotes {
                self.append_quoted(cell, at, element);
                return true;
            }
            cell.buffer.extend_from_slice(tail);
            self.trim(cell, last);
            return false;
        }
        cell.buffer.extend_from_slice(rest);
        self.trim(cell, last);
        false
    }

    /// `CsvWriter.appendQuoted`, thoát ngoặc kép và đổi ký tự xuống dòng.
    fn append_quoted(&self, cell: &mut Cell, start: usize, element: &[u8]) {
        let rest = element.get(start..).unwrap_or_default();
        let mut segment = 0;
        for (i, &byte) in rest.iter().enumerate() {
            if byte == self.quote || byte == self.newline || byte == self.escape {
                cell.buffer.extend_from_slice(&rest[segment..i]);
                segment = i + 1;
                if byte == self.quote {
                    self.push(cell, self.escape);
                } else if byte == self.escape && self.escape_escape != 0 {
                    self.push(cell, self.escape_escape);
                }
                self.push(cell, byte);
            }
        }
        cell.buffer.extend_from_slice(&rest[segment..]);
        self.trim(cell, rest.last().copied().unwrap_or(0));
    }

    /// Một vòng lặp của `processRow`. `value` là None khi ô null.
    fn write_cell(&self, cell: &mut Cell, index: usize, value: Option<&[u8]>, out: &mut Vec<u8>) {
        if index > 0 {
            out.extend_from_slice(&self.delimiter);
        }
        let (element, substituted) = match value {
            Some(value) => self.string_value(value),
            None if self.null_as_string => self.string_value(&self.null_value),
            None => (self.null_value.as_slice(), true),
        };
        cell.clear();
        let quoted = self.append(cell, index, self.quote_all, element, substituted);
        // Chuỗi bị cắt hết thì ghi thêm emptyValue
        if cell.is_empty() && !substituted {
            self.append(cell, index, quoted, &self.empty_value, false);
        }
        if quoted {
            out.push(self.quote);
            cell.append_to(out);
            out.push(self.quote);
        } else {
            cell.append_to(out);
        }
    }
}

/// Tách các phần dạng `<số byte>:<nội dung>`.
pub(super) fn parts(mut text: &str) -> Option<Vec<&str>> {
    let mut found = Vec::new();
    while !text.is_empty() {
        let (length, tail) = text.split_once(':')?;
        let length: usize = length.parse().ok()?;
        found.push(tail.get(..length)?);
        text = tail.get(length..)?;
    }
    Some(found)
}

fn single(text: &str) -> Option<u8> {
    match text.as_bytes() {
        &[byte] => Some(byte),
        _ => None,
    }
}

/// Mẫu TIMESTAMP, các đoạn tuỳ chọn ở cuối luôn được viết vì giá trị có đủ trường.
pub(super) fn timestamp_pattern(
    pattern: &str,
    zoned: bool,
) -> Option<(WritePattern, Option<Offset>)> {
    // XXXXX phải xét trước XXX
    let suffixes = [
        ("[XXXXX]", Offset::Seconds),
        ("XXXXX", Offset::Seconds),
        ("[XXX]", Offset::Minutes),
        ("XXX", Offset::Minutes),
    ];
    let (body, offset) = suffixes
        .into_iter()
        .filter(|_| zoned)
        .find_map(|(suffix, offset)| Some((pattern.strip_suffix(suffix)?, Some(offset))))
        .unwrap_or((pattern, None));
    let body = match body.strip_suffix("[.SSS]") {
        Some(body) => format!("{body}.SSS"),
        None => body.to_string(),
    };
    WritePattern::new(body.as_bytes()).map(|pattern| (pattern, offset))
}

/// Trường đầu và trường cuối của một kiểu INTERVAL, mỗi trường một chữ số.
fn interval_fields(text: &str) -> Option<(i32, i32)> {
    match text.as_bytes() {
        &[start @ b'0'..=b'3', end @ b'0'..=b'3'] => {
            Some((i32::from(start - b'0'), i32::from(end - b'0')))
        }
        _ => None,
    }
}

/// Mã kiểu của một cột, chỉ nhận khi khớp kiểu Arrow.
fn kind(code: &str, data_type: &DataType, patterns: [&str; 3]) -> Option<Kind> {
    const US: TimeUnit = TimeUnit::Microsecond;
    let [date, timestamp, ntz] = patterns;
    let binary = |style| (*data_type == DataType::Binary).then_some(Kind::Binary(style));
    let text = || (*data_type == DataType::Binary).then_some(Kind::Text);
    match code {
        "p" => supported(data_type).then_some(Kind::Plain),
        "da" if *data_type == DataType::Date32 => {
            WritePattern::new(date.as_bytes()).map(Kind::Date)
        }
        "s" | "xu" => text(),
        "xs" => binary(BinaryStyle::Spaced),
        "xb" => binary(BinaryStyle::Basic),
        "x6" => binary(BinaryStyle::Base64),
        "xh" => binary(BinaryStyle::Hex),
        "ts" if matches!(data_type, DataType::Timestamp(US, Some(_))) => {
            timestamp_pattern(timestamp, true).map(|(p, offset)| Kind::Timestamp(p, offset))
        }
        "tn" if matches!(data_type, DataType::Timestamp(US, None)) => {
            timestamp_pattern(ntz, false).map(|(p, _)| Kind::TimestampNtz(p))
        }
        "tm" => (*data_type == DataType::Int64).then_some(Kind::Time),
        _ => {
            let (tag, fields) = code.split_at_checked(1)?;
            let (start, end) = interval_fields(fields)?;
            match (tag, data_type) {
                ("y", DataType::Int32) => Some(Kind::YearMonth(start, end)),
                ("d", DataType::Int64) => Some(Kind::DayTime(start, end)),
                _ => None,
            }
        }
    }
}

fn write_binary(out: &mut Vec<u8>, value: &[u8], style: BinaryStyle) -> Result<()> {
    match style {
        BinaryStyle::Base64 => {
            out.extend_from_slice(STANDARD_NO_PAD.encode(value).as_bytes());
        }
        BinaryStyle::Hex => {
            for byte in value {
                write!(out, "{byte:02X}").map_err(EngineError::internal)?;
            }
        }
        BinaryStyle::Spaced | BinaryStyle::Basic => {
            let basic = matches!(style, BinaryStyle::Basic);
            out.push(b'[');
            for (i, &byte) in value.iter().enumerate() {
                if i > 0 {
                    out.extend_from_slice(if basic { b", " } else { b" " });
                }
                if basic {
                    // Byte của Java có dấu
                    write!(out, "{}", byte as i8).map_err(EngineError::internal)?;
                } else {
                    write!(out, "{byte:02X}").map_err(EngineError::internal)?;
                }
            }
            out.push(b']');
        }
    }
    Ok(())
}

/// Bộ ghi CSV cho một bộ cột cố định, dùng chung cho ghi file và `to_csv`.
#[derive(Debug)]
pub(crate) struct CsvRows {
    format: Format,
    kinds: Vec<Kind>,
    zone: Option<Arc<TimeZone>>,
}

impl CsvRows {
    pub(crate) fn new(
        settings: &str,
        types: &[&DataType],
        zone: Option<Arc<TimeZone>>,
    ) -> Result<Self> {
        Self::parse(settings, types, zone)
            .ok_or_else(|| EngineError::internal("cấu hình hoặc kiểu cột CSV chưa hỗ trợ"))
    }

    fn parse(settings: &str, types: &[&DataType], zone: Option<Arc<TimeZone>>) -> Option<Self> {
        let parts = parts(settings)?;
        let (head, codes) = parts.split_at_checked(13)?;
        let (marks, texts) = head.split_at_checked(7)?;
        let &[delimiter, quote, escape, escape_escape, comment, line_separator, flags] = marks
        else {
            return None;
        };
        let &[start, null_value, empty_value, date, timestamp, ntz] = texts else {
            return None;
        };
        let &[quote_all, escape_quotes, ignore_leading, ignore_trailing, null_as_string] =
            flags.as_bytes()
        else {
            return None;
        };
        if delimiter.is_empty() || codes.len() != types.len() || types.is_empty() {
            return None;
        }
        let quote = single(quote)?;
        let mut triggers = [false; 256];
        for &byte in line_separator.as_bytes().iter().chain(b"\r\n") {
            triggers[usize::from(byte)] = true;
        }
        if escape_quotes == b'1' {
            triggers[usize::from(quote)] = true;
        }
        let newline = match line_separator.as_bytes() {
            &[byte] => byte,
            _ => b'\n',
        };
        let format = Format {
            delimiter: delimiter.as_bytes().to_vec(),
            quote,
            escape: single(escape)?,
            escape_escape: single(escape_escape)?,
            comment: single(comment)?,
            line_separator: line_separator.as_bytes().to_vec(),
            newline,
            quote_all: quote_all == b'1',
            ignore_leading: ignore_leading == b'1',
            ignore_trailing: ignore_trailing == b'1',
            null_as_string: null_as_string == b'1',
            whitespace_start: start.parse().ok()?,
            null_value: null_value.as_bytes().to_vec(),
            empty_value: empty_value.as_bytes().to_vec(),
            triggers,
        };
        let kinds = codes
            .iter()
            .zip(types)
            .map(|(code, data_type)| kind(code, data_type, [date, timestamp, ntz]))
            .collect::<Option<Vec<_>>>()?;
        let zoned = kinds.iter().any(|k| matches!(k, Kind::Timestamp(..)));
        if zoned && zone.is_none() {
            return None;
        }
        Some(Self {
            format,
            kinds,
            zone,
        })
    }

    /// Chuỗi của một ô khác null.
    fn text(&self, kind: &Kind, array: &dyn Array, row: usize, out: &mut Vec<u8>) -> Result<()> {
        match kind {
            Kind::Plain => write_field(array, row, out)?,
            Kind::Date(pattern) => {
                let days = array.as_primitive::<Date32Type>().value(row);
                pattern.write(out, i64::from(days) * SECONDS_PER_DAY, 0);
            }
            Kind::Text => {
                let value = array.as_binary::<i32>().value(row);
                out.extend_from_slice(java_text(value).as_bytes());
            }
            Kind::Binary(style) => {
                write_binary(out, array.as_binary::<i32>().value(row), *style)?;
            }
            Kind::Timestamp(pattern, style) => {
                let micros = array.as_primitive::<TimestampMicrosecondType>().value(row);
                let seconds = micros.div_euclid(MICROS);
                let offset = self
                    .zone
                    .as_ref()
                    .ok_or_else(|| EngineError::internal("CSV thiếu múi giờ"))?
                    .offset_at(seconds);
                pattern.write(out, seconds + offset, micros.rem_euclid(MICROS) * 1_000);
                if let Some(style) = style {
                    write_offset(out, offset, *style == Offset::Seconds)
                        .map_err(EngineError::internal)?;
                }
            }
            Kind::TimestampNtz(pattern) => {
                let micros = array.as_primitive::<TimestampMicrosecondType>().value(row);
                let nanos = micros.rem_euclid(MICROS) * 1_000;
                pattern.write(out, micros.div_euclid(MICROS), nanos);
            }
            Kind::Time => {
                let value = array.as_primitive::<Int64Type>().value(row);
                let seconds = value.div_euclid(NANOS);
                let (hour, minute) = (seconds / 3600, seconds / 60 % 60);
                write!(out, "{hour:02}:{minute:02}:{:02}", seconds % 60)
                    .map_err(EngineError::internal)?;
                let fraction = value.rem_euclid(NANOS);
                if fraction != 0 {
                    let digits = format!(".{fraction:09}");
                    out.extend_from_slice(digits.trim_end_matches('0').as_bytes());
                }
            }
            Kind::YearMonth(start, end) => {
                let months = array.as_primitive::<Int32Type>().value(row);
                out.extend_from_slice(year_month_text(months, *start, *end).as_bytes());
            }
            Kind::DayTime(start, end) => {
                let micros = array.as_primitive::<Int64Type>().value(row);
                out.extend_from_slice(day_time_text(micros, *start, *end).as_bytes());
            }
        }
        Ok(())
    }

    /// Ghi một dòng chưa gồm dấu xuống dòng. Không thêm byte nào khi Univocity coi là dòng rỗng.
    pub(crate) fn write(
        &self,
        columns: &[&dyn Array],
        row: usize,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        let mut cell = Cell::default();
        let mut text = Vec::new();
        for (index, (&column, kind)) in columns.iter().zip(&self.kinds).enumerate() {
            let value = if column.is_null(row) {
                None
            } else {
                text.clear();
                self.text(kind, column, row, &mut text)?;
                Some(text.as_slice())
            };
            self.format.write_cell(&mut cell, index, value, out);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, Int32Array, Int64Array, TimestampMicrosecondArray};

    use super::*;

    fn join(parts: &[&str]) -> String {
        parts.iter().map(|p| format!("{}:{p}", p.len())).collect()
    }

    /// Cấu hình mặc định của `CSVOptions` khi ghi.
    fn options<'a>() -> Vec<&'a str> {
        vec![
            ",",
            "\"",
            "\\",
            "\0",
            "#",
            "\n",
            "01110",
            "-1",
            "",
            "\"\"",
            "yyyy-MM-dd",
            "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]",
            "yyyy-MM-dd'T'HH:mm:ss[.SSS]",
        ]
    }

    fn line(mut options: Vec<&str>, values: &[Option<&str>]) -> String {
        options.extend(values.iter().map(|_| "s"));
        let arrays: Vec<BinaryArray> = values
            .iter()
            .map(|v| BinaryArray::from_opt_vec(vec![v.map(str::as_bytes)]))
            .collect();
        let columns: Vec<&dyn Array> = arrays.iter().map(|a| a as &dyn Array).collect();
        let types: Vec<&DataType> = columns.iter().map(|c| c.data_type()).collect();
        let rows = CsvRows::new(&join(&options), &types, None).unwrap();
        let mut out = Vec::new();
        rows.write(&columns, 0, &mut out).unwrap();
        String::from_utf8(out).unwrap()
    }

    fn with(at: usize, value: &str) -> Vec<&str> {
        let mut changed = options();
        changed[at] = value;
        changed
    }

    #[test]
    fn null_chuoi_rong_va_khoang_trang() {
        // getStringValue và append của CsvWriter, nullValue rỗng và emptyValue hai ngoặc kép
        let values = [Some("a"), Some(""), None, Some("   "), Some(" b ")];
        assert_eq!(line(options(), &values), "a,\"\",,\"\",b");
    }

    #[test]
    fn ngoac_kep_va_ky_tu_thoat() {
        // append, quoteElement và appendQuoted của CsvWriter
        let values = [
            Some("a\"b"),
            Some("a\\b"),
            Some("a\\,b"),
            Some("x,y"),
            Some("\""),
        ];
        let wanted = r#""a\"b",a\b,"a\,b","x,y","\"""#;
        assert_eq!(line(options(), &values), wanted);
    }

    #[test]
    fn xuong_dong_va_chu_thich() {
        // Ký tự chú thích chỉ khiến cột đầu có ngoặc, xuống dòng đổi thành lineSep
        let values = [Some("#a"), Some("#b"), Some("c\nd"), Some("e\rf")];
        let wanted = "\"#a\",#b,\"c\r\nd\",\"e\rf\"";
        assert_eq!(line(with(5, "\r\n"), &values), wanted);
    }

    #[test]
    fn dau_xuong_dong_mot_ky_tu() {
        // setLineSeparator một ký tự đặt luôn normalizedNewline, ký tự xuống dòng thật giữ nguyên
        let wanted = "\"a\nb\",\"c!d\"";
        assert_eq!(line(with(5, "!"), &[Some("a\nb"), Some("c!d")]), wanted);
    }

    #[test]
    fn chenh_lech_mui_gio() {
        // DateTimeFormatterBuilder.OffsetIdPrinterParser với +HH:MM và +HH:MM:ss
        let text = |offset, seconds| {
            let mut out = Vec::new();
            write_offset(&mut out, offset, seconds).unwrap();
            String::from_utf8(out).unwrap()
        };
        assert_eq!(text(0, true), "Z");
        assert_eq!(text(-28_378, true), "-07:52:58");
        assert_eq!(text(-28_378, false), "-07:52");
        assert_eq!(text(20, false), "Z");
        assert_eq!(text(20, true), "+00:00:20");
        assert_eq!(text(25_200, true), "+07:00");
        let style = |pattern| timestamp_pattern(pattern, true).map(|(_, offset)| offset);
        assert_eq!(style("yyyy[XXXXX]"), Some(Some(Offset::Seconds)));
        assert_eq!(style("yyyyXXX"), Some(Some(Offset::Minutes)));
        assert_eq!(style("yyyy"), Some(None));
    }

    #[test]
    fn quote_all_va_null_value() {
        // processRow với quoteNulls mặc định là true
        let values = [Some("a"), None, Some("")];
        assert_eq!(line(with(6, "11110"), &values), "\"a\",\"\",\"\"");
        assert_eq!(line(with(8, "NULL"), &values), "a,NULL,\"\"");
        // treatNullAsEmptyString đưa chuỗi nullValue rỗng nên ra emptyValue
        assert_eq!(line(with(6, "01111"), &values), "a,\"\",\"\"");
    }

    #[test]
    fn mot_cot_null_la_dong_rong() {
        // writeRow với skipEmptyLines bỏ dòng không có ký tự nào
        assert_eq!(line(options(), &[None]), "");
        assert_eq!(line(options(), &[Some("")]), "\"\"");
    }

    #[test]
    fn khoang_trang_cuoi_bi_an() {
        // Giữ đầu, cắt cuối: append(char) không xoá whitespaceCount nên hai ký tự cuối của
        // emptyValue bị cắt
        let wanted = "  \\\",a";
        assert_eq!(line(with(6, "01010"), &[Some("  "), Some("a ")]), wanted);
    }

    #[test]
    fn dau_phan_cach_nhieu_ky_tu() {
        // matchMultiDelimiter chỉ khớp khi đủ cả chuỗi
        let values = [Some("a|b"), Some("a||b")];
        assert_eq!(line(with(0, "||"), &values), "a|b||\"a||b\"");
    }

    #[test]
    fn kieu_ngay_gio_va_nhi_phan() {
        // Mẫu mặc định của CSVOptions, ToStringBase và IntervalUtils
        let timestamps =
            TimestampMicrosecondArray::from(vec![1_500_000]).with_timezone("UTC".to_string());
        let ntz = TimestampMicrosecondArray::from(vec![-1]);
        let time = Int64Array::from(vec![3_600_120_000_000]);
        let months = Int32Array::from(vec![-14]);
        let binary = BinaryArray::from_vec(vec![&[1_u8, 255][..]]);
        let columns: Vec<&dyn Array> =
            vec![&timestamps, &ntz, &time, &months, &binary, &binary, &binary];
        let types: Vec<&DataType> = columns.iter().map(|c| c.data_type()).collect();
        let mut settings = options();
        settings.extend(["ts", "tn", "tm", "y01", "xs", "xb", "x6"]);
        let zone = Some(Arc::new(TimeZone::utc()));
        let rows = CsvRows::new(&join(&settings), &types, zone).unwrap();
        let mut out = Vec::new();
        rows.write(&columns, 0, &mut out).unwrap();
        let wanted = "1970-01-01T00:00:01.500Z,1969-12-31T23:59:59.999,01:00:00.12,\
                      INTERVAL '-1-2' YEAR TO MONTH,[01 FF],\"[1, -1]\",Af8";
        assert_eq!(String::from_utf8(out).unwrap(), wanted);
    }

    #[test]
    fn cau_hinh_sai_bi_tu_choi() {
        assert!(CsvRows::new("1:,", &[&DataType::Binary], None).is_err());
        let mut settings = options();
        settings.push("p");
        assert!(CsvRows::new(&join(&settings), &[&DataType::Binary], None).is_err());
    }
}
