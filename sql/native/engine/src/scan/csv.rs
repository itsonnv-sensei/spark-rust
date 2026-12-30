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

//! Đọc CSV mỗi dòng một bản ghi theo Spark. Dòng không chắc chắn thì để Spark đọc cả đoạn.

use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, BooleanArray, Date32Array, Decimal128Array,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, TimeUnit};

use crate::error::{EngineError, Result};
use crate::expr::{java_decimal, java_parse_double, java_parse_float, DateTimePattern, TimeZone};
use crate::proto;
use crate::proto::csv_format::Mode;
use crate::scan::text::{LineParser, ParsedLines};

const MICROS: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;
/// Dòng hỏng dài hơn mức này thì không chắc Univocity giữ đủ nội dung cho cột bản ghi hỏng.
const MAX_CORRUPT_BYTES: usize = 1000;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Boolean,
    Byte,
    Short,
    Int,
    Long,
    Float,
    Double,
    Decimal(u8, i8),
    Text,
    Date,
    /// true khi là TIMESTAMP có múi giờ.
    Timestamp(bool),
}

impl Kind {
    fn new(data_type: &DataType) -> Option<Self> {
        Some(match data_type {
            DataType::Boolean => Self::Boolean,
            DataType::Int8 => Self::Byte,
            DataType::Int16 => Self::Short,
            DataType::Int32 => Self::Int,
            DataType::Int64 => Self::Long,
            DataType::Float32 => Self::Float,
            DataType::Float64 => Self::Double,
            &DataType::Decimal128(precision, scale) if scale >= 0 => {
                Self::Decimal(precision, scale)
            }
            DataType::Binary => Self::Text,
            DataType::Date32 => Self::Date,
            DataType::Timestamp(TimeUnit::Microsecond, zone) => Self::Timestamp(zone.is_some()),
            _ => return None,
        })
    }
}

/// Kết quả đổi một ô.
#[derive(Debug, PartialEq)]
enum Outcome {
    /// Số thực được giữ theo bit.
    Value(i128),
    /// Spark chắc chắn báo ô này hỏng.
    Bad,
    /// Không chắc Spark làm gì.
    Unsure,
}

#[derive(Debug)]
struct Column {
    /// Vị trí trong các cột dữ liệu của file.
    source: usize,
    kind: Kind,
    data_type: DataType,
}

/// Giá trị của một cột ở dòng đang đọc.
enum Cell<'a> {
    Null,
    Number(i128),
    Text(Cow<'a, [u8]>),
}

/// Cột đang dựng.
enum Builder {
    Text(BinaryBuilder),
    Number(Vec<Option<i128>>),
}

#[derive(Debug)]
struct Format {
    delimiter: u8,
    quote: u8,
    escape: u8,
    comment: Option<u8>,
    ignore_leading: bool,
    ignore_trailing: bool,
    null_value: Vec<u8>,
    empty_value: Vec<u8>,
    nan_value: Vec<u8>,
    positive_inf: Vec<u8>,
    negative_inf: Vec<u8>,
    date: Option<DateTimePattern>,
    timestamp: Option<DateTimePattern>,
    ntz: Option<DateTimePattern>,
}

/// Chuỗi rỗng là không đặt mẫu.
fn pattern(text: &str) -> Result<Option<DateTimePattern>> {
    if text.is_empty() {
        return Ok(None);
    }
    DateTimePattern::new(text.as_bytes())
        .map(Some)
        .ok_or_else(|| EngineError::internal(format!("mẫu ngày giờ lạ: {text}")))
}

fn unsure(reason: &str) -> EngineError {
    EngineError::UnsupportedFile(format!("CSV có dòng cần Spark đọc: {reason}"))
}

fn is_blank(byte: u8) -> bool {
    byte <= b' '
}

/// Bỏ khoảng trắng cuối ô. None khi gặp ký tự điều khiển mà Univocity có thể xử lý khác.
fn trim_end(mut text: &[u8]) -> Option<&[u8]> {
    while let [rest @ .., b' ' | b'\t'] = text {
        text = rest;
    }
    (!text.last().is_some_and(|&b| is_blank(b))).then_some(text)
}

impl Format {
    /// Cắt một dòng thành các ô, đã thay ô rỗng. None khi hình dạng dòng không chắc chắn.
    fn tokenize<'a>(&'a self, line: &'a [u8], fields: &mut Vec<Cow<'a, [u8]>>) -> Option<()> {
        fields.clear();
        if line.contains(&0) {
            return None;
        }
        let mut rest = line;
        loop {
            if self.ignore_leading {
                while let [b' ' | b'\t', tail @ ..] = rest {
                    rest = tail;
                }
                if rest
                    .first()
                    .is_some_and(|&b| is_blank(b) && b != self.delimiter)
                {
                    return None;
                }
            }
            if rest.first() == Some(&self.quote) {
                let (value, tail) = self.quoted(rest.get(1..)?)?;
                fields.push(if value.is_empty() {
                    Cow::Borrowed(self.empty_value.as_slice())
                } else {
                    Cow::Owned(value)
                });
                rest = tail;
            } else {
                let end = rest.iter().position(|&b| b == self.delimiter);
                let (mut value, tail) = rest.split_at(end.unwrap_or(rest.len()));
                // Dấu nháy giữa ô là ký tự thường, đứng sau khoảng trắng đầu ô thì chưa chắc
                if value.iter().find(|&&b| !is_blank(b)) == Some(&self.quote) {
                    return None;
                }
                if self.ignore_trailing {
                    value = trim_end(value)?;
                }
                fields.push(Cow::Borrowed(if value.is_empty() {
                    self.null_value.as_slice()
                } else {
                    value
                }));
                rest = tail;
            }
            match rest.split_first() {
                None => return Some(()),
                Some((&b, tail)) if b == self.delimiter => rest = tail,
                // Có ký tự đứng ngay sau ngoặc đóng
                Some(_) => return None,
            }
        }
    }

    /// Đọc phần sau ngoặc mở, trả giá trị và phần còn lại sau ngoặc đóng.
    fn quoted<'a>(&self, text: &'a [u8]) -> Option<(Vec<u8>, &'a [u8])> {
        let mut value = Vec::new();
        let mut at = 0;
        loop {
            let byte = *text.get(at)?;
            let next = text.get(at + 1).copied();
            if byte == self.escape && next == Some(self.quote) {
                value.push(self.quote);
                at += 2;
            } else if byte == self.quote {
                return Some((value, text.get(at + 1..)?));
            } else if byte == self.escape && self.escape != self.quote {
                // Ký tự thoát đứng trước ký tự khác
                return None;
            } else {
                value.push(byte);
                at += 1;
            }
        }
    }
}

/// Số ngày từ 1970-01-01, None khi ngày không tồn tại.
fn epoch_day(year: i64, month: i64, day: i64) -> Option<i64> {
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let length = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => 28 + i64::from(leap),
        _ => return None,
    };
    if !(1..=length).contains(&day) {
        return None;
    }
    // Năm bắt đầu từ tháng 3 để ngày nhuận nằm cuối năm
    let march_year = year - i64::from(month <= 2);
    let era = march_year.div_euclid(400);
    let year_of_era = march_year.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    Some(era * 146_097 + day_of_era - 719_468)
}

fn digits(text: &[u8]) -> Option<i64> {
    text.iter().try_fold(0_i64, |sum, &b| {
        b.is_ascii_digit().then(|| sum * 10 + i64::from(b - b'0'))
    })
}

/// Chỉ nhận đúng dạng yyyy-MM-dd. None là dạng khác, Some(None) là ngày không tồn tại.
fn date_shape(text: &[u8]) -> Option<Option<i64>> {
    let [y1, y2, y3, y4, b'-', m1, m2, b'-', d1, d2] = *text else {
        return None;
    };
    let year = digits(&[y1, y2, y3, y4]).filter(|&year| year > 0)?;
    Some(epoch_day(year, digits(&[m1, m2])?, digits(&[d1, d2])?))
}

/// Phần lệch múi giờ Z hoặc ±HH:mm, tính bằng giây.
fn offset_shape(text: &[u8]) -> Option<i64> {
    match *text {
        [b'Z'] => Some(0),
        [sign @ (b'+' | b'-'), h1, h2, b':', m1, m2] => {
            let (hours, minutes) = (digits(&[h1, h2])?, digits(&[m1, m2])?);
            let total = hours * 3600 + minutes * 60;
            let sign = if sign == b'-' { -1 } else { 1 };
            (minutes < 60 && total <= 18 * 3600).then_some(sign * total)
        }
        _ => None,
    }
}

/// yyyy-MM-dd, có thể kèm giờ đủ giây, phần lẻ tối đa 6 chữ số và múi giờ.
fn timestamp(text: &[u8], session: Option<&TimeZone>) -> Outcome {
    let parse = || -> Option<Outcome> {
        let date = date_shape(text.get(..10)?)?;
        let rest = text.get(10..)?;
        let (mut time, mut micros, mut written) = (Some(0), 0, None);
        if let Some((&separator, rest)) = rest.split_first() {
            if separator != b' ' && separator != b'T' {
                return None;
            }
            let [h1, h2, b':', m1, m2, b':', s1, s2] = *rest.get(..8)? else {
                return None;
            };
            let mut tail = rest.get(8..)?;
            let hour = digits(&[h1, h2])?;
            let minute = digits(&[m1, m2])?;
            let second = digits(&[s1, s2])?;
            time = (hour < 24 && minute < 60 && second < 60)
                .then_some(hour * 3600 + minute * 60 + second);
            if let Some(fraction) = tail.strip_prefix(b".") {
                let count = fraction.iter().take_while(|b| b.is_ascii_digit()).count();
                if !(1..=6).contains(&count) {
                    return None;
                }
                micros = digits(fraction.get(..count)?)? * 10_i64.pow(6 - count as u32);
                tail = fraction.get(count..)?;
            }
            if !tail.is_empty() {
                written = Some(offset_shape(tail)?);
            }
        }
        // TIMESTAMP_NTZ không nhận chuỗi có múi giờ
        if session.is_none() && written.is_some() {
            return Some(Outcome::Bad);
        }
        let (Some(days), Some(time)) = (date, time) else {
            return Some(Outcome::Bad);
        };
        let local = days * SECONDS_PER_DAY + time;
        let seconds = match (written, session) {
            (Some(offset), _) => local - offset,
            (None, Some(zone)) => zone.local_to_utc(local),
            (None, None) => local,
        };
        Some(Outcome::Value(i128::from(seconds * MICROS + micros)))
    };
    parse().unwrap_or(Outcome::Unsure)
}

impl Format {
    /// Như `makeConverter` của UnivocityParser cho ô khác null.
    fn convert(&self, kind: Kind, text: &[u8], zone: &TimeZone) -> Outcome {
        let value = |found: Option<i128>| found.map_or(Outcome::Bad, Outcome::Value);
        // Chuỗi không khớp mẫu riêng thì để Spark quyết định
        let custom =
            |found: Option<i64>| found.map_or(Outcome::Unsure, |v| Outcome::Value(v.into()));
        // Java nhận cả chữ số và chữ cái ngoài ASCII ở các kiểu này
        let ascii = matches!(
            kind,
            Kind::Boolean | Kind::Byte | Kind::Short | Kind::Int | Kind::Long | Kind::Decimal(..)
        );
        if ascii && !text.is_ascii() {
            return Outcome::Unsure;
        }
        let integer = |min: i64, max: i64| {
            let number: Option<i64> = std::str::from_utf8(text).ok().and_then(|t| t.parse().ok());
            value(number.filter(|n| (min..=max).contains(n)).map(i128::from))
        };
        match kind {
            Kind::Boolean if text.eq_ignore_ascii_case(b"true") => Outcome::Value(1),
            Kind::Boolean if text.eq_ignore_ascii_case(b"false") => Outcome::Value(0),
            Kind::Boolean => Outcome::Bad,
            Kind::Byte => integer(i8::MIN.into(), i8::MAX.into()),
            Kind::Short => integer(i16::MIN.into(), i16::MAX.into()),
            Kind::Int => integer(i32::MIN.into(), i32::MAX.into()),
            Kind::Long => integer(i64::MIN, i64::MAX),
            Kind::Float => {
                let number = if text == self.nan_value {
                    Some(f32::NAN)
                } else if text == self.negative_inf {
                    Some(f32::NEG_INFINITY)
                } else if text == self.positive_inf {
                    Some(f32::INFINITY)
                } else {
                    java_parse_float(text)
                };
                value(number.map(|n| i128::from(n.to_bits())))
            }
            Kind::Double => {
                let number = if text == self.nan_value {
                    Some(f64::NAN)
                } else if text == self.negative_inf {
                    Some(f64::NEG_INFINITY)
                } else if text == self.positive_inf {
                    Some(f64::INFINITY)
                } else {
                    java_parse_double(text)
                };
                value(number.map(|n| i128::from(n.to_bits())))
            }
            Kind::Decimal(precision, scale) => {
                let plain: Vec<u8> = text.iter().copied().filter(|&b| b != b',').collect();
                // BigDecimal của Java không bỏ khoảng trắng
                let padded = plain.first().is_some_and(|&b| is_blank(b))
                    || plain.last().is_some_and(|&b| is_blank(b));
                value(java_decimal(&plain, precision, scale).filter(|_| !padded))
            }
            Kind::Date => match (&self.date, date_shape(text)) {
                (Some(pattern), _) => custom(pattern.date(text)),
                (None, Some(days)) => value(days.map(i128::from)),
                (None, None) => Outcome::Unsure,
            },
            Kind::Timestamp(zoned) => {
                let pattern = if zoned { &self.timestamp } else { &self.ntz };
                match (pattern, zoned.then_some(zone)) {
                    (Some(pattern), zone) => custom(pattern.timestamp(zone, text)),
                    (None, zone) => timestamp(text, zone),
                }
            }
            // Cột chuỗi không đi qua đây
            Kind::Text => Outcome::Unsure,
        }
    }
}

/// Bộ đọc CSV của một đoạn file.
#[derive(Debug)]
pub struct CsvParser {
    format: Format,
    mode: Mode,
    /// Chỉ so tên ở dòng tiêu đề khi enforceSchema tắt.
    check_header: bool,
    case_sensitive: bool,
    data_columns: Vec<String>,
    columns: Vec<Column>,
    /// Vị trí của cột bản ghi hỏng trong đầu ra.
    corrupt: Option<usize>,
    pruning: bool,
    max_columns: usize,
    zone: TimeZone,
    header_pending: bool,
    header: bool,
}

fn ascii_char(code: u32) -> Result<u8> {
    u8::try_from(code)
        .ok()
        .filter(|b| b.is_ascii() && *b != 0)
        .ok_or_else(|| EngineError::internal(format!("ký tự CSV không hợp lệ {code}")))
}

impl CsvParser {
    /// `output` là kiểu của các cột đọc từ file theo đúng thứ tự đầu ra. Dòng tiêu đề chỉ có ở
    /// đoạn đầu file.
    pub fn new(spec: &proto::CsvFormat, output: &[DataType], at_file_start: bool) -> Result<Self> {
        let invalid = || EngineError::internal("cấu hình CSV không khớp với đầu ra");
        let mode = Mode::try_from(spec.mode).map_err(EngineError::internal)?;
        if mode == Mode::Unspecified {
            return Err(invalid());
        }
        let corrupt = spec.corrupt_column.map(|at| at as usize);
        let mut sources = spec.columns.iter().map(|&at| at as usize);
        let mut columns = Vec::with_capacity(spec.columns.len());
        for (position, data_type) in output.iter().enumerate() {
            if Some(position) == corrupt {
                if data_type != &DataType::Binary {
                    return Err(invalid());
                }
                continue;
            }
            let source = sources
                .next()
                .filter(|&at| at < spec.data_columns.len())
                .ok_or_else(invalid)?;
            columns.push(Column {
                source,
                kind: Kind::new(data_type).ok_or_else(invalid)?,
                data_type: data_type.clone(),
            });
        }
        if sources.next().is_some() || corrupt.is_some_and(|at| at >= output.len()) {
            return Err(invalid());
        }
        let zone = match &spec.zone {
            Some(rules) => TimeZone::new(rules)?,
            None => TimeZone::utc(),
        };
        Ok(Self {
            format: Format {
                delimiter: ascii_char(spec.delimiter)?,
                quote: ascii_char(spec.quote)?,
                escape: ascii_char(spec.escape)?,
                comment: spec.comment.map(ascii_char).transpose()?,
                ignore_leading: spec.ignore_leading,
                ignore_trailing: spec.ignore_trailing,
                null_value: spec.null_value.clone().into_bytes(),
                empty_value: spec.empty_value.clone().into_bytes(),
                nan_value: spec.nan_value.clone().into_bytes(),
                positive_inf: spec.positive_inf.clone().into_bytes(),
                negative_inf: spec.negative_inf.clone().into_bytes(),
                date: pattern(&spec.date_format)?,
                timestamp: pattern(&spec.timestamp_format)?,
                ntz: pattern(&spec.timestamp_ntz_format)?,
            },
            mode,
            check_header: !spec.enforce_schema,
            case_sensitive: spec.case_sensitive,
            data_columns: spec.data_columns.clone(),
            columns,
            corrupt,
            pruning: spec.column_pruning,
            max_columns: spec.max_columns as usize,
            zone,
            header_pending: spec.header && at_file_start,
            header: spec.header && at_file_start,
        })
    }

    /// Univocity chỉ lấy các cột cần, khi đó không xét số ô của dòng.
    fn selective(&self) -> bool {
        self.pruning && self.columns.len() < self.data_columns.len()
    }

    /// Như `CSVHeaderChecker`. Tên lệch thì để Spark báo lỗi.
    fn read_header(&self, line: &[u8]) -> Result<()> {
        let mut fields = Vec::new();
        self.format
            .tokenize(line, &mut fields)
            .ok_or_else(|| unsure("dòng tiêu đề"))?;
        if fields.len() > self.max_columns {
            return Err(unsure("quá nhiều cột"));
        }
        if !self.check_header {
            return Ok(());
        }
        let wanted: Vec<usize> = if self.selective() {
            self.columns.iter().map(|c| c.source).collect()
        } else {
            (0..self.data_columns.len()).collect()
        };
        let same = |&at: &usize| {
            let (Some(name), Some(field)) = (self.data_columns.get(at), fields.get(at)) else {
                return false;
            };
            let field: &[u8] = field;
            field == name.as_bytes()
                || (!self.case_sensitive
                    && name.is_ascii()
                    && field.eq_ignore_ascii_case(name.as_bytes()))
        };
        let counted = self.selective() || fields.len() == self.data_columns.len();
        if counted && wanted.iter().all(same) {
            Ok(())
        } else {
            Err(unsure("tiêu đề không khớp schema"))
        }
    }

    /// Đọc một dòng dữ liệu vào `cells`, trả true khi Spark coi là bản ghi hỏng.
    fn read_row<'a>(
        &'a self,
        line: &'a [u8],
        fields: &mut Vec<Cow<'a, [u8]>>,
        cells: &mut Vec<Cell<'a>>,
    ) -> Result<bool> {
        cells.clear();
        // Không cần cột nào khi tỉa cột thì Spark không cắt dòng
        if self.pruning && self.columns.is_empty() {
            return Ok(false);
        }
        self.format
            .tokenize(line, fields)
            .ok_or_else(|| unsure("dấu ngoặc kép hoặc ký tự thoát"))?;
        if fields.len() > self.max_columns {
            return Err(unsure("quá nhiều cột"));
        }
        let selective = self.selective();
        let mut bad = !selective && fields.len() != self.data_columns.len();
        for column in &self.columns {
            let Some(field) = fields.get(column.source) else {
                bad |= !selective;
                cells.push(Cell::Null);
                continue;
            };
            let cell = if field.as_ref() == self.format.null_value.as_slice() {
                Cell::Null
            } else if column.kind == Kind::Text {
                Cell::Text(field.clone())
            } else {
                match self.format.convert(column.kind, field, &self.zone) {
                    Outcome::Value(value) => Cell::Number(value),
                    Outcome::Bad => {
                        bad = true;
                        Cell::Null
                    }
                    Outcome::Unsure => return Err(unsure("giá trị có dạng lạ")),
                }
            };
            cells.push(cell);
        }
        Ok(bad)
    }
}

fn append(builder: &mut BinaryBuilder, value: Option<&[u8]>) -> Result<()> {
    match value {
        // Builder của Arrow panic khi offset tràn nên phải kiểm tra trước
        Some(value) if builder.values_slice().len() + value.len() > i32::MAX as usize => {
            return Err(EngineError::BatchTooLarge);
        }
        Some(value) => builder.append_value(value),
        None => builder.append_null(),
    }
    Ok(())
}

fn finish(column: &Column, values: Vec<Option<i128>>) -> Result<ArrayRef> {
    let values = values.into_iter();
    // Giá trị đã được kiểm tra miền lúc đổi nên ép kiểu không mất dữ liệu
    Ok(match column.kind {
        Kind::Boolean => Arc::new(values.map(|v| v.map(|v| v != 0)).collect::<BooleanArray>()),
        Kind::Byte => Arc::new(values.map(|v| v.map(|v| v as i8)).collect::<Int8Array>()),
        Kind::Short => Arc::new(values.map(|v| v.map(|v| v as i16)).collect::<Int16Array>()),
        Kind::Int => Arc::new(values.map(|v| v.map(|v| v as i32)).collect::<Int32Array>()),
        Kind::Long => Arc::new(values.map(|v| v.map(|v| v as i64)).collect::<Int64Array>()),
        Kind::Float => Arc::new(
            values
                .map(|v| v.map(|v| f32::from_bits(v as u32)))
                .collect::<Float32Array>(),
        ),
        Kind::Double => Arc::new(
            values
                .map(|v| v.map(|v| f64::from_bits(v as u64)))
                .collect::<Float64Array>(),
        ),
        Kind::Decimal(precision, scale) => Arc::new(
            values
                .collect::<Decimal128Array>()
                .with_precision_and_scale(precision, scale)?,
        ),
        Kind::Date => Arc::new(values.map(|v| v.map(|v| v as i32)).collect::<Date32Array>()),
        Kind::Timestamp(_) => Arc::new(
            values
                .map(|v| v.map(|v| v as i64))
                .collect::<TimestampMicrosecondArray>()
                .with_data_type(column.data_type.clone()),
        ),
        Kind::Text => return Err(EngineError::internal("cột chuỗi không dựng từ số")),
    })
}

impl LineParser for CsvParser {
    fn rewind(&mut self) {
        self.header_pending = self.header;
    }

    fn parse(&mut self, lines: &BinaryArray) -> Result<ParsedLines> {
        let mut header_pending = self.header_pending;
        let mut builders: Vec<Builder> = self
            .columns
            .iter()
            .map(|column| match column.kind {
                Kind::Text => Builder::Text(BinaryBuilder::new()),
                _ => Builder::Number(Vec::with_capacity(lines.len())),
            })
            .collect();
        let mut corrupt = self.corrupt.map(|_| BinaryBuilder::new());
        let mut fields = Vec::new();
        let mut cells = Vec::new();
        let mut rows = 0;
        for index in 0..lines.len() {
            let line = lines.value(index);
            // Spark đổi byte sai UTF-8 thành ký tự thay thế
            if std::str::from_utf8(line).is_err() {
                return Err(unsure("byte sai UTF-8"));
            }
            let Some(first) = line.iter().position(|&b| !is_blank(b)) else {
                continue;
            };
            if let Some(comment) = self.format.comment {
                if line.first() == Some(&comment) {
                    continue;
                }
                if line.get(first) == Some(&comment) {
                    return Err(unsure("khoảng trắng trước ký tự chú thích"));
                }
            }
            if header_pending {
                self.read_header(line)?;
                header_pending = false;
                continue;
            }
            let bad = self.read_row(line, &mut fields, &mut cells)?;
            if bad {
                match self.mode {
                    Mode::DropMalformed => continue,
                    Mode::Permissive => {}
                    // FAILFAST: Spark đọc lại để báo đúng lỗi
                    _ => return Err(unsure("bản ghi hỏng ở chế độ FAILFAST")),
                }
            }
            if let Some(builder) = &mut corrupt {
                let padded = line.first().is_some_and(|&b| is_blank(b))
                    || line.last().is_some_and(|&b| is_blank(b));
                if bad && (padded || line.len() > MAX_CORRUPT_BYTES) {
                    return Err(unsure("nội dung bản ghi hỏng"));
                }
                append(builder, bad.then_some(line))?;
            }
            for (i, builder) in builders.iter_mut().enumerate() {
                match (builder, cells.get(i)) {
                    (Builder::Text(builder), Some(Cell::Text(text))) => {
                        append(builder, Some(text))?;
                    }
                    (Builder::Text(builder), _) => builder.append_null(),
                    (Builder::Number(values), Some(Cell::Number(value))) => {
                        values.push(Some(*value));
                    }
                    (Builder::Number(values), _) => values.push(None),
                }
            }
            rows += 1;
        }
        let mut columns = Vec::with_capacity(builders.len() + 1);
        for (column, builder) in self.columns.iter().zip(builders) {
            columns.push(match builder {
                Builder::Text(mut builder) => Arc::new(builder.finish()) as ArrayRef,
                Builder::Number(values) => finish(column, values)?,
            });
        }
        if let (Some(at), Some(mut builder)) = (self.corrupt, corrupt) {
            columns.insert(at, Arc::new(builder.finish()));
        }
        // Chỉ đổi trạng thái khi cả batch đã đọc xong
        drop((fields, cells));
        self.header_pending = header_pending;
        Ok(ParsedLines { columns, rows })
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{AsArray, Int32Array};
    use arrow::datatypes::Int32Type;

    use super::*;

    fn spec(columns: Vec<u32>) -> proto::CsvFormat {
        proto::CsvFormat {
            delimiter: u32::from(b','),
            quote: u32::from(b'"'),
            escape: u32::from(b'\\'),
            nan_value: "NaN".into(),
            positive_inf: "Inf".into(),
            negative_inf: "-Inf".into(),
            mode: Mode::Permissive as i32,
            enforce_schema: true,
            data_columns: vec!["a".into(), "b".into()],
            columns,
            column_pruning: true,
            max_columns: 20480,
            ..Default::default()
        }
    }

    fn run(spec: &proto::CsvFormat, types: &[DataType], lines: &[&str]) -> Result<ParsedLines> {
        let mut parser = CsvParser::new(spec, types, true)?;
        let lines: Vec<&[u8]> = lines.iter().map(|l| l.as_bytes()).collect();
        parser.parse(&BinaryArray::from_vec(lines))
    }

    /// Mẫu theo ví dụ `from_csv` và quy tắc lọc dòng của `CSVExprUtils`.
    #[test]
    fn doc_dong_va_bo_dong_trong() {
        let mut spec = spec(vec![0, 1]);
        spec.header = true;
        let types = [DataType::Int32, DataType::Binary];
        let parsed = run(&spec, &types, &["", "a,b", "1,\"x,\\\"y\"", "  ", "2,"]).unwrap();
        assert_eq!(parsed.rows, 2);
        let ids = parsed.columns[0].as_primitive::<Int32Type>();
        assert_eq!(ids, &Int32Array::from(vec![1, 2]));
        let texts = parsed.columns[1].as_binary::<i32>();
        assert_eq!(texts.value(0), b"x,\"y");
        assert!(texts.is_null(1));
    }

    /// Theo `UnivocityParser.convert`: thiếu hoặc thừa ô là bản ghi hỏng khi không tỉa cột.
    #[test]
    fn ban_ghi_hong_theo_che_do() {
        let types = [DataType::Int32, DataType::Int32, DataType::Binary];
        let mut spec = spec(vec![0, 1]);
        spec.corrupt_column = Some(2);
        let parsed = run(&spec, &types, &["1,2", "x,3", "4"]).unwrap();
        assert_eq!(parsed.rows, 3);
        let corrupt = parsed.columns[2].as_binary::<i32>();
        assert!(corrupt.is_null(0));
        assert_eq!(corrupt.value(1), b"x,3");
        assert_eq!(corrupt.value(2), b"4");
        spec.mode = Mode::DropMalformed as i32;
        assert_eq!(run(&spec, &types, &["1,2", "x,3"]).unwrap().rows, 1);
        spec.mode = Mode::FailFast as i32;
        assert!(run(&spec, &types, &["x,3"]).is_err());
    }

    #[test]
    fn dong_khong_chac_de_spark_doc() {
        let spec = spec(vec![0, 1]);
        let types = [DataType::Binary, DataType::Binary];
        for line in ["\"a,1", "\"a\"b,1", "\"a\\b\",1", "a, \"b\""] {
            let result = run(&spec, &types, &[line]);
            assert!(
                matches!(result, Err(EngineError::UnsupportedFile(_))),
                "{line}"
            );
        }
    }

    #[test]
    fn tia_het_cot_thi_khong_cat_dong() {
        let spec = spec(vec![]);
        assert_eq!(run(&spec, &[], &["\"", "a,b,c", " "]).unwrap().rows, 2);
    }

    /// Giá trị theo `stringToTimestamp` của Spark.
    #[test]
    fn ngay_gio_dang_mac_dinh() {
        let utc = TimeZone::utc();
        let at = |text: &str| timestamp(text.as_bytes(), Some(&utc));
        assert_eq!(at("1970-01-02"), Outcome::Value(86_400_000_000));
        assert_eq!(at("1970-01-01T00:00:01.5Z"), Outcome::Value(1_500_000));
        assert_eq!(at("1970-01-01 07:00:00+07:00"), Outcome::Value(0));
        assert_eq!(at("2021-02-29"), Outcome::Bad);
        assert_eq!(at("26/08/2015"), Outcome::Unsure);
        assert_eq!(timestamp(b"1970-01-01 00:00:00Z", None), Outcome::Bad);
    }
}
