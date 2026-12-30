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

//! Đọc JSON mỗi dòng một bản ghi theo `JacksonParser`. Không chắc giống Spark thì để Spark đọc.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
    Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, ListArray, MapArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, FieldRef, TimeUnit};

use super::json::{decode, Parser, Token, MAX_STRING};
use super::json_fast;
use super::json_struct::Formats;
use crate::error::{EngineError, Result};
use crate::expr::string_cast::parse_decimal;
use crate::proto;
use crate::scan::{LineParser, ParsedLines};

const BOM: &[u8] = &[0xEF, 0xBB, 0xBF];

/// Chế độ đọc bản ghi hỏng, cùng số với phía JVM.
const PERMISSIVE: u32 = 0;
const DROP_MALFORMED: u32 = 1;
const FAIL_FAST: u32 = 2;

/// Kiểu đích của một giá trị JSON.
#[derive(Debug)]
pub(super) enum Node {
    Boolean,
    /// Biên dưới và biên trên được nhận.
    Integer(i64, i64),
    Double,
    Decimal(u8, i8),
    /// Chỉ `from_json` dùng.
    Float,
    Text,
    Date,
    /// true là TIMESTAMP, false là TIMESTAMP_NTZ.
    Timestamp(bool),
    List(Box<Node>),
    Map(Box<Node>),
    Struct(Members),
}

/// Một trường cần đọc của object.
#[derive(Debug)]
pub(super) struct Member {
    pub(super) name: Vec<u16>,
    /// Cùng tên đó dạng UTF-8.
    pub(super) text: Vec<u8>,
    /// Không có trường nào đứng trước trùng tên.
    pub(super) first: bool,
    pub(super) node: Node,
}

pub(super) type Members = Vec<Member>;

pub(super) fn members_of(list: Vec<(&str, Node)>) -> Members {
    let mut names = HashSet::new();
    list.into_iter()
        .map(|(name, node)| Member {
            name: name.encode_utf16().collect(),
            text: name.as_bytes().to_vec(),
            first: names.insert(name.to_string()),
            node,
        })
        .collect()
}

impl Node {
    fn new(data_type: &DataType, name: &proto::ParquetField) -> Option<Self> {
        let range = |low: i64, high: i64| Self::Integer(low, high);
        Some(match data_type {
            DataType::Boolean => Self::Boolean,
            // `getByteValue` của Jackson nhận tới 255 rồi quay vòng
            DataType::Int8 => range(i8::MIN.into(), u8::MAX.into()),
            DataType::Int16 => range(i16::MIN.into(), i16::MAX.into()),
            DataType::Int32 => range(i32::MIN.into(), i32::MAX.into()),
            DataType::Int64 => range(i64::MIN, i64::MAX),
            DataType::Float64 => Self::Double,
            DataType::Decimal128(p, s) if *s >= 0 => Self::Decimal(*p, *s),
            DataType::Binary => Self::Text,
            DataType::Date32 => Self::Date,
            DataType::Timestamp(TimeUnit::Microsecond, zone) => Self::Timestamp(zone.is_some()),
            DataType::List(field) => {
                let element = Self::new(field.data_type(), name.children.first()?)?;
                Self::List(Box::new(element))
            }
            DataType::Map(entries, _) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return None;
                };
                let [key, value] = &fields[..] else {
                    return None;
                };
                if key.data_type() != &DataType::Binary {
                    return None;
                }
                let value = Self::new(value.data_type(), name.children.get(1)?)?;
                Self::Map(Box::new(value))
            }
            DataType::Struct(fields)
                if !fields.is_empty() && fields.len() == name.children.len() =>
            {
                let members = fields
                    .iter()
                    .zip(&name.children)
                    .map(|(field, name)| member(field.data_type(), name))
                    .collect::<Option<Vec<_>>>()?;
                Self::Struct(members_of(members))
            }
            _ => return None,
        })
    }
}

fn member<'a>(data_type: &DataType, name: &'a proto::ParquetField) -> Option<(&'a str, Node)> {
    Some((name.name.as_str(), Node::new(data_type, name)?))
}

/// Giá trị đã đổi kiểu, chưa dựng thành Arrow.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) enum Cell {
    #[default]
    Null,
    Boolean(bool),
    Int(i64),
    Double(f64),
    Decimal(i128),
    Bytes(Vec<u8>),
    List(Vec<Cell>),
    Map(Vec<(Vec<u8>, Cell)>),
    Struct(Vec<Cell>),
}

/// Lý do dừng việc đọc một giá trị.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Stop {
    /// Lỗi cú pháp làm cả bản ghi thành null.
    Syntax,
    /// Sai kiểu.
    Convert,
    /// Không chắc giống Spark.
    Hard,
}

pub(super) type Step<T> = std::result::Result<T, Stop>;

/// Kết quả của một dòng.
#[derive(Debug, PartialEq)]
enum Record {
    /// Các dòng đúng, dòng trắng và mảng rỗng không cho dòng nào.
    Good(Vec<Vec<Cell>>),
    /// Bản ghi hỏng, kèm các trường đọc được nếu có.
    Bad(Option<Vec<Cell>>),
}

/// Chuỗi Java sang UTF-8, surrogate lẻ thành `?` như `String.getBytes`.
pub(super) fn utf8(units: &[u16]) -> Vec<u8> {
    char::decode_utf16(units.iter().copied())
        .map(|c| c.unwrap_or('?'))
        .collect::<String>()
        .into_bytes()
}

fn utf8_len(units: &[u16]) -> usize {
    char::decode_utf16(units.iter().copied())
        .map(|c| c.map_or(3, char::len_utf8))
        .sum()
}

/// Dòng mà bộ đọc byte của Jackson có thể xử lý khác bộ đọc ở đây.
fn risky(line: &[u8]) -> bool {
    const WORDS: [&[u8]; 6] = [b"true", b"false", b"null", b"NaN", b"Infinity", b"INF"];
    if std::str::from_utf8(line).is_err() || line.contains(&0) || line == BOM {
        return true;
    }
    // Ký tự ngoài ASCII liền sau một từ khoá
    line.iter()
        .enumerate()
        .any(|(i, &byte)| byte >= 0x80 && WORDS.iter().any(|word| line[..i].ends_with(word)))
}

/// Số ngày tính từ 1970-01-01 của `yyyy-MM-dd`.
pub(super) fn parse_date(text: &[u8]) -> Option<i64> {
    let [y1, y2, y3, y4, b'-', m1, m2, b'-', d1, d2] = text else {
        return None;
    };
    let year = number(&[*y1, *y2, *y3, *y4])?;
    let (month, day) = (number(&[*m1, *m2])?, number(&[*d1, *d2])?);
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let length = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => 28 + i64::from(leap),
        _ => return None,
    };
    if year == 0 || day == 0 || day > length {
        return None;
    }
    // Thuật toán đổi ngày lịch Gregory, năm bắt đầu từ tháng 3
    let y = if month <= 2 { year - 1 } else { year };
    let era = y / 400;
    let of_era = y - era * 400;
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let days = of_era * 365 + of_era / 4 - of_era / 100 + of_year;
    Some(era * 146_097 + days - 719_468)
}

/// Số không dấu, tối đa vài chữ số.
fn number(digits: &[u8]) -> Option<i64> {
    digits.iter().try_fold(0_i64, |total, &d| {
        d.is_ascii_digit().then(|| total * 10 + i64::from(d - b'0'))
    })
}

/// Micro giây của dạng `yyyy-MM-ddTHH:mm:ss[.f]`, khi `zoned` phải có Z hoặc ±HH:mm.
pub(super) fn parse_timestamp(text: &[u8], zoned: bool) -> Option<i64> {
    let days = parse_date(text.get(..10)?)?;
    let [b'T' | b' ', h1, h2, b':', m1, m2, b':', s1, s2, rest @ ..] = text.get(10..)? else {
        return None;
    };
    let hour = number(&[*h1, *h2])?;
    let minute = number(&[*m1, *m2])?;
    let second = number(&[*s1, *s2])?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let (mut micros, mut rest) = (0, rest);
    if let [b'.', after @ ..] = rest {
        let count = after.iter().take_while(|d| d.is_ascii_digit()).count();
        if count == 0 || count > 6 {
            return None;
        }
        micros = number(&after[..count])? * 10_i64.pow(6 - count as u32);
        rest = &after[count..];
    }
    let offset = match rest {
        [] if !zoned => 0,
        [b'Z'] if zoned => 0,
        [sign @ (b'+' | b'-'), h1, h2, b':', m1, m2] if zoned => {
            let (hours, minutes) = (number(&[*h1, *h2])?, number(&[*m1, *m2])?);
            let seconds = hours * 3600 + minutes * 60;
            if minutes > 59 || seconds > 18 * 3600 {
                return None;
            }
            if *sign == b'-' {
                -seconds
            } else {
                seconds
            }
        }
        _ => return None,
    };
    let seconds = days * 86_400 + hour * 3600 + minute * 60 + second - offset;
    Some(seconds * 1_000_000 + micros)
}

/// Đổi token vô hướng theo `makeConverter`.
pub(super) fn scalar(node: &Node, token: Token, units: &[u16]) -> Step<Cell> {
    let integer = || {
        String::from_utf16(units)
            .ok()
            .and_then(|t| t.parse::<i64>().ok())
    };
    let cell = match (node, token) {
        (Node::Boolean, Token::True) => Cell::Boolean(true),
        (Node::Boolean, Token::False) => Cell::Boolean(false),
        (Node::Integer(low, high), Token::Int) => {
            let value = integer().filter(|v| v >= low && v <= high);
            Cell::Int(value.ok_or(Stop::Convert)?)
        }
        (Node::Double, Token::Int | Token::Float | Token::Text) => {
            let text = String::from_utf16(units).map_err(|_| Stop::Convert)?;
            let special = matches!(
                text.as_str(),
                "NaN" | "+INF" | "+Infinity" | "Infinity" | "-INF" | "-Infinity"
            );
            if token == Token::Text && !special {
                return Err(Stop::Convert);
            }
            let value: f64 = text.parse().map_err(|_| Stop::Convert)?;
            // Token số nguyên không có -0.0
            let zero = token == Token::Int && value == 0.0;
            Cell::Double(if zero { 0.0 } else { value })
        }
        (Node::Decimal(precision, scale), Token::Int | Token::Float | Token::Text) => {
            let mut text = utf8(units);
            if token == Token::Text {
                // `BigDecimal` nhận cả chữ số ngoài ASCII
                if !text.is_ascii() {
                    return Err(Stop::Hard);
                }
                text.retain(|&b| b != b',');
                let blank = |b: Option<&u8>| b.is_none_or(|&b| b <= b' ');
                if blank(text.first()) || blank(text.last()) {
                    return Err(Stop::Convert);
                }
            }
            let value = parse_decimal(&text).and_then(|d| d.unscaled(*precision, *scale));
            Cell::Decimal(value.ok_or(Stop::Convert)?)
        }
        // Chỉ nhận dạng chuẩn, dạng khác để Spark đọc
        (Node::Date, Token::Text) if !units.is_empty() => {
            Cell::Int(parse_date(&utf8(units)).ok_or(Stop::Hard)?)
        }
        (Node::Timestamp(zoned), Token::Text) if !units.is_empty() => {
            Cell::Int(parse_timestamp(&utf8(units), *zoned).ok_or(Stop::Hard)?)
        }
        // Số nguyên là số giây, phép nhân quay vòng như Scala
        (Node::Timestamp(true), Token::Int) => {
            Cell::Int(integer().ok_or(Stop::Convert)?.wrapping_mul(1_000_000))
        }
        _ => return Err(Stop::Convert),
    };
    Ok(cell)
}

/// Trạng thái đọc một dòng.
struct Line<'a> {
    parser: Parser<'a>,
    units: &'a [u16],
    text: &'a [u8],
    /// Dòng có BOM nên vị trí byte của Jackson không chắc.
    bom: bool,
    /// Có giá trị sai kiểu, bản ghi thành hỏng nhưng giữ phần đọc được.
    bad: bool,
    /// Spark đẩy bộ lọc xuống bộ đọc JSON.
    filtered: bool,
    formats: &'a Formats,
}

impl Line<'_> {
    fn at_end(&self) -> bool {
        self.parser.position() >= self.units.len()
    }

    fn advance(&mut self) -> Step<Token> {
        self.parser.next().ok().flatten().ok_or(Stop::Syntax)
    }

    /// Token giá trị của một trường. Chuỗi hỏng giữa dòng thì Jackson còn đọc tiếp được.
    fn value(&mut self, wanted: bool) -> Step<Token> {
        match self.parser.next() {
            Ok(Some(token)) => Ok(token),
            _ if wanted && self.parser.broken_string && !self.at_end() => Err(Stop::Hard),
            _ => Err(Stop::Syntax),
        }
    }

    fn skip(&mut self) -> Step<()> {
        self.parser.skip_children().map_err(|_| Stop::Syntax)
    }

    /// `convertObject` giữ phần đọc được, trường sai kiểu để trống và đánh dấu `bad`.
    fn object(&mut self, members: &Members) -> Step<Vec<Cell>> {
        let mut row = vec![Cell::Null; members.len()];
        let mut seen = vec![false; members.len()];
        loop {
            match self.advance()? {
                Token::EndObject => return Ok(row),
                Token::Name => {}
                _ => return Err(Stop::Syntax),
            }
            let index = members.iter().position(|m| m.name == self.parser.text);
            let before = self.parser.position();
            let token = self.value(index.is_some())?;
            let Some(index) = index else {
                self.skip()?;
                continue;
            };
            // Bộ lọc sớm có thể bỏ dòng trước khi trường lặp ghi đè
            if self.filtered && seen[index] {
                return Err(Stop::Hard);
            }
            seen[index] = true;
            match self.convert(&members[index].node, token, before) {
                Ok(cell) => row[index] = cell,
                Err(Stop::Convert) => {
                    self.bad = true;
                    self.skip()?;
                }
                Err(Stop::Syntax) if !self.at_end() => return Err(Stop::Hard),
                Err(stop) => return Err(stop),
            }
        }
    }

    /// Phần tử của ARRAY, sai kiểu thì để Spark.
    fn item(&mut self, node: &Node, token: Token, before: usize) -> Step<Cell> {
        self.convert(node, token, before)
            .map_err(|stop| match stop {
                Stop::Convert => Stop::Hard,
                other => other,
            })
    }

    fn convert(&mut self, node: &Node, token: Token, before: usize) -> Step<Cell> {
        if token == Token::Null {
            return Ok(Cell::Null);
        }
        if token == Token::Text && self.parser.text.len() > MAX_STRING {
            return Err(Stop::Hard);
        }
        match node {
            Node::Struct(members) if token == Token::StartObject => {
                Ok(Cell::Struct(self.object(members)?))
            }
            Node::List(element) if token == Token::StartArray => {
                let mut cells = Vec::new();
                loop {
                    let before = self.parser.position();
                    let token = self.advance()?;
                    if token == Token::EndArray {
                        return Ok(Cell::List(cells));
                    }
                    cells.push(self.item(element, token, before)?);
                }
            }
            Node::Map(value) if token == Token::StartObject => {
                let mut pairs = Vec::new();
                // Giá trị hỏng làm cả MAP hỏng nhưng vẫn phải đọc hết
                let mut failed = false;
                loop {
                    match self.advance()? {
                        Token::EndObject if failed => return Err(Stop::Convert),
                        Token::EndObject => return Ok(Cell::Map(pairs)),
                        Token::Name => {}
                        _ => return Err(Stop::Syntax),
                    }
                    let key = utf8(&self.parser.text);
                    let before = self.parser.position();
                    let token = self.advance()?;
                    match self.convert(value, token, before) {
                        Ok(cell) => pairs.push((key, cell)),
                        Err(Stop::Convert) => {
                            failed = true;
                            self.skip()?;
                        }
                        Err(other) => return Err(other),
                    }
                }
            }
            Node::Struct(_) | Node::List(_) | Node::Map(_) => Err(Stop::Convert),
            Node::Text if token == Token::Text => Ok(Cell::Bytes(utf8(&self.parser.text))),
            Node::Text => self.raw(token, before),
            _ => match self.formats.custom(node, token, &self.parser.text) {
                Some(value) => value.map(Cell::Int).ok_or(Stop::Hard),
                None => scalar(node, token, &self.parser.text),
            },
        }
    }

    /// STRING nhận giá trị không phải chuỗi bằng đúng đoạn byte gốc.
    fn raw(&mut self, token: Token, before: usize) -> Step<Cell> {
        if self.bom {
            return Err(Stop::Hard);
        }
        if matches!(token, Token::StartObject | Token::StartArray) {
            self.skip()?;
        }
        let end = self.parser.position();
        let lead = self.units.get(before..end).ok_or(Stop::Hard)?;
        let skipped = lead
            .iter()
            .take_while(|&&u| matches!(u, 0x20 | 0x09 | 0x0A | 0x0D | 0x2C | 0x3A))
            .count();
        let start = before + skipped;
        let from = utf8_len(&self.units[..start]);
        let to = from + utf8_len(&self.units[start..end]);
        let bytes = self.text.get(from..to).ok_or(Stop::Hard)?;
        Ok(Cell::Bytes(bytes.to_vec()))
    }

    /// Mảng ở gốc: mỗi object là một dòng.
    fn rows(&mut self, members: &Members) -> Step<Vec<Vec<Cell>>> {
        let mut rows = Vec::new();
        loop {
            match self.advance()? {
                Token::EndArray => return Ok(rows),
                Token::StartObject => {}
                // Phần tử khác object làm cả mảng thành một bản ghi hỏng
                _ => return Err(Stop::Syntax),
            }
            rows.push(self.object(members)?);
            // Spark gắn bản ghi hỏng cho mọi dòng của mảng nên để Spark đọc
            if self.bad {
                return Err(Stop::Hard);
            }
        }
    }

    fn record(&mut self, members: &Members) -> Step<Record> {
        let result = match self.parser.next() {
            Ok(None) => Ok(Record::Good(vec![])),
            Ok(Some(Token::StartObject)) => self.object(members).map(|row| {
                if self.bad {
                    Record::Bad(Some(row))
                } else {
                    Record::Good(vec![row])
                }
            }),
            Ok(Some(Token::StartArray)) => self.rows(members).map(Record::Good),
            _ => Err(Stop::Syntax),
        };
        match result {
            Err(Stop::Syntax) => Ok(Record::Bad(None)),
            other => other,
        }
    }
}

fn read_line(
    members: &Members,
    line: &[u8],
    units: &mut Vec<u16>,
    filtered: bool,
    formats: &Formats,
) -> Step<Record> {
    if risky(line) {
        return Err(Stop::Hard);
    }
    let text = line.strip_prefix(BOM).unwrap_or(line);
    decode(text, units);
    let mut parser = Parser::new(units);
    parser.strict = true;
    let mut state = Line {
        parser,
        units,
        text,
        bom: text.len() != line.len(),
        bad: false,
        filtered,
        formats,
    };
    state.record(members)
}

/// Dựng mảng Arrow từ các giá trị. Kích thước bị chặn bởi kích thước batch dòng đầu vào.
pub(super) fn build(data_type: &DataType, cells: Vec<Cell>) -> Result<ArrayRef> {
    macro_rules! collect {
        ($array:ty, $variant:ident, $value:ident => $result:expr) => {
            cells
                .iter()
                .map(|cell| match cell {
                    Cell::$variant($value) => Some($result),
                    _ => None,
                })
                .collect::<$array>()
        };
    }
    Ok(match data_type {
        DataType::Boolean => Arc::new(collect!(BooleanArray, Boolean, v => *v)),
        // Miền đã kiểm tra lúc đọc, riêng BYTE từ 128 tới 255 quay vòng
        DataType::Int8 => Arc::new(collect!(Int8Array, Int, v => *v as i8)),
        DataType::Int16 => Arc::new(collect!(Int16Array, Int, v => *v as i16)),
        DataType::Int32 => Arc::new(collect!(Int32Array, Int, v => *v as i32)),
        DataType::Date32 => Arc::new(collect!(Date32Array, Int, v => *v as i32)),
        DataType::Int64 => Arc::new(collect!(Int64Array, Int, v => *v)),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            let array = collect!(TimestampMicrosecondArray, Int, v => *v);
            Arc::new(array.with_timezone_opt(zone.clone()))
        }
        DataType::Float64 => Arc::new(collect!(Float64Array, Double, v => *v)),
        DataType::Float32 => Arc::new(collect!(Float32Array, Double, v => *v as f32)),
        DataType::Decimal128(precision, scale) => {
            let array = collect!(Decimal128Array, Decimal, v => *v);
            Arc::new(array.with_precision_and_scale(*precision, *scale)?)
        }
        DataType::Binary => Arc::new(collect!(BinaryArray, Bytes, v => v.as_slice())),
        DataType::List(field) => build_list(field, cells)?,
        DataType::Map(entries, sorted) => build_map(entries, *sorted, cells)?,
        DataType::Struct(fields) => {
            let mut columns = vec![Vec::new(); fields.len()];
            let mut valid = Vec::with_capacity(cells.len());
            for cell in cells {
                if let Cell::Struct(values) = cell {
                    valid.push(true);
                    for (column, value) in columns.iter_mut().zip(values) {
                        column.push(value);
                    }
                } else {
                    valid.push(false);
                    columns.iter_mut().for_each(|c| c.push(Cell::Null));
                }
            }
            let columns = fields
                .iter()
                .zip(columns)
                .map(|(field, cells)| build(field.data_type(), cells))
                .collect::<Result<Vec<_>>>()?;
            let nulls = Some(NullBuffer::from(valid));
            Arc::new(StructArray::try_new(fields.clone(), columns, nulls)?)
        }
        other => {
            return Err(EngineError::internal(format!(
                "JSON không dựng được {other}"
            )))
        }
    })
}

fn build_list(field: &FieldRef, cells: Vec<Cell>) -> Result<ArrayRef> {
    let mut values = Vec::new();
    let mut lengths = Vec::with_capacity(cells.len());
    let mut valid = Vec::with_capacity(cells.len());
    for cell in cells {
        let items = match cell {
            Cell::List(items) => Some(items),
            _ => None,
        };
        valid.push(items.is_some());
        let items = items.unwrap_or_default();
        lengths.push(items.len());
        values.extend(items);
    }
    let values = build(field.data_type(), values)?;
    let offsets = OffsetBuffer::from_lengths(lengths);
    let nulls = Some(NullBuffer::from(valid));
    let list = ListArray::try_new(Arc::clone(field), offsets, values, nulls)?;
    Ok(Arc::new(list))
}

fn build_map(entries: &FieldRef, sorted: bool, cells: Vec<Cell>) -> Result<ArrayRef> {
    let DataType::Struct(fields) = entries.data_type() else {
        return Err(EngineError::internal("MAP thiếu trường khoá và giá trị"));
    };
    let [key, value] = &fields[..] else {
        return Err(EngineError::internal("MAP cần đúng hai trường"));
    };
    let (mut keys, mut values) = (Vec::new(), Vec::new());
    let mut lengths = Vec::with_capacity(cells.len());
    let mut valid = Vec::with_capacity(cells.len());
    for cell in cells {
        let pairs = match cell {
            Cell::Map(pairs) => Some(pairs),
            _ => None,
        };
        valid.push(pairs.is_some());
        let pairs = pairs.unwrap_or_default();
        lengths.push(pairs.len());
        for (name, item) in pairs {
            keys.push(Cell::Bytes(name));
            values.push(item);
        }
    }
    let columns = vec![
        build(key.data_type(), keys)?,
        build(value.data_type(), values)?,
    ];
    let pairs = StructArray::try_new(fields.clone(), columns, None)?;
    let offsets = OffsetBuffer::from_lengths(lengths);
    let nulls = Some(NullBuffer::from(valid));
    let map = MapArray::try_new(Arc::clone(entries), offsets, pairs, nulls, sorted)?;
    Ok(Arc::new(map))
}

/// Bộ đổi dòng JSON thành cột.
#[derive(Debug)]
pub(crate) struct JsonLines {
    /// Các trường đọc từ JSON, không gồm cột bản ghi hỏng.
    members: Members,
    /// Kiểu của mọi cột đọc từ file.
    types: Vec<DataType>,
    corrupt: Option<usize>,
    mode: u32,
    filtered: bool,
    formats: Formats,
}

impl JsonLines {
    /// `types` là kiểu các cột đọc từ file theo thứ tự output.
    pub(crate) fn new(types: Vec<DataType>, plan: &proto::JsonFormat) -> Result<Self> {
        let invalid = || EngineError::internal("kế hoạch đọc JSON không hợp lệ");
        let corrupt = plan.corrupt_column.map(|i| i as usize);
        if types.len() != plan.fields.len()
            || corrupt.is_some_and(|i| types.get(i) != Some(&DataType::Binary))
            || !matches!(plan.mode, PERMISSIVE | DROP_MALFORMED | FAIL_FAST)
        {
            return Err(invalid());
        }
        let members = types
            .iter()
            .zip(&plan.fields)
            .enumerate()
            .filter(|(i, _)| Some(*i) != corrupt)
            .map(|(_, (data_type, name))| member(data_type, name))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(invalid)?;
        Ok(Self {
            members: members_of(members),
            types,
            corrupt,
            mode: plan.mode,
            filtered: plan.has_filters,
            formats: Formats::new(
                &plan.date_format,
                &plan.timestamp_format,
                &plan.timestamp_ntz_format,
                plan.zone.as_ref(),
            )?,
        })
    }

    /// Thêm một dòng kết quả, lấy giá trị khỏi `values` theo thứ tự các trường đọc từ JSON.
    fn append(&self, columns: &mut [Vec<Cell>], values: &mut [Cell], record: Option<&[u8]>) {
        let mut values = values.iter_mut();
        for (index, column) in columns.iter_mut().enumerate() {
            column.push(if Some(index) == self.corrupt {
                record.map_or(Cell::Null, |line| Cell::Bytes(line.to_vec()))
            } else {
                values.next().map(std::mem::take).unwrap_or_default()
            });
        }
    }
}

impl LineParser for JsonLines {
    fn parse(&mut self, lines: &BinaryArray) -> Result<ParsedLines> {
        let hard = || EngineError::UnsupportedFile("JSON có bản ghi cần Spark đọc".to_string());
        let mut columns: Vec<_> = self
            .types
            .iter()
            .map(|_| Vec::with_capacity(lines.len()))
            .collect();
        let mut row = vec![Cell::Null; self.members.len()];
        let mut units = Vec::new();
        let mut rows = 0;
        for index in 0..lines.len() {
            let line = lines.value(index);
            let fast = !self.formats.is_custom()
                && json_fast::read(line, &self.members, self.filtered, &mut row).is_some();
            if fast {
                self.append(&mut columns, &mut row, None);
                rows += 1;
                continue;
            }
            let record = read_line(
                &self.members,
                line,
                &mut units,
                self.filtered,
                &self.formats,
            );
            match record.map_err(|_| hard())? {
                Record::Good(found) => {
                    for mut values in found {
                        self.append(&mut columns, &mut values, None);
                        rows += 1;
                    }
                }
                // Spark phải tự báo lỗi, và bộ lọc sớm có thể che mất bản ghi hỏng
                Record::Bad(_) if self.mode == FAIL_FAST || self.filtered => return Err(hard()),
                Record::Bad(_) if self.mode == DROP_MALFORMED => {}
                Record::Bad(values) => {
                    self.append(&mut columns, &mut values.unwrap_or_default(), Some(line));
                    rows += 1;
                }
            }
        }
        let columns = self
            .types
            .iter()
            .zip(columns)
            .map(|(data_type, cells)| build(data_type, cells))
            .collect::<Result<Vec<_>>>()?;
        Ok(ParsedLines { columns, rows })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn members() -> Members {
        members_of(vec![("a", Node::Integer(-128, 255)), ("b", Node::Text)])
    }

    fn read(line: &str) -> Step<Record> {
        read_line(
            &members(),
            line.as_bytes(),
            &mut Vec::new(),
            false,
            &Formats::default(),
        )
    }

    fn text(value: &str) -> Cell {
        Cell::Bytes(value.as_bytes().to_vec())
    }

    /// Theo `JacksonParser.makeStructRootConverter` và `JsonSuite` phần bản ghi hỏng.
    #[test]
    fn dong_trang_mang_va_ban_ghi_hong() {
        assert_eq!(read(" \t "), Ok(Record::Good(vec![])));
        assert_eq!(read("[]"), Ok(Record::Good(vec![])));
        assert_eq!(
            read(r#"{"a":1,"b":"x"} rác"#),
            Ok(Record::Good(vec![vec![Cell::Int(1), text("x")]]))
        );
        assert_eq!(
            read(r#"[{"a":1},{"a":2}]"#),
            Ok(Record::Good(vec![
                vec![Cell::Int(1), Cell::Null],
                vec![Cell::Int(2), Cell::Null],
            ]))
        );
        for line in ["12", "null", "abc", r#"{"a":1,"b":"#, "[1]", r#"{"a":1,}"#] {
            assert_eq!(read(line), Ok(Record::Bad(None)), "{line}");
        }
        assert_eq!(
            read(r#"{"a":"x","b":"y"}"#),
            Ok(Record::Bad(Some(vec![Cell::Null, text("y")])))
        );
    }

    /// Theo `JsonSuite`, giá trị khác chuỗi đọc thành STRING giữ nguyên byte.
    #[test]
    fn chuoi_nhan_doan_byte_goc() {
        let raw = |line: &str, expected: &str| {
            let row = vec![Cell::Int(1), text(expected)];
            assert_eq!(read(line), Ok(Record::Good(vec![row])), "{line}");
        };
        raw(r#"{"a":1,"b": {"é" : 1.50} }"#, r#"{"é" : 1.50}"#);
        raw(r#"{"a":1,"b":1.50}"#, "1.50");
        raw(r#"{"a":1,"b":true}"#, "true");
    }

    #[test]
    fn truong_hop_kho_de_spark() {
        assert_eq!(read("{\"b\":\"\t\",\"a\":1}"), Err(Stop::Hard));
        let invalid = read_line(
            &members(),
            b"\xff",
            &mut Vec::new(),
            false,
            &Formats::default(),
        );
        assert_eq!(invalid, Err(Stop::Hard));
    }

    /// Chọn ngẫu nhiên lặp lại được.
    struct Dice(u64);

    impl Dice {
        fn pick<'a>(&mut self, choices: &[&'a str]) -> &'a str {
            let next = self.0.wrapping_mul(6_364_136_223_846_793_005);
            self.0 = next.wrapping_add(1_442_695_040_888_963_407);
            choices[(self.0 >> 33) as usize % choices.len()]
        }

        fn value(&mut self, depth: usize) -> String {
            let space = self.pick(&["", "", "", " ", "\t", "\r\n"]);
            let plain = [
                "1",
                "0",
                "-0",
                "-7",
                "300",
                "01",
                "1.5",
                "-0.0",
                "1e3",
                "1E+400",
                "2e",
                "-",
                ".5",
                "99999999999999999999",
                "true",
                "false",
                "null",
                "nul",
                "trueé",
                "NaN",
                "\"\"",
                "\"x\"",
                "\"é ü\"",
                "\"a\\n\"",
                "\"\\u00e9\"",
                "\"2020-02-29\"",
                "\"2021-02-29\"",
                "\"2020-01-01T01:02:03.5Z\"",
                "\"2020-01-01 01:02:03\"",
                "\"1,234.5\"",
                "\"NaN\"",
                "\"tab\there\"",
                "'x'",
                "",
            ];
            let kind = self.pick(&["p", "p", "p", "o", "l"]);
            match kind {
                "o" if depth < 4 => format!("{}{space}", self.object(depth + 1)),
                "l" if depth < 4 => {
                    let items: Vec<_> = (0..self.count()).map(|_| self.value(depth + 1)).collect();
                    format!("[{space}{}]{space}", items.join(","))
                }
                _ => format!("{}{space}", self.pick(&plain)),
            }
        }

        fn count(&mut self) -> usize {
            self.pick(&["", "x", "xx", "xxx"]).len()
        }

        /// Phần lớn là giá trị hợp với kiểu của trường `name`.
        fn value_of(&mut self, name: &str, depth: usize) -> String {
            if self.pick(&["y", "y", "y", "n"]) == "n" {
                return self.value(depth);
            }
            let choices: &[&str] = match name {
                "i" => &["1", "-9223372036854775808", "-0", "null", "7 "],
                "d" => &[
                    "1",
                    "-0",
                    "-0.0",
                    "2.5e-3",
                    "1e400",
                    "12345678901234567890",
                    "null",
                ],
                "m" => &["1", "1.005", "-99999999.99", "123456789.5", "1e3", "null"],
                "b" => &["true", "false ", "null"],
                "n" => &["\"2020-02-29\"", "\"0001-01-01\"", "\"9999-12-31\"", "null"],
                "z" => &[
                    "\"2020-01-01T01:02:03.5Z\"",
                    "\"2020-01-01 01:02:03-07:30\"",
                    "12",
                ],
                "w" => &[
                    "\"2020-01-01 01:02:03\"",
                    "\"2020-01-01T01:02:03.123456\"",
                    "null",
                ],
                "s" => &[r#"{"i":1,"s":"é"}"#, r#"{"s":[1, 2],"x":0}"#, "{}", "null"],
                "l" => &[r#"["a",null,1.50,{"a":1}]"#, "[]", "null"],
                "k" => &[r#"{"a":1,"é":-0.0,"a":2}"#, "{ }", "null"],
                "é" => &[r#"[{"i":1},null,{"s":"x"}]"#, "[ ]"],
                _ => &[
                    "\"x\"",
                    "\"\"",
                    "1.50",
                    "true",
                    "null",
                    r#"{"é" : [1 , 2]}"#,
                ],
            };
            self.pick(choices).to_string()
        }

        fn object(&mut self, depth: usize) -> String {
            let names = [
                "i", "d", "m", "t", "b", "n", "z", "w", "s", "l", "k", "é", "lạ",
            ];
            let fields: Vec<_> = (0..self.count() + self.count())
                .map(|_| {
                    let name = self.pick(&names);
                    let colon = self.pick(&[":", ":", ":", ":", ":", ":", ": ", " :", ""]);
                    format!("\"{name}\"{colon}{}", self.value_of(name, depth))
                })
                .collect();
            let comma = self.pick(&[",", ",", ",", ",", ", ", " ,", ",,"]);
            let end = self.pick(&["}", "}", "}", "}", "}", "}", " }", ",}", ""]);
            format!("{{{}{end}", fields.join(comma))
        }
    }

    /// Đường nhanh chỉ được trả lời khi bộ đọc đầy đủ cũng trả đúng dòng đó.
    #[test]
    fn duong_nhanh_giong_bo_doc_day_du() {
        let inner = || members_of(vec![("i", Node::Integer(-10, 10)), ("s", Node::Text)]);
        let members = members_of(vec![
            ("i", Node::Integer(i64::MIN, i64::MAX)),
            ("d", Node::Double),
            ("m", Node::Decimal(10, 2)),
            ("t", Node::Text),
            ("b", Node::Boolean),
            ("n", Node::Date),
            ("z", Node::Timestamp(true)),
            ("w", Node::Timestamp(false)),
            ("s", Node::Struct(inner())),
            ("l", Node::List(Box::new(Node::Text))),
            ("k", Node::Map(Box::new(Node::Double))),
            ("é", Node::List(Box::new(Node::Struct(inner())))),
            ("i", Node::Text),
        ]);
        let mut dice = Dice(42);
        let mut units = Vec::new();
        let (mut answered, total) = (0, 60_000);
        for round in 0..total {
            let line = dice.object(0) + dice.pick(&["", "", "", "", "", " ", "x"]);
            let filtered = round % 2 == 0;
            let mut row = vec![Cell::Int(5); members.len()];
            if json_fast::read(line.as_bytes(), &members, filtered, &mut row).is_some() {
                answered += 1;
                let full = read_line(
                    &members,
                    line.as_bytes(),
                    &mut units,
                    filtered,
                    &Formats::default(),
                );
                // So bằng chữ để phân biệt được -0.0
                let expected = Ok::<_, Stop>(Record::Good(vec![row]));
                assert_eq!(format!("{full:?}"), format!("{expected:?}"), "{line}");
            }
        }
        assert!(answered > total / 10, "{answered}");
    }

    #[test]
    fn duong_nhanh_nhan_dong_thuong_gap() {
        let fast = |line: &str| {
            let mut row = vec![Cell::Null; 2];
            json_fast::read(line.as_bytes(), &members(), true, &mut row).map(|()| row)
        };
        let row = |a: i64, b: &str| Some(vec![Cell::Int(a), text(b)]);
        assert_eq!(fast(r#"{"a":1,"b":"trueé"}"#), row(1, "trueé"));
        assert_eq!(
            fast(r#" { "b" : [1, {"x":2}] , "c":{}, "a" : 2 } "#),
            row(2, r#"[1, {"x":2}]"#)
        );
        for line in [
            r#"{"a":1,"a":2}"#,
            r#"{"a":256}"#,
            r#"{"a":1} x"#,
            r#"{"b":"\n"}"#,
            "[]",
            "",
        ] {
            assert_eq!(fast(line), None, "{line}");
        }
        let deep = format!(r#"{{"c":{}{}}}"#, "[".repeat(500), "]".repeat(500));
        assert_eq!(fast(&deep), None);
    }

    /// Giá trị theo `DateTimeUtilsSuite`.
    #[test]
    fn ngay_gio_dang_chuan() {
        assert_eq!(parse_date(b"1970-01-02"), Some(1));
        assert_eq!(parse_date(b"2000-02-29"), Some(11_016));
        assert_eq!(parse_date(b"2001-02-29"), None);
        let zoned = parse_timestamp(b"1970-01-01T01:00:00.5+01:00", true);
        assert_eq!(zoned, Some(500_000));
        let local = parse_timestamp(b"1970-01-01 00:00:01", false);
        assert_eq!(local, Some(1_000_000));
        assert_eq!(parse_timestamp(b"1970-01-01 00:00:01", true), None);
    }
}
