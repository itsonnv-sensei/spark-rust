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

//! `from_json` với kiểu lồng nhau theo `JacksonParser` và `FailureSafeParser` của Spark.
//! Dòng không chắc thì JVM tính.

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, TimeUnit};

use super::json::{copy, decode, Generator, Parser, Token, MAX_STRING};
use super::json_fast;
use super::json_parse::{parse_shape, Shape};
use super::json_record::{self, build, members_of, parse_timestamp, utf8, Cell, Member, Node};
use super::string::MAX_BYTES;
use super::time_format::DateTimePattern;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::{ExprRef, TimeZone};
use crate::proto;

// Các bit của `index`, cùng số với phía JVM
const FAIL_FAST: i32 = 1;
/// `spark.sql.json.enablePartialResults`.
const PARTIAL: i32 = 2;
/// Tuỳ chọn nới cú pháp: dòng bộ đọc này chê có thể vẫn đúng với Jackson.
const LENIENT: i32 = 4;
const NO_SINGLE_QUOTE: i32 = 8;
const NO_NON_NUMERIC: i32 = 16;
/// Java viết số thực ngắn nhất như engine.
const SHORTEST: i32 = 32;

/// Số chữ số liền nhau mà từ đó phải xét giới hạn của Jackson.
const LONG_NUMBER: usize = 900;
const BOM: &[u8] = &[0xEF, 0xBB, 0xBF];
const MICROS: i64 = 1_000_000;

/// Định dạng ngày giờ riêng của tuỳ chọn đọc.
#[derive(Debug, Default)]
pub(super) struct Formats {
    date: Option<DateTimePattern>,
    timestamp: Option<DateTimePattern>,
    ntz: Option<DateTimePattern>,
    zone: Option<TimeZone>,
}

impl Formats {
    /// Chuỗi rỗng là không đặt mẫu.
    pub(super) fn new(
        date: &str,
        timestamp: &str,
        ntz: &str,
        zone: Option<&proto::TimeZoneRules>,
    ) -> Result<Self> {
        let pattern = |text: &str| {
            if text.is_empty() {
                return Ok(None);
            }
            DateTimePattern::new(text.as_bytes())
                .map(Some)
                .ok_or_else(|| EngineError::internal(format!("mẫu ngày giờ lạ: {text}")))
        };
        Ok(Self {
            date: pattern(date)?,
            timestamp: pattern(timestamp)?,
            ntz: pattern(ntz)?,
            zone: zone.map(TimeZone::new).transpose()?,
        })
    }

    pub(super) fn is_custom(&self) -> bool {
        self.date.is_some() || self.timestamp.is_some() || self.ntz.is_some()
    }

    /// None khi giá trị không theo mẫu riêng, `Some(None)` khi chuỗi không khớp mẫu.
    pub(super) fn custom(&self, node: &Node, token: Token, units: &[u16]) -> Option<Option<i64>> {
        if token != Token::Text || units.is_empty() {
            return None;
        }
        let pattern = match node {
            Node::Date => self.date.as_ref(),
            Node::Timestamp(true) => self.timestamp.as_ref(),
            Node::Timestamp(false) => self.ntz.as_ref(),
            _ => None,
        }?;
        let Ok(text) = String::from_utf16(units) else {
            return Some(None);
        };
        Some(match node {
            Node::Date => pattern.date(text.as_bytes()),
            Node::Timestamp(true) => self
                .zone
                .as_ref()
                .and_then(|zone| pattern.timestamp(Some(zone), text.as_bytes())),
            _ => pattern.timestamp(None, text.as_bytes()),
        })
    }

    /// TIMESTAMP không đặt mẫu: thiếu chênh lệch thì theo múi giờ của phiên.
    fn default_timestamp(&self, text: &[u8]) -> Option<i64> {
        if let Some(micros) = parse_timestamp(text, true) {
            return Some(micros);
        }
        let local = parse_timestamp(text, false)?;
        let zone = self.zone.as_ref()?;
        zone.local_to_utc(local.div_euclid(MICROS))
            .checked_mul(MICROS)?
            .checked_add(local.rem_euclid(MICROS))
    }
}

/// Cây kiểu đích từ kiểu Arrow và tên trường do JVM gửi.
fn node(data_type: &DataType, shape: &Shape) -> Option<Node> {
    let range = |low: i64, high: i64| Node::Integer(low, high);
    Some(match (data_type, shape) {
        (DataType::Struct(fields), Shape::Struct(names)) if fields.len() == names.len() => {
            let members = fields
                .iter()
                .zip(names)
                .map(|(field, (name, shape))| {
                    Some((name.as_str(), node(field.data_type(), shape)?))
                })
                .collect::<Option<Vec<_>>>()?;
            Node::Struct(members_of(members))
        }
        (DataType::List(field), Shape::List(element)) => {
            Node::List(Box::new(node(field.data_type(), element)?))
        }
        (DataType::Map(entries, _), Shape::Map(key, value)) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return None;
            };
            let [key_field, value_field] = &fields[..] else {
                return None;
            };
            if key_field.data_type() != &DataType::Binary || **key != Shape::Leaf(b's') {
                return None;
            }
            Node::Map(Box::new(node(value_field.data_type(), value)?))
        }
        (other, Shape::Leaf(tag)) => match other {
            DataType::Boolean => Node::Boolean,
            // `getByteValue` của Jackson nhận tới 255 rồi quay vòng
            DataType::Int8 => range(i8::MIN.into(), u8::MAX.into()),
            DataType::Int16 => range(i16::MIN.into(), i16::MAX.into()),
            DataType::Int32 => range(i32::MIN.into(), i32::MAX.into()),
            DataType::Int64 => range(i64::MIN, i64::MAX),
            DataType::Float32 => Node::Float,
            DataType::Float64 => Node::Double,
            DataType::Decimal128(p, s) if *s >= 0 => Node::Decimal(*p, *s),
            DataType::Binary if *tag == b's' => Node::Text,
            DataType::Date32 => Node::Date,
            DataType::Timestamp(TimeUnit::Microsecond, zone) => Node::Timestamp(zone.is_some()),
            _ => return None,
        },
        _ => return None,
    })
}

/// Lý do dừng việc đọc một giá trị.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Stop {
    /// Lỗi cú pháp làm cả bản ghi hỏng.
    Syntax,
    /// Sai kiểu ngay tại giá trị, bộ đọc vẫn đứng đúng chỗ để đi tiếp.
    Convert,
    /// Sai kiểu ở bên trong ARRAY hoặc MAP, bộ đọc đang đứng giữa chừng.
    Deep,
    /// Không chắc giống Spark.
    Hard,
}

type Step<T> = std::result::Result<T, Stop>;

fn deep(stop: Stop) -> Stop {
    if stop == Stop::Convert {
        Stop::Deep
    } else {
        stop
    }
}

/// `getFloatValue`: đọc thẳng và đọc qua DOUBLE phải ra cùng một số.
fn float(token: Token, units: &[u16]) -> Step<Cell> {
    let text = String::from_utf16(units).map_err(|_| Stop::Convert)?;
    let special = matches!(
        text.as_str(),
        "NaN" | "+INF" | "+Infinity" | "Infinity" | "-INF" | "-Infinity"
    );
    if token == Token::Text && !special {
        return Err(Stop::Convert);
    }
    let direct: f32 = text.parse().map_err(|_| Stop::Convert)?;
    let wide: f64 = text.parse().map_err(|_| Stop::Convert)?;
    if direct.to_bits() != (wide as f32).to_bits() {
        return Err(Stop::Hard);
    }
    // Token số nguyên không có -0.0
    let zero = token == Token::Int && direct == 0.0;
    Ok(Cell::Double(if zero { 0.0 } else { f64::from(direct) }))
}

struct Walk<'a, 'c> {
    parser: Parser<'a>,
    units: &'a [u16],
    formats: &'c Formats,
    flags: i32,
    /// Có trường sai kiểu, kết quả chỉ là một phần.
    bad: bool,
}

impl Walk<'_, '_> {
    fn has(&self, flag: i32) -> bool {
        self.flags & flag != 0
    }

    /// Lỗi cú pháp bên trong một trường được Spark bắt rồi đọc tiếp, trừ khi đã hết chuỗi.
    fn broken(&self) -> Stop {
        let last = self.units.last().copied();
        let closed = last == Some(u16::from(b'}')) || last == Some(u16::from(b']'));
        if self.parser.position() >= self.units.len() && !closed {
            Stop::Syntax
        } else {
            Stop::Hard
        }
    }

    /// `caught` là lỗi nằm trong khối bắt lỗi của một STRUCT bao ngoài.
    fn next(&mut self, caught: bool) -> Step<Token> {
        match self.parser.next() {
            Ok(Some(token)) => Ok(token),
            _ if caught => Err(self.broken()),
            _ => Err(Stop::Syntax),
        }
    }

    fn skip(&mut self) -> Step<()> {
        self.parser.skip_children().map_err(|_| self.broken())
    }

    /// `convertObject`. Trường sai kiểu thành null và đánh dấu bản ghi hỏng.
    fn object(&mut self, members: &[Member], root: bool) -> Step<Vec<Cell>> {
        let mut row = vec![Cell::Null; members.len()];
        loop {
            match self.next(!root)? {
                Token::EndObject => return Ok(row),
                Token::Name => {}
                _ => return Err(Stop::Hard),
            }
            let index = members.iter().position(|m| m.name == self.parser.text);
            let token = self.next(true)?;
            let Some(index) = index else {
                self.skip()?;
                continue;
            };
            match self.convert(&members[index].node, token) {
                Ok(cell) => row[index] = cell,
                Err(Stop::Convert) if root || self.has(PARTIAL) => {
                    self.bad = true;
                    self.skip()?;
                }
                Err(Stop::Convert | Stop::Deep) => return Err(Stop::Hard),
                Err(stop) => return Err(stop),
            }
        }
    }

    fn list(&mut self, element: &Node) -> Step<Cell> {
        let mut cells = Vec::new();
        loop {
            // Lỗi giữa các phần tử của mảng gốc thoát thẳng ra ngoài
            let token = self.next(false)?;
            if token == Token::EndArray {
                return Ok(Cell::List(cells));
            }
            cells.push(self.convert(element, token).map_err(deep)?);
        }
    }

    /// Giá trị sai kiểu làm cả MAP hỏng nhưng vẫn được đọc tới hết.
    fn map(&mut self, value: &Node) -> Step<Cell> {
        let mut pairs = Vec::new();
        let mut failed = false;
        loop {
            match self.next(false)? {
                Token::EndObject => break,
                Token::Name => {}
                _ => return Err(Stop::Hard),
            }
            let key = utf8(&self.parser.text);
            let token = self.next(false)?;
            match self.convert(value, token) {
                Ok(cell) => pairs.push((key, cell)),
                Err(Stop::Convert) if self.has(PARTIAL) => {
                    failed = true;
                    self.skip()?;
                }
                Err(Stop::Convert) => return Err(Stop::Hard),
                Err(stop) => return Err(stop),
            }
        }
        if failed {
            Err(Stop::Convert)
        } else {
            Ok(Cell::Map(pairs))
        }
    }

    /// STRING nhận giá trị không phải chuỗi bằng cách viết lại như `copyCurrentStructure`.
    fn text(&mut self, token: Token) -> Step<Cell> {
        if token == Token::Text {
            return Ok(Cell::Bytes(utf8(&self.parser.text)));
        }
        let floating = matches!(token, Token::Float | Token::StartObject | Token::StartArray);
        if floating && !self.has(SHORTEST) {
            return Err(Stop::Hard);
        }
        let mut generator = Generator::new(true);
        copy(&mut self.parser, &mut generator).map_err(|_| self.broken())?;
        let text = String::from_utf16(&generator.out).map_err(|_| Stop::Hard)?;
        Ok(Cell::Bytes(text.into_bytes()))
    }

    fn convert(&mut self, node: &Node, token: Token) -> Step<Cell> {
        if token == Token::Null {
            return Ok(Cell::Null);
        }
        if token == Token::Text && self.parser.text.len() > MAX_STRING {
            return Err(Stop::Hard);
        }
        match node {
            Node::Struct(members) if token == Token::StartObject => {
                Ok(Cell::Struct(self.object(members, false)?))
            }
            Node::List(element) if token == Token::StartArray => self.list(element),
            Node::Map(value) if token == Token::StartObject => self.map(value),
            Node::Struct(_) | Node::List(_) | Node::Map(_) => Err(Stop::Convert),
            Node::Text => self.text(token),
            Node::Float => match token {
                Token::Int | Token::Float | Token::Text => float(token, &self.parser.text),
                _ => Err(Stop::Convert),
            },
            _ => self.scalar(node, token),
        }
    }

    fn scalar(&self, node: &Node, token: Token) -> Step<Cell> {
        let units = &self.parser.text;
        if let Some(value) = self.formats.custom(node, token, units) {
            return value.map(Cell::Int).ok_or(Stop::Hard);
        }
        if matches!(node, Node::Timestamp(true)) && token == Token::Text && !units.is_empty() {
            let value = self.formats.default_timestamp(&utf8(units));
            return value.map(Cell::Int).ok_or(Stop::Hard);
        }
        json_record::scalar(node, token, units).map_err(|stop| match stop {
            json_record::Stop::Convert => Stop::Convert,
            _ => Stop::Hard,
        })
    }

    /// Giá trị ở gốc, `token` là token đầu tiên.
    fn root(&mut self, node: &Node, token: Token) -> Step<Cell> {
        match node {
            Node::Struct(members) if token == Token::StartObject => {
                Ok(Cell::Struct(self.object(members, true)?))
            }
            Node::List(element) if token == Token::StartArray => self.list(element),
            // Object đơn được coi là mảng một phần tử STRUCT
            Node::List(element) if token == Token::StartObject => match element.as_ref() {
                Node::Struct(members) => {
                    let row = self.object(members, false)?;
                    Ok(Cell::List(vec![Cell::Struct(row)]))
                }
                _ => Err(Stop::Convert),
            },
            Node::Map(value) if token == Token::StartObject => self.map(value),
            _ => Err(Stop::Convert),
        }
    }
}

/// Số byte và số phần tử gần đúng mà một giá trị chiếm trong mảng Arrow.
fn weight(cell: &Cell) -> u64 {
    match cell {
        Cell::Bytes(bytes) => bytes.len() as u64 + 1,
        Cell::List(items) | Cell::Struct(items) => items.iter().map(weight).sum::<u64>() + 1,
        Cell::Map(pairs) => {
            pairs
                .iter()
                .map(|(key, value)| key.len() as u64 + weight(value))
                .sum::<u64>()
                + 1
        }
        _ => 1,
    }
}

/// Có đoạn chữ số dài tới mức phải xét giới hạn của Jackson.
fn long_number(line: &[u8]) -> bool {
    line.len() > LONG_NUMBER
        && line
            .split(|b| !b.is_ascii_digit())
            .any(|digits| digits.len() > LONG_NUMBER)
}

fn contains(line: &[u8], word: &[u8]) -> bool {
    line.windows(word.len()).any(|w| w == word)
}

/// Kết quả của một chuỗi JSON.
#[derive(Debug, PartialEq)]
enum Outcome {
    /// Chuỗi rỗng hoặc toàn khoảng trắng cho kết quả null.
    Empty,
    Good(Cell),
    /// Bản ghi hỏng, giá trị là phần đọc được.
    Bad(Cell),
}

#[derive(Debug)]
struct FromJson {
    /// Kiểu đích không gồm cột bản ghi hỏng.
    node: Node,
    data_type: DataType,
    corrupt: Option<usize>,
    flags: i32,
    formats: Formats,
}

impl FromJson {
    fn new(
        data_type: &DataType,
        shape: &Shape,
        corrupt: Option<usize>,
        flags: i32,
        formats: Formats,
    ) -> Option<Self> {
        let node = match (data_type, shape, corrupt) {
            (DataType::Struct(fields), Shape::Struct(names), Some(at)) => {
                if fields.len() != names.len() || fields.get(at)?.data_type() != &DataType::Binary {
                    return None;
                }
                let members = fields
                    .iter()
                    .zip(names)
                    .enumerate()
                    .filter(|(i, _)| *i != at)
                    .map(|(_, (field, (name, shape)))| {
                        Some((name.as_str(), node(field.data_type(), shape)?))
                    })
                    .collect::<Option<Vec<_>>>()?;
                Node::Struct(members_of(members))
            }
            (_, _, Some(_)) => return None,
            _ => node(data_type, shape)?,
        };
        matches!(node, Node::Struct(_) | Node::List(_) | Node::Map(_)).then(|| Self {
            node,
            data_type: data_type.clone(),
            corrupt,
            flags,
            formats,
        })
    }

    fn has(&self, flag: i32) -> bool {
        self.flags & flag != 0
    }

    /// Dòng mà cách tách token của tuỳ chọn đang đặt có thể khác bộ đọc này.
    fn risky(&self, line: &[u8]) -> bool {
        line.starts_with(BOM)
            || long_number(line)
            || (self.has(NO_SINGLE_QUOTE) && line.contains(&b'\''))
            || (self.has(NO_NON_NUMERIC)
                && [&b"NaN"[..], b"INF", b"Infinity"]
                    .iter()
                    .any(|word| contains(line, word)))
    }

    /// STRUCT gốc đủ mọi cột, `values` là các trường đọc từ JSON.
    fn row(&self, mut values: Vec<Cell>, record: Option<&[u8]>) -> Cell {
        if let Some(at) = self.corrupt {
            let text = record.map_or(Cell::Null, |line| Cell::Bytes(line.to_vec()));
            values.insert(at.min(values.len()), text);
        }
        Cell::Struct(values)
    }

    /// Đọc một chuỗi. Lỗi là khi phải nhờ JVM.
    fn read(&self, line: &[u8], units: &mut Vec<u16>) -> Step<Outcome> {
        if self.risky(line) {
            return Err(Stop::Hard);
        }
        // Đường nhanh chỉ nhận object thông thường
        if let (Node::Struct(members), false) = (&self.node, self.formats.is_custom()) {
            let mut row = vec![Cell::Null; members.len()];
            if json_fast::read_strict(line, members, &mut row).is_some() {
                return Ok(Outcome::Good(self.row(row, None)));
            }
        }
        decode(line, units);
        let mut parser = Parser::new(units);
        parser.strict = true;
        let mut walk = Walk {
            parser,
            units,
            formats: &self.formats,
            flags: self.flags,
            bad: false,
        };
        let value = match walk.parser.next() {
            Ok(None) => return Ok(Outcome::Empty),
            Ok(Some(token)) => walk.root(&self.node, token),
            Err(_) => Err(Stop::Syntax),
        };
        let bad = walk.bad;
        match value {
            Ok(Cell::Struct(values)) if matches!(self.node, Node::Struct(_)) => Ok(if bad {
                Outcome::Bad(self.row(values, Some(line)))
            } else {
                Outcome::Good(self.row(values, None))
            }),
            Ok(cell) => Ok(if bad {
                Outcome::Bad(cell)
            } else {
                Outcome::Good(cell)
            }),
            Err(Stop::Hard) => Err(Stop::Hard),
            Err(Stop::Syntax) if self.has(LENIENT) => Err(Stop::Hard),
            // Không có phần đọc được: STRUCT gồm toàn null, ARRAY và MAP thì null
            Err(_) => Ok(Outcome::Bad(match &self.node {
                Node::Struct(members) => self.row(vec![Cell::Null; members.len()], Some(line)),
                _ => Cell::Null,
            })),
        }
    }
}

impl Kernel for FromJson {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("from_json thiếu đối số"))?
            .as_binary::<i32>();
        let mut units = Vec::new();
        let mut cells = Vec::with_capacity(input.len());
        let mut size = 0_u64;
        for row in 0..input.len() {
            if nulls.is_some_and(|n| n.is_null(row)) {
                cells.push(Cell::Null);
                continue;
            }
            let cell = match self.read(input.value(row), &mut units) {
                Ok(Outcome::Empty) => Cell::Null,
                Ok(Outcome::Good(cell)) => cell,
                Ok(Outcome::Bad(cell)) if !self.has(FAIL_FAST) => cell,
                // JVM tính lại để ném đúng lỗi của Spark
                _ => return Err(KernelError::Host),
            };
            size += weight(&cell);
            if size > MAX_BYTES {
                return Err(EngineError::BatchTooLarge.into());
            }
            cells.push(cell);
        }
        Ok(build(&self.data_type, cells)?)
    }
}

/// Lấy phần `<số byte>:<nội dung>` đứng đầu.
fn take_part<'a>(text: &mut &'a str) -> Option<&'a str> {
    let (length, rest) = text.split_once(':')?;
    let length: usize = length.parse().ok()?;
    let part = rest.get(..length)?;
    *text = rest.get(length..)?;
    Some(part)
}

/// `pattern` gồm ba mẫu ngày giờ rồi tới cây tên trường, `count` là vị trí cột bản ghi hỏng.
pub(super) fn compile(call: Call, zones: &[proto::TimeZoneRules]) -> Result<ExprRef> {
    if call.arg_types().as_slice() != [&DataType::Binary] {
        return Err(call.unsupported());
    }
    let mut text = call.pattern.as_str();
    let parts = (
        take_part(&mut text),
        take_part(&mut text),
        take_part(&mut text),
    );
    let (Some(date), Some(timestamp), Some(ntz)) = parts else {
        return Err(call.unsupported());
    };
    let formats = Formats::new(date, timestamp, ntz, zones.first())?;
    let corrupt = usize::try_from(call.count).ok();
    let kernel = parse_shape(&mut text)
        .and_then(|shape| FromJson::new(&call.data_type, &shape, corrupt, call.index, formats))
        .ok_or_else(|| call.unsupported())?;
    Ok(call.null_intolerant(true, kernel))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{Field, Fields};

    use super::*;

    fn structure(fields: &[(&str, DataType)]) -> DataType {
        let fields: Vec<_> = fields
            .iter()
            .map(|(name, data_type)| Field::new(*name, data_type.clone(), true))
            .collect();
        DataType::Struct(Fields::from(fields))
    }

    fn list(element: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("element", element, true)))
    }

    fn from(data_type: DataType, shape: &str, corrupt: Option<usize>) -> FromJson {
        let shape = parse_shape(&mut &*shape).unwrap();
        let flags = PARTIAL | SHORTEST;
        FromJson::new(&data_type, &shape, corrupt, flags, Formats::default()).unwrap()
    }

    fn read(from: &FromJson, line: &str) -> Step<Outcome> {
        from.read(line.as_bytes(), &mut Vec::new())
    }

    fn text(value: &str) -> Cell {
        Cell::Bytes(value.as_bytes().to_vec())
    }

    fn row(a: Cell, b: Cell) -> Cell {
        Cell::Struct(vec![a, b])
    }

    fn flat() -> FromJson {
        let data_type = structure(&[("a", DataType::Int32), ("b", DataType::Binary)]);
        from(data_type, "S2;1:ap1:bs", None)
    }

    /// Theo `JsonExpressionsSuite` phần from_json.
    #[test]
    fn struct_phang() {
        let from = flat();
        let good = |a, b| Ok(Outcome::Good(row(a, b)));
        assert_eq!(
            read(&from, r#"{"a":1,"b":"x"}"#),
            good(Cell::Int(1), text("x"))
        );
        assert_eq!(read(&from, " \t "), Ok(Outcome::Empty));
        assert_eq!(
            read(&from, r#"{"a":1} rác"#),
            good(Cell::Int(1), Cell::Null)
        );
        assert_eq!(
            read(&from, r#"{"b":{"x":[1.50, true]}}"#),
            good(Cell::Null, text(r#"{"x":[1.5,true]}"#))
        );
        let empty = || Ok(Outcome::Bad(row(Cell::Null, Cell::Null)));
        for line in ["null", "[1]", "12", "\"\"", "abc", r#"{"a":1,"b":"#] {
            assert_eq!(read(&from, line), empty(), "{line}");
        }
        assert_eq!(
            read(&from, r#"{"a":"x","b":"y"}"#),
            Ok(Outcome::Bad(row(Cell::Null, text("y"))))
        );
        // Jackson đọc tiếp sau lỗi này nên để JVM tính
        assert_eq!(read(&from, r#"{"a":1,"b":tru}"#), Err(Stop::Hard));
    }

    /// Theo `JsonFunctionsSuite` phần kết quả một phần của kiểu lồng nhau.
    #[test]
    fn ket_qua_mot_phan_cua_kieu_long_nhau() {
        let inner = structure(&[("c", DataType::Int32), ("d", DataType::Int32)]);
        let data_type = structure(&[("s", inner.clone()), ("l", list(DataType::Int32))]);
        let nested = from(data_type, "S2;1:sS2;1:cp1:dp1:lLp", None);
        assert_eq!(
            read(&nested, r#"{"s":{"c":"x","d":2},"l":[1,null]}"#),
            Ok(Outcome::Bad(row(
                row(Cell::Null, Cell::Int(2)),
                Cell::List(vec![Cell::Int(1), Cell::Null])
            )))
        );
        assert_eq!(read(&nested, r#"{"l":[1,"x"]}"#), Err(Stop::Hard));
        let array = from(list(inner), "LS2;1:cp1:dp", None);
        assert_eq!(
            read(&array, r#"{"c":1,"d":2}"#),
            Ok(Outcome::Good(Cell::List(vec![row(
                Cell::Int(1),
                Cell::Int(2)
            )])))
        );
        assert_eq!(read(&array, "[1]"), Ok(Outcome::Bad(Cell::Null)));
    }

    #[test]
    fn cot_ban_ghi_hong_nam_dung_vi_tri() {
        let data_type = structure(&[("_c", DataType::Binary), ("a", DataType::Int32)]);
        let from = from(data_type, "S2;2:_cs1:ap", Some(0));
        assert_eq!(
            read(&from, r#"{"a":1,"_c":"x"}"#),
            Ok(Outcome::Good(row(Cell::Null, Cell::Int(1))))
        );
        assert_eq!(
            read(&from, "{a}"),
            Ok(Outcome::Bad(row(text("{a}"), Cell::Null)))
        );
    }

    #[test]
    fn so_thuc_float() {
        let data_type = structure(&[("a", DataType::Float32)]);
        let from = from(data_type, "S1;1:ap", None);
        let good = |v: f32| Ok(Outcome::Good(Cell::Struct(vec![Cell::Double(v.into())])));
        assert_eq!(read(&from, r#"{"a":1.5}"#), good(1.5));
        assert_eq!(read(&from, r#"{"a":"-INF"}"#), good(f32::NEG_INFINITY));
        assert_eq!(read(&from, r#"{"a":1e39}"#), good(f32::INFINITY));
    }

    #[test]
    fn tach_mau_va_dong_kho() {
        let mut text = "0:10:yyyy-MM-ddS0;";
        assert_eq!(take_part(&mut text), Some(""));
        assert_eq!(take_part(&mut text), Some("yyyy-MM-dd"));
        assert_eq!(text, "S0;");
        assert!(long_number("1".repeat(1001).as_bytes()));
        assert!(!long_number(b"123"));
        assert_eq!(read(&flat(), "\u{FEFF}{}"), Err(Stop::Hard));
    }
}
