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

//! Hàm đọc JSON: `json_tuple`, `json_array_length`, `json_object_keys`, `from_json`.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Decimal128Array, Float64Array, Int16Array,
    Int32Array, Int64Array, Int8Array, ListArray, MapArray, StructArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, FieldRef, Fields};

use super::json::{copy, decode, Generator, Parser, Token, MAX_STRING};
use super::string::{too_long, MAX_BYTES};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::string_cast::parse_decimal;
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;
use crate::types::list_type;

/// Cây tên trường do JVM gửi, khớp với cây kiểu của Arrow.
#[derive(Debug, PartialEq)]
pub(super) enum Shape {
    /// `s` STRING, `x` BINARY, `p` kiểu khác.
    Leaf(u8),
    List(Box<Shape>),
    Map(Box<Shape>, Box<Shape>),
    Struct(Vec<(String, Shape)>),
}

/// Đọc `s`, `x`, `p`, `L<phần tử>`, `M<khoá><giá trị>`, `S<số>;(<byte>:<tên><kiểu>)*`.
pub(super) fn parse_shape(text: &mut &str) -> Option<Shape> {
    let tag = *text.as_bytes().first()?;
    *text = text.get(1..)?;
    Some(match tag {
        b's' | b'x' | b'p' => Shape::Leaf(tag),
        b'L' => Shape::List(Box::new(parse_shape(text)?)),
        b'M' => {
            let key = parse_shape(text)?;
            Shape::Map(Box::new(key), Box::new(parse_shape(text)?))
        }
        b'S' => {
            let (count, rest) = text.split_once(';')?;
            let count: usize = count.parse().ok()?;
            *text = rest;
            let mut fields = Vec::new();
            for _ in 0..count {
                let (length, rest) = text.split_once(':')?;
                let length: usize = length.parse().ok()?;
                let name = rest.get(..length)?.to_string();
                *text = rest.get(length..)?;
                fields.push((name, parse_shape(text)?));
            }
            Shape::Struct(fields)
        }
        _ => return None,
    })
}

/// Chuỗi Java sang UTF-8, surrogate lẻ thành `?` như `String.getBytes`.
fn java_utf8(units: &[u16]) -> Vec<u8> {
    char::decode_utf16(units.iter().copied())
        .map(|c| c.unwrap_or('?'))
        .collect::<String>()
        .into_bytes()
}

/// Kiểu giá trị vô hướng mà `from_json` đọc được.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Scalar {
    Boolean,
    Byte,
    Short,
    Int,
    Long,
    Double,
    Decimal(u8, i8),
    Text,
}

impl Scalar {
    fn of(data_type: &DataType) -> Option<Self> {
        Some(match *data_type {
            DataType::Boolean => Self::Boolean,
            DataType::Int8 => Self::Byte,
            DataType::Int16 => Self::Short,
            DataType::Int32 => Self::Int,
            DataType::Int64 => Self::Long,
            DataType::Float64 => Self::Double,
            DataType::Decimal128(p, s) if s >= 0 => Self::Decimal(p, s),
            DataType::Binary => Self::Text,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Cell {
    Null,
    Boolean(bool),
    Int(i64),
    Double(f64),
    Decimal(i128),
    Text(Vec<u8>),
}

/// Các giá trị của một cột kết quả.
struct Column {
    scalar: Scalar,
    cells: Vec<Cell>,
    bytes: u64,
}

impl Column {
    fn new(scalar: Scalar) -> Self {
        Self {
            scalar,
            cells: Vec::new(),
            bytes: 0,
        }
    }

    fn push(&mut self, cell: Cell) -> std::result::Result<(), KernelError> {
        if let Cell::Text(text) = &cell {
            self.bytes += text.len() as u64;
        }
        if self.bytes > MAX_BYTES || self.cells.len() >= i32::MAX as usize {
            return Err(too_long());
        }
        self.cells.push(cell);
        Ok(())
    }

    fn finish(self) -> Result<ArrayRef> {
        macro_rules! collect {
            ($array:ty, $variant:ident, $value:ident => $result:expr) => {
                self.cells
                    .iter()
                    .map(|cell| match cell {
                        Cell::$variant($value) => Some($result),
                        _ => None,
                    })
                    .collect::<$array>()
            };
        }
        Ok(match self.scalar {
            Scalar::Boolean => Arc::new(collect!(BooleanArray, Boolean, v => *v)),
            // Đã kiểm tra miền lúc đọc. BYTE nhận cả 128 tới 255 rồi quay vòng
            Scalar::Byte => Arc::new(collect!(Int8Array, Int, v => *v as i8)),
            Scalar::Short => Arc::new(collect!(Int16Array, Int, v => *v as i16)),
            Scalar::Int => Arc::new(collect!(Int32Array, Int, v => *v as i32)),
            Scalar::Long => Arc::new(collect!(Int64Array, Int, v => *v)),
            Scalar::Double => Arc::new(collect!(Float64Array, Double, v => *v)),
            Scalar::Decimal(precision, scale) => {
                let array = collect!(Decimal128Array, Decimal, v => *v);
                Arc::new(array.with_precision_and_scale(precision, scale)?)
            }
            Scalar::Text => Arc::new(collect!(BinaryArray, Text, v => v.as_slice())),
        })
    }
}

/// Số thực của token số hoặc của chuỗi đặc biệt mà `JacksonParser` nhận.
fn double_value(token: Token, units: &[u16]) -> Option<f64> {
    let text = String::from_utf16(units).ok()?;
    let accepted = match token {
        Token::Int | Token::Float => true,
        Token::Text => matches!(
            text.as_str(),
            "NaN" | "+INF" | "+Infinity" | "Infinity" | "-INF" | "-Infinity"
        ),
        _ => false,
    };
    let value: f64 = text.parse().ok().filter(|_| accepted)?;
    // Token số nguyên không có -0.0
    let zero = token == Token::Int && value == 0.0;
    Some(if zero { 0.0 } else { value })
}

/// Đổi token hiện tại theo `makeConverter`. None là lỗi đổi kiểu.
fn convert(scalar: Scalar, token: Token, parser: &mut Parser) -> Option<Cell> {
    if token == Token::Null {
        return Some(Cell::Null);
    }
    // `getText` giới hạn độ dài chuỗi
    if token == Token::Text && parser.text.len() > MAX_STRING {
        return None;
    }
    let integer = |units: &[u16], low: i64, high: i64| {
        if token != Token::Int {
            return None;
        }
        let value: i64 = String::from_utf16(units).ok()?.parse().ok()?;
        (low..=high).contains(&value).then_some(Cell::Int(value))
    };
    match scalar {
        Scalar::Boolean => match token {
            Token::True => Some(Cell::Boolean(true)),
            Token::False => Some(Cell::Boolean(false)),
            _ => None,
        },
        // `getByteValue` của Jackson chấp nhận tới 255
        Scalar::Byte => integer(&parser.text, -128, 255),
        Scalar::Short => integer(&parser.text, i16::MIN.into(), i16::MAX.into()),
        Scalar::Int => integer(&parser.text, i32::MIN.into(), i32::MAX.into()),
        Scalar::Long => integer(&parser.text, i64::MIN, i64::MAX),
        Scalar::Double => double_value(token, &parser.text).map(Cell::Double),
        Scalar::Decimal(precision, scale) => {
            let mut text = java_utf8(&parser.text);
            match token {
                Token::Int | Token::Float => {}
                Token::Text => {
                    text.retain(|&b| b != b',');
                    // `new BigDecimal(String)` không bỏ khoảng trắng
                    let blank = |b: Option<&u8>| b.is_none_or(|&b| b <= b' ');
                    if blank(text.first()) || blank(text.last()) {
                        return None;
                    }
                }
                _ => return None,
            }
            parse_decimal(&text)?
                .unscaled(precision, scale)
                .map(Cell::Decimal)
        }
        Scalar::Text => match token {
            Token::Text => Some(Cell::Text(java_utf8(&parser.text))),
            // Giá trị khác được sinh lại bằng `copyCurrentStructure`
            _ => {
                let mut generator = Generator::new(true);
                copy(parser, &mut generator).ok()?;
                let text = String::from_utf16(&generator.out).ok()?;
                Some(Cell::Text(text.into_bytes()))
            }
        },
    }
}

/// Kết quả đọc một chuỗi JSON thành STRUCT.
enum Root {
    /// Chuỗi rỗng hoặc chỉ có khoảng trắng.
    Null,
    Row,
}

/// `convertObject` ở gốc. Lỗi cú pháp làm mất mọi trường, lỗi đổi kiểu chỉ mất một trường.
fn read_struct(input: &[u16], names: &[Vec<u16>], scalars: &[Scalar], row: &mut [Cell]) -> Root {
    row.fill(Cell::Null);
    let mut parser = Parser::new(input);
    parser.strict = true;
    match parser.next() {
        Ok(None) => return Root::Null,
        Ok(Some(Token::StartObject)) => {}
        _ => return Root::Row,
    }
    if read_fields(&mut parser, names, scalars, row).is_none() {
        row.fill(Cell::Null);
    }
    Root::Row
}

/// None khi lỗi thoát khỏi `convertObject` ở gốc.
fn read_fields(
    parser: &mut Parser,
    names: &[Vec<u16>],
    scalars: &[Scalar],
    row: &mut [Cell],
) -> Option<()> {
    loop {
        match parser.next().ok()?? {
            Token::EndObject => return Some(()),
            Token::Name => {}
            _ => return None,
        }
        let index = names.iter().position(|name| *name == parser.text);
        let token = match parser.next() {
            Ok(token) => token?,
            // Chuỗi nháy kép chỉ được đọc trong bộ đổi kiểu nên lỗi chỉ bỏ trường đó
            Err(_) if index.is_some() && parser.broken_string => {
                parser.after_value();
                continue;
            }
            Err(_) => return None,
        };
        let Some(index) = index else {
            parser.skip_children().ok()?;
            continue;
        };
        match convert(*scalars.get(index)?, token, parser) {
            Some(cell) => *row.get_mut(index)? = cell,
            None => parser.skip_children().ok()?,
        }
    }
}

/// Gốc ARRAY hoặc MAP: bất kỳ lỗi nào cũng làm cả giá trị thành null.
fn read_items(
    input: &[u16],
    object: bool,
    keys: &mut Vec<Vec<u8>>,
    scalar: Scalar,
    values: &mut Vec<Cell>,
) -> Option<()> {
    let mut parser = Parser::new(input);
    parser.strict = true;
    let (start, end) = if object {
        (Token::StartObject, Token::EndObject)
    } else {
        (Token::StartArray, Token::EndArray)
    };
    if parser.next().ok()?? != start {
        return None;
    }
    loop {
        let mut token = parser.next().ok()??;
        if token == end {
            return Some(());
        }
        if object {
            if token != Token::Name {
                return None;
            }
            keys.push(java_utf8(&parser.text));
            token = parser.next().ok()??;
        }
        values.push(convert(scalar, token, &mut parser)?);
    }
}

#[derive(Debug)]
enum FromJson {
    Struct {
        fields: Fields,
        names: Vec<Vec<u16>>,
        scalars: Vec<Scalar>,
    },
    List {
        field: FieldRef,
        scalar: Scalar,
    },
    Map {
        entries: FieldRef,
        sorted: bool,
        scalar: Scalar,
    },
}

impl FromJson {
    fn new(data_type: &DataType, shape: &Shape) -> Option<Self> {
        match (data_type, shape) {
            (DataType::Struct(fields), Shape::Struct(names)) if fields.len() == names.len() => {
                let scalars = fields
                    .iter()
                    .map(|f| Scalar::of(f.data_type()).filter(|&s| s != Scalar::Text))
                    .collect::<Option<Vec<_>>>()?;
                Some(Self::Struct {
                    fields: fields.clone(),
                    names: names
                        .iter()
                        .map(|(n, _)| n.encode_utf16().collect())
                        .collect(),
                    scalars,
                })
            }
            (DataType::List(field), Shape::List(_)) => Some(Self::List {
                field: Arc::clone(field),
                scalar: Scalar::of(field.data_type())?,
            }),
            (DataType::Map(entries, sorted), Shape::Map(_, _)) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return None;
                };
                let [key, value] = &fields[..] else {
                    return None;
                };
                if key.data_type() != &DataType::Binary {
                    return None;
                }
                Some(Self::Map {
                    entries: Arc::clone(entries),
                    sorted: *sorted,
                    scalar: Scalar::of(value.data_type())?,
                })
            }
            _ => None,
        }
    }

    fn read(
        &self,
        input: &BinaryArray,
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let rows = input.len();
        let null = |row| nulls.is_some_and(|n| n.is_null(row));
        let mut units = Vec::new();
        let mut valid = Vec::with_capacity(rows);
        match self {
            Self::Struct {
                fields,
                names,
                scalars,
            } => {
                let mut columns: Vec<_> = scalars.iter().map(|&s| Column::new(s)).collect();
                let mut cells = vec![Cell::Null; scalars.len()];
                for row in 0..rows {
                    let root = if null(row) {
                        Root::Null
                    } else {
                        decode(input.value(row), &mut units);
                        read_struct(&units, names, scalars, &mut cells)
                    };
                    let present = matches!(root, Root::Row);
                    valid.push(present);
                    for (column, cell) in columns.iter_mut().zip(&mut cells) {
                        let cell = std::mem::replace(cell, Cell::Null);
                        column.push(if present { cell } else { Cell::Null })?;
                    }
                }
                let columns = columns
                    .into_iter()
                    .map(Column::finish)
                    .collect::<Result<Vec<_>>>()?;
                let nulls = Some(NullBuffer::from(valid));
                Ok(Arc::new(StructArray::try_new(
                    fields.clone(),
                    columns,
                    nulls,
                )?))
            }
            Self::List { field, scalar } => {
                let mut column = Column::new(*scalar);
                let mut lengths = Vec::with_capacity(rows);
                let (mut keys, mut cells) = (Vec::new(), Vec::new());
                for row in 0..rows {
                    cells.clear();
                    let read = (!null(row)).then(|| {
                        decode(input.value(row), &mut units);
                        read_items(&units, false, &mut keys, *scalar, &mut cells)
                    });
                    let present = read.flatten().is_some();
                    if !present {
                        cells.clear();
                    }
                    valid.push(present);
                    lengths.push(cells.len());
                    for cell in cells.drain(..) {
                        column.push(cell)?;
                    }
                }
                let offsets = OffsetBuffer::from_lengths(lengths);
                let nulls = Some(NullBuffer::from(valid));
                let values = column.finish()?;
                Ok(Arc::new(ListArray::try_new(
                    Arc::clone(field),
                    offsets,
                    values,
                    nulls,
                )?))
            }
            Self::Map {
                entries,
                sorted,
                scalar,
            } => {
                let mut key_column = Column::new(Scalar::Text);
                let mut column = Column::new(*scalar);
                let mut lengths = Vec::with_capacity(rows);
                let (mut keys, mut cells) = (Vec::new(), Vec::new());
                for row in 0..rows {
                    keys.clear();
                    cells.clear();
                    let read = (!null(row)).then(|| {
                        decode(input.value(row), &mut units);
                        read_items(&units, true, &mut keys, *scalar, &mut cells)
                    });
                    let present = read.flatten().is_some();
                    if !present {
                        keys.clear();
                        cells.clear();
                    }
                    valid.push(present);
                    lengths.push(cells.len());
                    for key in keys.drain(..) {
                        key_column.push(Cell::Text(key))?;
                    }
                    for cell in cells.drain(..) {
                        column.push(cell)?;
                    }
                }
                let DataType::Struct(fields) = entries.data_type() else {
                    return Err(EngineError::internal("MAP thiếu trường khoá và giá trị").into());
                };
                let columns = vec![key_column.finish()?, column.finish()?];
                let pairs = StructArray::try_new(fields.clone(), columns, None)?;
                let offsets = OffsetBuffer::from_lengths(lengths);
                let nulls = Some(NullBuffer::from(valid));
                let entries = Arc::clone(entries);
                let map = MapArray::try_new(entries, offsets, pairs, nulls, *sorted)?;
                Ok(Arc::new(map))
            }
        }
    }
}

/// `lengthOfJsonArray`: None khi không phải mảng hoặc JSON hỏng.
fn array_length(input: &[u16]) -> Option<i32> {
    let mut parser = Parser::new(input);
    if parser.next().ok()?? != Token::StartArray {
        return None;
    }
    let mut length = 0_i32;
    while parser.next().ok()?? != Token::EndArray {
        length = length.checked_add(1)?;
        parser.skip_children().ok()?;
    }
    Some(length)
}

/// `jsonObjectKeys`: None khi không phải object hoặc JSON hỏng.
fn object_keys(input: &[u16]) -> Option<Vec<Vec<u8>>> {
    let mut parser = Parser::new(input);
    if parser.next().ok()?? != Token::StartObject {
        return None;
    }
    let mut keys = Vec::new();
    while parser.next().ok()?? != Token::EndObject {
        keys.push(java_utf8(&parser.text));
        parser.next().ok()??;
        parser.skip_children().ok()?;
    }
    Some(keys)
}

#[derive(Debug)]
enum ParseKernel {
    ArrayLength,
    ObjectKeys,
    FromJson(FromJson),
}

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    if call.arg_types().as_slice() != [&DataType::Binary] || call.mode != EvalMode::Legacy {
        return Err(call.unsupported());
    }
    let kernel = match call.function {
        Function::JsonArrayLength if call.data_type == DataType::Int32 => ParseKernel::ArrayLength,
        Function::JsonObjectKeys if call.data_type == list_type(DataType::Binary) => {
            ParseKernel::ObjectKeys
        }
        Function::FromJson => {
            let mut text = call.pattern.as_str();
            let from = parse_shape(&mut text)
                .and_then(|shape| FromJson::new(&call.data_type, &shape))
                .ok_or_else(|| call.unsupported())?;
            ParseKernel::FromJson(from)
        }
        _ => return Err(call.unsupported()),
    };
    Ok(call.null_intolerant(false, kernel))
}

impl Kernel for ParseKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("hàm JSON thiếu đối số"))?
            .as_binary::<i32>();
        let null = |row| nulls.is_some_and(|n| n.is_null(row));
        let mut units = Vec::new();
        match self {
            Self::ArrayLength => {
                let lengths = (0..input.len()).map(|row| {
                    if null(row) {
                        return None;
                    }
                    decode(input.value(row), &mut units);
                    array_length(&units)
                });
                Ok(Arc::new(lengths.collect::<Int32Array>()))
            }
            Self::ObjectKeys => {
                let mut column = Column::new(Scalar::Text);
                let mut lengths = Vec::with_capacity(input.len());
                let mut valid = Vec::with_capacity(input.len());
                for row in 0..input.len() {
                    let keys = if null(row) {
                        None
                    } else {
                        decode(input.value(row), &mut units);
                        object_keys(&units)
                    };
                    valid.push(keys.is_some());
                    let keys = keys.unwrap_or_default();
                    lengths.push(keys.len());
                    for key in keys {
                        column.push(Cell::Text(key))?;
                    }
                }
                let DataType::List(field) = list_type(DataType::Binary) else {
                    return Err(EngineError::internal("kiểu ARRAY không hợp lệ").into());
                };
                let offsets = OffsetBuffer::from_lengths(lengths);
                let nulls = Some(NullBuffer::from(valid));
                let values = column.finish()?;
                Ok(Arc::new(ListArray::try_new(field, offsets, values, nulls)?))
            }
            Self::FromJson(from) => from.read(input, nulls),
        }
    }
}

/// `JsonTupleEvaluator.parseRow`. None khi Jackson báo lỗi, khi đó cả dòng là null.
fn tuple_row(input: &[u16], names: &[Option<Vec<u16>>], row: &mut [Option<Vec<u8>>]) -> Option<()> {
    let mut parser = Parser::new(input);
    if parser.next().ok()?? != Token::StartObject {
        return None;
    }
    loop {
        match parser.next().ok()?? {
            Token::EndObject => return Some(()),
            Token::Name => {}
            _ => return None,
        }
        let wanted: Vec<usize> = names
            .iter()
            .enumerate()
            .filter(|(_, name)| name.as_ref().is_some_and(|n| *n == parser.text))
            .map(|(i, _)| i)
            .collect();
        let token = parser.next().ok()??;
        if !wanted.is_empty() && token != Token::Null {
            let value = if token == Token::Text {
                // Chuỗi ghi nguyên nội dung, surrogate lẻ làm Jackson báo lỗi
                if parser.text.len() > MAX_STRING {
                    return None;
                }
                String::from_utf16(&parser.text).ok()?
            } else {
                let mut generator = Generator::new(true);
                copy(&mut parser, &mut generator).ok()?;
                String::from_utf16(&generator.out).ok()?
            };
            for i in wanted {
                *row.get_mut(i)? = Some(value.clone().into_bytes());
            }
        }
        parser.skip_children().ok()?;
    }
}

/// Các cột của `json_tuple`. `arrays` là cột JSON rồi tới các cột tên trường, đều là STRING.
pub(crate) fn json_tuple(arrays: &[ArrayRef]) -> Result<Vec<ArrayRef>> {
    let strings = arrays
        .iter()
        .map(|array| array.as_binary_opt::<i32>())
        .collect::<Option<Vec<_>>>()
        .filter(|strings| strings.len() > 1)
        .ok_or_else(|| EngineError::internal("json_tuple cần các đối số STRING"))?;
    let (json, fields) = (strings[0], &strings[1..]);
    let mut columns: Vec<Vec<Option<Vec<u8>>>> = vec![Vec::new(); fields.len()];
    let mut row_values = vec![None; fields.len()];
    let mut units = Vec::new();
    let mut bytes = 0_u64;
    for row in 0..json.len() {
        row_values.fill(None);
        if json.is_valid(row) {
            let names: Vec<Option<Vec<u16>>> = fields
                .iter()
                .map(|field| {
                    field.is_valid(row).then(|| {
                        let mut name = Vec::new();
                        decode(field.value(row), &mut name);
                        name
                    })
                })
                .collect();
            decode(json.value(row), &mut units);
            if tuple_row(&units, &names, &mut row_values).is_none() {
                row_values.fill(None);
            }
        }
        for (column, value) in columns.iter_mut().zip(&mut row_values) {
            let value = value.take();
            bytes += value.as_ref().map_or(0, |v| v.len() as u64);
            column.push(value);
        }
        // Toán tử sẽ cắt đôi batch rồi tính lại
        if bytes > MAX_BYTES {
            return Err(EngineError::BatchTooLarge);
        }
    }
    Ok(columns
        .into_iter()
        .map(|column| Arc::new(column.into_iter().collect::<BinaryArray>()) as ArrayRef)
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn units(text: &str) -> Vec<u16> {
        text.encode_utf16().collect()
    }

    fn text(value: &str) -> Option<Vec<u8>> {
        Some(value.as_bytes().to_vec())
    }

    /// Giá trị lấy từ `JsonExpressionsSuite`, phần json_tuple.
    #[test]
    fn json_tuple_theo_bo_test_cua_spark() {
        let tuple = |json: &str, names: &[&str]| {
            let names: Vec<_> = names.iter().map(|n| Some(units(n))).collect();
            let mut row = vec![None; names.len()];
            if tuple_row(&units(json), &names, &mut row).is_none() {
                row.fill(None);
            }
            row
        };
        let json = r#"{"f1":"value1","f2":"value2","f3":3,"f5":5.23}"#;
        assert_eq!(
            tuple(json, &["f1", "f3", "f5", "f4"]),
            [text("value1"), text("3"), text("5.23"), None]
        );
        assert_eq!(tuple(r#"{"f1": null}"#, &["f1"]), [None]);
        assert_eq!(
            tuple(r#"{"f1": "a", "f1": null}"#, &["f1", "f1"]),
            [text("a"), text("a")]
        );
        assert_eq!(tuple(r#"{"a":1, "b":"#, &["a"]), [None]);
        assert_eq!(tuple("[1]", &["a"]), [None]);
    }

    /// Giá trị lấy từ tài liệu và `JsonExpressionsSuite` của hai hàm.
    #[test]
    fn do_dai_mang_va_cac_khoa() {
        assert_eq!(
            array_length(&units(r#"[1,2,3,{"f1":1,"f2":[5,6]},4]"#)),
            Some(5)
        );
        assert_eq!(array_length(&units("[1,2")), None);
        assert_eq!(array_length(&units(r#"{"a":1}"#)), None);
        assert_eq!(array_length(&units("")), None);
        let keys = object_keys(&units(r#"{"f1":"abc","f2":{"f3":"a", "f4":"b"}}"#));
        assert_eq!(keys, Some(vec![b"f1".to_vec(), b"f2".to_vec()]));
        assert_eq!(object_keys(&units("{}")), Some(vec![]));
        assert_eq!(object_keys(&units("[]")), None);
    }

    fn row(json: &str) -> Vec<Cell> {
        let names = [units("a"), units("b")];
        let mut row = vec![Cell::Null; 2];
        read_struct(
            &units(json),
            &names,
            &[Scalar::Int, Scalar::Double],
            &mut row,
        );
        row
    }

    /// Theo `JacksonParser.convertObject` và `FailureSafeParser`.
    #[test]
    fn from_json_giu_truong_dung_khi_truong_khac_sai_kieu() {
        let one = Cell::Int(1);
        let two = Cell::Double(2.5);
        assert_eq!(row(r#"{"a":1,"b":2.5}"#), [one.clone(), two.clone()]);
        assert_eq!(row(r#"{"a":1.0,"b":2.5}"#), [Cell::Null, two.clone()]);
        assert_eq!(row(r#"{"a":{"x":[1]},"b":2.5}"#), [Cell::Null, two.clone()]);
        assert_eq!(
            row(r#"{"a":1,"a":"x","b":2.5}"#),
            [one.clone(), two.clone()]
        );
        assert_eq!(row("{\"a\":\"\t\",\"b\":2.5}"), [Cell::Null, Cell::Null]);
        assert_eq!(row("{\"a\":\"\t,\"b\":2.5}"), [Cell::Null, two]);
        assert_eq!(row(r#"{"a":1,"b":"#), [Cell::Null, Cell::Null]);
        assert_eq!(row(r#"{"a":1} rác"#), [one, Cell::Null]);
    }

    #[test]
    fn from_json_mang_loi_mot_phan_tu_thi_ca_mang_null() {
        let read = |json: &str, scalar| {
            let (mut keys, mut values) = (Vec::new(), Vec::new());
            read_items(&units(json), false, &mut keys, scalar, &mut values).map(|()| values)
        };
        assert_eq!(read(r#"[1,"a"]"#, Scalar::Int), None);
        assert_eq!(read("[255]", Scalar::Byte), Some(vec![Cell::Int(255)]));
        assert_eq!(read("[256]", Scalar::Byte), None);
        assert_eq!(read("[-0]", Scalar::Double), Some(vec![Cell::Double(0.0)]));
        assert_eq!(
            read(r#"[{"b":1.50},null,NaN]"#, Scalar::Text),
            Some(vec![
                Cell::Text(br#"{"b":1.5}"#.to_vec()),
                Cell::Null,
                Cell::Text(br#""NaN""#.to_vec()),
            ])
        );
        assert_eq!(
            read(r#"["1,234.5"]"#, Scalar::Decimal(6, 1)),
            Some(vec![Cell::Decimal(12345)])
        );
        assert_eq!(read(r#"[" 1"]"#, Scalar::Decimal(6, 1)), None);
    }

    #[test]
    fn doc_cay_ten_truong() {
        let mut text = "S2;1:as1:bLp";
        let shape = parse_shape(&mut text);
        let fields = vec![
            ("a".to_string(), Shape::Leaf(b's')),
            ("b".to_string(), Shape::List(Box::new(Shape::Leaf(b'p')))),
        ];
        assert_eq!(shape, Some(Shape::Struct(fields)));
        assert!(text.is_empty());
        assert_eq!(parse_shape(&mut "S1;9:a"), None);
    }
}
