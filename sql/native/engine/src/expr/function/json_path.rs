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

//! `json_value`, `json_query`, `json_exists` theo `JsonTableEvaluator` và `json_object` theo
//! `JsonObjectEvaluator` của Spark.

use std::io::Write as _;
use std::sync::Arc;

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BinaryBuilder, BooleanBuilder, RecordBatch,
};
use arrow::buffer::NullBuffer;
use arrow::compute::interleave;
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Field, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, Schema,
};

use super::encoding::{java_text, strings};
use super::json::{decode, java_double, Parsed, Parser, Token, MAX_STRING};
use super::json_write::{java_float, write_string};
use super::string::{too_long, MAX_BYTES};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::cast::{cast_child, write_date};
use crate::expr::decimal_cast::write_decimal;
use crate::expr::{ExprRef, SparkExpr};
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

/// Số bước tối đa của đường dẫn, để giới hạn độ sâu đệ quy.
const MAX_STEPS: usize = 64;
/// Số mũ lớn hơn thì để JVM viết số.
const MAX_EXPONENT: i64 = 9999;

#[derive(Debug, PartialEq)]
enum Step {
    Name(Vec<u16>),
    Index(u64),
    /// `[*]`.
    Elements,
    /// `.*` và `['*']`.
    Members,
}

/// Đường dẫn do JVM phân tích sẵn: `N<số byte>:<tên>`, `I<số>;`, `W`, `M`.
fn decode_path(mut text: &str) -> Option<Vec<Step>> {
    let mut path = Vec::new();
    while let Some(tag) = text.chars().next() {
        text = text.get(1..)?;
        path.push(match tag {
            'W' => Step::Elements,
            'M' => Step::Members,
            'I' => {
                let (number, rest) = text.split_once(';')?;
                text = rest;
                Step::Index(number.parse().ok()?)
            }
            'N' => {
                let (length, rest) = text.split_once(':')?;
                let length: usize = length.parse().ok()?;
                let name = rest.get(..length)?;
                text = rest.get(length..)?;
                Step::Name(name.encode_utf16().collect())
            }
            _ => return None,
        });
    }
    (path.len() <= MAX_STEPS).then_some(path)
}

/// Đầu vào phải là đúng một giá trị JSON, sau nó chỉ còn khoảng trắng.
fn is_document(input: &[u16]) -> bool {
    let mut parser = Parser::new(input);
    matches!(parser.next(), Ok(Some(_))) && parser.skip_children().is_ok() && parser.only_space()
}

/// Token kế tiếp của tài liệu đã kiểm tra.
fn advance(parser: &mut Parser) -> Parsed<Token> {
    parser.next()?.ok_or(super::json::Broken)
}

/// `positionAt`: token đầu của giá trị khớp, None khi không khớp. Khoá trùng lấy khoá đầu.
fn position(parser: &mut Parser, path: &[Step]) -> Parsed<Option<Token>> {
    let mut token = advance(parser)?;
    for step in path {
        match step {
            Step::Name(name) if token == Token::StartObject => loop {
                if advance(parser)? == Token::EndObject {
                    return Ok(None);
                }
                let matched = parser.text == *name;
                token = advance(parser)?;
                if matched {
                    break;
                }
                parser.skip_children()?;
            },
            Step::Index(index) if token == Token::StartArray => {
                let mut left = *index;
                loop {
                    token = advance(parser)?;
                    if token == Token::EndArray {
                        return Ok(None);
                    }
                    if left == 0 {
                        break;
                    }
                    parser.skip_children()?;
                    left -= 1;
                }
            }
            _ => return Ok(None),
        }
    }
    Ok(Some(token))
}

/// `anyMatch` chế độ lax, luôn đọc hết giá trị đang đứng.
fn exists(parser: &mut Parser, token: Token, path: &[Step]) -> Parsed<bool> {
    let Some((step, rest)) = path.split_first() else {
        parser.skip_children()?;
        return Ok(true);
    };
    let mut found = false;
    match (step, token) {
        (Step::Name(name), Token::StartObject) => {
            let mut seen = false;
            while advance(parser)? != Token::EndObject {
                let matched = !seen && parser.text == *name;
                let value = advance(parser)?;
                if matched {
                    seen = true;
                    found |= exists(parser, value, rest)?;
                } else {
                    parser.skip_children()?;
                }
            }
        }
        (Step::Members, Token::StartObject) => {
            while advance(parser)? != Token::EndObject {
                let value = advance(parser)?;
                if found {
                    parser.skip_children()?;
                } else {
                    found = exists(parser, value, rest)?;
                }
            }
        }
        // Tên và `.*` trên mảng được áp cho từng phần tử, `[*]` thì sang bước sau
        (Step::Name(_) | Step::Members | Step::Elements, Token::StartArray) => {
            let next = if *step == Step::Elements { rest } else { path };
            loop {
                let value = advance(parser)?;
                if value == Token::EndArray {
                    break;
                }
                if found {
                    parser.skip_children()?;
                } else {
                    found = exists(parser, value, next)?;
                }
            }
        }
        (Step::Index(index), Token::StartArray) => {
            let mut i = 0_u64;
            loop {
                let value = advance(parser)?;
                if value == Token::EndArray {
                    break;
                }
                if i == *index {
                    found |= exists(parser, value, rest)?;
                } else {
                    parser.skip_children()?;
                }
                i = i.saturating_add(1);
            }
        }
        // Giá trị không phải mảng được coi là mảng một phần tử
        (Step::Elements | Step::Index(0), _) => return exists(parser, token, rest),
        _ => parser.skip_children()?,
    }
    Ok(found)
}

/// `BigDecimal.toString` của số thực trong JSON, None khi số mũ quá lớn.
fn big_decimal(source: &str) -> Option<String> {
    let (negative, source) = match source.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, source),
    };
    let (mantissa, exponent) = match source.split_once(['e', 'E']) {
        Some((mantissa, power)) => (mantissa, power.parse::<i64>().ok()?),
        None => (source, 0),
    };
    if !(-MAX_EXPONENT..=MAX_EXPONENT).contains(&exponent) {
        return None;
    }
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let all = format!("{whole}{fraction}");
    let digits = match all.trim_start_matches('0') {
        "" => "0",
        trimmed => trimmed,
    };
    let sign = if negative && digits != "0" { "-" } else { "" };
    let scale = i64::try_from(fraction.len()).ok()? - exponent;
    let length = i64::try_from(digits.len()).ok()?;
    let adjusted = length - 1 - scale;
    Some(if scale == 0 {
        format!("{sign}{digits}")
    } else if scale > 0 && adjusted >= -6 {
        if length > scale {
            let (whole, fraction) = digits.split_at((length - scale) as usize);
            format!("{sign}{whole}.{fraction}")
        } else {
            let zeros = "0".repeat((scale - length) as usize);
            format!("{sign}0.{zeros}{digits}")
        }
    } else {
        let (first, rest) = digits.split_at(1);
        let point = if rest.is_empty() { "" } else { "." };
        let plus = if adjusted > 0 { "+" } else { "" };
        let power = if adjusted == 0 {
            String::new()
        } else {
            format!("E{plus}{adjusted}")
        };
        format!("{sign}{first}{point}{rest}{power}")
    })
}

/// Chuỗi theo `UTF8JsonGenerator`: ký tự ngoài BMP được viết thành hai `\uXXXX`.
fn quote(out: &mut Vec<u8>, text: &[u16]) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut buffer = [0; 4];
    out.push(b'"');
    for &unit in text {
        let short = match unit {
            0x08 => Some(b'b'),
            0x09 => Some(b't'),
            0x0A => Some(b'n'),
            0x0C => Some(b'f'),
            0x0D => Some(b'r'),
            0x22 => Some(b'"'),
            0x5C => Some(b'\\'),
            _ => None,
        };
        match (short, char::from_u32(unit.into())) {
            (Some(short), _) => out.extend_from_slice(&[b'\\', short]),
            (None, Some(c)) if unit >= 0x20 => {
                out.extend_from_slice(c.encode_utf8(&mut buffer).as_bytes());
            }
            _ => {
                out.extend_from_slice(b"\\u");
                for shift in [12, 8, 4, 0] {
                    out.push(HEX[usize::from((unit >> shift) & 0xF)]);
                }
            }
        }
    }
    out.push(b'"');
}

/// `copyCurrentStructureExact` từ token hiện tại. None khi phải để JVM tính.
fn serialize(parser: &mut Parser, mut token: Token, out: &mut Vec<u8>) -> Option<()> {
    let mut depth = 0_usize;
    let mut comma = false;
    loop {
        if comma && !matches!(token, Token::EndObject | Token::EndArray) {
            out.push(b',');
        }
        comma = true;
        if matches!(token, Token::Name | Token::Text) && parser.text.len() > MAX_STRING {
            return None;
        }
        match token {
            Token::StartObject | Token::StartArray => {
                out.push(if token == Token::StartObject {
                    b'{'
                } else {
                    b'['
                });
                depth += 1;
                comma = false;
            }
            Token::EndObject | Token::EndArray => {
                out.push(if token == Token::EndObject {
                    b'}'
                } else {
                    b']'
                });
                depth = depth.checked_sub(1)?;
            }
            Token::Name => {
                quote(out, &parser.text);
                out.push(b':');
                comma = false;
            }
            Token::Text => quote(out, &parser.text),
            Token::Int => {
                let text = String::from_utf16(&parser.text).ok()?;
                out.extend_from_slice(if text == "-0" { b"0" } else { text.as_bytes() });
            }
            Token::Float => {
                let text = String::from_utf16(&parser.text).ok()?;
                out.extend_from_slice(big_decimal(&text)?.as_bytes());
            }
            Token::True => out.extend_from_slice(b"true"),
            Token::False => out.extend_from_slice(b"false"),
            Token::Null => out.extend_from_slice(b"null"),
        }
        if depth == 0 {
            return Some(());
        }
        token = advance(parser).ok()?;
    }
}

/// `getText` của chuỗi, số hoặc boolean. None khi phải để JVM tính.
fn scalar_text(parser: &Parser, token: Token) -> Option<String> {
    match token {
        Token::True => Some("true".to_string()),
        Token::False => Some("false".to_string()),
        _ if parser.text.len() <= MAX_STRING => String::from_utf16(&parser.text).ok(),
        _ => None,
    }
}

#[derive(Debug, PartialEq)]
enum Lookup {
    Broken,
    Missing,
    Null,
    Structure,
    Scalar(String),
    Host,
}

/// `JsonTableEvaluator.lookup` của `json_value`.
fn lookup(input: &[u16], path: &[Step]) -> Lookup {
    if !is_document(input) {
        return Lookup::Broken;
    }
    let mut parser = Parser::new(input);
    match position(&mut parser, path) {
        Err(_) => Lookup::Broken,
        Ok(None) => Lookup::Missing,
        Ok(Some(Token::Null)) => Lookup::Null,
        Ok(Some(Token::StartObject | Token::StartArray)) => Lookup::Structure,
        Ok(Some(token)) => scalar_text(&parser, token).map_or(Lookup::Host, Lookup::Scalar),
    }
}

/// Mệnh đề ON EMPTY và ON ERROR của `json_query`.
#[derive(Debug, Clone, Copy)]
enum Fallback {
    Null,
    Error,
    EmptyArray,
    EmptyObject,
}

impl Fallback {
    fn new(code: i32) -> Self {
        match code & 3 {
            0 => Self::Null,
            1 => Self::Error,
            2 => Self::EmptyArray,
            _ => Self::EmptyObject,
        }
    }

    fn write(self, row: usize, out: &mut Vec<u8>) -> std::result::Result<bool, KernelError> {
        match self {
            Self::Null => return Ok(false),
            Self::Error => return Err(KernelError::Row(row)),
            Self::EmptyArray => out.extend_from_slice(b"[]"),
            Self::EmptyObject => out.extend_from_slice(b"{}"),
        }
        Ok(true)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Wrapper {
    Without,
    Conditional,
    Unconditional,
}

#[derive(Debug)]
struct QueryKernel {
    path: Vec<Step>,
    on_empty: Fallback,
    on_error: Fallback,
    wrapper: Wrapper,
    omit_quotes: bool,
}

enum Matched {
    Broken,
    Missing,
    Written,
    Host,
}

impl QueryKernel {
    /// Ghi giá trị khớp vào `out` theo mệnh đề WRAPPER và QUOTES.
    fn query(&self, input: &[u16], out: &mut Vec<u8>) -> Matched {
        if !is_document(input) {
            return Matched::Broken;
        }
        let mut parser = Parser::new(input);
        let token = match position(&mut parser, &self.path) {
            Err(_) => return Matched::Broken,
            Ok(None) => return Matched::Missing,
            Ok(Some(token)) => token,
        };
        let structural = matches!(token, Token::StartObject | Token::StartArray);
        let wrap = match self.wrapper {
            Wrapper::Without => false,
            Wrapper::Conditional => !structural,
            Wrapper::Unconditional => true,
        };
        if wrap {
            out.push(b'[');
        }
        let written = if token == Token::Text && self.omit_quotes {
            scalar_text(&parser, token).map(|text| out.extend_from_slice(text.as_bytes()))
        } else {
            serialize(&mut parser, token, out)
        };
        if wrap {
            out.push(b']');
        }
        match written {
            Some(()) => Matched::Written,
            None => Matched::Host,
        }
    }
}

impl Kernel for QueryKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("json_query thiếu đối số"))?
            .as_binary::<i32>();
        let mut units = Vec::new();
        strings(input.len(), nulls, |row, out| {
            decode(input.value(row), &mut units);
            match self.query(&units, out) {
                Matched::Broken => self.on_error.write(row, out),
                Matched::Missing => self.on_empty.write(row, out),
                Matched::Written => Ok(true),
                Matched::Host => Err(KernelError::Host),
            }
        })
    }
}

#[derive(Debug)]
struct ExistsKernel {
    path: Vec<Step>,
    /// Kết quả khi JSON sai: 0 false, 1 true, 2 null, 3 lỗi.
    on_error: i32,
}

impl ExistsKernel {
    fn matches(&self, input: &[u16]) -> Option<bool> {
        if !is_document(input) {
            return None;
        }
        let mut parser = Parser::new(input);
        let token = advance(&mut parser).ok()?;
        exists(&mut parser, token, &self.path).ok()
    }
}

impl Kernel for ExistsKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("json_exists thiếu đối số"))?
            .as_binary::<i32>();
        let mut builder = BooleanBuilder::with_capacity(input.len());
        let mut units = Vec::new();
        for row in 0..input.len() {
            if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                builder.append_null();
                continue;
            }
            decode(input.value(row), &mut units);
            match (self.matches(&units), self.on_error) {
                (Some(found), _) => builder.append_value(found),
                (None, 0) => builder.append_value(false),
                (None, 1) => builder.append_value(true),
                (None, 2) => builder.append_null(),
                (None, _) => return Err(KernelError::Row(row)),
            }
        }
        Ok(Arc::new(builder.finish()))
    }
}

/// Cột chữ đã tìm được, làm đầu vào của phép ép kiểu RETURNING.
#[derive(Debug)]
struct Texts;

impl SparkExpr for Texts {
    fn data_type(&self) -> &DataType {
        &DataType::Binary
    }

    fn can_raise(&self) -> bool {
        false
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        Ok(Arc::clone(batch.column(0)))
    }
}

/// Mệnh đề của `json_value`: 0 null, 1 lỗi, 2 giá trị DEFAULT.
const NULL: i32 = 0;
const ERROR: i32 = 1;
const DEFAULT: i32 = 2;

#[derive(Clone, Copy)]
enum Pick {
    Null,
    Empty,
    Failed,
    Value,
}

#[derive(Debug)]
struct ValueKernel {
    path: Vec<Step>,
    on_empty: i32,
    on_error: i32,
    /// None khi RETURNING là chuỗi. Chế độ TRY cho null đúng ở nơi ANSI báo lỗi.
    cast: Option<ExprRef>,
}

impl Kernel for ValueKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let missing = || EngineError::internal("json_value thiếu đối số");
        let input = args.first().ok_or_else(missing)?.as_binary::<i32>();
        let rows = input.len();
        let mut picks = Vec::with_capacity(rows);
        let mut texts = BinaryBuilder::with_capacity(rows, 0);
        let mut units = Vec::new();
        for row in 0..rows {
            let found = if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                Lookup::Null
            } else {
                decode(input.value(row), &mut units);
                lookup(&units, &self.path)
            };
            let pick = match &found {
                Lookup::Null => Pick::Null,
                Lookup::Missing => Pick::Empty,
                Lookup::Broken | Lookup::Structure => Pick::Failed,
                Lookup::Scalar(_) => Pick::Value,
                Lookup::Host => return Err(KernelError::Host),
            };
            if let Lookup::Scalar(text) = &found {
                if (texts.values_slice().len() + text.len()) as u64 > MAX_BYTES {
                    return Err(too_long());
                }
                texts.append_value(text.as_bytes());
            } else {
                texts.append_null();
            }
            picks.push(pick);
        }
        let texts: ArrayRef = Arc::new(texts.finish());
        let values = match &self.cast {
            None => texts,
            Some(cast) => {
                let schema = Schema::new(vec![Field::new("c0", DataType::Binary, true)]);
                let batch = RecordBatch::try_new(Arc::new(schema), vec![texts])?;
                cast.evaluate(&batch)?
            }
        };
        // Nguồn của kết quả: 0 giá trị, 1 null, sau đó là các DEFAULT theo thứ tự đối số
        let nothing = new_null_array(values.data_type(), 1);
        let mut sources: Vec<&dyn Array> = vec![values.as_ref(), nothing.as_ref()];
        sources.extend(args.iter().skip(1).map(|array| array.as_ref()));
        let empty_source = 2;
        let error_source = 2 + usize::from(self.on_empty == DEFAULT);
        let mut bytes = 0_u64;
        let mut indices = Vec::with_capacity(rows);
        for (row, pick) in picks.into_iter().enumerate() {
            let (behavior, source) = match pick {
                Pick::Null => (NULL, 0),
                Pick::Empty => (self.on_empty, empty_source),
                Pick::Value if values.is_valid(row) => (DEFAULT, 0),
                Pick::Value | Pick::Failed => (self.on_error, error_source),
            };
            let index = match behavior {
                NULL => (1, 0),
                ERROR => return Err(KernelError::Row(row)),
                _ => (source, row),
            };
            if *values.data_type() == DataType::Binary && index.0 != 1 {
                let array = sources.get(index.0).ok_or_else(missing)?.as_binary::<i32>();
                bytes += array.value(row).len() as u64;
                if bytes > MAX_BYTES {
                    return Err(too_long());
                }
            }
            indices.push(index);
        }
        Ok(interleave(&sources, &indices)?)
    }
}

/// Ghi một giá trị khác null của `json_object`. `raw` là chuỗi đã là JSON.
fn write_value(out: &mut Vec<u8>, array: &ArrayRef, row: usize, raw: bool) -> Result<()> {
    let written = match array.data_type() {
        DataType::Binary => {
            let text = java_text(array.as_binary::<i32>().value(row));
            if raw {
                out.extend_from_slice(text.as_bytes());
            } else {
                write_string(out, text.as_bytes());
            }
            Ok(())
        }
        DataType::Boolean => write!(out, "{}", array.as_boolean().value(row)),
        DataType::Int8 => write!(out, "{}", array.as_primitive::<Int8Type>().value(row)),
        DataType::Int16 => write!(out, "{}", array.as_primitive::<Int16Type>().value(row)),
        DataType::Int32 => write!(out, "{}", array.as_primitive::<Int32Type>().value(row)),
        DataType::Int64 => write!(out, "{}", array.as_primitive::<Int64Type>().value(row)),
        DataType::Float32 => {
            let value = array.as_primitive::<Float32Type>().value(row);
            let text = java_float(value);
            if value.is_finite() {
                out.extend_from_slice(text.as_bytes());
            } else {
                write_string(out, text.as_bytes());
            }
            Ok(())
        }
        DataType::Float64 => {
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
            Ok(())
        }
        &DataType::Decimal128(_, scale) if scale >= 0 => {
            let value = array.as_primitive::<Decimal128Type>().value(row);
            write_decimal(out, value, scale as u32, false)
        }
        DataType::Date32 => {
            out.push(b'"');
            write_date(out, array.as_primitive::<Date32Type>().value(row))
                .map_err(EngineError::internal)?;
            out.push(b'"');
            Ok(())
        }
        other => {
            return Err(EngineError::internal(format!(
                "json_object không ghi được kiểu {other}"
            )))
        }
    };
    written.map_err(EngineError::internal)
}

/// Đối số xen kẽ khoá, giá trị. `raw` cho biết giá trị nào được chèn nguyên văn.
fn write_object(
    out: &mut Vec<u8>,
    arrays: &[ArrayRef],
    raw: &[bool],
    row: usize,
    keep_nulls: bool,
) -> Result<()> {
    out.push(b'{');
    let mut first = true;
    for (pair, &raw) in arrays.as_chunks::<2>().0.iter().zip(raw) {
        let (key, value) = (&pair[0], &pair[1]);
        // JVM chỉ gửi khoá không nullable
        if key.is_null(row) {
            return Err(EngineError::internal("json_object gặp khoá null"));
        }
        let null = value.is_null(row);
        if null && !keep_nulls {
            continue;
        }
        if !first {
            out.push(b',');
        }
        first = false;
        write_string(out, java_text(key.as_binary::<i32>().value(row)).as_bytes());
        out.push(b':');
        if null {
            out.extend_from_slice(b"null");
        } else {
            write_value(out, value, row, raw)?;
        }
    }
    out.push(b'}');
    Ok(())
}

#[derive(Debug)]
struct JsonObjectExpr {
    args: Vec<ExprRef>,
    raw: Vec<bool>,
    keep_nulls: bool,
    can_raise: bool,
}

impl SparkExpr for JsonObjectExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Binary
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let arrays = self
            .args
            .iter()
            .map(|arg| arg.evaluate(batch))
            .collect::<Result<Vec<_>>>()?;
        strings(batch.num_rows(), None, |row, out| {
            write_object(out, &arrays, &self.raw, row, self.keep_nulls)?;
            Ok(true)
        })
        .map_err(|error| error.unexpected("json_object"))
    }
}

fn compile_object(call: Call) -> Result<ExprRef> {
    let types = call.arg_types();
    let supported = call.data_type == DataType::Binary
        && types.len() == call.pattern.len() * 2
        && types.as_chunks::<2>().0.iter().all(|pair| {
            *pair[0] == DataType::Binary
                && matches!(
                    pair[1],
                    DataType::Boolean
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::Float32
                        | DataType::Float64
                        | DataType::Decimal128(_, 0..)
                        | DataType::Date32
                        | DataType::Binary
                )
        });
    if !supported {
        return Err(call.unsupported());
    }
    Ok(Arc::new(JsonObjectExpr {
        raw: call.pattern.bytes().map(|flag| flag == b'1').collect(),
        // count bằng 1 là NULL ON NULL
        keep_nulls: call.count == 1,
        can_raise: call.args.iter().any(|arg| arg.can_raise()),
        args: call.args,
    }))
}

fn compile_value(call: Call, path: Vec<Step>) -> Result<ExprRef> {
    let (on_empty, on_error) = (call.index & 3, (call.index >> 2) & 3);
    let defaults = usize::from(on_empty == DEFAULT) + usize::from(on_error == DEFAULT);
    let types = call.arg_types();
    let supported = on_empty <= DEFAULT
        && on_error <= DEFAULT
        && types.len() == 1 + defaults
        && types.first() == Some(&&DataType::Binary)
        && types.iter().skip(1).all(|t| **t == call.data_type);
    if !supported {
        return Err(call.unsupported());
    }
    let cast = match &call.data_type {
        DataType::Binary => None,
        data_type => Some(cast_child(
            call.id,
            data_type.clone(),
            EvalMode::Try,
            Arc::new(Texts),
            None,
        )?),
    };
    let kernel = ValueKernel {
        path,
        on_empty,
        on_error,
        cast,
    };
    Ok(call.null_intolerant(true, kernel))
}

/// `pattern` là đường dẫn, `index` mã hoá các mệnh đề như trong `engine.proto`.
pub(super) fn compile(call: Call) -> Result<ExprRef> {
    if call.function == Function::JsonObject {
        return compile_object(call);
    }
    let path = decode_path(&call.pattern)
        .filter(|_| call.index >= 0)
        .ok_or_else(|| call.unsupported())?;
    let single_value = path
        .iter()
        .all(|step| matches!(step, Step::Name(_) | Step::Index(_)));
    let one_string = call.arg_types().as_slice() == [&DataType::Binary];
    match call.function {
        Function::JsonValue if single_value => compile_value(call, path),
        Function::JsonQuery if single_value && one_string && call.data_type == DataType::Binary => {
            let wrapper = match (call.index >> 4) & 3 {
                0 => Wrapper::Without,
                1 => Wrapper::Conditional,
                _ => Wrapper::Unconditional,
            };
            let kernel = QueryKernel {
                path,
                on_empty: Fallback::new(call.index),
                on_error: Fallback::new(call.index >> 2),
                wrapper,
                omit_quotes: (call.index >> 6) & 1 == 1,
            };
            // Có thể lỗi theo mệnh đề ERROR hoặc phải nhờ JVM tính
            Ok(call.null_intolerant(true, kernel))
        }
        Function::JsonExists if one_string && call.data_type == DataType::Boolean => {
            let on_error = call.index;
            let kernel = ExistsKernel { path, on_error };
            Ok(call.null_intolerant(on_error == 3, kernel))
        }
        _ => Err(call.unsupported()),
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, Int32Array};

    use super::*;

    fn units(json: &str) -> Vec<u16> {
        json.encode_utf16().collect()
    }

    fn value(json: &str, path: &str) -> Lookup {
        lookup(&units(json), &decode_path(path).unwrap())
    }

    fn found(json: &str, path: &str) -> Option<bool> {
        let path = decode_path(path).unwrap();
        ExistsKernel { path, on_error: 0 }.matches(&units(json))
    }

    fn query(json: &str, path: &str, wrapper: Wrapper, omit_quotes: bool) -> Option<String> {
        let kernel = QueryKernel {
            path: decode_path(path).unwrap(),
            on_empty: Fallback::Null,
            on_error: Fallback::Null,
            wrapper,
            omit_quotes,
        };
        let mut out = Vec::new();
        matches!(kernel.query(&units(json), &mut out), Matched::Written)
            .then(|| String::from_utf8(out).unwrap())
    }

    // Theo chú thích của JsonValue trong jsonExpressions.scala
    #[test]
    fn gia_tri_don() {
        let scalar = |text: &str| Lookup::Scalar(text.to_string());
        assert_eq!(value(r#"{"id":7}"#, "N2:id"), scalar("7"));
        assert_eq!(value(r#"{"id":7}"#, "N1:x"), Lookup::Missing);
        assert_eq!(value(r#"{"a":{}}"#, "N1:a"), Lookup::Structure);
        assert_eq!(value(r#"{"a":null}"#, "N1:a"), Lookup::Null);
        assert_eq!(value(r#"{"a":[1,true]}"#, "N1:aI1;"), scalar("true"));
        assert_eq!(value(r#"{"a":1,"a":2}"#, "N1:a"), scalar("1"));
        assert_eq!(value(r#"{"a":1} x"#, "N1:a"), Lookup::Broken);
        assert_eq!(value("", "N1:a"), Lookup::Broken);
        assert_eq!(value("1.50", ""), scalar("1.50"));
    }

    // Theo ví dụ của JsonExists
    #[test]
    fn duong_dan_ton_tai() {
        assert_eq!(found(r#"{"a":{"b":1}}"#, "N1:aN1:b"), Some(true));
        assert_eq!(found(r#"{"a":null}"#, "N1:a"), Some(true));
        assert_eq!(found(r#"{"a":1}"#, "N1:b"), Some(false));
        assert_eq!(found(r#"{"a":[1,2]}"#, "N1:aW"), Some(true));
        assert_eq!(found(r#"{"a":[]}"#, "N1:aW"), Some(false));
        assert_eq!(found(r#"{"a":[{"c":1},{"b":1}]}"#, "N1:aN1:b"), Some(true));
        assert_eq!(found(r#"{"a":1}"#, "N1:aI0;"), Some(true));
        assert_eq!(found(r#"{"a":1}"#, "N1:aI1;"), Some(false));
        assert_eq!(found("[{},{\"x\":1}]", "M"), Some(true));
        assert_eq!(found("not json", "N1:a"), None);
    }

    // Theo ví dụ của JsonQuery
    #[test]
    fn lay_doan_json() {
        let some = |text: &str| Some(text.to_string());
        let without = Wrapper::Without;
        let json = r#"{"a": {"x" : 1.50, "y":[-0, 1e5]}, "n":"Ada"}"#;
        assert_eq!(
            query(json, "N1:a", without, false),
            some(r#"{"x":1.50,"y":[0,1E+5]}"#)
        );
        assert_eq!(query(json, "N1:n", without, false), some(r#""Ada""#));
        assert_eq!(query(json, "N1:n", without, true), some("Ada"));
        assert_eq!(
            query(json, "N1:n", Wrapper::Unconditional, false),
            some(r#"["Ada"]"#)
        );
        assert_eq!(
            query("[[]]", "I0;", Wrapper::Conditional, false),
            some("[]")
        );
        assert_eq!(
            query("[null]", "I0;", Wrapper::Conditional, true),
            some("[null]")
        );
        assert_eq!(query("[]", "I0;", without, false), None);
    }

    // Theo BigDecimal.toString của Java
    #[test]
    fn so_thuc_viet_nhu_big_decimal() {
        for (source, wanted) in [
            ("1.0", "1.0"),
            ("-0.0", "0.0"),
            ("0.000001", "0.000001"),
            ("0.0000001", "1E-7"),
            ("1.5e3", "1.5E+3"),
            ("15e-1", "1.5"),
            ("0e5", "0E+5"),
            ("-12.30", "-12.30"),
        ] {
            assert_eq!(big_decimal(source).as_deref(), Some(wanted), "{source}");
        }
        assert_eq!(big_decimal("1e99999"), None);
    }

    // Theo ví dụ của JsonObjectExpr
    #[test]
    fn doi_tuong_json() {
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(BinaryArray::from(vec![b"id".as_ref()])),
            Arc::new(Int32Array::from(vec![7])),
            Arc::new(BinaryArray::from(vec![b"v".as_ref()])),
            Arc::new(Int32Array::from(vec![None::<i32>])),
        ];
        let write = |keep| {
            let mut out = Vec::new();
            write_object(&mut out, &arrays, &[false, false], 0, keep).unwrap();
            String::from_utf8(out).unwrap()
        };
        assert_eq!(write(true), r#"{"id":7,"v":null}"#);
        assert_eq!(write(false), r#"{"id":7}"#);
    }

    #[test]
    fn giai_ma_duong_dan() {
        assert_eq!(
            decode_path("N1:aI12;WM"),
            Some(vec![
                Step::Name(units("a")),
                Step::Index(12),
                Step::Elements,
                Step::Members,
            ])
        );
        assert_eq!(decode_path("N9:x"), None);
    }
}
