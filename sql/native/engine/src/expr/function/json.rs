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

//! `get_json_object` theo `GetJsonObjectEvaluator` và cách Jackson đọc, ghi JSON.
//!
//! Chuỗi được xử lý dưới dạng đơn vị UTF-16 như Java.

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::DataType;

use super::encoding::strings;
use super::string_more::java_chars;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::decimal_cast::java_digits;
use crate::expr::ExprRef;

/// Giới hạn mặc định của Jackson 2.
const MAX_DEPTH: usize = 1000;
const MAX_NUMBER_DIGITS: usize = 1000;
const MAX_NAME: usize = 50_000;
pub(super) const MAX_STRING: usize = 20_000_000;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    if call.arg_types().as_slice() != [&DataType::Binary] || call.data_type != DataType::Binary {
        return Err(call.unsupported());
    }
    let path = if call.pattern == "!" {
        None
    } else {
        Some(decode_path(&call.pattern).ok_or_else(|| call.unsupported())?)
    };
    Ok(call.null_intolerant(false, JsonKernel { path }))
}

#[derive(Debug, PartialEq)]
enum Step {
    Subscript,
    Wildcard,
    Key,
    Index(u64),
    Named(Vec<u16>),
}

/// Đường dẫn do JVM phân tích sẵn: `S`, `W`, `K`, `I<số>;`, `N<số byte>:<tên>`.
fn decode_path(mut text: &str) -> Option<Vec<Step>> {
    let mut path = Vec::new();
    while let Some(tag) = text.chars().next() {
        text = text.get(1..)?;
        path.push(match tag {
            'S' => Step::Subscript,
            'W' => Step::Wildcard,
            'K' => Step::Key,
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
                Step::Named(name.encode_utf16().collect())
            }
            _ => return None,
        });
    }
    Some(path)
}

/// Mọi lỗi của Jackson đều làm kết quả thành null.
#[derive(Debug)]
pub(super) struct Broken;

pub(super) type Parsed<T> = std::result::Result<T, Broken>;

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Token {
    StartObject,
    EndObject,
    StartArray,
    EndArray,
    Name,
    Text,
    Int,
    Float,
    True,
    False,
    Null,
}

#[derive(Clone, Copy)]
enum State {
    Root,
    ObjectFirst,
    ObjectNext,
    ObjectValue,
    ArrayFirst,
    ArrayNext,
    Done,
}

/// Bộ đọc JSON theo từng token, cho phép nháy đơn và ký tự điều khiển trong chuỗi.
pub(super) struct Parser<'a> {
    input: &'a [u16],
    pos: usize,
    /// true là object.
    open: Vec<bool>,
    state: State,
    token: Option<Token>,
    /// Nội dung của tên, chuỗi hoặc số hiện tại.
    pub(super) text: Vec<u16>,
    /// Chế độ của `from_json`: cấm ký tự điều khiển trong chuỗi, nhận NaN và Infinity.
    pub(super) strict: bool,
    /// Lỗi vừa rồi nằm trong một giá trị chuỗi nháy kép.
    pub(super) broken_string: bool,
}

fn is(unit: Option<u16>, c: u8) -> bool {
    unit == Some(u16::from(c))
}

fn is_digit(unit: Option<u16>) -> bool {
    unit.is_some_and(|u| (u16::from(b'0')..=u16::from(b'9')).contains(&u))
}

fn is_space(unit: u16) -> bool {
    matches!(unit, 0x20 | 0x09 | 0x0A | 0x0D)
}

impl<'a> Parser<'a> {
    pub(super) fn new(input: &'a [u16]) -> Self {
        Self {
            input,
            pos: 0,
            open: Vec::new(),
            state: State::Root,
            token: None,
            text: Vec::new(),
            strict: false,
            broken_string: false,
        }
    }

    fn peek(&self) -> Option<u16> {
        self.input.get(self.pos).copied()
    }

    fn bump(&mut self) -> Parsed<u16> {
        let unit = self.peek().ok_or(Broken)?;
        self.pos += 1;
        Ok(unit)
    }

    fn eat(&mut self, c: u8) -> bool {
        let found = is(self.peek(), c);
        self.pos += usize::from(found);
        found
    }

    fn skip_space(&mut self) {
        while self.peek().is_some_and(is_space) {
            self.pos += 1;
        }
    }

    pub(super) fn next(&mut self) -> Parsed<Option<Token>> {
        self.broken_string = false;
        self.skip_space();
        let state = self.state;
        let token = match state {
            State::Root if self.peek().is_none() => None,
            State::Root => Some(self.value()?),
            State::ObjectFirst if self.eat(b'}') => Some(self.close(Token::EndObject)),
            State::ObjectFirst => Some(self.name()?),
            State::ObjectNext if self.eat(b'}') => Some(self.close(Token::EndObject)),
            State::ObjectNext => {
                if !self.eat(b',') {
                    return Err(Broken);
                }
                self.skip_space();
                Some(self.name()?)
            }
            State::ObjectValue => {
                if !self.eat(b':') {
                    return Err(Broken);
                }
                self.skip_space();
                Some(self.value()?)
            }
            State::ArrayFirst if self.eat(b']') => Some(self.close(Token::EndArray)),
            State::ArrayFirst => Some(self.value()?),
            State::ArrayNext if self.eat(b']') => Some(self.close(Token::EndArray)),
            State::ArrayNext => {
                if !self.eat(b',') {
                    return Err(Broken);
                }
                self.skip_space();
                Some(self.value()?)
            }
            State::Done => None,
        };
        self.token = token;
        Ok(token)
    }

    /// Sau giá trị gốc chỉ còn khoảng trắng.
    pub(super) fn only_space(&mut self) -> bool {
        self.skip_space();
        self.peek().is_none()
    }

    pub(super) fn after_value(&mut self) {
        self.state = match self.open.last() {
            Some(true) => State::ObjectNext,
            Some(false) => State::ArrayNext,
            None => State::Done,
        };
    }

    fn close(&mut self, token: Token) -> Token {
        self.open.pop();
        self.after_value();
        token
    }

    fn name(&mut self) -> Parsed<Token> {
        let quote = self.bump()?;
        if quote != u16::from(b'"') && quote != u16::from(b'\'') {
            return Err(Broken);
        }
        self.string(quote)?;
        if self.text.len() > MAX_NAME {
            return Err(Broken);
        }
        self.state = State::ObjectValue;
        Ok(Token::Name)
    }

    fn value(&mut self) -> Parsed<Token> {
        let first = self.peek().ok_or(Broken)?;
        let token = match u8::try_from(first).map_err(|_| Broken)? {
            open @ (b'{' | b'[') => {
                self.pos += 1;
                if self.open.len() >= MAX_DEPTH {
                    return Err(Broken);
                }
                let object = open == b'{';
                self.open.push(object);
                return Ok(if object {
                    self.state = State::ObjectFirst;
                    Token::StartObject
                } else {
                    self.state = State::ArrayFirst;
                    Token::StartArray
                });
            }
            b'"' | b'\'' => {
                self.pos += 1;
                if let Err(error) = self.string(first) {
                    self.broken_string = first == u16::from(b'"');
                    return Err(error);
                }
                Token::Text
            }
            b'N' | b'I' | b'+' if self.strict => self.special()?,
            b'-' if self.strict && is(self.input.get(self.pos + 1).copied(), b'I') => {
                self.special()?
            }
            b'-' | b'0'..=b'9' => self.number()?,
            b't' => self.word("true", Token::True)?,
            b'f' => self.word("false", Token::False)?,
            b'n' => self.word("null", Token::Null)?,
            _ => return Err(Broken),
        };
        self.after_value();
        Ok(token)
    }

    fn string(&mut self, quote: u16) -> Parsed<()> {
        self.text.clear();
        loop {
            let mut unit = self.bump()?;
            if unit == quote {
                return Ok(());
            }
            if self.strict && unit < 0x20 {
                return Err(Broken);
            }
            if unit == u16::from(b'\\') {
                let escape = self.bump()?;
                unit = match u8::try_from(escape).map_err(|_| Broken)? {
                    b'b' => 0x08,
                    b't' => 0x09,
                    b'n' => 0x0A,
                    b'f' => 0x0C,
                    b'r' => 0x0D,
                    b'"' | b'/' | b'\\' | b'\'' => escape,
                    b'u' => {
                        let mut code = 0;
                        for _ in 0..4 {
                            let digit = char::from_u32(self.bump()?.into())
                                .and_then(|c| c.to_digit(16))
                                .ok_or(Broken)?;
                            code = code * 16 + digit;
                        }
                        u16::try_from(code).map_err(|_| Broken)?
                    }
                    _ => return Err(Broken),
                };
            }
            self.text.push(unit);
        }
    }

    /// Đọc ít nhất một chữ số, trả về số chữ số.
    fn digits(&mut self) -> Parsed<usize> {
        let start = self.pos;
        while is_digit(self.peek()) {
            self.pos += 1;
        }
        match self.pos - start {
            0 => Err(Broken),
            count => Ok(count),
        }
    }

    fn number(&mut self) -> Parsed<Token> {
        let start = self.pos;
        self.eat(b'-');
        let leading_zero = is(self.peek(), b'0');
        let mut count = self.digits()?;
        if leading_zero && count > 1 {
            return Err(Broken);
        }
        let mut token = Token::Int;
        if self.eat(b'.') {
            count += self.digits()?;
            token = Token::Float;
        }
        if self.eat(b'e') || self.eat(b'E') {
            if !self.eat(b'+') {
                self.eat(b'-');
            }
            count += self.digits()?;
            token = Token::Float;
        }
        // Số ở gốc phải được theo sau bởi khoảng trắng
        let glued = self.open.is_empty() && self.peek().is_some_and(|u| !is_space(u));
        if count > MAX_NUMBER_DIGITS || glued {
            return Err(Broken);
        }
        self.text.clear();
        self.text.extend_from_slice(&self.input[start..self.pos]);
        Ok(token)
    }

    fn word(&mut self, word: &str, token: Token) -> Parsed<Token> {
        for expected in word.bytes() {
            if !self.eat(expected) {
                return Err(Broken);
            }
        }
        // `Character.isJavaIdentifierPart` của ký tự liền sau
        let joined = self
            .peek()
            .and_then(|u| char::from_u32(u.into()))
            .is_some_and(|c| {
                c >= '0' && (c.is_alphanumeric() || c == '_' || ('\u{7F}'..='\u{9F}').contains(&c))
            });
        if joined {
            return Err(Broken);
        }
        Ok(token)
    }

    /// Số đặc biệt mà `from_json` nhận: NaN và các dạng vô cực.
    fn special(&mut self) -> Parsed<Token> {
        for word in ["NaN", "Infinity", "+Infinity", "+INF", "-Infinity", "-INF"] {
            let rest = self.input.get(self.pos..).unwrap_or_default();
            let start = rest.iter().copied().take(word.len());
            if start.eq(word.bytes().map(u16::from)) {
                self.word(word, Token::Float)?;
                self.text.clear();
                self.text.extend(word.encode_utf16());
                return Ok(Token::Float);
            }
        }
        Err(Broken)
    }

    /// Vị trí đọc hiện tại tính theo đơn vị UTF-16.
    pub(super) fn position(&self) -> usize {
        self.pos
    }

    /// `skipChildren`: chỉ có tác dụng ở đầu object hoặc mảng.
    pub(super) fn skip_children(&mut self) -> Parsed<()> {
        if !matches!(self.token, Some(Token::StartObject | Token::StartArray)) {
            return Ok(());
        }
        let depth = self.open.len();
        while self.open.len() >= depth {
            self.next()?.ok_or(Broken)?;
        }
        Ok(())
    }
}

struct Level {
    object: bool,
    entries: usize,
    named: bool,
}

/// Bộ ghi JSON gọn, đặt dấu phân cách như `JsonGenerator`.
pub(super) struct Generator {
    pub(super) out: Vec<u16>,
    levels: Vec<Level>,
    roots: usize,
    /// Bộ ghi ra byte UTF-8 viết cặp surrogate thành `\uXXXX`, bộ ghi ra chuỗi thì không.
    escape_surrogates: bool,
}

impl Generator {
    pub(super) fn new(escape_surrogates: bool) -> Self {
        Self {
            out: Vec::new(),
            levels: Vec::new(),
            roots: 0,
            escape_surrogates,
        }
    }

    fn push(&mut self, c: u8) {
        self.out.push(c.into());
    }

    fn before_value(&mut self) -> Parsed<()> {
        let separator = match self.levels.last_mut() {
            Some(level) if level.object => {
                if !level.named {
                    return Err(Broken);
                }
                level.named = false;
                Some(b':')
            }
            Some(level) => {
                level.entries += 1;
                (level.entries > 1).then_some(b',')
            }
            None => {
                self.roots += 1;
                (self.roots > 1).then_some(b' ')
            }
        };
        if let Some(separator) = separator {
            self.push(separator);
        }
        Ok(())
    }

    fn start(&mut self, object: bool) -> Parsed<()> {
        self.before_value()?;
        self.push(if object { b'{' } else { b'[' });
        self.levels.push(Level {
            object,
            entries: 0,
            named: false,
        });
        Ok(())
    }

    fn end(&mut self, object: bool) -> Parsed<()> {
        match self.levels.pop() {
            Some(level) if level.object == object => {
                self.push(if object { b'}' } else { b']' });
                Ok(())
            }
            _ => Err(Broken),
        }
    }

    fn name(&mut self, name: &[u16]) -> Parsed<()> {
        let level = self.levels.last_mut().ok_or(Broken)?;
        if !level.object || level.named {
            return Err(Broken);
        }
        level.entries += 1;
        level.named = true;
        if level.entries > 1 {
            self.push(b',');
        }
        self.quoted(name);
        Ok(())
    }

    fn quoted(&mut self, text: &[u16]) {
        const HEX: &[u8; 16] = b"0123456789ABCDEF";
        self.push(b'"');
        for &unit in text {
            let surrogate = (0xD800..=0xDFFF).contains(&unit);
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
            if let Some(short) = short {
                self.push(b'\\');
                self.push(short);
            } else if unit < 0x20 || (surrogate && self.escape_surrogates) {
                self.push(b'\\');
                self.push(b'u');
                for shift in [12, 8, 4, 0] {
                    self.push(HEX[usize::from((unit >> shift) & 0xF)]);
                }
            } else {
                self.out.push(unit);
            }
        }
        self.push(b'"');
    }

    fn string(&mut self, text: &[u16]) -> Parsed<()> {
        if text.len() > MAX_STRING {
            return Err(Broken);
        }
        self.before_value()?;
        self.quoted(text);
        Ok(())
    }

    /// `writeRaw`: không thêm dấu phân cách và không tính là một giá trị.
    fn raw(&mut self, text: &[u16]) {
        self.out.extend_from_slice(text);
    }

    fn raw_value(&mut self, text: &[u16]) -> Parsed<()> {
        self.before_value()?;
        self.raw(text);
        Ok(())
    }

    fn ascii_value(&mut self, text: &str) -> Parsed<()> {
        self.before_value()?;
        self.out.extend(text.encode_utf16());
        Ok(())
    }
}

/// `Double.toString` của Java 19 trở lên cho số hữu hạn.
pub(crate) fn java_double(value: f64) -> String {
    let sign = if value.is_sign_negative() { "-" } else { "" };
    let magnitude = value.abs();
    let Some((number, scale)) = java_digits(magnitude).filter(|_| magnitude != 0.0) else {
        return format!("{sign}0.0");
    };
    let mut digits = number.unsigned_abs().to_string();
    let mut exponent = digits.len() as i32 - 1 - scale;
    // Chỉ một chữ số thì Java chọn cách viết hai chữ số gần giá trị nhất nếu đọc lại đúng
    if digits.len() == 1 {
        let two = format!("{magnitude:.1e}");
        if two.parse::<f64>() == Ok(magnitude) {
            if let Some((mantissa, power)) = two.split_once('e') {
                digits = mantissa.replace('.', "");
                exponent = power.parse().unwrap_or(exponent);
            }
        }
    }
    let digits = digits.trim_end_matches('0');
    if (1e-3..1e7).contains(&magnitude) {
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

/// `copyCurrentStructure` từ token hiện tại.
pub(super) fn copy(p: &mut Parser, g: &mut Generator) -> Parsed<()> {
    let mut depth = 0usize;
    loop {
        match p.token.ok_or(Broken)? {
            Token::StartObject => {
                g.start(true)?;
                depth += 1;
            }
            Token::StartArray => {
                g.start(false)?;
                depth += 1;
            }
            Token::EndObject => {
                g.end(true)?;
                depth = depth.checked_sub(1).ok_or(Broken)?;
            }
            Token::EndArray => {
                g.end(false)?;
                depth = depth.checked_sub(1).ok_or(Broken)?;
            }
            Token::Name => g.name(&p.text)?,
            Token::Text => g.string(&p.text)?,
            Token::Int if p.text == [u16::from(b'-'), u16::from(b'0')] => g.ascii_value("0")?,
            Token::Int => g.raw_value(&p.text)?,
            Token::Float => {
                let number: f64 = String::from_utf16(&p.text)
                    .ok()
                    .and_then(|text| text.parse().ok())
                    .ok_or(Broken)?;
                if number.is_finite() {
                    g.ascii_value(&java_double(number))?;
                } else {
                    // Jackson ghi số vô hạn thành chuỗi
                    let text = if number.is_nan() {
                        "NaN"
                    } else if number > 0.0 {
                        "Infinity"
                    } else {
                        "-Infinity"
                    };
                    g.string(&text.encode_utf16().collect::<Vec<_>>())?;
                }
            }
            Token::True => g.ascii_value("true")?,
            Token::False => g.ascii_value("false")?,
            Token::Null => g.ascii_value("null")?,
        }
        if depth == 0 {
            return Ok(());
        }
        p.next()?;
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Style {
    Raw,
    Quoted,
    Flatten,
}

/// `evaluatePath`: trả true khi có giá trị khớp đã được ghi.
fn walk(p: &mut Parser, g: &mut Generator, style: Style, path: &[Step]) -> Parsed<bool> {
    use Step::{Index, Key, Named, Subscript, Wildcard};

    let mut dirty = false;
    match (p.token, path) {
        (Some(Token::Text), []) if style == Style::Raw => {
            if p.text.len() > MAX_STRING {
                return Err(Broken);
            }
            g.raw(&p.text);
            Ok(true)
        }
        (Some(Token::StartArray), []) if style == Style::Flatten => {
            while p.next()? != Some(Token::EndArray) {
                dirty |= walk(p, g, style, path)?;
            }
            Ok(dirty)
        }
        (_, []) => {
            copy(p, g)?;
            Ok(true)
        }
        (Some(Token::StartObject), [Key, rest @ ..]) => {
            while p.next()? != Some(Token::EndObject) {
                if dirty {
                    p.skip_children()?;
                } else {
                    dirty = walk(p, g, style, rest)?;
                }
            }
            Ok(dirty)
        }
        (Some(Token::StartArray), [Subscript, Wildcard, Subscript, Wildcard, rest @ ..]) => {
            g.start(false)?;
            while p.next()? != Some(Token::EndArray) {
                dirty |= walk(p, g, Style::Flatten, rest)?;
            }
            g.end(false)?;
            Ok(dirty)
        }
        (Some(Token::StartArray), [Subscript, Wildcard, rest @ ..]) if style != Style::Quoted => {
            let next = if style == Style::Raw {
                Style::Quoted
            } else {
                Style::Flatten
            };
            let mut buffer = Generator::new(false);
            buffer.start(false)?;
            let mut matches = 0usize;
            while p.next()? != Some(Token::EndArray) {
                matches += usize::from(walk(p, &mut buffer, next, rest)?);
            }
            buffer.end(false)?;
            match matches {
                0 => {}
                // Một phần tử khớp thì bỏ cặp ngoặc bao ngoài
                1 => g.raw_value(&buffer.out[1..buffer.out.len() - 1])?,
                _ => g.raw_value(&buffer.out)?,
            }
            Ok(matches > 0)
        }
        (Some(Token::StartArray), [Subscript, Wildcard, rest @ ..]) => {
            g.start(false)?;
            while p.next()? != Some(Token::EndArray) {
                dirty |= walk(p, g, Style::Quoted, rest)?;
            }
            g.end(false)?;
            Ok(dirty)
        }
        (Some(Token::StartArray), [Subscript, Index(index), rest @ ..]) => {
            let style = if matches!(rest, [Subscript, Wildcard, ..]) {
                Style::Quoted
            } else {
                style
            };
            p.next()?;
            let mut left = *index;
            while p.token != Some(Token::EndArray) {
                if left == 0 {
                    dirty = walk(p, g, style, rest)?;
                    while p.next()? != Some(Token::EndArray) {
                        p.skip_children()?;
                    }
                    break;
                }
                p.skip_children()?;
                p.next()?;
                left -= 1;
            }
            Ok(dirty)
        }
        (Some(Token::Name), [Named(name), rest @ ..]) if p.text == *name => {
            if p.next()? == Some(Token::Null) {
                Ok(false)
            } else {
                walk(p, g, style, rest)
            }
        }
        (Some(Token::Name), [Wildcard, rest @ ..]) => {
            p.next()?;
            walk(p, g, style, rest)
        }
        _ => {
            p.skip_children()?;
            Ok(false)
        }
    }
}

/// Đổi sang UTF-16 như `InputStreamReader` của Java.
pub(super) fn decode(bytes: &[u8], out: &mut Vec<u16>) {
    out.clear();
    match std::str::from_utf8(bytes) {
        Ok(text) => out.extend(text.encode_utf16()),
        Err(_) => {
            let mut unit = [0; 2];
            for (c, _) in java_chars(bytes) {
                out.extend_from_slice(c.encode_utf16(&mut unit));
            }
        }
    }
}

/// None khi Spark trả null. Surrogate lẻ ở kết quả làm Jackson báo lỗi nên cũng là null.
fn extract(input: &[u16], path: &[Step]) -> Option<String> {
    let mut parser = Parser::new(input);
    let mut generator = Generator::new(true);
    parser.next().ok()?;
    let matched = walk(&mut parser, &mut generator, Style::Raw, path).ok()?;
    if !matched {
        return None;
    }
    String::from_utf16(&generator.out).ok()
}

#[derive(Debug)]
struct JsonKernel {
    /// None khi đường dẫn sai cú pháp.
    path: Option<Vec<Step>>,
}

impl Kernel for JsonKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("get_json_object thiếu đối số"))?
            .as_binary::<i32>();
        let mut units = Vec::new();
        strings(input.len(), nulls, |row, out| {
            let Some(path) = &self.path else {
                return Ok(false);
            };
            decode(input.value(row), &mut units);
            Ok(match extract(&units, path) {
                Some(value) => {
                    out.extend_from_slice(value.as_bytes());
                    true
                }
                None => false,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn get(json: &str, path: &str) -> Option<String> {
        let input: Vec<u16> = json.encode_utf16().collect();
        extract(&input, &decode_path(path).unwrap())
    }

    fn some(text: &str) -> Option<String> {
        Some(text.to_string())
    }

    #[test]
    fn lay_truong_va_phan_tu() {
        let json = r#"{"a":"b","n":null,"o":{"x" : [1, 2]}}"#;
        assert_eq!(get(json, "KN1:a"), some("b"));
        assert_eq!(get(json, "KN1:n"), None);
        assert_eq!(get(json, "KN1:o"), some(r#"{"x":[1,2]}"#));
        assert_eq!(get(json, "KN1:oKN1:xSI1;"), some("2"));
        assert_eq!(get(json, "KN1:oKN1:xSI2;"), None);
        assert_eq!(get("[null]", "SI0;"), some("null"));
        assert_eq!(get(r#"{"a":null,"a":1,"a":2}"#, "KN1:a"), some("1"));
        assert_eq!(get(r#"{"a":1}"#, "W"), None);
    }

    #[test]
    fn ky_tu_dai_dien() {
        let json = r#"[{"a":"b"},{"a":"c"}]"#;
        assert_eq!(get(json, "SWKN1:a"), some(r#"["b","c"]"#));
        assert_eq!(get(r#"[{"a":"b"}]"#, "SWKN1:a"), some(r#""b""#));
        assert_eq!(get("[]", "SWKN1:a"), None);
        assert_eq!(get("[[1,2],[3]]", "SWSW"), some("[1,2,3]"));
        assert_eq!(get("[]", "SWSW"), None);
    }

    #[test]
    fn so_duoc_viet_lai_nhu_java() {
        assert_eq!(
            get("[1.50,-0,1e5,1E7,1e-5]", ""),
            some("[1.5,0,100000.0,1.0E7,1.0E-5]")
        );
        assert_eq!(get("[-0.0,1e400]", ""), some(r#"[-0.0,"Infinity"]"#));
        assert_eq!(java_double(f64::from_bits(1)), "4.9E-324");
        assert_eq!(java_double(0.001), "0.001");
        assert_eq!(java_double(1234567.5), "1234567.5");
        assert_eq!(
            get("12345678901234567890123", ""),
            some("12345678901234567890123")
        );
    }

    #[test]
    fn chuoi_thoat_va_surrogate() {
        let json = r#"{'a':'x\ny "z"','b':["q\t\u0001/"]}"#;
        assert_eq!(get(json, "KN1:a"), some("x\ny \"z\""));
        assert_eq!(get(json, "KN1:b"), some(r#"["q\t\u0001/"]"#));
        assert_eq!(get(r#"["😀"]"#, ""), some(r#"["\uD83D\uDE00"]"#));
        assert_eq!(get(r#"["😀"]"#, "SI0;"), some("😀"));
        assert_eq!(get(r#""\uD800""#, ""), None);
    }

    #[test]
    fn json_hong_cho_null() {
        for json in [
            "",
            "  ",
            "{",
            r#"{"a":1,}"#,
            r#"{"a":01}"#,
            r#"{"a":1 "b":2}"#,
        ] {
            assert_eq!(get(json, "KN1:a"), None, "{json}");
        }
        assert_eq!(get("12a", ""), None);
        assert_eq!(get("truex", ""), None);
        assert_eq!(get("\u{FEFF}{}", ""), None);
        // Phần sau giá trị gốc không được đọc
        assert_eq!(get(r#"{"a":1} rác"#, "KN1:a"), some("1"));
        assert_eq!(get(&"[".repeat(1001), ""), None);
    }

    #[test]
    fn giai_ma_duong_dan() {
        assert_eq!(
            decode_path("SI12;SW"),
            Some(vec![
                Step::Subscript,
                Step::Index(12),
                Step::Subscript,
                Step::Wildcard,
            ])
        );
        assert_eq!(decode_path("N9:x"), None);
    }
}
