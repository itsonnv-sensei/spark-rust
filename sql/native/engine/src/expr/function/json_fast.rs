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

//! Đường nhanh đọc một bản ghi JSON thẳng từ byte UTF-8. Gặp điều gì không thông thường thì trả
//! None để bộ đọc đầy đủ ở `json_record` làm lại, nên kết quả luôn giống bộ đọc đó.

use super::json::MAX_STRING;
use super::json_record::{parse_date, parse_timestamp, Cell, Member, Node};
use crate::expr::string_cast::parse_decimal;

const MAX_DEPTH: usize = 32;
/// Số và tên dài hơn mức này phải xét tới các giới hạn của Jackson.
const MAX_SHORT: usize = 300;

struct Reader<'a> {
    text: &'a [u8],
    at: usize,
    /// Trường lặp lại phải để bộ đọc đầy đủ xét khi có bộ lọc sớm.
    filtered: bool,
    /// STRING chỉ nhận chuỗi, giá trị khác để bộ đọc đầy đủ viết lại.
    strings_only: bool,
}

/// Giá trị vừa gặp. Object và mảng chỉ mới đọc dấu mở ngoặc.
enum Token<'a> {
    Null,
    True,
    False,
    Int(&'a str),
    Float(&'a str),
    Text(&'a [u8]),
    Object,
    Array,
}

/// Đọc dòng gồm đúng một object vào `row`, vốn có một ô cho mỗi trường.
pub(super) fn read(
    line: &[u8],
    members: &[Member],
    filtered: bool,
    row: &mut [Cell],
) -> Option<()> {
    let reader = Reader {
        text: line,
        at: 0,
        filtered,
        strings_only: false,
    };
    reader.record(members, row)
}

/// Như `read` cho `from_json`.
pub(super) fn read_strict(line: &[u8], members: &[Member], row: &mut [Cell]) -> Option<()> {
    let reader = Reader {
        text: line,
        at: 0,
        filtered: false,
        strings_only: true,
    };
    reader.record(members, row)
}

impl Reader<'_> {
    /// Cả dòng là đúng một object và đúng UTF-8.
    fn record(mut self, members: &[Member], row: &mut [Cell]) -> Option<()> {
        self.skip_space();
        self.expect(b'{')?;
        self.object(members, 0, row)?;
        self.skip_space();
        (self.at == self.text.len() && std::str::from_utf8(self.text).is_ok()).then_some(())
    }
}

/// Các trường thường đứng đúng thứ tự của schema nên thử `expected` trước.
fn find(members: &[Member], name: &[u8], expected: usize) -> Option<usize> {
    let guess = members
        .get(expected)
        .is_some_and(|m| m.first && m.text == name);
    if guess {
        return Some(expected);
    }
    members.iter().position(|m| m.text == name)
}

impl<'a> Reader<'a> {
    fn bump(&mut self) -> Option<u8> {
        let byte = *self.text.get(self.at)?;
        self.at += 1;
        Some(byte)
    }

    fn expect(&mut self, byte: u8) -> Option<()> {
        (self.bump()? == byte).then_some(())
    }

    fn eat(&mut self, byte: u8) -> bool {
        let found = self.text.get(self.at) == Some(&byte);
        self.at += usize::from(found);
        found
    }

    fn skip_space(&mut self) {
        while let Some(b' ' | b'\t' | b'\n' | b'\r') = self.text.get(self.at) {
            self.at += 1;
        }
    }

    /// Dấu ngăn sau một phần tử: true khi còn phần tử nữa, false khi gặp `close`.
    fn more(&mut self, close: u8) -> Option<bool> {
        self.skip_space();
        match self.bump()? {
            b',' => {
                self.skip_space();
                Some(true)
            }
            byte if byte == close => Some(false),
            _ => None,
        }
    }

    /// Phần còn lại của chuỗi sau dấu nháy mở, không có ký tự thoát hay điều khiển.
    fn string(&mut self) -> Option<&'a [u8]> {
        let text = self.text;
        let start = self.at;
        loop {
            match *text.get(self.at)? {
                b'"' => break,
                b'\\' | 0..=0x1F => return None,
                _ => self.at += 1,
            }
        }
        let value = text.get(start..self.at)?;
        self.at += 1;
        Some(value)
    }

    fn name(&mut self) -> Option<&'a [u8]> {
        self.expect(b'"')?;
        let name = self.string().filter(|n| n.len() <= MAX_SHORT)?;
        self.skip_space();
        self.expect(b':')?;
        self.skip_space();
        Some(name)
    }

    fn digits(&mut self) -> Option<()> {
        let start = self.at;
        while self.text.get(self.at).is_some_and(u8::is_ascii_digit) {
            self.at += 1;
        }
        (self.at > start).then_some(())
    }

    fn number(&mut self) -> Option<Token<'a>> {
        let start = self.at;
        self.eat(b'-');
        // Số 0 ở đầu không được đi trước chữ số khác, `delimited` sẽ loại
        if !self.eat(b'0') {
            self.digits()?;
        }
        let mut float = false;
        if self.eat(b'.') {
            self.digits()?;
            float = true;
        }
        if self.eat(b'e') || self.eat(b'E') {
            if !self.eat(b'+') {
                self.eat(b'-');
            }
            self.digits()?;
            float = true;
        }
        self.delimited()?;
        let text = std::str::from_utf8(self.text.get(start..self.at)?).ok()?;
        if text.len() > MAX_SHORT {
            return None;
        }
        Some(if float {
            Token::Float(text)
        } else {
            Token::Int(text)
        })
    }

    /// Ký tự liền sau số và từ khoá phải là dấu ngăn hoặc khoảng trắng.
    fn delimited(&self) -> Option<()> {
        let next = self.text.get(self.at)?;
        matches!(next, b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r').then_some(())
    }

    fn word(&mut self, word: &[u8], token: Token<'a>) -> Option<Token<'a>> {
        self.text.get(self.at..)?.starts_with(word).then_some(())?;
        self.at += word.len();
        self.delimited()?;
        Some(token)
    }

    fn token(&mut self) -> Option<Token<'a>> {
        match self.text.get(self.at)? {
            b'"' => {
                self.at += 1;
                self.string().map(Token::Text)
            }
            b'{' => {
                self.at += 1;
                Some(Token::Object)
            }
            b'[' => {
                self.at += 1;
                Some(Token::Array)
            }
            b'-' | b'0'..=b'9' => self.number(),
            b't' => self.word(b"true", Token::True),
            b'f' => self.word(b"false", Token::False),
            b'n' => self.word(b"null", Token::Null),
            _ => None,
        }
    }

    /// Các trường của object đã mở ngoặc, `row` nhận giá trị theo thứ tự `members`.
    fn object(&mut self, members: &[Member], depth: usize, row: &mut [Cell]) -> Option<()> {
        row.fill(Cell::Null);
        let mut seen = vec![false; if self.filtered { members.len() } else { 0 }];
        let mut expected = 0;
        self.skip_space();
        if self.eat(b'}') {
            return Some(());
        }
        loop {
            let name = self.name()?;
            if let Some(index) = find(members, name, expected) {
                if let Some(seen) = seen.get_mut(index) {
                    if std::mem::replace(seen, true) {
                        return None;
                    }
                }
                expected = index + 1;
                *row.get_mut(index)? = self.value(&members.get(index)?.node, depth)?;
            } else {
                self.skip(depth)?;
            }
            if !self.more(b'}')? {
                return Some(());
            }
        }
    }

    /// Bỏ qua một giá trị nhưng vẫn kiểm tra cú pháp.
    fn skip(&mut self, depth: usize) -> Option<()> {
        let token = self.token()?;
        self.skip_rest(&token, depth)
    }

    /// Phần còn lại của giá trị bắt đầu bằng `token`.
    fn skip_rest(&mut self, token: &Token, depth: usize) -> Option<()> {
        let (object, close) = match token {
            Token::Object => (true, b'}'),
            Token::Array => (false, b']'),
            _ => return Some(()),
        };
        if depth >= MAX_DEPTH {
            return None;
        }
        self.skip_space();
        if self.eat(close) {
            return Some(());
        }
        loop {
            if object {
                self.name()?;
            }
            self.skip(depth + 1)?;
            if !self.more(close)? {
                return Some(());
            }
        }
    }

    fn value(&mut self, node: &Node, depth: usize) -> Option<Cell> {
        if depth >= MAX_DEPTH {
            return None;
        }
        let start = self.at;
        let token = self.token()?;
        Some(match (node, token) {
            (_, Token::Null) => Cell::Null,
            (Node::Text, Token::Text(text)) if text.len() <= MAX_STRING => {
                Cell::Bytes(text.to_vec())
            }
            (Node::Text, Token::Text(_)) => return None,
            // STRING nhận giá trị khác bằng đúng đoạn byte gốc
            (Node::Text, token) if !self.strings_only => {
                self.skip_rest(&token, depth)?;
                Cell::Bytes(self.text.get(start..self.at)?.to_vec())
            }
            (Node::Boolean, Token::True) => Cell::Boolean(true),
            (Node::Boolean, Token::False) => Cell::Boolean(false),
            (Node::Integer(low, high), Token::Int(text)) => {
                let value: i64 = text.parse().ok()?;
                Cell::Int(Some(value).filter(|v| v >= low && v <= high)?)
            }
            (Node::Double, Token::Float(text)) => Cell::Double(text.parse().ok()?),
            (Node::Double, Token::Int(text)) => {
                let value: f64 = text.parse().ok()?;
                // Token số nguyên không có -0.0
                Cell::Double(if value == 0.0 { 0.0 } else { value })
            }
            (Node::Decimal(precision, scale), Token::Int(text) | Token::Float(text)) => {
                Cell::Decimal(parse_decimal(text.as_bytes())?.unscaled(*precision, *scale)?)
            }
            (Node::Date, Token::Text(text)) => Cell::Int(parse_date(text)?),
            (Node::Timestamp(zoned), Token::Text(text)) => {
                Cell::Int(parse_timestamp(text, *zoned)?)
            }
            (Node::Timestamp(true), Token::Int(text)) => {
                Cell::Int(text.parse::<i64>().ok()?.wrapping_mul(1_000_000))
            }
            (Node::Struct(members), Token::Object) => {
                let mut row = vec![Cell::Null; members.len()];
                self.object(members, depth + 1, &mut row)?;
                Cell::Struct(row)
            }
            (Node::List(element), Token::Array) => Cell::List(self.list(element, depth + 1)?),
            (Node::Map(value), Token::Object) => Cell::Map(self.map(value, depth + 1)?),
            _ => return None,
        })
    }

    fn list(&mut self, element: &Node, depth: usize) -> Option<Vec<Cell>> {
        let mut cells = Vec::new();
        self.skip_space();
        if self.eat(b']') {
            return Some(cells);
        }
        loop {
            cells.push(self.value(element, depth)?);
            if !self.more(b']')? {
                return Some(cells);
            }
        }
    }

    fn map(&mut self, value: &Node, depth: usize) -> Option<Vec<(Vec<u8>, Cell)>> {
        let mut pairs = Vec::new();
        self.skip_space();
        if self.eat(b'}') {
            return Some(pairs);
        }
        loop {
            let name = self.name()?.to_vec();
            pairs.push((name, self.value(value, depth)?));
            if !self.more(b'}')? {
                return Some(pairs);
            }
        }
    }
}
