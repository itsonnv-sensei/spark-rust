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

//! `to_number`, `try_to_number` và `to_char` trên DECIMAL, theo `ToNumberParser.scala`.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, PrimitiveArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Decimal128Type};

use super::encoding::{decimal_digit, java_text, strings};
use super::string_more::java_whitespace;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

/// Một phần của cụm chữ số: dãy chữ số hoặc dấu phân cách hàng nghìn.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Item {
    Digits { count: usize, exact: bool },
    Comma,
}

#[derive(Debug, PartialEq)]
enum Token {
    Group(Vec<Item>),
    Point,
    Dollar,
    Sign,
    Minus,
    Open,
    Close,
}

/// Mẫu đã phân tích. JVM chỉ gửi mẫu mà Spark đã kiểm tra hợp lệ.
#[derive(Debug)]
struct Format {
    tokens: Vec<Token>,
    /// Số chữ số trước và sau dấu thập phân.
    before: usize,
    after: usize,
}

/// Gom chữ số và dấu phẩy liền nhau vào cụm đang mở.
fn push_item(tokens: &mut Vec<Token>, item: Item) {
    match tokens.last_mut() {
        Some(Token::Group(items)) => items.push(item),
        _ => tokens.push(Token::Group(vec![item])),
    }
}

impl Format {
    fn parse(format: &str) -> Option<Self> {
        let bytes = format.as_bytes();
        let mut tokens = Vec::new();
        let (mut before, mut after, mut point) = (0usize, 0usize, false);
        let (mut i, mut angled) = (0, false);
        while let Some(&byte) = bytes.get(i) {
            let next = bytes.get(i + 1).copied();
            i += 1;
            match byte {
                b'0' | b'9' => {
                    let start = i - 1;
                    while matches!(bytes.get(i), Some(b'0' | b'9')) {
                        i += 1;
                    }
                    let count = i - start;
                    let exact = byte == b'0' && !point;
                    if point {
                        after += count;
                    } else {
                        before += count;
                    }
                    push_item(&mut tokens, Item::Digits { count, exact });
                }
                b'.' | b'D' => {
                    point = true;
                    tokens.push(Token::Point);
                }
                b',' | b'G' => push_item(&mut tokens, Item::Comma),
                b'$' => tokens.push(Token::Dollar),
                b'S' => tokens.push(Token::Sign),
                b'M' if next == Some(b'I') => {
                    i += 1;
                    tokens.push(Token::Minus);
                }
                b'P' if next == Some(b'R') && !angled => {
                    i += 1;
                    angled = true;
                    tokens.push(Token::Close);
                }
                _ => return None,
            }
        }
        // Dấu mở ngoặc của PR đứng đầu mẫu như Spark
        if angled {
            tokens.insert(0, Token::Open);
        }
        Some(Self {
            tokens,
            before,
            after,
        })
    }

    /// `ToNumberParser.parse`: trả giá trị chưa chia scale, None khi chuỗi không khớp mẫu.
    fn read(&self, input: &[char]) -> Option<i128> {
        let mut digits: Vec<u32> = Vec::new();
        let mut fraction: Vec<u32> = Vec::new();
        let (mut at, mut point) = (0, false);
        let (mut negative, mut opened, mut closed) = (false, false, false);
        let mut sizes = Vec::new();
        for token in &self.tokens {
            let next = input.get(at).copied();
            match token {
                Token::Group(items) => {
                    sizes.clear();
                    let mut count = 0usize;
                    while let Some(&c) = input.get(at) {
                        if java_whitespace(c) {
                        } else if let Some(digit) = decimal_digit(c) {
                            count += 1;
                            if point {
                                fraction.push(digit);
                            } else {
                                digits.push(digit);
                            }
                        } else if c == ',' {
                            sizes.push(count);
                            count = 0;
                        } else {
                            sizes.push(count);
                            break;
                        }
                        at += 1;
                    }
                    if at == input.len() {
                        sizes.push(count);
                    }
                    check_groups(items, &sizes)?;
                }
                Token::Point => {
                    if next == Some('.') {
                        point = true;
                        at += 1;
                    }
                }
                Token::Dollar => match next {
                    Some('$') => at += 1,
                    Some(_) => return None,
                    None => {}
                },
                Token::Sign => match next {
                    Some('+') => at += 1,
                    Some('-') => {
                        negative = !negative;
                        at += 1;
                    }
                    _ => {}
                },
                Token::Minus => {
                    if next == Some('-') {
                        negative = !negative;
                        at += 1;
                    }
                }
                Token::Open => {
                    if next == Some('<') {
                        opened = true;
                        at += 1;
                    }
                }
                Token::Close => {
                    if next == Some('>') {
                        if !opened {
                            return None;
                        }
                        closed = true;
                        negative = !negative;
                        at += 1;
                    }
                }
            }
        }
        if at < input.len() || opened != closed || (digits.is_empty() && fraction.is_empty()) {
            return None;
        }
        let zeros = self.after.checked_sub(fraction.len())?;
        let all = digits
            .into_iter()
            .chain(fraction)
            .chain(std::iter::repeat_n(0, zeros));
        let mut value = 0_i128;
        for digit in all {
            value = value.checked_mul(10)?.checked_add(i128::from(digit))?;
        }
        Some(if negative { -value } else { value })
    }

    /// `ToNumberParser.format` cho số `value` có `scale` chữ số lẻ.
    fn write(&self, value: i128, scale: u32, zero_blank: bool, out: &mut Vec<u8>) {
        let negative = value < 0;
        let (before, after) = self.split(value.unsigned_abs(), scale, zero_blank);
        let mut result = Vec::new();
        let (mut left, mut right) = (before.iter(), after.iter());
        let mut point = false;
        for token in &self.tokens {
            match token {
                Token::Group(items) => {
                    for item in items {
                        match *item {
                            Item::Digits { count, exact } if !point => {
                                for &c in left.by_ref().take(count) {
                                    match c {
                                        b' ' if exact => result.push(b'0'),
                                        b' ' => add_space(&mut result),
                                        c => result.push(c),
                                    }
                                }
                            }
                            Item::Digits { count, .. } => {
                                result.extend(right.by_ref().take(count));
                            }
                            Item::Comma => {
                                if result.last().is_some_and(u8::is_ascii_digit) {
                                    result.push(b',');
                                } else {
                                    add_space(&mut result);
                                }
                            }
                        }
                    }
                }
                Token::Point => {
                    if let Some(last) = result.last_mut().filter(|c| **c == b' ') {
                        *last = b'0';
                    }
                    result.push(b'.');
                    point = true;
                }
                Token::Dollar => result.push(b'$'),
                Token::Sign => {
                    strip_point(&mut result);
                    add_sign(&mut result, if negative { b'-' } else { b'+' });
                }
                Token::Minus => {
                    if negative {
                        strip_point(&mut result);
                        add_sign(&mut result, b'-');
                    } else {
                        result.push(b' ');
                    }
                }
                Token::Open => {
                    if negative {
                        result.push(b'<');
                    }
                }
                Token::Close => {
                    strip_point(&mut result);
                    if negative {
                        add_sign(&mut result, b'>');
                    } else {
                        result.extend_from_slice(b"  ");
                    }
                }
            }
        }
        strip_point(&mut result);
        if matches!(result.as_slice(), b"" | b"+" | b"-") {
            out.push(b'0');
        } else {
            out.extend_from_slice(&result);
        }
    }

    /// Hai phần chữ số đã đệm cho đúng độ rộng của mẫu, tràn thì toàn dấu thăng.
    fn split(&self, value: u128, scale: u32, zero_blank: bool) -> (Vec<u8>, Vec<u8>) {
        // Scale của DECIMAL không quá 38 nên luỹ thừa vừa u128
        let power = 10_u128.pow(scale.min(38));
        let (whole, rest) = (value / power, value % power);
        let mut before = if whole == 0 {
            Vec::new()
        } else {
            whole.to_string().into_bytes()
        };
        let mut after = if scale == 0 {
            Vec::new()
        } else {
            format!("{rest:0width$}", width = scale as usize).into_bytes()
        };
        while after.last() == Some(&b'0') {
            after.pop();
        }
        if !zero_blank
            && before.is_empty()
            && after.is_empty()
            && self.before > 0
            && self.after == 0
        {
            before.push(b'0');
        }
        if self.before < before.len() || self.after < after.len() {
            before = vec![b'#'; self.before];
            after = vec![b'#'; self.after];
        }
        let mut padded = vec![b' '; self.before - before.len()];
        padded.append(&mut before);
        after.resize(self.after, b'0');
        (padded, after)
    }
}

/// So số chữ số của từng nhóm với mẫu, tính từ nhóm bên phải. `sizes` xếp từ trái sang.
fn check_groups(items: &[Item], sizes: &[usize]) -> Option<()> {
    let expected = items.iter().rev().filter_map(|item| match *item {
        Item::Digits { count, exact } => Some((count, exact)),
        Item::Comma => None,
    });
    if sizes.len() > expected.clone().count() {
        return None;
    }
    let mut actual = sizes.iter().rev();
    for (count, exact) in expected {
        let found = actual.next().copied().unwrap_or(0);
        if found > count || (exact && found != count) {
            return None;
        }
    }
    Some(())
}

/// Thêm dấu rồi đẩy nó qua các khoảng trắng đứng trước.
fn add_sign(result: &mut Vec<u8>, sign: u8) {
    result.push(sign);
    let mut i = result.len() - 1;
    while i >= 1 && result[i - 1] == b' ' && result[i] == sign {
        result.swap(i - 1, i);
        i -= 1;
    }
}

/// Thêm khoảng trắng rồi đưa nó ra trước dấu hoặc ngoặc mở.
fn add_space(result: &mut Vec<u8>) {
    result.push(b' ');
    let mut i = result.len() - 1;
    while i >= 1 && matches!(result[i - 1], b'+' | b'-' | b'<') && result[i] == b' ' {
        result.swap(i - 1, i);
        i -= 1;
    }
}

/// Bỏ dấu chấm không có chữ số theo sau.
fn strip_point(result: &mut [u8]) {
    if let Some(i) = result.iter().position(|&c| c == b'.') {
        if result.get(i + 1).is_none_or(|&c| c == b' ') {
            result[i] = b' ';
        }
    }
}

#[derive(Debug)]
struct ParseKernel {
    format: Format,
    data_type: DataType,
    fail: bool,
}

impl Kernel for ParseKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .and_then(|array| array.as_binary_opt::<i32>())
            .ok_or_else(|| EngineError::internal("to_number thiếu đối số chuỗi"))?;
        let mut chars = Vec::new();
        let mut values = Vec::with_capacity(input.len());
        for row in 0..input.len() {
            if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                values.push(None);
                continue;
            }
            chars.clear();
            chars.extend(java_text(input.value(row)).chars());
            let value = self.format.read(&chars);
            if value.is_none() && self.fail {
                return Err(KernelError::Row(row));
            }
            values.push(value);
        }
        let array = PrimitiveArray::<Decimal128Type>::from(values);
        Ok(Arc::new(array.with_data_type(self.data_type.clone())))
    }
}

#[derive(Debug)]
struct FormatKernel {
    format: Format,
    scale: u32,
    zero_blank: bool,
}

impl Kernel for FormatKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .and_then(|array| array.as_primitive_opt::<Decimal128Type>())
            .ok_or_else(|| EngineError::internal("to_char thiếu đối số DECIMAL"))?;
        strings(input.len(), nulls, |row, out| {
            self.format
                .write(input.value(row), self.scale, self.zero_blank, out);
            Ok(true)
        })
    }
}

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Decimal128};

    let format = Format::parse(&call.pattern).ok_or_else(|| call.unsupported())?;
    // Có scale đầu vào là to_char, không có là to_number
    let input_scale = match (call.function, call.arg_types().as_slice(), &call.data_type) {
        (Function::ToNumber, [Binary, Binary], &Decimal128(precision, scale))
            if usize::from(precision) == format.before + format.after
                && usize::try_from(scale) == Ok(format.after)
                && matches!(call.mode, EvalMode::Ansi | EvalMode::Legacy) =>
        {
            None
        }
        (Function::ToChar, [Decimal128(_, scale), Binary], Binary) if *scale >= 0 => {
            Some(u32::from(scale.unsigned_abs()))
        }
        _ => return Err(call.unsupported()),
    };
    if let Some(scale) = input_scale {
        let kernel = FormatKernel {
            format,
            scale,
            zero_blank: call.count == 1,
        };
        return Ok(call.null_intolerant(false, kernel));
    }
    let fail = call.mode == EvalMode::Ansi;
    let kernel = ParseKernel {
        format,
        data_type: call.data_type.clone(),
        fail,
    };
    Ok(call.null_intolerant(fail, kernel))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(format: &str, input: &str) -> Option<i128> {
        let chars: Vec<char> = input.chars().collect();
        Format::parse(format).unwrap().read(&chars)
    }

    fn write(format: &str, value: i128, scale: u32) -> String {
        let mut out = Vec::new();
        Format::parse(format)
            .unwrap()
            .write(value, scale, false, &mut out);
        String::from_utf8(out).unwrap()
    }

    // Giá trị lấy từ ví dụ của ToNumber trong numberFormatExpressions.scala
    #[test]
    fn doc_so_theo_vi_du_cua_spark() {
        assert_eq!(read("999", "454"), Some(454));
        assert_eq!(read("000.00", "454.00"), Some(45400));
        assert_eq!(read("99,999", "12,454"), Some(12454));
        assert_eq!(read("$99.99", "$78.12"), Some(7812));
        assert_eq!(read("99,999.9S", "12,454.8-"), Some(-124548));
    }

    // Theo các nhánh lỗi của ToNumberParser.parse
    #[test]
    fn chuoi_khong_khop_tra_none() {
        assert_eq!(read("000", "45"), None);
        assert_eq!(read("99", "454"), None);
        assert_eq!(read("999", "  "), None);
        assert_eq!(read("99PR", "<12"), None);
        assert_eq!(read("99PR", "<12>"), Some(-12));
    }

    // Giá trị lấy từ ví dụ của to_char trong numberFormatExpressions.scala
    #[test]
    fn viet_so_theo_vi_du_cua_spark() {
        assert_eq!(write("999", 454, 0), "454");
        assert_eq!(write("000D00", 45400, 2), "454.00");
        assert_eq!(write("99G999", 12454, 0), "12,454");
        assert_eq!(write("$99.99", 7812, 2), "$78.12");
        assert_eq!(write("99G999D9S", -124548, 1), "12,454.8-");
    }

    // Theo formatSplitInputBeforeAndAfterDecimalPoint
    #[test]
    fn tran_va_so_khong() {
        assert_eq!(write("99", 1234, 0), "##");
        assert_eq!(write("999", 0, 0), "  0");
    }
}
