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

//! Đọc chuỗi ngày giờ theo mẫu như `DateTimeFormatter` chế độ STRICT mà Spark dùng.
//! Phần không chắc giống Java trả `Unsure` để Spark tính lại.

use crate::expr::string_time::{epoch_day, second_of_day};

pub(super) const SECONDS_PER_DAY: i64 = 86_400;
/// Năm lớn nhất mà `java.time` nhận.
const MAX_YEAR: i64 = 999_999_999;
/// Độ lệch múi giờ lớn nhất mà `java.time` nhận, tính bằng giây.
const MAX_OFFSET: i64 = 18 * 3600;
/// Số lớp ngoặc vuông lồng nhau tối đa, giữ đệ quy nông.
const MAX_DEPTH: usize = 4;

pub(super) const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const HALF_DAYS: [&str; 2] = ["AM", "PM"];

#[derive(Debug, Clone, Copy, PartialEq)]
enum Field {
    Year,
    Month,
    Day,
    /// H, từ 0 tới 23.
    Hour,
    /// k, từ 1 tới 24.
    ClockHour,
    /// K, từ 0 tới 11.
    HalfHour,
    /// h, từ 1 tới 12.
    ClockHalfHour,
    Minute,
    Second,
    HalfDay,
    Nanos,
    Offset,
}

impl Field {
    /// Mỗi nhóm chỉ được xuất hiện một lần, bốn loại giờ chung một nhóm.
    fn group(self) -> u16 {
        match self {
            Self::Year => 1,
            Self::Month => 1 << 1,
            Self::Day => 1 << 2,
            Self::Hour | Self::ClockHour | Self::HalfHour | Self::ClockHalfHour => 1 << 3,
            Self::Minute => 1 << 4,
            Self::Second => 1 << 5,
            Self::HalfDay => 1 << 6,
            Self::Nanos => 1 << 7,
            Self::Offset => 1 << 8,
        }
    }
}

/// Cách viết độ lệch múi giờ của các chữ X, x, Z.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Offset {
    /// Chữ thay cho độ lệch bằng 0.
    pub(super) zero: &'static str,
    /// Phút bằng 0 thì được bỏ.
    pub(super) short: bool,
    pub(super) colon: bool,
    /// Có thêm phần giây khi khác 0.
    pub(super) seconds: bool,
}

impl Offset {
    /// Theo `appendPattern`, `None` khi cụm chữ không phải độ lệch dạng số.
    pub(super) fn new(letter: u8, count: usize) -> Option<Self> {
        let zero = match (letter, count) {
            (b'X', _) | (b'Z', 5) => "Z",
            (b'Z', _) => "+0000",
            (b'x', 1) => "+00",
            (b'x', 2 | 4) => "+0000",
            _ => "+00:00",
        };
        let (short, colon, seconds) = match (letter, count) {
            (b'X' | b'x', 1) => (true, false, false),
            (b'X' | b'x', 2) | (b'Z', 1..=3) => (false, false, false),
            (b'X' | b'x', 3) => (false, true, false),
            (b'X' | b'x', 4) => (false, false, true),
            (b'X' | b'x', 5) | (b'Z', 5) => (false, true, true),
            _ => return None,
        };
        Some(Self {
            zero,
            short,
            colon,
            seconds,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Sign {
    Normal,
    NotNegative,
    ExceedsPad,
}

/// Một trường số theo `appendValue`.
#[derive(Debug, Clone, Copy)]
struct Number {
    field: Field,
    min: usize,
    max: usize,
    sign: Sign,
    /// Mẫu yy đọc hai chữ số rồi cộng 2000.
    reduced: bool,
    /// Số chữ số chừa cho các trường số đứng liền sau.
    reserved: usize,
}

#[derive(Debug)]
enum Token {
    Literal(u8),
    Number(Number),
    /// Phần lẻ giây từ một tới `max` chữ số, `last` khi đứng cuối mẫu.
    Fraction {
        max: usize,
        last: bool,
    },
    /// Tên tháng hoặc AM, PM.
    Name {
        field: Field,
        full: bool,
    },
    Offset(Offset),
    /// Đoạn trong ngoặc vuông.
    Optional(Vec<Token>),
}

/// Một lớp của mẫu, `active` là trường số đang nhận thêm chữ số chừa lại.
#[derive(Default)]
struct Level {
    tokens: Vec<Token>,
    active: Option<usize>,
}

impl Level {
    fn push(&mut self, token: Token) {
        self.active = None;
        self.tokens.push(token);
    }

    /// Ghép trường số liền nhau như `appendValue` của `DateTimeFormatterBuilder`.
    fn push_number(&mut self, number: Number) {
        let position = self.tokens.len();
        let fixed = number.min == number.max && number.sign == Sign::NotNegative;
        let mut joined = false;
        if let Some(Token::Number(base)) = self.active.and_then(|i| self.tokens.get_mut(i)) {
            joined = fixed;
            base.reserved = if fixed { base.reserved + number.max } else { 0 };
        }
        if !joined {
            self.active = Some(position);
        }
        self.tokens.push(Token::Number(number));
    }
}

/// Số lần lặp liên tiếp của byte tại `at`.
pub(super) fn run_length(pattern: &[u8], at: usize) -> usize {
    let first = pattern.get(at);
    pattern
        .iter()
        .skip(at)
        .take_while(|&b| Some(b) == first)
        .count()
}

/// Byte nhận trong nháy đơn khi đọc. Loại i, k, s vì Java khớp chúng với ký tự ngoài ASCII.
fn plain_literal(byte: u8) -> bool {
    (b' '..=b'~').contains(&byte) && !b"iIkKsS'".contains(&byte)
}

/// Chữ trong một đoạn nháy đơn không rỗng và không chứa nháy bên trong.
fn literal(pattern: &[u8], at: usize) -> Option<&[u8]> {
    let body = pattern.get(at + 1..)?;
    let size = body.iter().position(|&b| b == b'\'')?;
    let text = body.get(..size)?;
    let doubled = pattern.get(at + size + 2) == Some(&b'\'');
    let plain = !text.is_empty() && !doubled && text.iter().all(|&b| plain_literal(b));
    plain.then_some(text)
}

/// Trường và phần mẫu của một cụm chữ cái giống nhau, `None` khi để Spark.
fn field_token(letter: u8, count: usize) -> Option<(Field, Token)> {
    let number = |field: Field, min: usize, max: usize, sign: Sign| {
        let number = Number {
            field,
            min,
            max,
            sign,
            reduced: false,
            reserved: 0,
        };
        Some((field, Token::Number(number)))
    };
    // Chữ u không có ở đây vì Spark cấm nó, chữ y được Spark đổi thành u của Java.
    match (letter, count) {
        (b'y', 2) => {
            let number = Number {
                field: Field::Year,
                min: 2,
                max: 2,
                sign: Sign::NotNegative,
                reduced: true,
                reserved: 0,
            };
            Some((Field::Year, Token::Number(number)))
        }
        (b'y', 1 | 3) => number(Field::Year, count, 19, Sign::Normal),
        (b'y', 4..=6) => number(Field::Year, count, 19, Sign::ExceedsPad),
        (b'M', 3 | 4) => {
            let field = Field::Month;
            let full = count == 4;
            Some((field, Token::Name { field, full }))
        }
        (b'a', 1) => {
            let field = Field::HalfDay;
            Some((field, Token::Name { field, full: false }))
        }
        (b'S', 1..=9) => {
            let token = Token::Fraction {
                max: count,
                last: false,
            };
            Some((Field::Nanos, token))
        }
        (b'X', 1..=5) | (b'Z', 1..=3 | 5) => {
            Some((Field::Offset, Token::Offset(Offset::new(letter, count)?)))
        }
        (_, 1 | 2) => {
            let field = match letter {
                b'M' => Field::Month,
                b'd' => Field::Day,
                b'H' => Field::Hour,
                b'k' => Field::ClockHour,
                b'K' => Field::HalfHour,
                b'h' => Field::ClockHalfHour,
                b'm' => Field::Minute,
                b's' => Field::Second,
                _ => return None,
            };
            if count == 1 {
                number(field, 1, 19, Sign::Normal)
            } else {
                number(field, 2, 2, Sign::NotNegative)
            }
        }
        _ => None,
    }
}

/// Đóng đoạn ngoặc vuông trong cùng, đoạn rỗng thì bỏ.
fn close(levels: &mut Vec<Level>) -> Option<()> {
    if levels.len() < 2 {
        return None;
    }
    let inner = levels.pop()?.tokens;
    if !inner.is_empty() {
        levels.last_mut()?.push(Token::Optional(inner));
    }
    Some(())
}

/// Đánh dấu phần lẻ giây đứng cuối mẫu.
fn mark_last(tokens: &mut [Token]) {
    match tokens.last_mut() {
        Some(Token::Fraction { last, .. }) => *last = true,
        Some(Token::Optional(inner)) => mark_last(inner),
        _ => {}
    }
}

/// Giờ địa phương đọc được, `offset` là độ lệch tính bằng giây nếu chuỗi có ghi.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Parts {
    pub(super) local: i64,
    pub(super) nanos: i64,
    pub(super) offset: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Failure {
    /// Spark chắc chắn không đọc được chuỗi.
    Invalid,
    /// Không chắc giống Java nên để Spark tính lại.
    Unsure,
}

#[derive(Debug)]
enum Stop {
    /// Không khớp, đoạn tuỳ chọn được quay lại.
    Mismatch,
    /// Java ném lỗi ngay, không quay lại.
    Fatal,
    Unsure,
}

#[derive(Clone, Copy, Default)]
struct Fields {
    year: Option<i64>,
    month: Option<i64>,
    day: Option<i64>,
    hour: Option<(Field, i64)>,
    minute: Option<i64>,
    second: Option<i64>,
    half_day: Option<i64>,
    nanos: i64,
    offset: Option<i64>,
}

impl Fields {
    fn set(&mut self, field: Field, value: i64) {
        match field {
            Field::Year => self.year = Some(value),
            Field::Month => self.month = Some(value),
            Field::Day => self.day = Some(value),
            Field::Hour | Field::ClockHour | Field::HalfHour | Field::ClockHalfHour => {
                self.hour = Some((field, value));
            }
            Field::Minute => self.minute = Some(value),
            Field::Second => self.second = Some(value),
            Field::HalfDay => self.half_day = Some(value),
            Field::Nanos => self.nanos = value,
            Field::Offset => self.offset = Some(value),
        }
    }
}

/// Đọc một trường số ở chế độ STRICT, trả giá trị và vị trí sau nó.
fn read_number(text: &[u8], mut at: usize, number: &Number) -> Result<(i64, usize), Stop> {
    let sign = match text.get(at) {
        None => return Err(Stop::Mismatch),
        Some(&sign @ (b'+' | b'-')) => Some(sign),
        Some(_) => None,
    };
    match sign {
        Some(b'-') if number.sign == Sign::NotNegative => return Err(Stop::Mismatch),
        Some(b'+') if number.sign != Sign::ExceedsPad => return Err(Stop::Mismatch),
        _ => {}
    }
    at += usize::from(sign.is_some());
    let rest = text.get(at..).unwrap_or_default();
    let available = rest
        .iter()
        .take(number.max + number.reserved)
        .take_while(|b| b.is_ascii_digit())
        .count();
    if available < number.min {
        return Err(Stop::Mismatch);
    }
    // Đọc lại với độ dài đã trừ phần của các trường đứng sau.
    let count = if number.reserved > 0 {
        available.saturating_sub(number.reserved).max(number.min)
    } else {
        available
    };
    // Vượt i64 thì Java bỏ bớt chữ số nên để Spark.
    let value = rest
        .iter()
        .take(count)
        .try_fold(0_i64, |sum, &b| {
            sum.checked_mul(10)
                .and_then(|sum| sum.checked_add(i64::from(b - b'0')))
        })
        .ok_or(Stop::Unsure)?;
    let padded = count <= number.min;
    let value = match sign {
        Some(b'-') if value == 0 => return Err(Stop::Mismatch),
        Some(b'-') => -value,
        // EXCEEDS_PAD chỉ viết dấu cộng khi dài hơn độ rộng tối thiểu.
        Some(_) if padded => return Err(Stop::Mismatch),
        None if number.sign == Sign::ExceedsPad && !padded => return Err(Stop::Mismatch),
        _ => value,
    };
    let value = if number.reduced { 2000 + value } else { value };
    Ok((value, at + count))
}

/// Đọc phần lẻ giây từ một tới `max` chữ số, trả số nano giây và vị trí sau nó.
fn read_fraction(text: &[u8], at: usize, max: usize, last: bool) -> Result<(i64, usize), Stop> {
    let rest = text.get(at..).unwrap_or_default();
    if rest.is_empty() {
        return Err(Stop::Mismatch);
    }
    let count = rest
        .iter()
        .take(max)
        .take_while(|b| b.is_ascii_digit())
        .count();
    if count == 0 {
        // Các bản JDK có thể khác nhau, chỉ chắc lỗi khi không còn phần mẫu đứng sau.
        return Err(if last { Stop::Mismatch } else { Stop::Unsure });
    }
    // Đệm đủ chín chữ số.
    let nanos = rest
        .iter()
        .take(count)
        .map(|&b| i64::from(b - b'0'))
        .chain(std::iter::repeat(0))
        .take(9)
        .fold(0, |sum, digit| sum * 10 + digit);
    Ok((nanos, at + count))
}

/// Tên tháng hoặc AM, PM theo `Locale.US`, không phân biệt hoa thường.
fn read_name(text: &[u8], at: usize, field: Field, full: bool) -> Option<(i64, usize)> {
    let (names, first) = if field == Field::Month {
        (&MONTHS[..], 1)
    } else {
        (&HALF_DAYS[..], 0)
    };
    let rest = text.get(at..)?;
    names.iter().zip(first..).find_map(|(name, value)| {
        let length = if full { name.len() } else { name.len().min(3) };
        let expected = name.as_bytes().get(..length)?;
        rest.get(..length)?
            .eq_ignore_ascii_case(expected)
            .then_some((value, at + length))
    })
}

/// Đúng hai chữ số và không quá 59.
fn two_digits(text: &[u8], at: usize) -> Option<i64> {
    match text.get(at..at + 2)? {
        [a @ b'0'..=b'9', b @ b'0'..=b'9'] => {
            let value = i64::from(a - b'0') * 10 + i64::from(b - b'0');
            (value <= 59).then_some(value)
        }
        _ => None,
    }
}

/// Phần phút hoặc giây của độ lệch, có thể phải đứng sau dấu hai chấm.
fn offset_part(text: &[u8], at: usize, colon: bool) -> Option<i64> {
    if !colon {
        return two_digits(text, at);
    }
    (text.get(at) == Some(&b':'))
        .then(|| two_digits(text, at + 1))
        .flatten()
}

/// Đọc độ lệch múi giờ như `OffsetIdPrinterParser` chế độ STRICT, trả số giây.
fn read_offset(text: &[u8], at: usize, offset: &Offset) -> Result<(i64, usize), Stop> {
    let rest = text.get(at..).unwrap_or_default();
    let zero = offset.zero.as_bytes();
    if rest
        .get(..zero.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(zero))
    {
        return Ok((0, at + zero.len()));
    }
    let sign = match rest.first() {
        Some(b'+') => 1,
        Some(b'-') => -1,
        _ => return Err(Stop::Mismatch),
    };
    let hours = two_digits(rest, 1).ok_or(Stop::Mismatch)?;
    let width = 2 + usize::from(offset.colon);
    let (minutes, mut used) = match offset_part(rest, 3, offset.colon) {
        Some(minutes) => (minutes, 3 + width),
        None if offset.short => (0, 3),
        None => return Err(Stop::Mismatch),
    };
    let part = offset
        .seconds
        .then(|| offset_part(rest, used, offset.colon))
        .flatten();
    if part.is_some() {
        used += width;
    }
    if hours > 23 {
        return Err(Stop::Fatal);
    }
    let total = hours * 3600 + minutes * 60 + part.unwrap_or(0);
    Ok((sign * total, at + used))
}

fn match_tokens(
    tokens: &[Token],
    text: &[u8],
    at: &mut usize,
    fields: &mut Fields,
) -> Result<(), Stop> {
    for token in tokens {
        match token {
            Token::Literal(expected) => {
                if !text
                    .get(*at)
                    .is_some_and(|b| b.eq_ignore_ascii_case(expected))
                {
                    return Err(Stop::Mismatch);
                }
                *at += 1;
            }
            Token::Number(number) => {
                let (value, next) = read_number(text, *at, number)?;
                fields.set(number.field, value);
                *at = next;
            }
            Token::Fraction { max, last } => {
                let (nanos, next) = read_fraction(text, *at, *max, *last)?;
                fields.set(Field::Nanos, nanos);
                *at = next;
            }
            Token::Name { field, full } => {
                let (value, next) = read_name(text, *at, *field, *full).ok_or(Stop::Mismatch)?;
                fields.set(*field, value);
                *at = next;
            }
            Token::Offset(offset) => {
                let (value, next) = read_offset(text, *at, offset)?;
                fields.set(Field::Offset, value);
                *at = next;
            }
            Token::Optional(inner) => {
                let before = (*at, *fields);
                match match_tokens(inner, text, at, fields) {
                    // Đoạn tuỳ chọn không khớp thì trả lại vị trí và các trường.
                    Err(Stop::Mismatch) => (*at, *fields) = before,
                    other => other?,
                }
            }
        }
    }
    Ok(())
}

/// Giờ trong ngày theo cách `TimestampFormatter.toLocalTime` ghép giờ và AM, PM.
fn hour_of_day(fields: &Fields) -> Result<i64, Failure> {
    let half = fields.half_day.unwrap_or(0) * 12;
    let Some((field, value)) = fields.hour else {
        // Có AM, PM mà đoạn tuỳ chọn chứa giờ bị bỏ thì để Spark.
        return if fields.half_day.is_some() {
            Err(Failure::Unsure)
        } else {
            Ok(0)
        };
    };
    let range = match field {
        Field::ClockHour => 1..=24,
        Field::HalfHour => 0..=11,
        Field::ClockHalfHour => 1..=12,
        _ => 0..=23,
    };
    if !range.contains(&value) {
        return Err(Failure::Invalid);
    }
    Ok(match field {
        Field::ClockHour => value % 24,
        Field::HalfHour => value + half,
        Field::ClockHalfHour => value % 12 + half,
        _ => value,
    })
}

/// Ghép các trường thành giờ địa phương như `ResolverStyle.STRICT`.
fn resolve(fields: &Fields) -> Result<Parts, Failure> {
    let year = fields.year.unwrap_or(1970);
    if !(-MAX_YEAR..=MAX_YEAR).contains(&year) {
        return Err(Failure::Invalid);
    }
    let hour = hour_of_day(fields)?;
    let minute = fields.minute.unwrap_or(0);
    let time = second_of_day(hour, minute, fields.second.unwrap_or(0)).ok_or(Failure::Invalid)?;
    let month = fields.month.unwrap_or(1);
    let days = epoch_day(year, month, fields.day.unwrap_or(1)).ok_or(Failure::Invalid)?;
    if fields
        .offset
        .is_some_and(|offset| offset.abs() > MAX_OFFSET)
    {
        return Err(Failure::Unsure);
    }
    Ok(Parts {
        local: days * SECONDS_PER_DAY + time,
        nanos: fields.nanos,
        offset: fields.offset,
    })
}

/// Mẫu đọc đã dựng sẵn.
#[derive(Debug)]
pub(super) struct Pattern {
    tokens: Vec<Token>,
    /// Có tên hoặc độ lệch nên Java có thể gập chữ ngoài ASCII về chữ ASCII.
    folds: bool,
}

impl Pattern {
    /// `None` khi mẫu nằm ngoài phần hỗ trợ đọc.
    pub(super) fn new(pattern: &[u8]) -> Option<Self> {
        let mut levels = vec![Level::default()];
        let mut groups = 0_u16;
        let mut half_hour = false;
        let mut folds = false;
        let mut at = 0;
        while let Some(&first) = pattern.get(at) {
            match first {
                b'\'' => {
                    let text = literal(pattern, at)?;
                    let level = levels.last_mut()?;
                    text.iter().for_each(|&b| level.push(Token::Literal(b)));
                    at += text.len() + 2;
                }
                b'[' => {
                    if levels.len() > MAX_DEPTH {
                        return None;
                    }
                    levels.last_mut()?.active = None;
                    levels.push(Level::default());
                    at += 1;
                }
                b']' => {
                    close(&mut levels)?;
                    at += 1;
                }
                b'-' | b'.' | b':' | b'/' | b' ' | b'_' | b',' => {
                    levels.last_mut()?.push(Token::Literal(first));
                    at += 1;
                }
                _ => {
                    let count = run_length(pattern, at);
                    let (field, token) = field_token(first, count)?;
                    if groups & field.group() != 0 {
                        return None;
                    }
                    groups |= field.group();
                    half_hour |= matches!(field, Field::HalfHour | Field::ClockHalfHour);
                    folds |= matches!(token, Token::Name { .. } | Token::Offset(_));
                    let level = levels.last_mut()?;
                    match token {
                        Token::Number(number) => level.push_number(number),
                        // Một chữ S là trường số nên sẽ nhập vào trường đứng trước, để Spark.
                        Token::Fraction { max: 1, .. } if level.active.is_some() => return None,
                        other => level.push(other),
                    }
                    at += count;
                }
            }
        }
        // Đoạn mở chưa đóng được đóng ở cuối mẫu.
        while levels.len() > 1 {
            close(&mut levels)?;
        }
        let mut tokens = levels.pop()?.tokens;
        // AM, PM chỉ chắc khi đi cùng giờ 12, và mẫu phải có trường ngoài múi giờ.
        let lone_half_day = groups & Field::HalfDay.group() != 0 && !half_hour;
        if lone_half_day || groups & !Field::Offset.group() == 0 {
            return None;
        }
        mark_last(&mut tokens);
        Some(Self { tokens, folds })
    }

    /// Mẫu đọc TIME: giờ, phút, giây hai chữ số và phần lẻ đứng cuối sau `ss.`.
    pub(super) fn is_plain_time(&self) -> bool {
        self.tokens
            .iter()
            .enumerate()
            .all(|(i, token)| match token {
                Token::Literal(_) => true,
                Token::Number(n) => {
                    matches!(n.field, Field::Hour | Field::Minute | Field::Second) && n.min == 2
                }
                Token::Fraction { last, .. } => *last && self.follows_second(i),
                Token::Name { .. } | Token::Offset(_) | Token::Optional(_) => false,
            })
    }

    fn follows_second(&self, at: usize) -> bool {
        at.checked_sub(2)
            .and_then(|from| self.tokens.get(from..at))
            .is_some_and(|before| {
                matches!(
                    before,
                    [Token::Number(n), Token::Literal(b'.')] if n.field == Field::Second
                )
            })
    }

    /// Đọc cả chuỗi theo mẫu, trường thiếu lấy theo 1970-01-01 00:00:00.
    pub(super) fn read(&self, text: &[u8]) -> Result<Parts, Failure> {
        if self.folds && !text.is_ascii() {
            return Err(Failure::Unsure);
        }
        let mut at = 0;
        let mut fields = Fields::default();
        match_tokens(&self.tokens, text, &mut at, &mut fields).map_err(|stop| match stop {
            Stop::Unsure => Failure::Unsure,
            Stop::Mismatch | Stop::Fatal => Failure::Invalid,
        })?;
        if at != text.len() {
            return Err(Failure::Invalid);
        }
        resolve(&fields)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // 2020-01-02 là ngày thứ 18263.
    const DAY: i64 = 18_263 * SECONDS_PER_DAY;

    fn read(pattern: &str, text: &str) -> Result<Parts, Failure> {
        Pattern::new(pattern.as_bytes())
            .unwrap()
            .read(text.as_bytes())
    }

    fn local(pattern: &str, text: &str) -> Option<i64> {
        read(pattern, text).ok().map(|parts| parts.local)
    }

    fn date(year: i64, month: i64, day: i64) -> i64 {
        epoch_day(year, month, day).unwrap() * SECONDS_PER_DAY
    }

    #[test]
    fn truong_so_lien_nhau() {
        assert_eq!(local("yyyyMMdd", "20200102"), Some(DAY));
        assert_eq!(
            local("yyyyMMddHHmmss", "20200102030405"),
            Some(DAY + 11_045)
        );
        assert_eq!(local("MMddyyyy", "01022020"), Some(DAY));
        assert_eq!(local("ddMMyyyy", "02012020"), Some(DAY));
        assert_eq!(local("dd/MM/yyyy", "02/01/2020"), Some(DAY));
        assert_eq!(read("yyyyMMdd", "2020012"), Err(Failure::Invalid));
        // Năm bốn chữ số ăn lấn sang phần lẻ nên Spark không đọc được.
        let greedy = read("yyyyMMddHHmmssSSS", "20200102030405123");
        assert_eq!(greedy, Err(Failure::Invalid));
        let short = read("yyMMddHHmmssSSS", "200102030405123").unwrap();
        assert_eq!((short.local, short.nanos), (DAY + 11_045, 123_000_000));
    }

    // Theo datetime-parsing.sql.out.
    #[test]
    fn nam_theo_so_chu_y() {
        for (pattern, text, year) in [
            ("y", "1", 1),
            ("y", "009999", 9999),
            ("yy", "00", 2000),
            ("yy", "99", 2099),
            ("yyy", "001", 1),
            ("yyy", "009999", 9999),
            ("yyyy", "0001", 1),
            ("yyyyy", "00001", 1),
            ("yyyyyy", "009999", 9999),
        ] {
            let expected = Some(date(year, 1, 1));
            assert_eq!(local(pattern, text), expected, "{pattern} {text}");
        }
        assert_eq!(read("yyyy", "009999"), Err(Failure::Invalid));
        assert_eq!(read("y", "9999999999999999999"), Err(Failure::Unsure));
    }

    #[test]
    fn truong_do_rong_thay_doi_va_ten() {
        assert_eq!(local("M/d/yyyy", "1/2/2020"), Some(DAY));
        assert_eq!(local("M/d/yyyy", "12/31/2020"), Some(date(2020, 12, 31)));
        assert_eq!(read("M/d/yyyy", "1/2/20"), Err(Failure::Invalid));
        assert_eq!(local("H:mm", "3:04"), Some(11_040));
        assert_eq!(local("Hmm", "304"), Some(11_040));
        assert_eq!(local("Hmm", "1304"), Some(47_040));
        // Theo TimestampFormatterSuite.
        let found = local("yyyy MMM dd hh:mm:ss a", "2009 Mar 20 11:30:01 am");
        assert_eq!(found, Some(date(2009, 3, 20) + 41_401));
        let named = local("MMMM d, yyyy", "september 5, 2021");
        assert_eq!(named, Some(date(2021, 9, 5)));
        assert_eq!(local("h:mm a", "12:05 AM"), Some(300));
        assert_eq!(local("h:mm a", "12:05 pm"), Some(43_500));
        assert_eq!(read("h:mm a", "13:05 PM"), Err(Failure::Invalid));
        assert_eq!(read("MMM", "Sept"), Err(Failure::Invalid));
        assert_eq!(read("MMM yyyy", "é 2020"), Err(Failure::Unsure));
    }

    #[test]
    fn doan_tuy_chon() {
        let pattern = "yyyy-MM-dd[ HH:mm[:ss]]";
        assert_eq!(local(pattern, "2020-01-02"), Some(DAY));
        assert_eq!(local(pattern, "2020-01-02 03:04"), Some(DAY + 11_040));
        assert_eq!(local(pattern, "2020-01-02 03:04:05"), Some(DAY + 11_045));
        for text in ["2020-01-02 03", "2020-01-02 03:04:5"] {
            assert_eq!(read(pattern, text), Err(Failure::Invalid), "{text}");
        }
        let open = local("yyyy-MM-dd[ HH", "2020-01-02 03");
        assert_eq!(open, Some(DAY + 10_800));
    }

    #[test]
    fn do_lech_mui_gio() {
        for (pattern, text, offset) in [
            ("HHXXX", "01+07:00", 25_200),
            ("HHXXX", "01z", 0),
            ("HHX", "01+0730", 27_000),
            ("HHX", "01-08", -28_800),
            ("HHXX", "01-0800", -28_800),
            ("HHZ", "01+0000", 0),
            ("HHZZZZZ", "01-07:52:58", -28_378),
        ] {
            let parts = read(pattern, text).unwrap();
            assert_eq!(parts.offset, Some(offset), "{pattern} {text}");
            assert_eq!(parts.local, 3600, "{pattern} {text}");
        }
        for (pattern, text) in [
            ("HHXXX", "01+0700"),
            ("HHX", "01+07:30"),
            ("HHXXX", "01+24:00"),
            ("HHXXX", "01"),
        ] {
            assert_eq!(
                read(pattern, text),
                Err(Failure::Invalid),
                "{pattern} {text}"
            );
        }
        assert_eq!(read("HHXXX", "01+19:00"), Err(Failure::Unsure));
    }

    // Theo createBuilderWithVarLengthSecondFraction: từ một tới đủ số chữ S.
    #[test]
    fn phan_le_giay_va_chu_trong_nhay() {
        let pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS";
        for (digits, nanos) in [("5", 500_000_000), ("05", 50_000_000), ("123", 123_000_000)] {
            let text = format!("2020-01-02T03:04:05.{digits}");
            let parts = read(pattern, &text).unwrap();
            assert_eq!((parts.local, parts.nanos), (DAY + 11_045, nanos));
        }
        assert_eq!(local(pattern, "2020-01-02t03:04:05.1"), Some(DAY + 11_045));
        for text in ["2020-01-02T03:04:05.1234", "2020-01-02T03:04:05."] {
            assert_eq!(read(pattern, text), Err(Failure::Invalid), "{text}");
        }
        assert_eq!(read("ss.SSS'Z'", "05.Z"), Err(Failure::Unsure));
        assert_eq!(read("ss.SSS", "05.x"), Err(Failure::Invalid));
        assert_eq!(read("ss[.SSS]", "05.x"), Err(Failure::Invalid));
    }

    #[test]
    fn mau_doc_ngoai_pham_vi() {
        for pattern in [
            "",
            "-",
            "[]",
            "XXX",
            "yyyy]",
            "[[[[[ss]]]]]",
            "MM MM",
            "hh HH",
            "a",
            "HH a",
            "MMMMM",
            "ddd",
            "yyyyyyy",
            "uuuu",
            "E",
            "Q",
            "G",
            "D",
            "z",
            "VV",
            "ZZZZ",
            "x",
            "O",
            "HHS",
            "yyyy''MM",
            "yyyy'is'MM",
            "yyyy'T",
            "{yyyy}",
        ] {
            assert!(Pattern::new(pattern.as_bytes()).is_none(), "{pattern}");
        }
    }

    #[test]
    fn mau_doc_time() {
        let plain = |pattern: &str| Pattern::new(pattern.as_bytes()).unwrap().is_plain_time();
        for pattern in ["HH:mm:ss.SSSSSS", "HH.mm.ss.SSSSSS", "HHmm"] {
            assert!(plain(pattern), "{pattern}");
        }
        for pattern in ["yyyy HH", "H:mm", "HH[:mm]", "ss.SSS:mm", "hh:mm a"] {
            assert!(!plain(pattern), "{pattern}");
        }
    }
}
