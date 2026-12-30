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

//! CAST từ STRING sang BOOLEAN, số, DECIMAL và DATE, theo `Cast.scala` của Spark.
//!
//! Chuỗi không hợp lệ thì ANSI báo lỗi, LEGACY và TRY trả null. Riêng số nguyên, TRY chạy bộ đọc
//! của ANSI (không nhận phần lẻ), còn số thực, DECIMAL và DATE thì TRY chạy bộ đọc của LEGACY.

use std::ops::Neg;
use std::str::FromStr;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, PrimitiveArray, RecordBatch};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::datatypes::{
    i256, ArrowPrimitiveType, DataType, Date32Type, Decimal128Type, Float32Type, Float64Type,
    Int16Type, Int32Type, Int64Type, Int8Type,
};

use super::decimal::fit;
use super::{ExprRef, SparkExpr};
use crate::error::{EngineError, Result};
use crate::proto::EvalMode;

/// Số chữ số có nghĩa cần giữ: 38 chữ số của kết quả và một chữ số để làm tròn.
const HEAD: usize = 39;

/// Mã của chữ số 0 trong các bảng chữ số ngoài ASCII thuộc BMP, như `Character.isDigit`.
const DIGIT_ZEROS: [u32; 36] = [
    0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6, 0x0D66,
    0x0DE6, 0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90,
    0x1B50, 0x1BB0, 0x1C40, 0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10,
];

#[derive(Debug)]
struct StringCast {
    id: u32,
    mode: EvalMode,
    data_type: DataType,
    child: ExprRef,
}

pub(super) fn cast(id: u32, to: DataType, mode: EvalMode, child: ExprRef) -> Result<ExprRef> {
    let target = match to {
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Date32 => true,
        DataType::Decimal128(precision, scale) => {
            (1..=38).contains(&precision) && scale >= 0 && scale.unsigned_abs() <= precision
        }
        _ => false,
    };
    if !target || mode == EvalMode::Unspecified || child.data_type() != &DataType::Binary {
        return Err(EngineError::internal(format!(
            "không hỗ trợ CAST {} sang {to} ở chế độ {mode:?}",
            child.data_type()
        )));
    }
    Ok(Arc::new(StringCast {
        id,
        mode,
        data_type: to,
        child,
    }))
}

impl StringCast {
    /// Đọc từng dòng khác null. `parse` trả None khi chuỗi không hợp lệ.
    fn parse<T: Copy + Default>(
        &self,
        child: &ArrayRef,
        parse: impl Fn(&[u8]) -> Option<T>,
    ) -> Result<(Vec<T>, NullBuffer)> {
        let input = child.as_binary::<i32>();
        let mut values = Vec::with_capacity(input.len());
        let mut valid = Vec::with_capacity(input.len());
        for (row, text) in input.iter().enumerate() {
            let value = text.and_then(&parse);
            if value.is_none() && text.is_some() && self.mode == EvalMode::Ansi {
                return Err(EngineError::at_row(self.id, row, &[child]));
            }
            valid.push(value.is_some());
            values.push(value.unwrap_or_default());
        }
        Ok((values, NullBuffer::from(valid)))
    }

    fn primitive<T: ArrowPrimitiveType>(
        &self,
        child: &ArrayRef,
        parse: impl Fn(&[u8]) -> Option<T::Native>,
    ) -> Result<PrimitiveArray<T>> {
        let (values, nulls) = self.parse(child, parse)?;
        Ok(PrimitiveArray::new(values.into(), Some(nulls)))
    }

    fn integer<T>(&self, child: &ArrayRef) -> Result<ArrayRef>
    where
        T: ArrowPrimitiveType,
        T::Native: TryFrom<i64>,
    {
        let fraction = self.mode == EvalMode::Legacy;
        let array = self.primitive::<T>(child, |text| {
            parse_integer(text, fraction).and_then(|v| T::Native::try_from(v).ok())
        })?;
        Ok(Arc::new(array))
    }
}

impl SparkExpr for StringCast {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.mode == EvalMode::Ansi || self.child.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let child = self.child.evaluate(batch)?;
        let array: ArrayRef = match self.data_type {
            DataType::Boolean => {
                let (values, nulls) = self.parse(&child, parse_boolean)?;
                let values = BooleanBuffer::from(values);
                Arc::new(BooleanArray::new(values, Some(nulls)))
            }
            DataType::Int8 => self.integer::<Int8Type>(&child)?,
            DataType::Int16 => self.integer::<Int16Type>(&child)?,
            DataType::Int32 => self.integer::<Int32Type>(&child)?,
            DataType::Int64 => self.integer::<Int64Type>(&child)?,
            DataType::Float32 => {
                Arc::new(self.primitive::<Float32Type>(&child, parse_float::<f32>)?)
            }
            DataType::Float64 => {
                Arc::new(self.primitive::<Float64Type>(&child, parse_float::<f64>)?)
            }
            DataType::Date32 => Arc::new(self.primitive::<Date32Type>(&child, parse_date)?),
            DataType::Decimal128(precision, scale) => {
                let array = self.primitive::<Decimal128Type>(&child, |text| {
                    parse_decimal(text).and_then(|number| number.unscaled(precision, scale))
                })?;
                Arc::new(array.with_precision_and_scale(precision, scale)?)
            }
            ref other => {
                return Err(EngineError::internal(format!(
                    "không hỗ trợ CAST STRING sang {other}"
                )))
            }
        };
        Ok(array)
    }
}

fn trim_with(bytes: &[u8], blank: impl Fn(u8) -> bool) -> &[u8] {
    let Some(start) = bytes.iter().position(|&b| !blank(b)) else {
        return &[];
    };
    let end = bytes
        .iter()
        .rposition(|&b| !blank(b))
        .map_or(start, |last| last + 1);
    bytes.get(start..end).unwrap_or_default()
}

/// `UTF8String.trimAll`: khoảng trắng và ký tự điều khiển ASCII, gồm cả DEL.
fn trim_blank(bytes: &[u8]) -> &[u8] {
    trim_with(bytes, |b| b <= b' ' || b == 0x7F)
}

/// `String.trim` của Java: không bỏ DEL.
fn trim_java(bytes: &[u8]) -> &[u8] {
    trim_with(bytes, |b| b <= b' ')
}

fn split_sign(text: &[u8]) -> (bool, &[u8]) {
    match text {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        _ => (false, text),
    }
}

/// `StringUtils.isTrueString` và `isFalseString`.
fn parse_boolean(bytes: &[u8]) -> Option<bool> {
    let text = trim_blank(bytes);
    let any = |words: [&str; 5]| {
        words
            .iter()
            .any(|word| text.eq_ignore_ascii_case(word.as_bytes()))
    };
    if any(["t", "true", "y", "yes", "1"]) {
        Some(true)
    } else {
        any(["f", "false", "n", "no", "0"]).then_some(false)
    }
}

/// `UTF8String.toLong`. Khi `fraction`, nhận thêm phần lẻ rồi bỏ đi, nên "." cho ra 0.
fn parse_integer(bytes: &[u8], fraction: bool) -> Option<i64> {
    let (negative, digits) = split_sign(trim_blank(bytes));
    if digits.is_empty() {
        return None;
    }
    let mut parts = digits.splitn(if fraction { 2 } else { 1 }, |&b| b == b'.');
    let whole = parts.next()?;
    if !parts
        .next()
        .unwrap_or_default()
        .iter()
        .all(u8::is_ascii_digit)
    {
        return None;
    }
    // Cộng dồn ở phía âm để đọc được giá trị nhỏ nhất.
    let value = whole.iter().try_fold(0_i64, |sum, &b| {
        if !b.is_ascii_digit() {
            return None;
        }
        sum.checked_mul(10)?.checked_sub(i64::from(b - b'0'))
    })?;
    if negative {
        Some(value)
    } else {
        value.checked_neg()
    }
}

trait JavaFloat: Copy + Default + FromStr + Neg<Output = Self> {
    const NAN: Self;
    const INFINITY: Self;
    /// Số bit của phần định trị, gồm cả bit ẩn.
    const PRECISION: u32;
    const MAX_EXPONENT: i64;
    fn from_raw(bits: u64) -> Self;
}

impl JavaFloat for f32 {
    const NAN: Self = f32::NAN;
    const INFINITY: Self = f32::INFINITY;
    const PRECISION: u32 = f32::MANTISSA_DIGITS;
    const MAX_EXPONENT: i64 = 127;

    fn from_raw(bits: u64) -> Self {
        f32::from_bits(bits as u32)
    }
}

impl JavaFloat for f64 {
    const NAN: Self = f64::NAN;
    const INFINITY: Self = f64::INFINITY;
    const PRECISION: u32 = f64::MANTISSA_DIGITS;
    const MAX_EXPONENT: i64 = 1023;

    fn from_raw(bits: u64) -> Self {
        f64::from_bits(bits)
    }
}

/// `Float.parseFloat` hoặc `Double.parseDouble`, rồi tới `processFloatingPointSpecialLiterals`.
fn parse_float<T: JavaFloat>(bytes: &[u8]) -> Option<T> {
    let text = trim_java(bytes);
    java_float(text).or_else(|| special_float(text))
}

/// Đúng tập chuỗi mà `FloatingDecimal` của Java nhận, phân biệt hoa thường ở NaN và Infinity.
fn java_float<T: JavaFloat>(text: &[u8]) -> Option<T> {
    let (negative, body) = split_sign(text);
    let value = match body {
        b"NaN" => return Some(T::NAN),
        b"Infinity" => T::INFINITY,
        [b'0', b'x' | b'X', hex @ ..] => hex_float(hex)?,
        _ => decimal_float(body)?,
    };
    Some(if negative { -value } else { value })
}

fn special_float<T: JavaFloat>(text: &[u8]) -> Option<T> {
    let is = |word: &str| text.eq_ignore_ascii_case(word.as_bytes());
    if ["inf", "+inf", "infinity", "+infinity"]
        .iter()
        .any(|word| is(word))
    {
        Some(T::INFINITY)
    } else if is("-inf") || is("-infinity") {
        Some(-T::INFINITY)
    } else {
        is("nan").then_some(T::NAN)
    }
}

/// Bỏ một hậu tố kiểu `f` hoặc `d` của Java.
fn strip_suffix(text: &[u8]) -> &[u8] {
    match text {
        [head @ .., b'f' | b'F' | b'd' | b'D'] => head,
        _ => text,
    }
}

/// Kiểm tra cú pháp của Java rồi để Rust làm tròn đúng một lần.
fn decimal_float<T: JavaFloat>(body: &[u8]) -> Option<T> {
    let number = strip_suffix(body);
    let mut parts = number.splitn(2, |&b| b == b'e' || b == b'E');
    let mantissa = parts.next()?;
    if let Some(exponent) = parts.next() {
        let (_, digits) = split_sign(exponent);
        if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
            return None;
        }
    }
    let mut parts = mantissa.splitn(2, |&b| b == b'.');
    let whole = parts.next()?;
    let fraction = parts.next().unwrap_or_default();
    let digits = whole.iter().chain(fraction);
    if (whole.is_empty() && fraction.is_empty()) || !digits.copied().all(|b| b.is_ascii_digit()) {
        return None;
    }
    std::str::from_utf8(number).ok()?.parse().ok()
}

/// Phần sau `0x` của số thực hệ 16, bắt buộc có số mũ `p`.
fn hex_float<T: JavaFloat>(text: &[u8]) -> Option<T> {
    let mut parts = strip_suffix(text).splitn(2, |&b| b == b'p' || b == b'P');
    let significand = parts.next()?;
    let exponent = parts.next()?;
    let (mut mantissa, mut shift, mut sticky) = (0_u64, 0_i64, false);
    let (mut point, mut any) = (false, false);
    for &byte in significand {
        if byte == b'.' && !point {
            point = true;
            continue;
        }
        let digit = char::from(byte).to_digit(16)?;
        any = true;
        if mantissa >> 60 == 0 {
            mantissa = mantissa * 16 + u64::from(digit);
            if point {
                shift -= 4;
            }
        } else {
            sticky |= digit != 0;
            if !point {
                shift += 4;
            }
        }
    }
    let (negative, digits) = split_sign(exponent);
    if !any || digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    // Số mũ quá lớn được chặn ở mức vẫn đủ để ra vô cực hoặc 0.
    let power = digits.iter().fold(0_i64, |sum, &d| {
        (sum * 10 + i64::from(d - b'0')).min(1 << 40)
    });
    let power = if negative { -power } else { power };
    Some(round_binary(mantissa, shift + power, sticky))
}

/// Làm tròn `mantissa * 2^exponent` về số chẵn gần nhất, `sticky` báo còn bit khác 0 đã bỏ.
fn round_binary<T: JavaFloat>(mantissa: u64, exponent: i64, sticky: bool) -> T {
    if mantissa == 0 {
        return T::default();
    }
    let bias = T::MAX_EXPONENT;
    let top = exponent + i64::from(63 - mantissa.leading_zeros());
    if top > bias {
        return T::INFINITY;
    }
    let width = i64::from(T::PRECISION - 1);
    // Số mũ của bit thấp nhất được giữ, số dưới chuẩn dừng ở số mũ nhỏ nhất.
    let low = top.max(1 - bias) - width;
    let drop = low - exponent;
    let kept = if drop <= 0 {
        mantissa << drop.unsigned_abs()
    } else if drop > 64 {
        0
    } else {
        let wide = u128::from(mantissa);
        let half = 1_u128 << (drop - 1);
        let rest = wide & ((1_u128 << drop) - 1);
        let quotient = (wide >> drop) as u64;
        let up = rest > half || (rest == half && (sticky || quotient & 1 == 1));
        quotient + u64::from(up)
    };
    // Bit ẩn trong `kept` cộng thêm 1 vào số mũ, kể cả khi làm tròn lên tràn sang vô cực.
    let biased = (low + width + bias - 1) as u64;
    T::from_raw((biased << width) + kept)
}

/// `Double.parseDouble` của Java, gồm cả bước `String.trim`.
pub(crate) fn java_parse_double(bytes: &[u8]) -> Option<f64> {
    java_float(trim_java(bytes))
}

/// `Float.parseFloat` của Java, gồm cả bước `String.trim`.
pub(crate) fn java_parse_float(bytes: &[u8]) -> Option<f32> {
    java_float(trim_java(bytes))
}

/// `new BigDecimal(s)` rồi đổi về precision và scale, None khi sai hoặc tràn.
pub(crate) fn java_decimal(bytes: &[u8], precision: u8, scale: i8) -> Option<i128> {
    parse_decimal(bytes)?.unscaled(precision, scale)
}

/// `SparkDateTimeUtils.stringToDate`.
fn parse_date(bytes: &[u8]) -> Option<i32> {
    let (negative, body) = split_sign(trim_blank(bytes));
    let end = body.iter().position(|&b| b == b' ' || b == b'T');
    let date = match end {
        Some(end) => body.get(..end)?,
        None => body,
    };
    let number = |field: &[u8], min: usize, max: usize| {
        if !(min..=max).contains(&field.len()) {
            return None;
        }
        field.iter().try_fold(0_i64, |sum, &b| {
            b.is_ascii_digit().then(|| sum * 10 + i64::from(b - b'0'))
        })
    };
    let mut fields = date.split(|&b| b == b'-');
    let year = number(fields.next()?, 4, 7)?;
    let month = fields.next();
    let day = fields.next();
    // Phần giờ phía sau chỉ được phép khi đã đủ năm, tháng, ngày.
    if fields.next().is_some() || (end.is_some() && day.is_none()) {
        return None;
    }
    let month = match month {
        Some(field) => number(field, 1, 2)?,
        None => 1,
    };
    let day = match day {
        Some(field) => number(field, 1, 2)?,
        None => 1,
    };
    days_from_civil(if negative { -year } else { year }, month, day)
}

/// Số ngày từ 1970-01-01 theo lịch Gregorian kéo dài, None khi ngày sai hoặc vượt i32.
fn days_from_civil(year: i64, month: i64, day: i64) -> Option<i32> {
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
    // Năm bắt đầu từ tháng 3 để ngày nhuận nằm cuối năm.
    let march_year = year - i64::from(month <= 2);
    let era = march_year.div_euclid(400);
    let year_of_era = march_year.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    i32::try_from(era * 146_097 + day_of_era - 719_468).ok()
}

/// Một `java.math.BigDecimal` chỉ giữ những gì cần để đổi scale.
pub(super) struct Parsed {
    negative: bool,
    /// Các chữ số có nghĩa đầu tiên, phần còn thiếu là 0.
    head: [u8; HEAD],
    /// Tổng số chữ số có nghĩa, bằng 0 khi giá trị là 0.
    count: usize,
    scale: i32,
}

impl Parsed {
    /// Làm tròn HALF_UP về `scale`, None khi không đủ `precision`.
    pub(super) fn unscaled(&self, precision: u8, scale: i8) -> Option<i128> {
        if self.count == 0 {
            return Some(0);
        }
        let integral = i64::try_from(self.count).ok()? - i64::from(self.scale);
        let keep = integral + i64::from(scale);
        if integral > 38 || keep > 38 {
            return None;
        }
        // Giá trị nhỏ hơn một phần mười đơn vị thì làm tròn thành 0.
        let Ok(keep) = usize::try_from(keep) else {
            return Some(0);
        };
        let mut value = self
            .head
            .iter()
            .take(keep)
            .fold(0_i128, |sum, &d| sum * 10 + i128::from(d));
        if self.head.get(keep).is_some_and(|&d| d >= 5) {
            value += 1;
        }
        let value = if self.negative { -value } else { value };
        fit(i256::from_i128(value), precision)
    }
}

fn decimal_digit(c: char) -> Option<u8> {
    let digit = c.to_digit(10).or_else(|| {
        let code = u32::from(c);
        DIGIT_ZEROS
            .iter()
            .find_map(|&zero| code.checked_sub(zero).filter(|&d| d < 10))
    })?;
    u8::try_from(digit).ok()
}

/// Số mũ của `BigDecimal(String)`: tối đa 10 chữ số có nghĩa và nằm trong miền int.
fn parse_exponent(text: &str) -> Option<i64> {
    let (negative, digits) = match text.as_bytes().first() {
        Some(b'-') => (true, text.get(1..)?),
        Some(b'+') => (false, text.get(1..)?),
        _ => (false, text),
    };
    if digits.is_empty() {
        return None;
    }
    let (mut value, mut significant) = (0_i64, 0);
    for c in digits.chars() {
        let digit = decimal_digit(c)?;
        if significant > 0 || digit != 0 {
            significant += 1;
            if significant > 10 {
                return None;
            }
            value = value * 10 + i64::from(digit);
        }
    }
    let value = if negative { -value } else { value };
    i32::try_from(value).ok().map(i64::from)
}

/// Cú pháp của `new BigDecimal(str.trim())`, nhận cả chữ số ngoài ASCII.
pub(super) fn parse_decimal(bytes: &[u8]) -> Option<Parsed> {
    let (negative, body) = split_sign(trim_java(bytes));
    // Byte sai UTF-8 thành ký tự thay thế ở Java, cũng không phải chữ số.
    let mut chars = std::str::from_utf8(body).ok()?.chars();
    let mut head = [0; HEAD];
    let (mut count, mut fraction, mut exponent) = (0_usize, 0_i64, 0_i64);
    let (mut point, mut any) = (false, false);
    while let Some(c) = chars.next() {
        match c {
            '.' if !point => point = true,
            'e' | 'E' => {
                exponent = parse_exponent(chars.as_str())?;
                break;
            }
            _ => {
                let digit = decimal_digit(c)?;
                any = true;
                fraction += i64::from(point);
                if count > 0 || digit != 0 {
                    if let Some(slot) = head.get_mut(count) {
                        *slot = digit;
                    }
                    count += 1;
                }
            }
        }
    }
    if !any {
        return None;
    }
    let scale = i32::try_from(fraction - exponent).ok()?;
    Some(Parsed {
        negative,
        head,
        count,
        scale,
    })
}

#[cfg(test)]
mod tests {
    use arrow::array::BinaryArray;

    use super::*;

    use EvalMode::{Ansi, Legacy, Try};

    #[derive(Debug)]
    struct Input;

    impl SparkExpr for Input {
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

    fn strings(values: &[Option<&[u8]>]) -> ArrayRef {
        Arc::new(BinaryArray::from(values.to_vec()))
    }

    fn run(mode: EvalMode, input: &ArrayRef, to: DataType) -> Result<ArrayRef> {
        let batch = RecordBatch::try_from_iter([("c0", Arc::clone(input))]).unwrap();
        cast(7, to, mode, Arc::new(Input))?.evaluate(&batch)
    }

    fn one<T: ArrowPrimitiveType>(mode: EvalMode, text: &str, to: DataType) -> Option<T::Native> {
        let input = strings(&[Some(text.as_bytes())]);
        let result = run(mode, &input, to).unwrap();
        // Gán ra biến để bộ lặp được huỷ trước `result`.
        let value = result.as_primitive::<T>().iter().next().unwrap();
        value
    }

    #[test]
    fn so_nguyen_theo_utf8string() {
        let long = |mode, text| one::<Int64Type>(mode, text, DataType::Int64);
        for mode in [Legacy, Try] {
            assert_eq!(long(mode, "\u{7f} 12\t\n"), Some(12));
            assert_eq!(long(mode, "-9223372036854775808"), Some(i64::MIN));
            for bad in ["", "  ", "+", "-", "1 2", "9223372036854775808", "1e3", "١"] {
                assert_eq!(long(mode, bad), None, "{bad:?}");
            }
        }
        assert_eq!(long(Legacy, "-1.9"), Some(-1));
        assert_eq!(long(Legacy, "."), Some(0));
        assert_eq!(long(Legacy, "-."), Some(0));
        assert_eq!(long(Legacy, "1.x"), None);
        assert_eq!(long(Try, "1.9"), None);
        assert_eq!(long(Try, "."), None);
        let byte = |text| one::<Int8Type>(Legacy, text, DataType::Int8);
        assert_eq!(byte("-128"), Some(-128));
        assert_eq!(byte("128"), None);
    }

    #[test]
    fn boolean_nhan_dung_tap_chuoi() {
        let input = strings(&[
            Some(b" TrUe ".as_slice()),
            Some(b"y"),
            Some(b"0"),
            Some(b"No\x7f"),
            Some(b"on"),
            None,
        ]);
        let wanted = [Some(true), Some(true), Some(false), Some(false), None, None];
        for mode in [Legacy, Try] {
            let result = run(mode, &input, DataType::Boolean).unwrap();
            let actual: Vec<_> = result.as_boolean().iter().collect();
            assert_eq!(actual, wanted);
        }
    }

    #[test]
    fn so_thuc_theo_java() {
        let double = |text| one::<Float64Type>(Legacy, text, DataType::Float64).map(f64::to_bits);
        let same = |text, value: f64| assert_eq!(double(text), Some(value.to_bits()), "{text:?}");
        same(" 1.5 ", 1.5);
        same("-0.0", -0.0);
        same("+.5e1d", 5.0);
        same("5.F", 5.0);
        same("1e999999999999", f64::INFINITY);
        same("-Infinity", f64::NEG_INFINITY);
        same(" -INF ", f64::NEG_INFINITY);
        same("nAn", f64::NAN);
        same("-NaN", f64::NAN);
        same("0x1.8p1", 3.0);
        same("-0X.8P1d", -1.0);
        same("0x0p99999999999", 0.0);
        same("0x1p-1074", f64::from_bits(1));
        same("0x1p-1075", 0.0);
        same("0x1.0000000000000000001p-1075", f64::from_bits(1));
        same("0x1.fffffffffffffp1023", f64::MAX);
        same("0x1.fffffffffffff8p1023", f64::INFINITY);
        for bad in [
            "",
            ".",
            "e1",
            "1e",
            "1e+",
            "1_0",
            "1.2.3",
            "--1",
            "1 f",
            "1ff",
            "-nan",
            "NaNf",
            "Infinityd",
            "infinit",
            "0x1",
            "0x.p1",
            "0x1p",
            "\u{7f}1",
        ] {
            assert_eq!(double(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn float_lam_tron_dung_mot_lan() {
        let float = |text| one::<Float32Type>(Legacy, text, DataType::Float32).map(f32::to_bits);
        assert_eq!(float("1.00000017881393432617187499"), Some(0x3f80_0001));
        assert_eq!(float("0x1.000002ffffffffffffp0"), Some(0x3f80_0001));
        assert_eq!(float("0x1.000003p0"), Some(0x3f80_0002));
        assert_eq!(float("0x1p128"), Some(f32::INFINITY.to_bits()));
        assert_eq!(float("0x1p-149"), Some(1));
    }

    #[test]
    fn ngay_theo_string_to_date() {
        let date = |text| one::<Date32Type>(Legacy, text, DataType::Date32);
        assert_eq!(date("1970-01-01"), Some(0));
        assert_eq!(date(" 2020-2-29 "), Some(18_321));
        assert_eq!(date("+2020"), Some(18_262));
        assert_eq!(date("2020-01"), Some(18_262));
        assert_eq!(date("2020-01-01T25:99"), Some(18_262));
        assert_eq!(date("2020-01-01 bất kỳ"), Some(18_262));
        assert_eq!(date("0000-01-01"), Some(-719_528));
        for bad in [
            "",
            "-",
            "20",
            "2019-02-29",
            "2020-13-01",
            "2020-1-001",
            "2020-01-",
            "2020-01 x",
            "2020T",
            "2020-01-01-",
            "9999999-01-01",
            "12345678",
        ] {
            assert_eq!(date(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn decimal_theo_big_decimal() {
        let to = DataType::Decimal128(10, 2);
        for mode in [Legacy, Try] {
            let value = |text| one::<Decimal128Type>(mode, text, to.clone());
            assert_eq!(value("1.005"), Some(101));
            assert_eq!(value("-1.005"), Some(-101));
            assert_eq!(value("0.005"), Some(1));
            assert_eq!(
                value("0.0049999999999999999999999999999999999999999"),
                Some(0)
            );
            assert_eq!(value(" 1e2 "), Some(10_000));
            assert_eq!(value("+.5E+1"), Some(500));
            assert_eq!(value("0e999999999"), Some(0));
            assert_eq!(value("1e-2147483647"), Some(0));
            assert_eq!(value("\u{661}\u{662}"), Some(1200));
            assert_eq!(value("99999999.994"), Some(9_999_999_999));
            for bad in [
                "99999999.995",
                "1e39",
                "1e2147483648",
                "1e-2147483648",
                "",
                ".",
                "e1",
                "1e",
                "1..2",
                "1d",
                "NaN",
                "Infinity",
                "0x1",
                "1\u{7f}",
            ] {
                assert_eq!(value(bad), None, "{bad:?}");
            }
        }
        let wide = DataType::Decimal128(38, 0);
        let nines = "9".repeat(38);
        let value = |text: &str| one::<Decimal128Type>(Legacy, text, wide.clone());
        assert_eq!(value(&nines), Some(10_i128.pow(38) - 1));
        assert_eq!(value(&format!("{nines}.5")), None);
    }

    #[test]
    fn ansi_bao_loi_dong_dau_tien_va_bo_qua_null() {
        let input = strings(&[None, Some(b"1".as_slice()), Some(b"\xff"), Some(b"x")]);
        for to in [
            DataType::Boolean,
            DataType::Int32,
            DataType::Float64,
            DataType::Decimal128(10, 2),
            DataType::Date32,
        ] {
            let row = if to == DataType::Date32 { 1 } else { 2 };
            let error = run(Ansi, &input, to.clone()).unwrap_err();
            assert_eq!(error, EngineError::at_row(7, row, &[&input]), "{to}");
            let legacy = run(Legacy, &input, to).unwrap();
            assert!(legacy.is_null(0) && legacy.is_null(2) && legacy.is_null(3));
        }
    }

    #[test]
    fn mang_da_cat_va_mang_rong() {
        let input = strings(&[Some(b"x".as_slice()), Some(b"2"), None]);
        let sliced = input.slice(1, 2);
        let result = run(Ansi, &sliced, DataType::Int32).unwrap();
        let actual: Vec<_> = result.as_primitive::<Int32Type>().iter().collect();
        assert_eq!(actual, [Some(2), None]);
        let empty = input.slice(0, 0);
        assert_eq!(run(Ansi, &empty, DataType::Date32).unwrap().len(), 0);
    }
}
