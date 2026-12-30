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

//! CAST có DECIMAL ở ít nhất một phía, theo `Cast.scala` và `Decimal.scala` của Spark.

use std::fmt::Write as _;
use std::io::{self, Write};
use std::str::FromStr;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, PrimitiveArray, PrimitiveBuilder, RecordBatch,
};
use arrow::buffer::BooleanBuffer;
use arrow::datatypes::{
    i256, ArrowPrimitiveType, DataType, Decimal128Type, Float32Type, Float64Type, Int16Type,
    Int32Type, Int64Type, Int8Type,
};

use super::cast::strings;
use super::decimal::fit;
use super::{ExprRef, SparkExpr};
use crate::error::{EngineError, Result};
use crate::proto::EvalMode;

/// Kết quả đổi một dòng khác null.
enum Outcome<T> {
    Value(T),
    Null,
    Overflow,
}

/// Đổi scale và làm tròn HALF_UP một lần như `changePrecision`, trả None khi tràn.
fn rescale(value: i128, from: i32, precision: u8, scale: u8) -> Option<i128> {
    let shift = i32::from(scale) - from;
    let power = 10_i128.checked_pow(shift.unsigned_abs());
    let result = match power {
        _ if value == 0 => 0,
        // Tích vượt i128 thì chắc chắn vượt 10^38.
        Some(power) if shift >= 0 => value.checked_mul(power)?,
        None if shift >= 0 => return None,
        Some(power) => {
            // Luỹ thừa của 10 lớn hơn 1 là số chẵn nên nửa của nó đúng tuyệt đối.
            let away = (value % power).unsigned_abs() >= power.unsigned_abs() / 2;
            value / power + if away { value.signum() } else { 0 }
        }
        // Bỏ hơn 38 chữ số thì mọi giá trị i128 đều dưới nửa đơn vị.
        None => 0,
    };
    fit(i256::from_i128(result), precision)
}

fn outcome(value: Option<i128>) -> Outcome<i128> {
    value.map_or(Outcome::Overflow, Outcome::Value)
}

/// Đọc dạng `-d.ddde-x` thành số nguyên các chữ số và scale tương ứng.
fn scientific(text: &str) -> (i128, i32) {
    let (mantissa, exponent) = text.split_once('e').unwrap_or((text, "0"));
    let (mut digits, mut fraction, mut after_point) = (0_i128, 0, false);
    for byte in mantissa.bytes() {
        match byte {
            b'0'..=b'9' => {
                digits = digits * 10 + i128::from(byte - b'0');
                fraction += i32::from(after_point);
            }
            b'.' => after_point = true,
            _ => {}
        }
    }
    if mantissa.starts_with('-') {
        digits = -digits;
    }
    (digits, fraction - exponent.parse::<i32>().unwrap_or(0))
}

/// Chữ số và scale của `Double.toString`, là cách Spark đổi số thực sang DECIMAL.
pub(super) fn java_digits(value: f64) -> Option<(i128, i32)> {
    if !value.is_finite() {
        return None;
    }
    // Hai bên cùng viết ngắn nhất. Java thêm chữ số chỉ ở số gần 0, vốn làm tròn thành 0.
    let (digits, scale) = scientific(&format!("{value:e}"));
    Some((ties_to_even(value, digits, scale), scale))
}

/// Giá trị nằm đúng giữa hai cách viết ngắn nhất thì Java chọn chữ số chẵn, Rust thì không.
fn ties_to_even(value: f64, digits: i128, scale: i32) -> i128 {
    // Chỉ cách viết từ 16 chữ số mới có hai ứng viên cách đều.
    if digits % 2 == 0 || digits.unsigned_abs() < 1_000_000_000_000_000 {
        return digits;
    }
    let length = digits.unsigned_abs().ilog10() as usize + 1;
    // In đủ 41 chữ số để biết giá trị nhị phân có đúng là điểm giữa hay không.
    let exact = format!("{:.40e}", value.abs());
    let mantissa = exact.split('e').next().unwrap_or_default();
    let mut rest = mantissa.bytes().filter(u8::is_ascii_digit);
    let lower = rest
        .by_ref()
        .take(length)
        .fold(0_i128, |sum, d| sum * 10 + i128::from(d - b'0'));
    if rest.next() != Some(b'5') || rest.any(|d| d != b'0') {
        return digits;
    }
    let even = (lower + lower % 2) * digits.signum();
    // Ở mốc luỹ thừa của 2, ứng viên phía dưới có thể không đọc lại đúng giá trị.
    if format!("{even}e{}", -scale).parse::<f64>() == Ok(value) {
        even
    } else {
        digits
    }
}

/// Đổi số thực đúng một lần làm tròn như `BigDecimal.floatValue` và `doubleValue`.
trait FromDecimal: FromStr {
    /// Kết quả khi cả `value` và `power` đổi sang số thực không mất chữ số nào.
    fn exact(value: i128, scale: u32, power: i128) -> Option<Self>;
}

impl FromDecimal for f32 {
    fn exact(value: i128, scale: u32, power: i128) -> Option<Self> {
        (value.unsigned_abs() <= 1 << 24 && scale <= 10).then(|| value as f32 / power as f32)
    }
}

impl FromDecimal for f64 {
    fn exact(value: i128, scale: u32, power: i128) -> Option<Self> {
        (value.unsigned_abs() <= 1 << 53 && scale <= 22).then(|| value as f64 / power as f64)
    }
}

/// Cắt bit cao như `Long.toByte` và `Long.toInt` của Java.
trait Wrap: TryFrom<i128> {
    fn wrap(value: i128) -> Self;
}

macro_rules! wrap {
    ($($target:ty),*) => {$(
        impl Wrap for $target {
            fn wrap(value: i128) -> Self {
                value as $target
            }
        }
    )*};
}

wrap!(i8, i16, i32, i64);

/// `BigDecimal.toPlainString` khi `plain`, ngược lại là `BigDecimal.toString`.
pub(super) fn write_decimal(
    out: &mut impl Write,
    value: i128,
    scale: u32,
    plain: bool,
) -> io::Result<()> {
    let sign = if value < 0 { "-" } else { "" };
    let magnitude = value.unsigned_abs();
    // Số chữ số trừ 1.
    let last = magnitude.checked_ilog10().unwrap_or(0);
    // Java chuyển sang số mũ khi số mũ đã hiệu chỉnh nhỏ hơn -6.
    let exponential = !plain && scale > last + 6;
    let point = if exponential { last } else { scale };
    let unit = 10_u128.pow(point);
    write!(out, "{sign}{}", magnitude / unit)?;
    if point > 0 {
        let width = point as usize;
        write!(out, ".{:0width$}", magnitude % unit)?;
    }
    if exponential {
        write!(out, "E-{}", scale - last)?;
    }
    Ok(())
}

/// Có giá trị nguồn nào không chứa nổi trong kiểu đích hay không.
fn may_overflow(from: &DataType, to: &DataType) -> bool {
    let integral_digits = |p: u8, s: i8| i16::from(p) - i16::from(s);
    match (from, to) {
        (&DataType::Decimal128(p1, s1), &DataType::Decimal128(p2, s2)) => {
            let (source, target) = (integral_digits(p1, s1), integral_digits(p2, s2));
            // Bỏ bớt scale có thể làm tròn lên thêm một chữ số.
            target < source || (target == source && s2 < s1)
        }
        (_, &DataType::Decimal128(p, s)) => {
            let needed = match from {
                DataType::Boolean => 1,
                DataType::Int8 => 3,
                DataType::Int16 => 5,
                DataType::Int32 => 10,
                DataType::Int64 => 19,
                _ => return true,
            };
            integral_digits(p, s) < needed
        }
        (&DataType::Decimal128(p, s), _) => {
            let safe = match to {
                DataType::Int8 => 2,
                DataType::Int16 => 4,
                DataType::Int32 => 9,
                DataType::Int64 => 18,
                _ => return false,
            };
            integral_digits(p, s) > safe
        }
        _ => false,
    }
}

fn is_supported(from: &DataType, to: &DataType) -> bool {
    let valid = |t: &DataType| match *t {
        DataType::Decimal128(p, s) => {
            (1..=38).contains(&p) && u8::try_from(s).is_ok_and(|s| s <= p)
        }
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64 => true,
        _ => false,
    };
    match (from, to) {
        (DataType::Decimal128(..), DataType::Binary) => valid(from),
        (DataType::Decimal128(..), _) | (_, DataType::Decimal128(..)) => {
            from != to && valid(from) && valid(to)
        }
        _ => false,
    }
}

#[derive(Debug)]
struct DecimalCastExpr {
    id: u32,
    mode: EvalMode,
    data_type: DataType,
    child: ExprRef,
}

pub(super) fn cast(id: u32, to: DataType, mode: EvalMode, child: ExprRef) -> Result<ExprRef> {
    let from = child.data_type();
    if mode == EvalMode::Unspecified || !is_supported(from, &to) {
        return Err(EngineError::internal(format!(
            "không hỗ trợ CAST {from} sang {to} ở chế độ {mode:?}"
        )));
    }
    Ok(Arc::new(DecimalCastExpr {
        id,
        mode,
        data_type: to,
        child,
    }))
}

impl DecimalCastExpr {
    /// Đổi từng dòng khác null. Tràn thì ANSI báo lỗi ở dòng đầu tiên, còn lại cho null.
    fn checked<T: ArrowPrimitiveType>(
        &self,
        child: &ArrayRef,
        convert: impl Fn(usize) -> Outcome<T::Native>,
    ) -> Result<PrimitiveArray<T>> {
        let mut builder = PrimitiveBuilder::<T>::with_capacity(child.len());
        for row in 0..child.len() {
            if child.is_null(row) {
                builder.append_null();
                continue;
            }
            match convert(row) {
                Outcome::Value(value) => builder.append_value(value),
                Outcome::Overflow if self.mode == EvalMode::Ansi => {
                    return Err(EngineError::at_row(self.id, row, &[child]));
                }
                Outcome::Null | Outcome::Overflow => builder.append_null(),
            }
        }
        Ok(builder.finish())
    }

    fn integers_to_decimal<S>(
        &self,
        child: &ArrayRef,
        precision: u8,
        scale: u8,
    ) -> Result<PrimitiveArray<Decimal128Type>>
    where
        S: ArrowPrimitiveType,
        S::Native: Into<i128>,
    {
        let values = child.as_primitive::<S>().values();
        self.checked::<Decimal128Type>(child, |i| {
            outcome(rescale(values[i].into(), 0, precision, scale))
        })
    }

    /// NaN và vô cùng cho null ở mọi chế độ, vì Spark bắt `NumberFormatException`.
    fn fractions_to_decimal<S>(
        &self,
        child: &ArrayRef,
        precision: u8,
        scale: u8,
    ) -> Result<PrimitiveArray<Decimal128Type>>
    where
        S: ArrowPrimitiveType,
        S::Native: Into<f64>,
    {
        let values = child.as_primitive::<S>().values();
        self.checked::<Decimal128Type>(child, |i| match java_digits(values[i].into()) {
            Some((digits, from)) => outcome(rescale(digits, from, precision, scale)),
            None => Outcome::Null,
        })
    }

    fn to_decimal(&self, child: &ArrayRef, precision: u8, scale: i8) -> Result<ArrayRef> {
        let target = scale.unsigned_abs();
        let result = match self.child.data_type() {
            DataType::Boolean => {
                let source = child.as_boolean();
                self.checked::<Decimal128Type>(child, |i| {
                    outcome(rescale(source.value(i).into(), 0, precision, target))
                })?
            }
            DataType::Int8 => self.integers_to_decimal::<Int8Type>(child, precision, target)?,
            DataType::Int16 => self.integers_to_decimal::<Int16Type>(child, precision, target)?,
            DataType::Int32 => self.integers_to_decimal::<Int32Type>(child, precision, target)?,
            DataType::Int64 => self.integers_to_decimal::<Int64Type>(child, precision, target)?,
            DataType::Float32 => {
                self.fractions_to_decimal::<Float32Type>(child, precision, target)?
            }
            DataType::Float64 => {
                self.fractions_to_decimal::<Float64Type>(child, precision, target)?
            }
            &DataType::Decimal128(_, from) => {
                let values = child.as_primitive::<Decimal128Type>().values();
                self.checked::<Decimal128Type>(child, |i| {
                    outcome(rescale(values[i], from.into(), precision, target))
                })?
            }
            other => {
                return Err(EngineError::internal(format!(
                    "không hỗ trợ CAST {other} sang DECIMAL"
                )));
            }
        };
        Ok(Arc::new(result.with_precision_and_scale(precision, scale)?))
    }

    /// LEGACY cắt bit cao của phần nguyên, ANSI và TRY không chấp nhận giá trị ngoài miền.
    fn to_integer<T>(&self, child: &ArrayRef, scale: u32) -> Result<ArrayRef>
    where
        T: ArrowPrimitiveType,
        T::Native: Wrap,
    {
        let values = child.as_primitive::<Decimal128Type>().values();
        let power = 10_i128.pow(scale);
        let result = self.checked::<T>(child, |i| {
            // Phép chia của i128 bỏ phần lẻ về phía 0.
            let whole = values[i] / power;
            match T::Native::try_from(whole) {
                Ok(value) => Outcome::Value(value),
                Err(_) if self.mode == EvalMode::Legacy => Outcome::Value(T::Native::wrap(whole)),
                Err(_) => Outcome::Overflow,
            }
        })?;
        Ok(Arc::new(result))
    }

    fn fraction<T>(child: &ArrayRef, scale: u32) -> Result<ArrayRef>
    where
        T: ArrowPrimitiveType,
        T::Native: FromDecimal,
    {
        let source = child.as_primitive::<Decimal128Type>();
        let power = 10_i128.pow(scale);
        let mut text = String::new();
        let values = source
            .values()
            .iter()
            .map(|&value| {
                if let Some(exact) = T::Native::exact(value, scale, power) {
                    return Ok(exact);
                }
                text.clear();
                write!(text, "{value}e-{scale}").map_err(EngineError::internal)?;
                text.parse()
                    .map_err(|_| EngineError::internal(format!("không đọc được số {text}")))
            })
            .collect::<Result<Vec<T::Native>>>()?;
        let nulls = source.nulls().cloned();
        Ok(Arc::new(PrimitiveArray::<T>::new(values.into(), nulls)))
    }

    fn decimal_to_target(&self, child: &ArrayRef, precision: u8, scale: i8) -> Result<ArrayRef> {
        let source = child.as_primitive::<Decimal128Type>();
        let scale = u32::from(scale.unsigned_abs());
        match &self.data_type {
            DataType::Boolean => {
                let input = source.values();
                let values = BooleanBuffer::collect_bool(input.len(), |i| input[i] != 0);
                Ok(Arc::new(BooleanArray::new(values, source.nulls().cloned())))
            }
            DataType::Int8 => self.to_integer::<Int8Type>(child, scale),
            DataType::Int16 => self.to_integer::<Int16Type>(child, scale),
            DataType::Int32 => self.to_integer::<Int32Type>(child, scale),
            DataType::Int64 => self.to_integer::<Int64Type>(child, scale),
            DataType::Float32 => Self::fraction::<Float32Type>(child, scale),
            DataType::Float64 => Self::fraction::<Float64Type>(child, scale),
            DataType::Binary => {
                // TRY cũng viết dạng thường, vì Spark coi nó như ANSI.
                let plain = self.mode != EvalMode::Legacy;
                // Thêm chỗ cho dấu trừ, số 0 đứng đầu và dấu chấm.
                let width = usize::from(precision) + 3;
                strings(source.iter(), width, |out, v| {
                    write_decimal(out, v, scale, plain)
                })
            }
            other => Err(EngineError::internal(format!(
                "không hỗ trợ CAST DECIMAL sang {other}"
            ))),
        }
    }
}

impl SparkExpr for DecimalCastExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        let own =
            self.mode == EvalMode::Ansi && may_overflow(self.child.data_type(), &self.data_type);
        own || self.child.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let child = self.child.evaluate(batch)?;
        match (self.child.data_type(), &self.data_type) {
            (_, &DataType::Decimal128(p, s)) => self.to_decimal(&child, p, s),
            (&DataType::Decimal128(p, s), _) => self.decimal_to_target(&child, p, s),
            (from, to) => Err(EngineError::internal(format!(
                "CAST {from} sang {to} không có DECIMAL"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{
        new_empty_array, BinaryArray, Decimal128Array, Float32Array, Float64Array, Int16Array,
        Int32Array, Int64Array, Int8Array,
    };
    use arrow::buffer::NullBuffer;
    use arrow::datatypes::{Field, Schema};

    use super::*;
    use crate::expr::{column, CompileContext};

    use EvalMode::{Ansi, Legacy, Try};

    const ALL: [EvalMode; 3] = [Legacy, Ansi, Try];

    const SHAPES: [(u8, i8); 10] = [
        (1, 0),
        (5, 2),
        (9, 9),
        (18, 0),
        (18, 6),
        (19, 0),
        (20, 10),
        (38, 0),
        (38, 18),
        (38, 38),
    ];

    fn compiled(mode: EvalMode, from: &DataType, to: &DataType) -> Result<ExprRef> {
        let field = Field::new("c0", from.clone(), true);
        let schema = Arc::new(Schema::new(vec![field]));
        let context = CompileContext {
            input: &schema,
            time_zone: "UTC",
            zone: None,
        };
        cast(7, to.clone(), mode, column(0, from.clone(), &context)?)
    }

    fn run(mode: EvalMode, input: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
        let field = Field::new("c0", input.data_type().clone(), true);
        let schema = Arc::new(Schema::new(vec![field]));
        let batch = RecordBatch::try_new(schema, vec![Arc::clone(input)]).unwrap();
        compiled(mode, input.data_type(), to)?.evaluate(&batch)
    }

    fn decimals(values: &[Option<i128>], precision: u8, scale: i8) -> ArrayRef {
        let array: Decimal128Array = values.iter().copied().collect();
        Arc::new(array.with_precision_and_scale(precision, scale).unwrap())
    }

    fn read(array: &ArrayRef) -> Vec<Option<i128>> {
        array.as_primitive::<Decimal128Type>().iter().collect()
    }

    fn assert_row_error(result: Result<ArrayRef>, input: &ArrayRef, row: usize) {
        let wanted = EngineError::at_row(7, row, &[input]);
        assert_eq!(format!("{:?}", result.unwrap_err()), format!("{wanted:?}"));
    }

    /// Kiểm tra ba chế độ, `wanted` là None ở dòng tràn và đầu vào không có null.
    fn check_decimal(input: &ArrayRef, to: (u8, i8), wanted: &[Option<i128>]) {
        let to = DataType::Decimal128(to.0, to.1);
        let context = format!("{input:?} sang {to}");
        for mode in [Legacy, Try] {
            let actual = run(mode, input, &to).unwrap();
            assert_eq!(actual.data_type(), &to);
            assert_eq!(read(&actual), wanted, "{context}");
        }
        match wanted.iter().position(Option::is_none) {
            Some(row) => assert_row_error(run(Ansi, input, &to), input, row),
            None => assert_eq!(read(&run(Ansi, input, &to).unwrap()), wanted, "{context}"),
        }
    }

    /// Cách tính chậm: nhân lên rồi chia trong i256.
    fn slow_rescale(value: i128, from: i8, precision: u8, scale: i8) -> Option<i128> {
        let ten = i256::from_i128(10);
        let power = |n: i8| ten.checked_pow(n as u32).unwrap();
        let wide = i256::from_i128(value).checked_mul(power(scale)).unwrap();
        let unit = power(from);
        let mut quotient = wide.wrapping_div(unit);
        let remainder = wide.wrapping_rem(unit).wrapping_abs();
        if remainder.wrapping_mul(i256::from_i128(2)) >= unit {
            quotient = quotient.wrapping_add(i256::from_i128(value.signum()));
        }
        let limit = ten.checked_pow(precision.into()).unwrap();
        (quotient.wrapping_abs() < limit).then(|| quotient.to_i128().unwrap())
    }

    #[test]
    fn decimal_sang_decimal_giong_cach_tinh_cham() {
        for (p1, s1) in SHAPES {
            let max = 10_i128.pow(p1.into()) - 1;
            for (p2, s2) in SHAPES {
                if (p1, s1) == (p2, s2) {
                    continue;
                }
                let mut values = vec![0, 1, max, max / 2, max / 10];
                if s1 > s2 {
                    let half = 5 * 10_i128.pow((s1 - s2 - 1) as u32);
                    values.extend([half - 1, half, half + 1, 3 * half]);
                }
                values.retain(|v| *v <= max);
                let negated: Vec<_> = values.iter().map(|v| -v).collect();
                values.extend(negated);
                for value in values {
                    let input = decimals(&[Some(value)], p1, s1);
                    check_decimal(&input, (p2, s2), &[slow_rescale(value, s1, p2, s2)]);
                }
            }
        }
    }

    #[test]
    fn nua_don_vi_lam_tron_ra_xa_so_khong() {
        let input = decimals(&[Some(125), Some(-125), Some(124), Some(-124)], 5, 2);
        check_decimal(&input, (5, 1), &[Some(13), Some(-13), Some(12), Some(-12)]);
        check_decimal(&decimals(&[Some(999)], 3, 2), (2, 1), &[None]);
    }

    #[test]
    fn boolean_va_so_nguyen_sang_decimal() {
        let flags: ArrayRef = Arc::new(BooleanArray::from(vec![true, false]));
        check_decimal(&flags, (1, 0), &[Some(1), Some(0)]);
        check_decimal(&flags, (5, 2), &[Some(100), Some(0)]);
        check_decimal(&flags, (9, 9), &[None, Some(0)]);

        let bytes: ArrayRef = Arc::new(Int8Array::from(vec![i8::MIN, 9]));
        check_decimal(&bytes, (1, 0), &[None, Some(9)]);
        let shorts: ArrayRef = Arc::new(Int16Array::from(vec![i16::MAX]));
        check_decimal(&shorts, (5, 0), &[Some(32_767)]);
        let ints: ArrayRef = Arc::new(Int32Array::from(vec![i32::MIN]));
        check_decimal(&ints, (20, 10), &[Some(-21_474_836_480_000_000_000)]);
        let longs: ArrayRef = Arc::new(Int64Array::from(vec![i64::MIN, i64::MAX]));
        let wanted = [i64::MIN, i64::MAX].map(|v| Some(i128::from(v)));
        check_decimal(&longs, (19, 0), &wanted);
        check_decimal(&longs, (18, 0), &[None, None]);
        check_decimal(&longs, (38, 38), &[None, None]);
    }

    fn doubles(values: &[f64]) -> ArrayRef {
        Arc::new(Float64Array::from(values.to_vec()))
    }

    #[test]
    fn so_thuc_sang_decimal_theo_cach_viet_cua_java() {
        let tenth = 10_i128.pow(19);
        check_decimal(&doubles(&[0.1, -0.0]), (38, 20), &[Some(tenth), Some(0)]);
        let float: ArrayRef = Arc::new(Float32Array::from(vec![0.1_f32]));
        check_decimal(&float, (38, 20), &[Some(10_000_000_149_011_612_000)]);
        // Giá trị nhị phân nhỏ hơn 1.005 nhưng Spark làm tròn trên cách viết ngắn nhất.
        check_decimal(&doubles(&[1.005, -1.005]), (5, 2), &[Some(101), Some(-101)]);
        check_decimal(&doubles(&[-2.5, 9.5]), (1, 0), &[Some(-3), None]);
        check_decimal(
            &doubles(&[4.9e-324, -1e-300]),
            (38, 38),
            &[Some(0), Some(0)],
        );
        check_decimal(&doubles(&[1e38, -1e300]), (38, 0), &[None, None]);
        let below = 99_999_999_999_999_980_000_000_000_000_000_000_000;
        check_decimal(&doubles(&[9.999999999999998e37]), (38, 0), &[Some(below)]);
        // Đúng giữa .2 và .3 nên Java chọn chữ số chẵn.
        let tie = (1_u64 << 50) as f64 + 0.25;
        let wanted = 112_589_990_684_262_420;
        check_decimal(
            &doubles(&[tie, -tie]),
            (20, 2),
            &[Some(wanted), Some(-wanted)],
        );
        let odd_above = (1_u64 << 50) as f64 + 0.75;
        let wanted = 112_589_990_684_262_480;
        check_decimal(&doubles(&[odd_above]), (20, 2), &[Some(wanted)]);
    }

    #[test]
    fn nan_va_vo_cung_cho_null_o_moi_che_do() {
        let input = doubles(&[f64::NAN, f64::INFINITY, f64::NEG_INFINITY]);
        for mode in ALL {
            let actual = run(mode, &input, &DataType::Decimal128(38, 18)).unwrap();
            assert_eq!(read(&actual), [None; 3]);
        }
    }

    #[test]
    fn decimal_sang_so_nguyen() {
        let unit = 10_i128.pow(18);
        let values = [128 * unit - 1, 128 * unit, -129 * unit + 1, -129 * unit];
        let input = decimals(&values.map(Some), 38, 18);
        let legacy = run(Legacy, &input, &DataType::Int8).unwrap();
        let wanted = Int8Array::from(vec![127, -128, -128, 127]);
        assert_eq!(legacy.as_primitive::<Int8Type>(), &wanted);
        let tried = run(Try, &input, &DataType::Int8).unwrap();
        let wanted = Int8Array::from(vec![Some(127), None, Some(-128), None]);
        assert_eq!(tried.as_primitive::<Int8Type>(), &wanted);
        assert_row_error(run(Ansi, &input, &DataType::Int8), &input, 1);

        let big = decimals(&[Some(10_i128.pow(20))], 38, 0);
        let legacy = run(Legacy, &big, &DataType::Int64).unwrap();
        let wanted = Int64Array::from(vec![7_766_279_631_452_241_920]);
        assert_eq!(legacy.as_primitive::<Int64Type>(), &wanted);
        assert_row_error(run(Ansi, &big, &DataType::Int64), &big, 0);

        let half = decimals(&[Some(-15), Some(19)], 2, 1);
        for mode in ALL {
            let actual = run(mode, &half, &DataType::Int32).unwrap();
            let wanted = Int32Array::from(vec![-1, 1]);
            assert_eq!(actual.as_primitive::<Int32Type>(), &wanted);
            let actual = run(mode, &half, &DataType::Int16).unwrap();
            let wanted = Int16Array::from(vec![-1, 1]);
            assert_eq!(actual.as_primitive::<Int16Type>(), &wanted);
        }
    }

    #[test]
    fn decimal_sang_so_thuc_va_boolean() {
        for (precision, scale) in SHAPES {
            let max = 10_i128.pow(precision.into()) - 1;
            let values = [0, 1, -1, max, -max];
            let input = decimals(&values.map(Some), precision, scale);
            let double = run(Ansi, &input, &DataType::Float64).unwrap();
            let float = run(Ansi, &input, &DataType::Float32).unwrap();
            let flags = run(Ansi, &input, &DataType::Boolean).unwrap();
            for (i, value) in values.into_iter().enumerate() {
                let text = format!("{value}e-{scale}");
                let wanted: f64 = text.parse().unwrap();
                assert_eq!(double.as_primitive::<Float64Type>().value(i), wanted);
                let wanted: f32 = text.parse().unwrap();
                assert_eq!(float.as_primitive::<Float32Type>().value(i), wanted);
                assert_eq!(flags.as_boolean().value(i), value != 0);
            }
        }
        // Đi qua double sẽ làm tròn hai lần và ra 1.0.
        let above_half = 100_000_005_960_464_477_539_062_500_001;
        let input = decimals(&[Some(above_half)], 38, 29);
        let float = run(Legacy, &input, &DataType::Float32).unwrap();
        let value = float.as_primitive::<Float32Type>().value(0);
        assert_eq!(value.to_bits(), 0x3f80_0001);
    }

    fn assert_strings(mode: EvalMode, value: i128, scale: i8, wanted: &str) {
        let input = decimals(&[Some(value), None], 38, scale);
        let actual = run(mode, &input, &DataType::Binary).unwrap();
        let wanted: BinaryArray = [Some(wanted.as_bytes()), None].into_iter().collect();
        assert_eq!(
            actual.as_binary::<i32>(),
            &wanted,
            "{mode:?} {value} scale {scale}"
        );
    }

    #[test]
    fn decimal_sang_chuoi() {
        for mode in ALL {
            assert_strings(mode, 0, 0, "0");
            assert_strings(mode, -5, 0, "-5");
            assert_strings(mode, -5, 2, "-0.05");
            assert_strings(mode, 12_345, 2, "123.45");
            assert_strings(mode, 1, 6, "0.000001");
            assert_strings(mode, 0, 6, "0.000000");
        }
        assert_strings(Legacy, 0, 7, "0E-7");
        assert_strings(Legacy, 1, 7, "1E-7");
        assert_strings(Legacy, -123, 10, "-1.23E-8");
        assert_strings(Legacy, 100, 9, "1.00E-7");
        assert_strings(Legacy, 1_000, 9, "0.000001000");
        for mode in [Ansi, Try] {
            assert_strings(mode, 0, 7, "0.0000000");
            assert_strings(mode, -123, 10, "-0.0000000123");
        }
        let max = 10_i128.pow(38) - 1;
        let nines = "9".repeat(38);
        assert_strings(Legacy, -max, 38, &format!("-0.{nines}"));
    }

    #[test]
    fn rac_duoi_null_slice_va_batch_rong() {
        let nulls = NullBuffer::from(vec![true, false, true]);
        let array = Decimal128Array::new(vec![100, i128::MAX, 7].into(), Some(nulls));
        let input: ArrayRef = Arc::new(array.with_precision_and_scale(3, 0).unwrap());
        for mode in ALL {
            let actual = run(mode, &input, &DataType::Int8).unwrap();
            let wanted = Int8Array::from(vec![Some(100), None, Some(7)]);
            assert_eq!(actual.as_primitive::<Int8Type>(), &wanted);
        }
        let sliced = input.slice(1, 2);
        let actual = run(Ansi, &sliced, &DataType::Decimal128(2, 1)).unwrap();
        assert_eq!(read(&actual), [None, Some(70)]);

        let pairs = [
            (DataType::Decimal128(5, 2), DataType::Binary),
            (DataType::Decimal128(5, 2), DataType::Int64),
            (DataType::Float64, DataType::Decimal128(5, 2)),
        ];
        for (from, to) in pairs {
            let actual = run(Ansi, &new_empty_array(&from), &to).unwrap();
            assert_eq!((actual.len(), actual.data_type()), (0, &to));
        }
    }

    #[test]
    fn can_raise_chi_khi_ansi_va_co_the_tran() {
        use DataType::{Binary, Boolean, Decimal128, Float32, Float64, Int32, Int64, Int8};

        let unsafe_pairs = [
            (Decimal128(5, 2), Decimal128(4, 2)),
            (Decimal128(5, 2), Decimal128(4, 1)),
            (Decimal128(3, 0), Int8),
            (Decimal128(19, 0), Int64),
            (Int64, Decimal128(18, 0)),
            (Boolean, Decimal128(9, 9)),
            (Float32, Decimal128(38, 0)),
        ];
        let safe_pairs = [
            (Decimal128(5, 2), Decimal128(6, 3)),
            (Decimal128(5, 2), Decimal128(5, 1)),
            (Decimal128(4, 2), Int8),
            (Decimal128(18, 0), Int64),
            (Int64, Decimal128(19, 0)),
            (Int32, Decimal128(12, 2)),
            (Boolean, Decimal128(1, 0)),
            (Decimal128(38, 0), Float64),
            (Decimal128(38, 0), Boolean),
            (Decimal128(38, 38), Binary),
        ];
        for mode in ALL {
            for (from, to) in &unsafe_pairs {
                let expr = compiled(mode, from, to).unwrap();
                assert_eq!(expr.can_raise(), mode == Ansi, "{from} sang {to}");
            }
            for (from, to) in &safe_pairs {
                let expr = compiled(mode, from, to).unwrap();
                assert!(!expr.can_raise(), "{from} sang {to}");
            }
        }
    }

    #[test]
    fn cap_kieu_khong_ho_tro_bi_tu_choi_khi_dung() {
        use DataType::{Date32, Decimal128, Int32};

        let pairs = [
            (Legacy, Date32, Decimal128(5, 2)),
            (Legacy, Decimal128(5, 2), Date32),
            (Legacy, Decimal128(5, 2), Decimal128(5, 2)),
            (Legacy, Int32, Decimal128(5, -1)),
            (EvalMode::Unspecified, Int32, Decimal128(5, 2)),
        ];
        for (mode, from, to) in pairs {
            let result = compiled(mode, &from, &to);
            let rejected = matches!(result, Err(EngineError::Internal(_)));
            assert!(rejected, "{mode:?} {from} sang {to}");
        }
    }
}
