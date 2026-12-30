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

//! Đọc TIME, TIMESTAMP từ số lẻ, múi giờ hằng, đổi INTERVAL và TIME với số.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Decimal128Array, Int16Array, Int32Array, Int64Array, Int8Array,
    TimestampMicrosecondArray,
};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::{DataType, Decimal128Type, Float64Type, Int32Type, Int64Type, TimeUnit};

use super::datetime_more::local_fields;
use super::time_format::TimePattern;
use super::timestamp::to_micros;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::time_zone::TimeZone;
use crate::expr::ExprRef;
use crate::proto;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

const NANOS_PER_SECOND: i64 = 1_000_000_000;
const MICROS_PER_SECOND: i128 = 1_000_000;
/// Số tháng của một đơn vị YEAR, MONTH.
const YEAR_MONTH_UNITS: [i128; 2] = [12, 1];
/// Số micro giây của một đơn vị DAY, HOUR, MINUTE, SECOND.
const DAY_TIME_UNITS: [i128; 4] = [86_400_000_000, 3_600_000_000, 60_000_000, 1_000_000];

/// Dòng phải báo lỗi.
struct Raise;

type Value = std::result::Result<Option<i128>, Raise>;

#[derive(Debug)]
enum TextKernel {
    /// `timestamp_seconds` trên FLOAT, DOUBLE, DECIMAL.
    Seconds,
    /// `to_time` và CAST chuỗi sang TIME, `step` là độ mịn theo nano giây.
    ParseTime {
        pattern: Option<TimePattern>,
        step: i64,
        strict: bool,
    },
    MakeZoned {
        zone: TimeZone,
        strict: bool,
    },
    Divide {
        strict: bool,
    },
    ToInterval {
        factor: i128,
    },
    FromInterval {
        /// Số chia để ra đơn vị cần lấy.
        unit: i128,
        /// Số chữ số lẻ của giá trị sau khi chia.
        scale: u32,
    },
    FromTime {
        strict: bool,
    },
}

/// `zones` chỉ dùng cho `make_timestamp` có múi giờ hằng.
pub(super) fn compile(call: Call, zones: &[proto::TimeZoneRules]) -> Result<ExprRef> {
    use DataType::{Binary, Decimal128, Float32, Float64};
    use DataType::{Int16, Int32, Int64, Int8, Timestamp};
    const US: TimeUnit = TimeUnit::Microsecond;

    if call.mode == EvalMode::Unspecified {
        return Err(call.unsupported());
    }
    let strict = call.mode == EvalMode::Ansi;
    let end = usize::try_from(call.count).map_err(|_| call.unsupported())?;
    let result = call.data_type.clone();
    let types = call.arg_types();
    let (kernel, raises) = match (call.function, types.as_slice(), &result) {
        (
            Function::FractionToTimestamp,
            [Float32 | Float64 | Decimal128(_, 0..)],
            Timestamp(US, Some(_)),
        ) => {
            let raises = matches!(types.first(), Some(Decimal128(_, _)));
            (TextKernel::Seconds, raises)
        }
        (Function::ToTime, [Binary], Int64) if end <= 9 => {
            let pattern = if call.pattern.is_empty() {
                None
            } else {
                let parsed = TimePattern::new(call.pattern.as_bytes());
                Some(parsed.ok_or_else(|| call.unsupported())?)
            };
            let kernel = TextKernel::ParseTime {
                pattern,
                step: 10_i64.pow(9 - end as u32),
                strict,
            };
            (kernel, strict)
        }
        (
            Function::MakeTimestampZoned,
            [Int32, Int32, Int32, Int32, Int32, Decimal128(16, 6), Binary],
            Timestamp(US, Some(_)),
        ) => {
            let [rules] = zones else {
                return Err(call.unsupported());
            };
            let zone = TimeZone::new(rules)?;
            (TextKernel::MakeZoned { zone, strict }, true)
        }
        (Function::IntervalDiv, [Int32, Int32] | [Int64, Int64], Int64) => {
            (TextKernel::Divide { strict }, strict)
        }
        (
            Function::NumberToInterval,
            [Int8 | Int16 | Int32 | Int64 | Decimal128(_, 0..)],
            Int32 | Int64,
        ) => {
            // Int32 là INTERVAL năm tháng, Int64 là INTERVAL ngày giờ.
            let factor = match &result {
                Int32 => YEAR_MONTH_UNITS.get(end),
                _ => DAY_TIME_UNITS.get(end),
            };
            let factor = *factor.ok_or_else(|| call.unsupported())?;
            (TextKernel::ToInterval { factor }, true)
        }
        (
            Function::IntervalToNumber,
            [from @ (Int32 | Int64)],
            Int8 | Int16 | Int32 | Int64 | Decimal128(_, 0..),
        ) => {
            // Chỉ DECIMAL từ INTERVAL giây mới giữ phần lẻ.
            let fraction = end == 3 && matches!(result, Decimal128(_, _));
            let unit = match from {
                Int32 => YEAR_MONTH_UNITS.get(end),
                _ => DAY_TIME_UNITS.get(end),
            };
            let unit = *unit.ok_or_else(|| call.unsupported())?;
            let kernel = TextKernel::FromInterval {
                unit: if fraction { 1 } else { unit },
                scale: if fraction { 6 } else { 0 },
            };
            (kernel, true)
        }
        (Function::TimeToNumber, [Int64], Int8 | Int16 | Int32 | Int64 | Decimal128(_, 0..)) => {
            (TextKernel::FromTime { strict }, strict)
        }
        _ => return Err(call.unsupported()),
    };
    drop(types);
    let kernel = Typed { kernel, result };
    Ok(call.null_intolerant(raises, kernel))
}

#[derive(Debug)]
struct Typed {
    kernel: TextKernel,
    result: DataType,
}

impl Kernel for Typed {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let values = self.values(args, nulls)?;
        Ok(materialize(values, &self.result)?)
    }
}

impl Typed {
    fn values(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<Vec<Option<i128>>, KernelError> {
        let input = argument(args, 0)?;
        let rows = input.len();
        match &self.kernel {
            TextKernel::Seconds => match input.data_type() {
                &DataType::Decimal128(_, scale) => {
                    let values = input.as_primitive::<Decimal128Type>();
                    map_rows(rows, nulls, |row| {
                        micros_of(values.value(row), scale).map(Some).ok_or(Raise)
                    })
                }
                _ => {
                    let values = cast(input, &DataType::Float64)?;
                    let values = values.as_primitive::<Float64Type>();
                    map_rows(rows, nulls, |row| Ok(float_micros(values.value(row))))
                }
            },
            TextKernel::ParseTime {
                pattern,
                step,
                strict,
            } => {
                let texts = input.as_binary::<i32>();
                map_rows(rows, nulls, |row| {
                    let text = texts.value(row);
                    let nanos = match pattern {
                        Some(pattern) => pattern.parse(text),
                        None => parse_time(text),
                    };
                    match nanos {
                        Some(nanos) => Ok(Some(i128::from(nanos / step * step))),
                        None if *strict => Err(Raise),
                        None => Ok(None),
                    }
                })
            }
            TextKernel::MakeZoned { zone, strict } => {
                let mut fields = Vec::with_capacity(5);
                for i in 0..5 {
                    fields.push(argument(args, i)?.as_primitive::<Int32Type>());
                }
                let seconds = argument(args, 5)?.as_primitive::<Decimal128Type>();
                map_rows(rows, nulls, |row| {
                    let field = |i: usize| i64::from(fields[i].value(row));
                    let date = [field(0), field(1), field(2)];
                    match local_fields(date, field(3), field(4), seconds.value(row)) {
                        // Tràn micro giây báo lỗi ở cả hai chế độ.
                        Some((local, fraction)) => to_micros(zone.local_to_utc(local), fraction)
                            .map(|micros| Some(i128::from(micros)))
                            .ok_or(Raise),
                        None if *strict => Err(Raise),
                        None => Ok(None),
                    }
                })
            }
            TextKernel::Divide { strict } => {
                let left = cast(input, &DataType::Int64)?;
                let right = cast(argument(args, 1)?, &DataType::Int64)?;
                let left = left.as_primitive::<Int64Type>();
                let right = right.as_primitive::<Int64Type>();
                let narrow = input.data_type() == &DataType::Int32;
                map_rows(rows, nulls, |row| {
                    let (a, b) = (left.value(row), right.value(row));
                    if b == 0 {
                        return if *strict { Err(Raise) } else { Ok(None) };
                    }
                    // Java chia int hoặc long nên giá trị nhỏ nhất chia -1 quay vòng.
                    let quotient = if narrow {
                        i64::from((a as i32).wrapping_div(b as i32))
                    } else {
                        a.wrapping_div(b)
                    };
                    Ok(Some(i128::from(quotient)))
                })
            }
            TextKernel::ToInterval { factor } => {
                let (values, scale) = integers(input)?;
                let divisor = power(scale.into())?;
                let (low, high) = bounds(&self.result)?;
                map_rows(rows, nulls, |row| {
                    values(row)
                        .checked_mul(*factor)
                        .map(|product| half_up(product, divisor))
                        .filter(|v| (low..=high).contains(v))
                        .map(Some)
                        .ok_or(Raise)
                })
            }
            TextKernel::FromInterval { unit, scale } => {
                let (values, _) = integers(input)?;
                let (low, high) = bounds(&self.result)?;
                let target = scale_of(&self.result);
                map_rows(rows, nulls, |row| {
                    rescale(values(row) / unit, *scale, target)
                        .filter(|v| (low..=high).contains(v))
                        .map(Some)
                        .ok_or(Raise)
                })
            }
            TextKernel::FromTime { strict } => {
                let times = input.as_primitive::<Int64Type>();
                let decimal = matches!(self.result, DataType::Decimal128(_, _));
                let (low, high) = bounds(&self.result)?;
                let target = scale_of(&self.result);
                map_rows(rows, nulls, |row| {
                    let nanos = times.value(row);
                    let value = if decimal {
                        rescale(i128::from(nanos), 9, target)
                    } else {
                        Some(i128::from(nanos.div_euclid(NANOS_PER_SECOND)))
                    };
                    match value.filter(|v| (low..=high).contains(v)) {
                        Some(value) => Ok(Some(value)),
                        None if *strict => Err(Raise),
                        None => Ok(None),
                    }
                })
            }
        }
    }
}

fn argument(args: &[ArrayRef], at: usize) -> Result<&ArrayRef> {
    args.get(at)
        .ok_or_else(|| EngineError::internal("hàm thiếu đối số"))
}

/// Tính từng dòng có đủ đối số.
fn map_rows(
    rows: usize,
    nulls: Option<&NullBuffer>,
    op: impl Fn(usize) -> Value,
) -> std::result::Result<Vec<Option<i128>>, KernelError> {
    (0..rows)
        .map(|row| {
            if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                return Ok(None);
            }
            op(row).map_err(|Raise| KernelError::Row(row))
        })
        .collect()
}

type ReadInteger = Box<dyn Fn(usize) -> i128>;

/// Cột số nguyên hoặc DECIMAL đọc thành i128 kèm số chữ số lẻ.
fn integers(input: &ArrayRef) -> Result<(ReadInteger, u8)> {
    if let &DataType::Decimal128(_, scale) = input.data_type() {
        let values = input.as_primitive::<Decimal128Type>().clone();
        let scale = u8::try_from(scale).map_err(EngineError::internal)?;
        return Ok((Box::new(move |row| values.value(row)), scale));
    }
    let values = cast(input, &DataType::Int64)?;
    let values = values.as_primitive::<Int64Type>().clone();
    Ok((Box::new(move |row| i128::from(values.value(row))), 0))
}

fn power(exponent: u32) -> Result<i128> {
    10_i128
        .checked_pow(exponent)
        .ok_or_else(|| EngineError::internal("số chữ số lẻ quá lớn"))
}

/// Chia làm tròn HALF_UP, `divisor` luôn dương.
fn half_up(value: i128, divisor: i128) -> i128 {
    let quotient = value / divisor;
    let rest = (value % divisor).unsigned_abs();
    if rest >= divisor.unsigned_abs() - rest {
        quotient + value.signum()
    } else {
        quotient
    }
}

/// Đổi số chữ số lẻ, `None` khi tràn i128.
fn rescale(value: i128, from: u32, to: u32) -> Option<i128> {
    if to >= from {
        value.checked_mul(10_i128.checked_pow(to - from)?)
    } else {
        Some(half_up(value, 10_i128.checked_pow(from - to)?))
    }
}

fn scale_of(data_type: &DataType) -> u32 {
    match data_type {
        &DataType::Decimal128(_, scale) => u32::try_from(scale).unwrap_or(0),
        _ => 0,
    }
}

/// Giá trị nhỏ nhất và lớn nhất của kiểu kết quả.
fn bounds(data_type: &DataType) -> Result<(i128, i128)> {
    Ok(match data_type {
        DataType::Int8 => (i8::MIN.into(), i8::MAX.into()),
        DataType::Int16 => (i16::MIN.into(), i16::MAX.into()),
        DataType::Int32 => (i32::MIN.into(), i32::MAX.into()),
        DataType::Int64 => (i64::MIN.into(), i64::MAX.into()),
        &DataType::Decimal128(precision, _) => {
            let limit = power(precision.into())? - 1;
            (-limit, limit)
        }
        other => {
            return Err(EngineError::internal(format!(
                "kiểu số {other} không hỗ trợ"
            )))
        }
    })
}

/// Dựng cột kết quả, các giá trị đã được kiểm tra miền.
fn materialize(values: Vec<Option<i128>>, data_type: &DataType) -> Result<ArrayRef> {
    macro_rules! build {
        ($array:ty, $native:ty) => {
            values
                .into_iter()
                .map(|v| v.map(|v| v as $native))
                .collect::<$array>()
        };
    }
    Ok(match data_type {
        DataType::Int8 => Arc::new(build!(Int8Array, i8)),
        DataType::Int16 => Arc::new(build!(Int16Array, i16)),
        DataType::Int32 => Arc::new(build!(Int32Array, i32)),
        DataType::Int64 => Arc::new(build!(Int64Array, i64)),
        DataType::Timestamp(_, _) => {
            let array = build!(TimestampMicrosecondArray, i64);
            Arc::new(array.with_data_type(data_type.clone()))
        }
        &DataType::Decimal128(precision, scale) => {
            let array = values.into_iter().collect::<Decimal128Array>();
            Arc::new(array.with_precision_and_scale(precision, scale)?)
        }
        other => return Err(EngineError::internal(format!("kiểu kết quả {other}"))),
    })
}

/// NaN và vô cực cho null, còn lại ép bão hoà như `Double.toLong`.
fn float_micros(seconds: f64) -> Option<i128> {
    seconds
        .is_finite()
        .then(|| i128::from((seconds * 1_000_000.0) as i64))
}

/// Như `longValueExact`: phần dưới micro giây hay tràn long đều là lỗi.
fn micros_of(unscaled: i128, scale: i8) -> Option<i128> {
    let scale = u32::try_from(scale).ok()?;
    let micros = if scale <= 6 {
        unscaled.checked_mul(MICROS_PER_SECOND / 10_i128.pow(scale))?
    } else {
        let divisor = 10_i128.checked_pow(scale - 6)?;
        (unscaled % divisor == 0).then_some(unscaled / divisor)?
    };
    i64::try_from(micros).ok().map(i128::from)
}

/// Một hoặc hai chữ số ở đầu, trả giá trị và phần còn lại.
fn two_digits(text: &[u8]) -> Option<(i64, &[u8])> {
    let count = text.iter().take_while(|b| b.is_ascii_digit()).count();
    if !(1..=2).contains(&count) {
        return None;
    }
    let (digits, rest) = text.split_at(count);
    let value = digits
        .iter()
        .fold(0, |sum, &b| sum * 10 + i64::from(b - b'0'));
    Some((value, rest))
}

/// Theo `SparkDateTimeUtils.stringToTime`, trả số nano giây trong ngày.
fn parse_time(text: &[u8]) -> Option<i64> {
    let length = text.iter().rposition(|&b| b != b' ').map_or(0, |i| i + 1);
    let mut text = text.get(..length)?;
    // Hậu tố AM hoặc PM, `true` là PM.
    let mut half = None;
    if let [head @ .., first, b'm' | b'M'] = text {
        if !head.is_empty() {
            half = match first {
                b'a' | b'A' => Some(false),
                b'p' | b'P' => Some(true),
                _ => None,
            };
            if half.is_some() {
                text = head;
            }
        }
    }
    let blank = |b: &u8| *b <= b' ' || *b == 0x7f;
    let start = text.iter().position(|b| !blank(b))?;
    let end = text.iter().rposition(|b| !blank(b))? + 1;
    let mut rest = text.get(start..end)?;
    // Chữ T chỉ được nhận ở đúng đầu chuỗi.
    let marked = start == 0 && rest.first() == Some(&b'T');
    if marked {
        rest = rest.get(1..)?;
    }
    let (mut hour, mut rest) = two_digits(rest)?;
    let (mut minute, mut second, mut nanos) = (0, 0, 0);
    if let Some(tail) = rest.strip_prefix(b":") {
        (minute, rest) = two_digits(tail)?;
        if let Some(tail) = rest.strip_prefix(b":") {
            (second, rest) = two_digits(tail)?;
            if let Some(digits) = rest.strip_prefix(b".") {
                if !digits.iter().all(u8::is_ascii_digit) {
                    return None;
                }
                nanos = (0..9).fold(0, |sum, i| {
                    sum * 10 + i64::from(digits.get(i).map_or(0, |&b| b - b'0'))
                });
                rest = &[];
            }
        }
    } else if !marked {
        return None;
    }
    if !rest.is_empty() || minute > 59 || second > 59 {
        return None;
    }
    if let Some(pm) = half {
        if !(1..=12).contains(&hour) {
            return None;
        }
        hour = hour % 12 + if pm { 12 } else { 0 };
    }
    (hour <= 23).then(|| (hour * 3600 + minute * 60 + second) * NANOS_PER_SECOND + nanos)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(hour: i64, minute: i64, second: i64, nanos: i64) -> Option<i64> {
        Some((hour * 3600 + minute * 60 + second) * NANOS_PER_SECOND + nanos)
    }

    // Theo ghi chú của SparkDateTimeUtils.stringToTime và parseTimestampString.
    #[test]
    fn doc_time_mac_dinh() {
        assert_eq!(parse_time(b"00:12:00"), at(0, 12, 0, 0));
        assert_eq!(parse_time(b" 1:2:3.5 "), at(1, 2, 3, 500_000_000));
        assert_eq!(parse_time(b"12:30 am"), at(0, 30, 0, 0));
        assert_eq!(parse_time(b"1:00:00PM"), at(13, 0, 0, 0));
        assert_eq!(parse_time(b"T12"), at(12, 0, 0, 0));
        assert_eq!(
            parse_time(b"23:59:59.1234567891"),
            at(23, 59, 59, 123_456_789)
        );
        for text in [
            "12",
            " T12",
            "24:00",
            "13:00 PM",
            "12:60",
            "12:30:45Z",
            "-1:00",
            "",
        ] {
            assert_eq!(parse_time(text.as_bytes()), None, "{text}");
        }
    }

    #[test]
    fn doc_time_theo_mau() {
        let pattern = TimePattern::new(b"HH.mm.ss.SSSSSS").unwrap();
        assert_eq!(
            pattern.parse(b"12.10.05.999999"),
            at(12, 10, 5, 999_999_000)
        );
        assert_eq!(pattern.parse(b"foo"), None);
        assert!(TimePattern::new(b"yyyy HH").is_none());
    }

    // Theo SecondsToTimestamp: DECIMAL dùng longValueExact.
    #[test]
    fn giay_le_thanh_micro_giay() {
        assert_eq!(micros_of(1_230, 3), Some(1_230_000));
        assert_eq!(micros_of(12_345_670, 7), Some(1_234_567));
        assert_eq!(micros_of(12_345_671, 7), None);
        assert_eq!(micros_of(i128::from(i64::MAX), 0), None);
        assert_eq!(float_micros(1.5), Some(1_500_000));
        assert_eq!(float_micros(f64::NAN), None);
    }

    // Theo IntervalUtils: DECIMAL làm tròn HALF_UP.
    #[test]
    fn lam_tron_half_up() {
        assert_eq!(half_up(15, 10), 2);
        assert_eq!(half_up(-15, 10), -2);
        assert_eq!(half_up(14, 10), 1);
        assert_eq!(rescale(1_500_000, 6, 0), Some(2));
    }
}
