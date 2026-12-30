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

//! Hàm trên INTERVAL ANSI. Năm tháng là Int32 số tháng, ngày giờ là Int64 số micro giây.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, Decimal128Array, Float64Array, Int64Array,
    PrimitiveArray,
};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Decimal128Type, Float64Type, Int32Type, Int64Type,
    Int8Type, TimeUnit, TimestampMicrosecondType,
};

use super::timestamp::{add_months, resolve, to_micros};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::time_zone::TimeZone;
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;
const SECONDS_PER_DAY: i64 = 86_400;
const MONTHS_PER_YEAR: i32 = 12;

/// Giờ địa phương vượt mức này thì kết quả chắc chắn không còn nằm trong i64 micro giây.
const MAX_LOCAL_SECONDS: u64 = (i64::MAX / MICROS_PER_SECOND + SECONDS_PER_DAY) as u64;

/// Độ dài tối đa của một chuỗi INTERVAL, dùng để chặn tràn offset.
const MAX_TEXT: usize = 64;

/// Số hiệu trường của `DayTimeIntervalType` và `YearMonthIntervalType`.
const DAY: i32 = 0;
const HOUR: i32 = 1;
const MINUTE: i32 = 2;
const SECOND: i32 = 3;
const YEAR: i32 = 0;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Date32, Decimal128, Int32, Int64, Int8, Timestamp};
    use TimeUnit::Microsecond;

    if !matches!(call.mode, EvalMode::Ansi | EvalMode::Legacy) {
        return Err(call.unsupported());
    }
    let (kernel, result, raises) = match (call.function, call.arg_types().as_slice()) {
        (
            Function::IntervalMultiply | Function::IntervalDivide,
            [interval @ (Int32 | Int64), number],
        ) if is_number(number) => {
            let divide = call.function == Function::IntervalDivide;
            (IntervalKernel::Scale { divide }, (*interval).clone(), true)
        }
        (Function::TimestampAddInterval, [ts @ Timestamp(Microsecond, tz), Int64]) => {
            let zone = zone_of(&call, tz.is_some())?;
            let kernel = IntervalKernel::AddDayTime {
                zone,
                tz: tz.clone(),
            };
            (kernel, (*ts).clone(), true)
        }
        (Function::TimestampAddMonths, [ts @ Timestamp(Microsecond, tz), Int32]) => {
            let zone = zone_of(&call, tz.is_some())?;
            let kernel = IntervalKernel::AddMonths {
                zone,
                tz: tz.clone(),
            };
            (kernel, (*ts).clone(), true)
        }
        (
            Function::SubtractTimestamps,
            [Timestamp(Microsecond, end), Timestamp(Microsecond, start)],
        ) if end.is_some() == start.is_some() => {
            let zone = zone_of(&call, end.is_some())?;
            (IntervalKernel::SubtractTimestamps { zone }, Int64, true)
        }
        (Function::SubtractDates, [Date32, Date32]) => (IntervalKernel::SubtractDates, Int64, true),
        (Function::MakeDtInterval, [Int32, Int32, Int32, Decimal128(18, 6)]) => {
            (IntervalKernel::MakeDayTime, Int64, true)
        }
        (Function::MakeYmInterval, [Int32, Int32]) => (IntervalKernel::MakeYearMonth, Int32, true),
        (Function::IntervalExtract, [from @ (Int32 | Int64)]) => {
            let (field, result) = match (call.unit.as_str(), from) {
                ("YEAR", Int32) => (Field::Years, Int32),
                ("MONTH", Int32) => (Field::Months, Int8),
                ("DAY", Int64) => (Field::Days, Int32),
                ("HOUR", Int64) => (Field::Hours, Int8),
                ("MINUTE", Int64) => (Field::Minutes, Int8),
                ("SECOND", Int64) => (Field::Seconds, Decimal128(8, 6)),
                _ => return Err(call.unsupported()),
            };
            (IntervalKernel::Extract(field), result, false)
        }
        (Function::IntervalToString, [Int32 | Int64]) => {
            let kernel = IntervalKernel::Text {
                start: call.count,
                end: call.index,
            };
            (kernel, Binary, false)
        }
        _ => return Err(call.unsupported()),
    };
    if call.data_type != result {
        return Err(call.unsupported());
    }
    Ok(call.null_intolerant(raises, kernel))
}

fn is_number(data_type: &DataType) -> bool {
    use DataType::{Decimal128, Float32, Float64, Int16, Int32, Int64, Int8};
    matches!(data_type, Int8 | Int16 | Int32 | Int64 | Float32 | Float64)
        || matches!(data_type, Decimal128(_, scale) if *scale >= 0)
}

/// TIMESTAMP dùng múi giờ của phiên, TIMESTAMP_NTZ dùng UTC.
fn zone_of(call: &Call, zoned: bool) -> Result<Arc<TimeZone>> {
    if !zoned {
        return Ok(Arc::new(TimeZone::utc()));
    }
    call.zone.clone().ok_or_else(|| call.unsupported())
}

#[derive(Debug, Clone, Copy)]
enum Field {
    Years,
    Months,
    Days,
    Hours,
    Minutes,
    Seconds,
}

#[derive(Debug)]
enum IntervalKernel {
    /// Nhân hoặc chia INTERVAL với một số.
    Scale {
        divide: bool,
    },
    AddDayTime {
        zone: Arc<TimeZone>,
        tz: Option<Arc<str>>,
    },
    AddMonths {
        zone: Arc<TimeZone>,
        tz: Option<Arc<str>>,
    },
    SubtractTimestamps {
        zone: Arc<TimeZone>,
    },
    SubtractDates,
    MakeDayTime,
    MakeYearMonth,
    Extract(Field),
    Text {
        start: i32,
        end: i32,
    },
}

impl Kernel for IntervalKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let rows = args[0].len();
        match self {
            Self::Scale { divide } => scale_rows(args, nulls, *divide),
            Self::AddDayTime { zone, tz } => {
                let times = args[0].as_primitive::<TimestampMicrosecondType>();
                let intervals = args[1].as_primitive::<Int64Type>();
                let values = map_rows::<TimestampMicrosecondType>(rows, nulls, |row| {
                    add_day_time(zone, times.value(row), intervals.value(row))
                })?;
                Ok(Arc::new(values.with_timezone_opt(tz.clone())))
            }
            Self::AddMonths { zone, tz } => {
                let times = args[0].as_primitive::<TimestampMicrosecondType>();
                let months = args[1].as_primitive::<Int32Type>();
                let values = map_rows::<TimestampMicrosecondType>(rows, nulls, |row| {
                    shift_local(zone, times.value(row), 0, months.value(row).into())
                })?;
                Ok(Arc::new(values.with_timezone_opt(tz.clone())))
            }
            Self::SubtractTimestamps { zone } => {
                let ends = args[0].as_primitive::<TimestampMicrosecondType>();
                let starts = args[1].as_primitive::<TimestampMicrosecondType>();
                let values = map_rows::<Int64Type>(rows, nulls, |row| {
                    local_difference(zone, starts.value(row), ends.value(row))
                })?;
                Ok(Arc::new(values))
            }
            Self::SubtractDates => {
                let ends = args[0].as_primitive::<Date32Type>();
                let starts = args[1].as_primitive::<Date32Type>();
                let values = map_rows::<Int64Type>(rows, nulls, |row| {
                    let days = i64::from(ends.value(row)) - i64::from(starts.value(row));
                    days.checked_mul(MICROS_PER_DAY)
                })?;
                Ok(Arc::new(values))
            }
            Self::MakeDayTime => {
                let days = args[0].as_primitive::<Int32Type>();
                let hours = args[1].as_primitive::<Int32Type>();
                let minutes = args[2].as_primitive::<Int32Type>();
                let seconds = args[3].as_primitive::<Decimal128Type>();
                let values = map_rows::<Int64Type>(rows, nulls, |row| {
                    // Thứ tự cộng giống makeDayTimeInterval để tràn ở cùng một dòng
                    i64::try_from(seconds.value(row))
                        .ok()?
                        .checked_add(i64::from(days.value(row)).checked_mul(MICROS_PER_DAY)?)?
                        .checked_add(i64::from(hours.value(row)).checked_mul(MICROS_PER_HOUR)?)?
                        .checked_add(i64::from(minutes.value(row)).checked_mul(MICROS_PER_MINUTE)?)
                })?;
                Ok(Arc::new(values))
            }
            Self::MakeYearMonth => {
                let years = args[0].as_primitive::<Int32Type>();
                let months = args[1].as_primitive::<Int32Type>();
                let values = map_rows::<Int32Type>(rows, nulls, |row| {
                    years
                        .value(row)
                        .checked_mul(MONTHS_PER_YEAR)?
                        .checked_add(months.value(row))
                })?;
                Ok(Arc::new(values))
            }
            Self::Extract(field) => extract(&args[0], *field),
            Self::Text { start, end } => text_rows(&args[0], nulls, *start, *end),
        }
    }
}

/// Tính từng dòng có đủ đối số, None là dòng phải báo lỗi.
fn map_rows<T: ArrowPrimitiveType>(
    rows: usize,
    nulls: Option<&NullBuffer>,
    op: impl Fn(usize) -> Option<T::Native>,
) -> std::result::Result<PrimitiveArray<T>, KernelError> {
    (0..rows)
        .map(|row| {
            if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                return Ok(None);
            }
            op(row).map(Some).ok_or(KernelError::Row(row))
        })
        .collect()
}

/// Vế số của phép nhân chia.
pub(super) enum Number {
    Integral(Int64Array),
    Floating(Float64Array),
    /// Giá trị chưa chia và mười mũ scale.
    Decimal(Decimal128Array, i128),
}

impl Number {
    pub(super) fn new(array: &ArrayRef) -> std::result::Result<Self, KernelError> {
        Ok(match array.data_type() {
            DataType::Float32 | DataType::Float64 => {
                let values = cast(array, &DataType::Float64)?;
                Self::Floating(values.as_primitive::<Float64Type>().clone())
            }
            &DataType::Decimal128(_, scale) => {
                let factor = 10_i128.pow(u32::from(scale.unsigned_abs()));
                Self::Decimal(array.as_primitive::<Decimal128Type>().clone(), factor)
            }
            _ => {
                let values = cast(array, &DataType::Int64)?;
                Self::Integral(values.as_primitive::<Int64Type>().clone())
            }
        })
    }

    /// Kết quả làm tròn HALF_UP, None khi chia cho 0 hoặc ra ngoài i64.
    pub(super) fn apply(&self, interval: i64, row: usize, divide: bool) -> Option<i64> {
        match self {
            Self::Integral(values) => {
                let (left, right) = (i128::from(interval), i128::from(values.value(row)));
                let result = if !divide {
                    left.checked_mul(right)?
                } else if right == 0 {
                    return None;
                } else {
                    half_up(left, right)
                };
                i64::try_from(result).ok()
            }
            Self::Floating(values) => {
                let right = values.value(row);
                let result = if !divide {
                    interval as f64 * right
                } else if right == 0.0 {
                    return None;
                } else {
                    interval as f64 / right
                };
                round_to_long(result)
            }
            // Chỉ có phép nhân, chia cho DECIMAL do Spark làm
            Self::Decimal(values, factor) => {
                if divide {
                    return None;
                }
                let product = i128::from(interval).checked_mul(values.value(row))?;
                i64::try_from(half_up(product, *factor)).ok()
            }
        }
    }
}

/// Chia làm tròn nửa ra xa số 0, `right` phải khác 0.
fn half_up(left: i128, right: i128) -> i128 {
    let quotient = left / right;
    let remainder = (left % right).unsigned_abs();
    if remainder < right.unsigned_abs() - remainder {
        quotient
    } else if (left < 0) == (right < 0) {
        quotient + 1
    } else {
        quotient - 1
    }
}

/// Như `DoubleMath.roundToLong` với HALF_UP, None cho NaN, vô cực và số quá lớn.
fn round_to_long(value: f64) -> Option<i64> {
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    let rounded = value.round();
    (-LIMIT..LIMIT).contains(&rounded).then_some(rounded as i64)
}

fn scale_rows(
    args: &[ArrayRef],
    nulls: Option<&NullBuffer>,
    divide: bool,
) -> std::result::Result<ArrayRef, KernelError> {
    let rows = args[0].len();
    let number = Number::new(&args[1])?;
    if args[0].data_type() == &DataType::Int32 {
        let months = args[0].as_primitive::<Int32Type>();
        let values = map_rows::<Int32Type>(rows, nulls, |row| {
            let result = number.apply(months.value(row).into(), row, divide)?;
            i32::try_from(result).ok()
        })?;
        Ok(Arc::new(values))
    } else {
        let micros = args[0].as_primitive::<Int64Type>();
        let values = map_rows::<Int64Type>(rows, nulls, |row| {
            number.apply(micros.value(row), row, divide)
        })?;
        Ok(Arc::new(values))
    }
}

/// Cộng ngày và tháng theo lịch địa phương như `ZonedDateTime.plusDays` và `plusMonths`.
fn shift_local(zone: &TimeZone, micros: i64, days: i64, months: i64) -> Option<i64> {
    if days == 0 && months == 0 {
        return Some(micros);
    }
    let seconds = micros.div_euclid(MICROS_PER_SECOND);
    let offset = zone.offset_at(seconds);
    let mut local = seconds + offset + days.checked_mul(SECONDS_PER_DAY)?;
    if months != 0 {
        let date = local.div_euclid(SECONDS_PER_DAY);
        local += (add_months(date, months) - date) * SECONDS_PER_DAY;
    }
    if local.unsigned_abs() > MAX_LOCAL_SECONDS {
        return None;
    }
    to_micros(
        resolve(zone, local, offset),
        micros.rem_euclid(MICROS_PER_SECOND),
    )
}

/// Như `timestampAddDayTime`: cộng số ngày theo lịch, phần dưới một ngày theo trục thời gian.
fn add_day_time(zone: &TimeZone, micros: i64, interval: i64) -> Option<i64> {
    let days = interval / MICROS_PER_DAY;
    shift_local(zone, micros, days, 0)?.checked_add(interval % MICROS_PER_DAY)
}

/// Cộng số tháng, hoặc khoảng ngày giờ khi `months` bằng 0. None khi tràn.
pub(crate) fn add_interval(zone: &TimeZone, micros: i64, months: i32, span: i64) -> Option<i64> {
    match months {
        0 => add_day_time(zone, micros, span),
        _ => shift_local(zone, micros, 0, i64::from(months)),
    }
}

/// Khoảng cách giữa hai giờ địa phương tính bằng micro giây.
fn local_difference(zone: &TimeZone, start: i64, end: i64) -> Option<i64> {
    let local = |micros: i64| {
        let offset = zone.offset_at(micros.div_euclid(MICROS_PER_SECOND));
        i128::from(micros) + i128::from(offset) * i128::from(MICROS_PER_SECOND)
    };
    i64::try_from(local(end) - local(start)).ok()
}

fn extract(array: &ArrayRef, field: Field) -> std::result::Result<ArrayRef, KernelError> {
    Ok(match field {
        Field::Years => {
            let months = array.as_primitive::<Int32Type>();
            Arc::new(months.unary::<_, Int32Type>(|m| m / MONTHS_PER_YEAR))
        }
        Field::Months => {
            let months = array.as_primitive::<Int32Type>();
            Arc::new(months.unary::<_, Int8Type>(|m| (m % MONTHS_PER_YEAR) as i8))
        }
        Field::Days => {
            let micros = array.as_primitive::<Int64Type>();
            Arc::new(micros.unary::<_, Int32Type>(|m| (m / MICROS_PER_DAY) as i32))
        }
        Field::Hours => {
            let micros = array.as_primitive::<Int64Type>();
            let hour = |m: i64| (m % MICROS_PER_DAY / MICROS_PER_HOUR) as i8;
            Arc::new(micros.unary::<_, Int8Type>(hour))
        }
        Field::Minutes => {
            let micros = array.as_primitive::<Int64Type>();
            let minute = |m: i64| (m % MICROS_PER_HOUR / MICROS_PER_MINUTE) as i8;
            Arc::new(micros.unary::<_, Int8Type>(minute))
        }
        Field::Seconds => {
            let micros = array.as_primitive::<Int64Type>();
            let values = micros.unary::<_, Decimal128Type>(|m| i128::from(m % MICROS_PER_MINUTE));
            Arc::new(values.with_precision_and_scale(8, 6)?)
        }
    })
}

fn text_rows(
    array: &ArrayRef,
    nulls: Option<&NullBuffer>,
    start: i32,
    end: i32,
) -> std::result::Result<ArrayRef, KernelError> {
    let rows = array.len();
    if rows > i32::MAX as usize / MAX_TEXT {
        return Err(EngineError::BatchTooLarge.into());
    }
    let year_months = array.data_type() == &DataType::Int32;
    let mut builder = BinaryBuilder::with_capacity(rows, rows * 32);
    for row in 0..rows {
        if nulls.is_some_and(|nulls| nulls.is_null(row)) {
            builder.append_null();
        } else if year_months {
            let months = array.as_primitive::<Int32Type>().value(row);
            builder.append_value(year_month_text(months, start, end));
        } else {
            let micros = array.as_primitive::<Int64Type>().value(row);
            builder.append_value(day_time_text(micros, start, end));
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// Như `toYearMonthIntervalString` kiểu ANSI.
pub(super) fn year_month_text(months: i32, start: i32, end: i32) -> String {
    let sign = if months < 0 { "-" } else { "" };
    let absolute = i64::from(months).abs();
    let (year, month) = (absolute / 12, absolute % 12);
    if start != end {
        format!("INTERVAL '{sign}{year}-{month}' YEAR TO MONTH")
    } else if start == YEAR {
        format!("INTERVAL '{sign}{year}' YEAR")
    } else {
        format!("INTERVAL '{months}' MONTH")
    }
}

/// Số giây có phần lẻ, đủ hai chữ số nguyên và bỏ số 0 ở cuối.
fn seconds_text(micros: i64) -> String {
    let (whole, fraction) = (micros / MICROS_PER_SECOND, micros % MICROS_PER_SECOND);
    let mut text = format!("{whole:02}");
    if fraction != 0 {
        let digits = format!(".{fraction:06}");
        text.push_str(digits.trim_end_matches('0'));
    }
    text
}

fn field_name(field: i32) -> &'static str {
    match field {
        DAY => "DAY",
        HOUR => "HOUR",
        MINUTE => "MINUTE",
        _ => "SECOND",
    }
}

/// Như `toDayTimeIntervalString` kiểu ANSI.
pub(super) fn day_time_text(micros: i64, start: i32, end: i32) -> String {
    let suffix = if start == end {
        field_name(start).to_string()
    } else {
        format!("{} TO {}", field_name(start), field_name(end))
    };
    if micros == i64::MIN {
        // Số nhỏ nhất không đổi dấu được nên Spark viết sẵn chuỗi
        const BASE: &str = "-106751991 04:00:54.775808000";
        let first = match start {
            DAY => "-106751991",
            HOUR => "-2562047788",
            MINUTE => "-153722867280",
            _ => "-9223372036854.775808",
        };
        let following = if start == end {
            ""
        } else {
            let from = match start {
                DAY => 10,
                HOUR => 13,
                _ => 16,
            };
            let to = match end {
                HOUR => 13,
                MINUTE => 16,
                _ => 26,
            };
            &BASE[from..to]
        };
        return format!("INTERVAL '{first}{following}' {suffix}");
    }
    let mut text = String::from(if micros < 0 { "-" } else { "" });
    let mut rest = micros.abs();
    match start {
        DAY => {
            text.push_str(&(rest / MICROS_PER_DAY).to_string());
            rest %= MICROS_PER_DAY;
        }
        HOUR => {
            text.push_str(&format!("{:02}", rest / MICROS_PER_HOUR));
            rest %= MICROS_PER_HOUR;
        }
        MINUTE => {
            text.push_str(&format!("{:02}", rest / MICROS_PER_MINUTE));
            rest %= MICROS_PER_MINUTE;
        }
        _ => text.push_str(&seconds_text(rest)),
    }
    if start < HOUR && HOUR <= end {
        text.push_str(&format!(" {:02}", rest / MICROS_PER_HOUR));
        rest %= MICROS_PER_HOUR;
    }
    if start < MINUTE && MINUTE <= end {
        text.push_str(&format!(":{:02}", rest / MICROS_PER_MINUTE));
        rest %= MICROS_PER_MINUTE;
    }
    if start < SECOND && SECOND <= end {
        text.push(':');
        text.push_str(&seconds_text(rest));
    }
    format!("INTERVAL '{text}' {suffix}")
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int32Array, TimestampMicrosecondArray};

    use super::*;

    const MONTH: i32 = 1;

    // Theo MultiplyYMInterval và IntervalMathUtils.divide: làm tròn HALF_UP.
    #[test]
    fn nhan_chia_nam_thang_lam_tron_nua_ra_xa_khong() {
        let months: ArrayRef = Arc::new(Int32Array::from(vec![5, -5, 1000]));
        let numbers: ArrayRef = Arc::new(Float64Array::from(vec![1.5, 1.5, 0.001]));
        let result = IntervalKernel::Scale { divide: false }
            .evaluate(&[months.clone(), numbers], None)
            .ok()
            .unwrap();
        assert_eq!(result.as_primitive::<Int32Type>().values(), &[8, -8, 1]);
        let divisors: ArrayRef = Arc::new(Int64Array::from(vec![2, 2, 3]));
        let result = IntervalKernel::Scale { divide: true }
            .evaluate(&[months, divisors], None)
            .ok()
            .unwrap();
        assert_eq!(result.as_primitive::<Int32Type>().values(), &[3, -3, 333]);
    }

    // Theo IntervalMathUtils.divide: chia 0 và Long.MIN chia -1 đều báo lỗi.
    #[test]
    fn chia_cho_khong_va_tran_bao_loi_dung_dong() {
        let micros: ArrayRef = Arc::new(Int64Array::from(vec![10, i64::MIN]));
        for divisor in [vec![1_i64, 0], vec![1, -1]] {
            let divisor: ArrayRef = Arc::new(Int64Array::from(divisor));
            let result =
                IntervalKernel::Scale { divide: true }.evaluate(&[micros.clone(), divisor], None);
            assert!(matches!(result, Err(KernelError::Row(1))));
        }
        assert_eq!(round_to_long(f64::NAN), None);
        assert_eq!(round_to_long(f64::INFINITY), None);
    }

    // Theo SparkIntervalUtils.toYearMonthIntervalString và toDayTimeIntervalString.
    #[test]
    fn chuoi_interval_theo_truong_dau_cuoi() {
        assert_eq!(
            year_month_text(14, YEAR, MONTH),
            "INTERVAL '1-2' YEAR TO MONTH"
        );
        assert_eq!(year_month_text(-14, MONTH, MONTH), "INTERVAL '-14' MONTH");
        assert_eq!(year_month_text(-11, YEAR, YEAR), "INTERVAL '-0' YEAR");
        let micros = MICROS_PER_DAY + 2 * MICROS_PER_HOUR + 3 * MICROS_PER_MINUTE + 4_001_000;
        assert_eq!(
            day_time_text(micros, DAY, SECOND),
            "INTERVAL '1 02:03:04.001' DAY TO SECOND"
        );
        assert_eq!(
            day_time_text(-1, SECOND, SECOND),
            "INTERVAL '-00.000001' SECOND"
        );
        assert_eq!(
            day_time_text(i64::MIN, DAY, SECOND),
            "INTERVAL '-106751991 04:00:54.775808' DAY TO SECOND"
        );
        assert_eq!(
            day_time_text(i64::MIN, HOUR, MINUTE),
            "INTERVAL '-2562047788:00' HOUR TO MINUTE"
        );
    }

    // Theo các biểu thức ExtractANSIInterval: phép chia cắt về 0 nên giữ dấu âm.
    #[test]
    fn trich_truong_giu_dau_am() {
        let micros: ArrayRef = Arc::new(Int64Array::from(vec![
            -(MICROS_PER_DAY + 2 * MICROS_PER_HOUR + 3 * MICROS_PER_MINUTE + 4_500_000),
        ]));
        let days = extract(&micros, Field::Days).ok().unwrap();
        assert_eq!(days.as_primitive::<Int32Type>().value(0), -1);
        let hours = extract(&micros, Field::Hours).ok().unwrap();
        assert_eq!(hours.as_primitive::<Int8Type>().value(0), -2);
        let seconds = extract(&micros, Field::Seconds).ok().unwrap();
        assert_eq!(
            seconds.as_primitive::<Decimal128Type>().value(0),
            -4_500_000
        );
    }

    // Theo LocalDate.plusMonths: 1970-01-31 thêm một tháng thành 1970-02-28.
    #[test]
    fn cong_thang_va_ngay_o_utc() {
        let kernel = IntervalKernel::AddMonths {
            zone: Arc::new(TimeZone::utc()),
            tz: None,
        };
        let times: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![
            30 * MICROS_PER_DAY + 5,
        ]));
        let months: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        let result = kernel.evaluate(&[times, months], None).ok().unwrap();
        let value = result.as_primitive::<TimestampMicrosecondType>().value(0);
        assert_eq!(value, 58 * MICROS_PER_DAY + 5);
        assert_eq!(add_day_time(&TimeZone::utc(), i64::MAX, 1), None);
    }
}
