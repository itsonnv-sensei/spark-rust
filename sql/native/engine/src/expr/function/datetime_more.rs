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

//! Bản try của phép tính ngày giờ, dựng TIMESTAMP, đổi TIME và đổi kiểu dùng cho cửa sổ.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, PrimitiveArray};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Decimal128Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use super::interval::Number;
use super::time::add_interval as add_time;
use super::timestamp::to_micros;
use super::{add_interval, add_months, Call, Kernel, KernelError};
use crate::error::Result;
use crate::expr::string_time::{epoch_day, second_of_day};
use crate::expr::time_zone::TimeZone;
use crate::expr::ExprRef;
use crate::proto::literal::Value;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

const MICROS_PER_SECOND: i64 = 1_000_000;
const NANOS_PER_MICRO: i64 = 1_000;
const NANOS_PER_SECOND: i64 = 1_000_000_000;
const NANOS_PER_DAY: i64 = 86_400 * NANOS_PER_SECOND;
const SECONDS_PER_DAY: i64 = 86_400;
/// Năm lớn nhất mà `java.time` nhận.
const MAX_YEAR: i64 = 999_999_999;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let (kernel, result, raises) = plan(&call)?;
    if call.data_type != result {
        return Err(call.unsupported());
    }
    Ok(call.null_intolerant(raises, kernel))
}

/// Chọn kernel, kiểu kết quả và việc hàm có thể báo lỗi hay không.
fn plan(call: &Call) -> Result<(DateTimeKernel, DataType, bool)> {
    use DataType::{Binary, Date32, Decimal128, Float32, Float64};
    use DataType::{Int16, Int32, Int64, Int8, Timestamp};
    const US: TimeUnit = TimeUnit::Microsecond;

    let is_try = call.mode == EvalMode::Try;
    let strict = call.mode == EvalMode::Ansi;
    if call.mode == EvalMode::Unspecified {
        return Err(call.unsupported());
    }
    let types = call.arg_types();
    let planned = match (call.function, types.as_slice()) {
        (Function::PreciseTimestamp, [Timestamp(US, _)]) => {
            (DateTimeKernel::Reinterpret(Int64), Int64, false)
        }
        (Function::PreciseTimestamp, [Int64]) => {
            let to = call.data_type.clone();
            if !matches!(to, Timestamp(US, _)) {
                return Err(call.unsupported());
            }
            (DateTimeKernel::Reinterpret(to.clone()), to, false)
        }
        (Function::TryNegate | Function::TryAbs, [from @ (Int8 | Int16 | Int32 | Int64)])
            if is_try =>
        {
            let abs = call.function == Function::TryAbs;
            (DateTimeKernel::Negate { abs }, (*from).clone(), false)
        }
        (Function::TryDateAdd | Function::TryDateSub, [Date32, Int8 | Int16 | Int32]) if is_try => {
            let subtract = call.function == Function::TryDateSub;
            (DateTimeKernel::DateShift { subtract }, Date32, false)
        }
        (Function::TryDateAddMonths, [Date32, Int32]) if is_try => {
            (DateTimeKernel::DateMonths, Date32, false)
        }
        (Function::TryTimestampAddInterval, [ts @ Timestamp(US, tz), Int64]) if is_try => {
            let zone = zone_of(call, tz.is_some())?;
            let tz = tz.clone();
            (DateTimeKernel::DayTime { zone, tz }, (*ts).clone(), false)
        }
        (Function::TryTimestampAddMonths, [ts @ Timestamp(US, tz), Int32]) if is_try => {
            let zone = zone_of(call, tz.is_some())?;
            let tz = tz.clone();
            (DateTimeKernel::Months { zone, tz }, (*ts).clone(), false)
        }
        (
            Function::TryIntervalMultiply | Function::TryIntervalDivide,
            [interval @ (Int32 | Int64), number],
        ) if is_try && is_number(number) => {
            let divide = call.function == Function::TryIntervalDivide;
            (DateTimeKernel::Scale { divide }, (*interval).clone(), false)
        }
        (Function::TryTimeAddInterval, [Int64, Int32, Int64, Int8, Int32]) if is_try => {
            let precision = match call.constants.get(4) {
                Some(Some(literal)) => match literal.value {
                    Some(Value::Integral(p @ 0..=9)) => p as u32,
                    _ => return Err(call.unsupported()),
                },
                _ => return Err(call.unsupported()),
            };
            let step = 10_i64.pow(9 - precision);
            (DateTimeKernel::TimeAdd { step }, Int64, false)
        }
        (Function::MakeTimestamp, [Int32, Int32, Int32, Int32, Int32, Decimal128(16, 6)]) => {
            let Timestamp(US, tz) = &call.data_type else {
                return Err(call.unsupported());
            };
            let zone = zone_of(call, tz.is_some())?;
            let tz = tz.clone();
            let kernel = DateTimeKernel::Make { zone, tz, strict };
            // Tràn micro giây báo lỗi ở cả hai chế độ.
            (kernel, call.data_type.clone(), true)
        }
        (Function::MakeTimestampFromTime, [Date32, Int64] | [Date32, Int64, Binary]) => {
            let Timestamp(US, tz) = &call.data_type else {
                return Err(call.unsupported());
            };
            // Chỉ bản TIMESTAMP nhận tên múi giờ, JVM đã bảo đảm đó là múi giờ của phiên.
            if tz.is_some() != (types.len() == 3) {
                return Err(call.unsupported());
            }
            let zone = zone_of(call, tz.is_some())?;
            let tz = tz.clone();
            let kernel = DateTimeKernel::FromTime { zone, tz, strict };
            (kernel, call.data_type.clone(), strict)
        }
        (Function::TimeFrom, [from]) if strict => {
            let nanos = match call.unit.as_str() {
                "SECOND" => NANOS_PER_SECOND,
                "MILLISECOND" => 1_000_000,
                "MICROSECOND" => NANOS_PER_MICRO,
                _ => return Err(call.unsupported()),
            };
            let seconds = nanos == NANOS_PER_SECOND;
            let supported = match from {
                Int8 | Int16 | Int32 | Int64 => true,
                Float32 | Float64 => seconds,
                Decimal128(_, scale) => seconds && (0..=9).contains(scale),
                _ => false,
            };
            if !supported {
                return Err(call.unsupported());
            }
            (DateTimeKernel::TimeFrom { nanos }, Int64, true)
        }
        (Function::TimeTo, [Int64]) => match call.unit.as_str() {
            "SECOND" => (DateTimeKernel::TimeSeconds, Decimal128(14, 6), false),
            "MILLISECOND" => (DateTimeKernel::TimeDivide(1_000_000), Int64, false),
            "MICROSECOND" => (DateTimeKernel::TimeDivide(NANOS_PER_MICRO), Int64, false),
            _ => return Err(call.unsupported()),
        },
        _ => return Err(call.unsupported()),
    };
    Ok(planned)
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

#[derive(Debug)]
enum DateTimeKernel {
    /// Đổi qua lại giữa TIMESTAMP và BIGINT, giữ nguyên số micro giây.
    Reinterpret(DataType),
    Negate {
        abs: bool,
    },
    DateShift {
        subtract: bool,
    },
    DateMonths,
    DayTime {
        zone: Arc<TimeZone>,
        tz: Option<Arc<str>>,
    },
    Months {
        zone: Arc<TimeZone>,
        tz: Option<Arc<str>>,
    },
    Scale {
        divide: bool,
    },
    TimeAdd {
        step: i64,
    },
    Make {
        zone: Arc<TimeZone>,
        tz: Option<Arc<str>>,
        strict: bool,
    },
    FromTime {
        zone: Arc<TimeZone>,
        tz: Option<Arc<str>>,
        strict: bool,
    },
    TimeFrom {
        nanos: i64,
    },
    TimeSeconds,
    TimeDivide(i64),
}

/// Dòng phải báo lỗi.
struct Raise;

/// Giá trị None thành lỗi khi `strict`, ngược lại thành null.
fn or_null<T>(value: Option<T>, strict: bool) -> std::result::Result<Option<T>, Raise> {
    match value {
        None if strict => Err(Raise),
        other => Ok(other),
    }
}

/// Tính từng dòng có đủ đối số.
fn map_rows<T: ArrowPrimitiveType>(
    rows: usize,
    nulls: Option<&NullBuffer>,
    op: impl Fn(usize) -> std::result::Result<Option<T::Native>, Raise>,
) -> std::result::Result<PrimitiveArray<T>, KernelError> {
    (0..rows)
        .map(|row| {
            if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                return Ok(None);
            }
            op(row).map_err(|Raise| KernelError::Row(row))
        })
        .collect()
}

/// Đổi dấu hoặc lấy trị tuyệt đối, giá trị nhỏ nhất cho null.
fn negate(
    input: &ArrayRef,
    abs: bool,
    nulls: Option<&NullBuffer>,
) -> std::result::Result<ArrayRef, KernelError> {
    macro_rules! apply {
        ($arrow:ty, $native:ty) => {{
            let values = input.as_primitive::<$arrow>();
            let result = map_rows::<$arrow>(input.len(), nulls, |row| {
                let value: $native = values.value(row);
                Ok(if abs {
                    value.checked_abs()
                } else {
                    value.checked_neg()
                })
            })?;
            Arc::new(result) as ArrayRef
        }};
    }
    Ok(match input.data_type() {
        DataType::Int8 => apply!(Int8Type, i8),
        DataType::Int16 => apply!(Int16Type, i16),
        DataType::Int32 => apply!(Int32Type, i32),
        _ => apply!(Int64Type, i64),
    })
}

/// Giờ địa phương tính bằng giây và phần micro, theo `makeTimestampMicros`.
/// None là các trường hợp Java ném DateTimeException.
pub(super) fn local_fields(
    date: [i64; 3],
    hour: i64,
    minute: i64,
    second_micros: i128,
) -> Option<(i64, i64)> {
    let micros = i64::try_from(second_micros).ok()?;
    let full = micros.div_euclid(MICROS_PER_SECOND);
    let fraction = micros.rem_euclid(MICROS_PER_SECOND);
    if !(0..=i64::from(i32::MAX)).contains(&full) {
        return None;
    }
    // Giây 60 không có phần lẻ được cộng thành một phút.
    let (second, extra) = match full {
        60 if fraction == 0 => (0, 60),
        60 => return None,
        _ => (full, 0),
    };
    let [year, month, day] = date;
    if !(-MAX_YEAR..=MAX_YEAR).contains(&year) {
        return None;
    }
    let days = epoch_day(year, month, day)?;
    let local = days * SECONDS_PER_DAY + second_of_day(hour, minute, second)? + extra;
    let last = epoch_day(MAX_YEAR, 12, 31)? * SECONDS_PER_DAY + SECONDS_PER_DAY - 1;
    (local <= last).then_some((local, fraction))
}

/// Ngày và TIME tính bằng nano giây thành micro giây, phần dưới micro bị bỏ.
fn date_time(zone: &TimeZone, days: i32, nanos: i64) -> Option<i64> {
    let local = i64::from(days) * SECONDS_PER_DAY + nanos.div_euclid(NANOS_PER_SECOND);
    let fraction = nanos.rem_euclid(NANOS_PER_SECOND) / NANOS_PER_MICRO;
    to_micros(zone.local_to_utc(local), fraction)
}

/// Số nguyên, số thực hoặc DECIMAL thành nano giây trong ngày, None khi ngoài một ngày.
fn time_from(input: &ArrayRef, row: usize, unit: i64) -> Option<i64> {
    let nanos = match input.data_type() {
        DataType::Float64 => {
            let value = input.as_primitive::<Float64Type>().value(row);
            // Ép kiểu bão hoà như Java, NaN và vô cực bị từ chối trước.
            value.is_finite().then_some((value * unit as f64) as i64)?
        }
        &DataType::Decimal128(_, scale) => {
            let factor = 10_i128.pow(9 - u32::from(scale.unsigned_abs()));
            let value = input.as_primitive::<Decimal128Type>().value(row);
            i64::try_from(value.checked_mul(factor)?).ok()?
        }
        _ => input
            .as_primitive::<Int64Type>()
            .value(row)
            .checked_mul(unit)?,
    };
    (0..NANOS_PER_DAY).contains(&nanos).then_some(nanos)
}

impl Kernel for DateTimeKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let rows = args[0].len();
        Ok(match self {
            Self::Reinterpret(DataType::Timestamp(_, tz)) => {
                let values = args[0].as_primitive::<Int64Type>();
                let values = values.unary::<_, TimestampMicrosecondType>(|v| v);
                Arc::new(values.with_timezone_opt(tz.clone()))
            }
            Self::Reinterpret(_) => {
                let values = args[0].as_primitive::<TimestampMicrosecondType>();
                Arc::new(values.unary::<_, Int64Type>(|v| v))
            }
            Self::Negate { abs } => negate(&args[0], *abs, nulls)?,
            Self::DateShift { subtract } => {
                let dates = args[0].as_primitive::<Date32Type>();
                let counts = cast(&args[1], &DataType::Int32)?;
                let counts = counts.as_primitive::<Int32Type>();
                Arc::new(map_rows::<Date32Type>(rows, nulls, |row| {
                    let (date, count) = (dates.value(row), counts.value(row));
                    Ok(if *subtract {
                        date.checked_sub(count)
                    } else {
                        date.checked_add(count)
                    })
                })?)
            }
            Self::DateMonths => {
                let dates = args[0].as_primitive::<Date32Type>();
                let months = args[1].as_primitive::<Int32Type>();
                Arc::new(map_rows::<Date32Type>(rows, nulls, |row| {
                    let moved = add_months(dates.value(row).into(), months.value(row).into());
                    Ok(i32::try_from(moved).ok())
                })?)
            }
            Self::DayTime { zone, tz } => {
                let times = args[0].as_primitive::<TimestampMicrosecondType>();
                let spans = args[1].as_primitive::<Int64Type>();
                let values = map_rows::<TimestampMicrosecondType>(rows, nulls, |row| {
                    Ok(add_interval(zone, times.value(row), 0, spans.value(row)))
                })?;
                Arc::new(values.with_timezone_opt(tz.clone()))
            }
            Self::Months { zone, tz } => {
                let times = args[0].as_primitive::<TimestampMicrosecondType>();
                let months = args[1].as_primitive::<Int32Type>();
                let values = map_rows::<TimestampMicrosecondType>(rows, nulls, |row| {
                    Ok(add_interval(zone, times.value(row), months.value(row), 0))
                })?;
                Arc::new(values.with_timezone_opt(tz.clone()))
            }
            Self::Scale { divide } => {
                let number = Number::new(&args[1])?;
                if args[0].data_type() == &DataType::Int32 {
                    let months = args[0].as_primitive::<Int32Type>();
                    Arc::new(map_rows::<Int32Type>(rows, nulls, |row| {
                        let result = number.apply(months.value(row).into(), row, *divide);
                        Ok(result.and_then(|v| i32::try_from(v).ok()))
                    })?)
                } else {
                    let micros = args[0].as_primitive::<Int64Type>();
                    Arc::new(map_rows::<Int64Type>(rows, nulls, |row| {
                        Ok(number.apply(micros.value(row), row, *divide))
                    })?)
                }
            }
            Self::TimeAdd { step } => {
                let times = args[0].as_primitive::<Int64Type>();
                let spans = args[2].as_primitive::<Int64Type>();
                Arc::new(map_rows::<Int64Type>(rows, nulls, |row| {
                    Ok(add_time(times.value(row), spans.value(row), *step))
                })?)
            }
            Self::Make { zone, tz, strict } => {
                let field = |i: usize| args[i].as_primitive::<Int32Type>();
                let (years, months, days) = (field(0), field(1), field(2));
                let (hours, minutes) = (field(3), field(4));
                let seconds = args[5].as_primitive::<Decimal128Type>();
                let values = map_rows::<TimestampMicrosecondType>(rows, nulls, |row| {
                    let date = [
                        years.value(row).into(),
                        months.value(row).into(),
                        days.value(row).into(),
                    ];
                    let fields = local_fields(
                        date,
                        hours.value(row).into(),
                        minutes.value(row).into(),
                        seconds.value(row),
                    );
                    match fields {
                        // Tràn micro giây là ArithmeticException, bản try cũng không bắt.
                        Some((local, fraction)) => to_micros(zone.local_to_utc(local), fraction)
                            .map(Some)
                            .ok_or(Raise),
                        None => or_null(None, *strict),
                    }
                })?;
                Arc::new(values.with_timezone_opt(tz.clone()))
            }
            Self::FromTime { zone, tz, strict } => {
                let dates = args[0].as_primitive::<Date32Type>();
                let times = args[1].as_primitive::<Int64Type>();
                let values = map_rows::<TimestampMicrosecondType>(rows, nulls, |row| {
                    or_null(date_time(zone, dates.value(row), times.value(row)), *strict)
                })?;
                Arc::new(values.with_timezone_opt(tz.clone()))
            }
            Self::TimeFrom { nanos } => {
                let input = match args[0].data_type() {
                    DataType::Float32 | DataType::Float64 => cast(&args[0], &DataType::Float64)?,
                    DataType::Decimal128(_, _) => Arc::clone(&args[0]),
                    _ => cast(&args[0], &DataType::Int64)?,
                };
                Arc::new(map_rows::<Int64Type>(rows, nulls, |row| {
                    or_null(time_from(&input, row, *nanos), true)
                })?)
            }
            Self::TimeSeconds => {
                let times = args[0].as_primitive::<Int64Type>();
                // TIME không âm nên cộng nửa đơn vị rồi chia là làm tròn HALF_UP.
                let values =
                    times.unary::<_, Decimal128Type>(|nanos| (i128::from(nanos) + 500) / 1_000);
                Arc::new(values.with_precision_and_scale(14, 6)?)
            }
            Self::TimeDivide(size) => {
                let times = args[0].as_primitive::<Int64Type>();
                Arc::new(times.unary::<_, Int64Type>(|nanos| nanos.div_euclid(*size)))
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int32Array, Int64Array};

    use super::*;

    // Theo ví dụ của MakeTimestamp trong datetimeExpressions.scala.
    #[test]
    fn truong_ngay_gio_cua_make_timestamp() {
        let day = epoch_day(2019, 6, 30).unwrap() * SECONDS_PER_DAY;
        let next = Some((day + SECONDS_PER_DAY, 0));
        assert_eq!(local_fields([2019, 6, 30], 23, 59, 60_000_000), next);
        assert_eq!(local_fields([2019, 6, 30], 23, 59, 60_000_001), None);
        assert_eq!(local_fields([2024, 13, 22], 15, 30, 0), None);
        assert_eq!(local_fields([2024, 1, 22], 15, 30, -1), None);
        let fraction = local_fields([1970, 1, 1], 6, 30, 45_887_000);
        assert_eq!(fraction, Some((23_445, 887_000)));
    }

    // Theo ví dụ của UnaryArithmeticOrNull: giá trị nhỏ nhất cho null.
    #[test]
    fn doi_dau_gia_tri_nho_nhat_cho_null() {
        let input: ArrayRef = Arc::new(Int32Array::from(vec![1, i32::MIN]));
        let result = negate(&input, false, None).ok().unwrap();
        let expected = Int32Array::from(vec![Some(-1), None]);
        assert_eq!(result.as_primitive::<Int32Type>(), &expected);
    }

    // Theo DateTimeUtils.timeFromMicros: chỉ nhận giá trị trong một ngày.
    #[test]
    fn time_ngoai_mot_ngay_bi_tu_choi() {
        let input: ArrayRef = Arc::new(Int64Array::from(vec![86_399_999_999, 86_400_000_000, -1]));
        let last = Some(86_399_999_999_000);
        assert_eq!(time_from(&input, 0, NANOS_PER_MICRO), last);
        assert_eq!(time_from(&input, 1, NANOS_PER_MICRO), None);
        assert_eq!(time_from(&input, 2, NANOS_PER_MICRO), None);
    }
}
