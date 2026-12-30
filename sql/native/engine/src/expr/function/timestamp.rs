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

//! Hàm trên TIMESTAMP và TIMESTAMP_NTZ, theo `DateTimeUtils` của Spark và `java.time`.

use std::sync::Arc;

use arrow::array::{new_null_array, Array, ArrayRef, AsArray, PrimitiveArray, RecordBatch};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Decimal128Type, Float64Type, Int32Type, Int64Type, TimeUnit,
    TimestampMicrosecondType,
};

use super::{Call, Kernel, KernelError};
use crate::error::Result;
use crate::expr::time_zone::TimeZone;
use crate::expr::{ExprRef, SparkExpr};
use crate::proto::literal::Value;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

const MICROS_PER_MILLI: i64 = 1_000;
const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;
const SECONDS_PER_DAY: i64 = 86_400;

/// Giờ địa phương vượt mức này thì kết quả chắc chắn không còn nằm trong i64 micro giây.
const MAX_LOCAL_SECONDS: u64 = (i64::MAX / MICROS_PER_SECOND + SECONDS_PER_DAY) as u64;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Boolean, Date32, Float64, Int16, Int32, Int64, Int8, Timestamp};
    use TimeUnit::Microsecond;

    // Các hàm này cho kết quả và lỗi giống nhau ở cả hai chế độ.
    if !matches!(call.mode, EvalMode::Ansi | EvalMode::Legacy) {
        return Err(call.unsupported());
    }
    let (kernel, result, raises) = match (call.function, call.arg_types().as_slice()) {
        (Function::Hour | Function::Minute | Function::Second, [Timestamp(Microsecond, tz)]) => {
            let field = match call.function {
                Function::Hour => TimeField::Hour,
                Function::Minute => TimeField::Minute,
                _ => TimeField::Second,
            };
            let zone = zone_of(&call, tz.is_some())?;
            (TimestampKernel::Field { field, zone }, Int32, false)
        }
        (Function::SecondWithFraction, [Timestamp(Microsecond, tz)]) => {
            let zone = zone_of(&call, tz.is_some())?;
            let kernel = TimestampKernel::SecondFraction { zone };
            (kernel, DataType::Decimal128(8, 6), false)
        }
        (Function::TruncTimestamp, [Binary, ts @ Timestamp(Microsecond, Some(_))]) => {
            let level = match constant(&call, 0) {
                Some(Some(Value::Bytes(format))) => parse_level(format),
                Some(None) => None,
                _ => return Err(call.unsupported()),
            };
            let result = (*ts).clone();
            // Định dạng hằng không dùng được thì Spark trả null mà không tính đối số thời gian.
            let Some(level) = level else {
                if call.data_type != result {
                    return Err(call.unsupported());
                }
                return Ok(Arc::new(NullTimestamp(result)));
            };
            let zone = zone_of(&call, true)?;
            let raises = !matches!(level, Level::Utc(1));
            (TimestampKernel::Trunc { level, zone }, result, raises)
        }
        (Function::UnixSeconds, [Timestamp(Microsecond, _)]) => {
            let scale = MICROS_PER_SECOND;
            (TimestampKernel::ToEpoch { scale }, Int64, false)
        }
        (Function::UnixMillis, [Timestamp(Microsecond, _)]) => {
            let scale = MICROS_PER_MILLI;
            (TimestampKernel::ToEpoch { scale }, Int64, false)
        }
        (Function::UnixMicros, [Timestamp(Microsecond, _)]) => {
            (TimestampKernel::ToEpoch { scale: 1 }, Int64, false)
        }
        (
            Function::SecondsToTimestamp
            | Function::MillisToTimestamp
            | Function::MicrosToTimestamp,
            [from @ (Int8 | Int16 | Int32 | Int64)],
        ) => {
            let scale = match call.function {
                Function::SecondsToTimestamp => MICROS_PER_SECOND,
                Function::MillisToTimestamp => MICROS_PER_MILLI,
                _ => 1,
            };
            let Timestamp(Microsecond, tz @ Some(_)) = &call.data_type else {
                return Err(call.unsupported());
            };
            let kernel = TimestampKernel::FromEpoch {
                scale,
                tz: tz.clone(),
            };
            // Chỉ BIGINT, hoặc INT trở xuống nhân không bao giờ tràn.
            let raises = scale > 1 && **from == Int64;
            (kernel, call.data_type.clone(), raises)
        }
        (Function::UnixDate, [Date32]) => (TimestampKernel::Reinterpret(Int32), Int32, false),
        (Function::DateFromUnixDate, [Int32]) => {
            (TimestampKernel::Reinterpret(Date32), Date32, false)
        }
        (Function::TimestampAdd, [Int64, ts @ Timestamp(Microsecond, tz)]) => {
            let Some(unit) = add_unit(&call.unit) else {
                return Err(call.unsupported());
            };
            let zone = zone_of(&call, tz.is_some())?;
            let kernel = TimestampKernel::Add {
                unit,
                zone,
                tz: tz.clone(),
            };
            (kernel, (*ts).clone(), true)
        }
        (Function::TimestampDiff, [Timestamp(Microsecond, start), Timestamp(Microsecond, end)])
            if start.is_some() == end.is_some() =>
        {
            let Some(unit) = diff_unit(&call.unit) else {
                return Err(call.unsupported());
            };
            let zone = zone_of(&call, end.is_some())?;
            // Chỉ đơn vị micro giây có thể vượt i64.
            let raises = matches!(unit, DiffUnit::Micros(1));
            (TimestampKernel::Diff { unit, zone }, Int64, raises)
        }
        (
            Function::MonthsBetween,
            [Timestamp(Microsecond, Some(_)), Timestamp(Microsecond, Some(_)), Boolean],
        ) => {
            let zone = zone_of(&call, true)?;
            (TimestampKernel::MonthsBetween { zone }, Float64, true)
        }
        _ => return Err(call.unsupported()),
    };
    if call.data_type != result {
        return Err(call.unsupported());
    }
    Ok(call.null_intolerant(raises, kernel))
}

/// TIMESTAMP dùng múi giờ của phiên, TIMESTAMP_NTZ dùng UTC.
fn zone_of(call: &Call, zoned: bool) -> Result<Arc<TimeZone>> {
    if !zoned {
        return Ok(Arc::new(TimeZone::utc()));
    }
    call.zone.clone().ok_or_else(|| call.unsupported())
}

/// Giá trị hằng của đối số, `Some(None)` là hằng null.
fn constant(call: &Call, index: usize) -> Option<Option<&Value>> {
    let literal = call.constants.get(index)?.as_ref()?;
    Some(literal.value.as_ref())
}

#[derive(Debug)]
struct NullTimestamp(DataType);

impl SparkExpr for NullTimestamp {
    fn data_type(&self) -> &DataType {
        &self.0
    }

    fn can_raise(&self) -> bool {
        false
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        Ok(new_null_array(&self.0, batch.num_rows()))
    }
}

#[derive(Debug, Clone, Copy)]
enum TimeField {
    Hour,
    Minute,
    Second,
}

/// Mức cắt của DATE_TRUNC. Số đi kèm là độ dài đơn vị tính bằng micro giây.
#[derive(Debug, Clone, Copy)]
enum Level {
    /// Từ giây trở xuống không cần múi giờ.
    Utc(i64),
    /// Phút, giờ, ngày cắt theo giờ địa phương.
    Local(i64),
    Week,
    Month,
    Quarter,
    Year,
}

#[derive(Debug, Clone, Copy)]
enum AddUnit {
    Micros(i64),
    Days(i32),
    Months(i32),
}

#[derive(Debug, Clone, Copy)]
enum DiffUnit {
    Micros(i64),
    Months(i64),
}

/// Như `parseTruncLevel`, so sau khi đổi hoa như `toUpperCase(Locale.ROOT)` của Java.
fn parse_level(format: &[u8]) -> Option<Level> {
    let upper = std::str::from_utf8(format).ok()?.to_uppercase();
    Some(match upper.as_str() {
        "MICROSECOND" => Level::Utc(1),
        "MILLISECOND" => Level::Utc(MICROS_PER_MILLI),
        "SECOND" => Level::Utc(MICROS_PER_SECOND),
        "MINUTE" => Level::Local(MICROS_PER_MINUTE),
        "HOUR" => Level::Local(MICROS_PER_HOUR),
        "DAY" | "DD" => Level::Local(MICROS_PER_DAY),
        "WEEK" => Level::Week,
        "MON" | "MONTH" | "MM" => Level::Month,
        "QUARTER" => Level::Quarter,
        "YEAR" | "YYYY" | "YY" => Level::Year,
        _ => return None,
    })
}

fn add_unit(unit: &str) -> Option<AddUnit> {
    Some(match unit.to_ascii_uppercase().as_str() {
        "MICROSECOND" => AddUnit::Micros(1),
        "MILLISECOND" => AddUnit::Micros(MICROS_PER_MILLI),
        "SECOND" => AddUnit::Micros(MICROS_PER_SECOND),
        "MINUTE" => AddUnit::Micros(MICROS_PER_MINUTE),
        "HOUR" => AddUnit::Micros(MICROS_PER_HOUR),
        "DAY" | "DAYOFYEAR" => AddUnit::Days(1),
        "WEEK" => AddUnit::Days(7),
        "MONTH" => AddUnit::Months(1),
        "QUARTER" => AddUnit::Months(3),
        "YEAR" => AddUnit::Months(12),
        _ => return None,
    })
}

fn diff_unit(unit: &str) -> Option<DiffUnit> {
    Some(match unit.to_ascii_uppercase().as_str() {
        "MICROSECOND" => DiffUnit::Micros(1),
        "MILLISECOND" => DiffUnit::Micros(MICROS_PER_MILLI),
        "SECOND" => DiffUnit::Micros(MICROS_PER_SECOND),
        "MINUTE" => DiffUnit::Micros(MICROS_PER_MINUTE),
        "HOUR" => DiffUnit::Micros(MICROS_PER_HOUR),
        "DAY" => DiffUnit::Micros(MICROS_PER_DAY),
        "WEEK" => DiffUnit::Micros(7 * MICROS_PER_DAY),
        "MONTH" => DiffUnit::Months(1),
        "QUARTER" => DiffUnit::Months(3),
        "YEAR" => DiffUnit::Months(12),
        _ => return None,
    })
}

#[derive(Debug)]
enum TimestampKernel {
    Field {
        field: TimeField,
        zone: Arc<TimeZone>,
    },
    SecondFraction {
        zone: Arc<TimeZone>,
    },
    Trunc {
        level: Level,
        zone: Arc<TimeZone>,
    },
    ToEpoch {
        scale: i64,
    },
    FromEpoch {
        scale: i64,
        tz: Option<Arc<str>>,
    },
    /// UNIX_DATE và DATE_FROM_UNIX_DATE giữ nguyên số, chỉ đổi kiểu.
    Reinterpret(DataType),
    Add {
        unit: AddUnit,
        zone: Arc<TimeZone>,
        tz: Option<Arc<str>>,
    },
    Diff {
        unit: DiffUnit,
        zone: Arc<TimeZone>,
    },
    MonthsBetween {
        zone: Arc<TimeZone>,
    },
}

impl Kernel for TimestampKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let rows = args[0].len();
        match self {
            Self::Field { field, zone } => {
                let times = args[0].as_primitive::<TimestampMicrosecondType>();
                let values = times.unary::<_, Int32Type>(|micros| {
                    let second = local_time(zone, micros).1;
                    let value = match field {
                        TimeField::Hour => second / 3600,
                        TimeField::Minute => second / 60 % 60,
                        TimeField::Second => second % 60,
                    };
                    value as i32
                });
                Ok(Arc::new(values))
            }
            Self::SecondFraction { zone } => {
                let times = args[0].as_primitive::<TimestampMicrosecondType>();
                let values = times.unary::<_, Decimal128Type>(|micros| {
                    let second = local_time(zone, micros).1 % 60;
                    let fraction = micros.rem_euclid(MICROS_PER_SECOND);
                    i128::from(second * MICROS_PER_SECOND + fraction)
                });
                Ok(Arc::new(values.with_precision_and_scale(8, 6)?))
            }
            Self::Trunc { level, zone } => {
                let times = args[1].as_primitive::<TimestampMicrosecondType>();
                let values = map_rows::<TimestampMicrosecondType>(rows, nulls, |row| {
                    truncate(zone, times.value(row), *level)
                })?;
                Ok(Arc::new(values.with_data_type(args[1].data_type().clone())))
            }
            Self::ToEpoch { scale } => {
                let times = args[0].as_primitive::<TimestampMicrosecondType>();
                let values = times.unary::<_, Int64Type>(|micros| micros.div_euclid(*scale));
                Ok(Arc::new(values))
            }
            Self::FromEpoch { scale, tz } => {
                let counts = cast(&args[0], &DataType::Int64)?;
                let counts = counts.as_primitive::<Int64Type>();
                let values = map_rows::<TimestampMicrosecondType>(rows, nulls, |row| {
                    counts.value(row).checked_mul(*scale)
                })?;
                Ok(Arc::new(values.with_timezone_opt(tz.clone())))
            }
            Self::Reinterpret(to) => Ok(cast(&args[0], to)?),
            Self::Add { unit, zone, tz } => {
                let quantities = args[0].as_primitive::<Int64Type>();
                let times = args[1].as_primitive::<TimestampMicrosecondType>();
                let values = map_rows::<TimestampMicrosecondType>(rows, nulls, |row| {
                    add(zone, times.value(row), quantities.value(row), *unit)
                })?;
                Ok(Arc::new(values.with_timezone_opt(tz.clone())))
            }
            Self::Diff { unit, zone } => {
                let starts = args[0].as_primitive::<TimestampMicrosecondType>();
                let ends = args[1].as_primitive::<TimestampMicrosecondType>();
                let values = map_rows::<Int64Type>(rows, nulls, |row| {
                    difference(zone, starts.value(row), ends.value(row), *unit)
                })?;
                Ok(Arc::new(values))
            }
            Self::MonthsBetween { zone } => {
                let firsts = args[0].as_primitive::<TimestampMicrosecondType>();
                let seconds = args[1].as_primitive::<TimestampMicrosecondType>();
                let round_off = args[2].as_boolean();
                let values = map_rows::<Float64Type>(rows, nulls, |row| {
                    let (first, second) = (firsts.value(row), seconds.value(row));
                    months_between(zone, first, second, round_off.value(row))
                })?;
                Ok(Arc::new(values))
            }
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

/// Ngày địa phương tính từ 1970-01-01 và giây trong ngày.
fn local_time(zone: &TimeZone, micros: i64) -> (i64, i64) {
    let seconds = micros.div_euclid(MICROS_PER_SECOND);
    let local = seconds + zone.offset_at(seconds);
    (
        local.div_euclid(SECONDS_PER_DAY),
        local.rem_euclid(SECONDS_PER_DAY),
    )
}

/// Ghép giây và phần micro giây, None khi vượt i64.
pub(super) fn to_micros(seconds: i64, fraction: i64) -> Option<i64> {
    let micros = i128::from(seconds) * i128::from(MICROS_PER_SECOND) + i128::from(fraction);
    i64::try_from(micros).ok()
}

/// Như `ZonedDateTime.ofLocal`: giữ chênh lệch cũ nếu nó còn hợp lệ cho giờ địa phương mới.
pub(super) fn resolve(zone: &TimeZone, local: i64, preferred: i64) -> i64 {
    let utc = local - preferred;
    if zone.offset_at(utc) == preferred {
        utc
    } else {
        zone.local_to_utc(local)
    }
}

/// Ngày đầu của tuần, tháng, quý hoặc năm chứa `days`.
fn truncate_days(days: i64, level: Level) -> i64 {
    let (year, month, day) = civil_date(days);
    match level {
        Level::Week => days - (days + 3).rem_euclid(7),
        Level::Month => days - day + 1,
        Level::Quarter => days_from_civil(year, (month - 1) / 3 * 3 + 1, 1),
        Level::Year => days_from_civil(year, 1, 1),
        Level::Utc(_) | Level::Local(_) => days,
    }
}

/// Như `truncTimestamp`: thử giữ nguyên chênh lệch, không được thì tính theo `ZonedDateTime`.
fn truncate(zone: &TimeZone, micros: i64, level: Level) -> Option<i64> {
    if let Level::Utc(unit) = level {
        return micros.checked_sub(micros.rem_euclid(unit));
    }
    let seconds = micros.div_euclid(MICROS_PER_SECOND);
    let offset = zone.offset_at(seconds);
    let shift = offset * MICROS_PER_SECOND;
    let shifted = || -> Option<i64> {
        let local = micros.checked_add(shift)?;
        let truncated = match level {
            Level::Local(unit) => local.checked_sub(local.rem_euclid(unit))?,
            _ => truncate_days(local.div_euclid(MICROS_PER_DAY), level)
                .checked_mul(MICROS_PER_DAY)?,
        };
        truncated.checked_sub(shift)
    };
    if let Some(candidate) = shifted() {
        if zone.offset_at(candidate.div_euclid(MICROS_PER_SECOND)) == offset {
            return Some(candidate);
        }
    }
    let local = seconds + offset;
    let utc = match level {
        Level::Local(unit) => {
            let start = local - local.rem_euclid(unit / MICROS_PER_SECOND);
            resolve(zone, start, offset)
        }
        _ => {
            let days = local.div_euclid(SECONDS_PER_DAY);
            zone.start_of_day(truncate_days(days, level))
        }
    };
    to_micros(utc, 0)
}

/// Như `timestampAdd`, None khi Spark báo tràn.
fn add(zone: &TimeZone, micros: i64, quantity: i64, unit: AddUnit) -> Option<i64> {
    let (days, months) = match unit {
        // Đơn vị dưới ngày cộng thẳng trên trục thời gian.
        AddUnit::Micros(scale) => return micros.checked_add(quantity.checked_mul(scale)?),
        AddUnit::Days(scale) => (i32::try_from(quantity).ok()?.checked_mul(scale)?, 0),
        AddUnit::Months(scale) => (0, i32::try_from(quantity).ok()?.checked_mul(scale)?),
    };
    let seconds = micros.div_euclid(MICROS_PER_SECOND);
    let offset = zone.offset_at(seconds);
    let mut local = seconds + offset + i64::from(days) * SECONDS_PER_DAY;
    if months != 0 {
        let date = local.div_euclid(SECONDS_PER_DAY);
        let moved = add_months(date, i64::from(months));
        local += (moved - date) * SECONDS_PER_DAY;
    }
    if local.unsigned_abs() > MAX_LOCAL_SECONDS {
        return None;
    }
    to_micros(
        resolve(zone, local, offset),
        micros.rem_euclid(MICROS_PER_SECOND),
    )
}

/// Như `LocalDate.plusMonths`: ngày quá cuối tháng đích được kéo về cuối tháng.
pub(crate) fn add_months(days: i64, months: i64) -> i64 {
    let (year, month, day) = civil_date(days);
    let total = year * 12 + month - 1 + months;
    let (year, month) = (total.div_euclid(12), total.rem_euclid(12) + 1);
    days_from_civil(year, month, day.min(month_length(year, month)))
}

/// Như `ChronoUnit.between` trên hai `LocalDateTime`, phần lẻ bị cắt về 0.
fn difference(zone: &TimeZone, start: i64, end: i64, unit: DiffUnit) -> Option<i64> {
    let local = |micros: i64| {
        let offset = zone.offset_at(micros.div_euclid(MICROS_PER_SECOND));
        i128::from(micros) + i128::from(offset * MICROS_PER_SECOND)
    };
    let (start, end) = (local(start), local(end));
    match unit {
        DiffUnit::Micros(scale) => i64::try_from((end - start) / i128::from(scale)).ok(),
        DiffUnit::Months(scale) => {
            let day = i128::from(MICROS_PER_DAY);
            let (start_day, end_day) = (start.div_euclid(day), end.div_euclid(day));
            let (start_time, end_time) = (start.rem_euclid(day), end.rem_euclid(day));
            // Ngày cuối chưa trọn thì không tính.
            let end_day = if end_day > start_day && end_time < start_time {
                end_day - 1
            } else if end_day < start_day && end_time > start_time {
                end_day + 1
            } else {
                end_day
            };
            let packed = |days: i128| {
                let (year, month, day) = civil_date(days as i64);
                (year * 12 + month - 1) * 32 + day
            };
            Some((packed(end_day) - packed(start_day)) / 32 / scale)
        }
    }
}

/// Như `monthsBetween`: tháng lẻ tính theo 31 ngày.
fn months_between(zone: &TimeZone, first: i64, second: i64, round_off: bool) -> Option<f64> {
    let (first_day, second_day) = (local_time(zone, first).0, local_time(zone, second).0);
    let (year1, month1, day1) = civil_date(first_day);
    let (year2, month2, day2) = civil_date(second_day);
    let months = ((year1 * 12 + month1) - (year2 * 12 + month2)) as f64;
    if day1 == day2 || (day1 == month_length(year1, month1) && day2 == month_length(year2, month2))
    {
        return Some(months);
    }
    let in_day = |micros: i64, day: i64| -> Option<i64> {
        let start = to_micros(zone.start_of_day(day), 0)?;
        Some(micros.wrapping_sub(start) / MICROS_PER_SECOND)
    };
    let difference =
        (day1 - day2) * SECONDS_PER_DAY + in_day(first, first_day)? - in_day(second, second_day)?;
    let result = months + difference as f64 / (31 * SECONDS_PER_DAY) as f64;
    Some(if round_off {
        java_round(result * 1e8) as f64 / 1e8
    } else {
        result
    })
}

/// Như `Math.round` của Java: số nửa làm tròn lên. Giá trị ở đây luôn nằm trong i64.
fn java_round(value: f64) -> i64 {
    let floor = value.floor();
    floor as i64 + i64::from(value - floor >= 0.5)
}

/// Năm, tháng, ngày của `days` tính từ 1970-01-01.
pub(super) fn civil_date(days: i64) -> (i64, i64, i64) {
    // Dời mốc về 0000-03-01 để ngày nhuận nằm cuối năm, mỗi chu kỳ 400 năm có 146097 ngày.
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let march_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * march_month + 2) / 5 + 1;
    let month = if march_month < 10 {
        march_month + 3
    } else {
        march_month - 9
    };
    let year = era * 400 + year_of_era + i64::from(month <= 2);
    (year, month, day)
}

/// Ngược của `civil_date`, ngày tháng phải hợp lệ.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = year - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let march_month = (month + 9) % 12;
    let day_of_year = (153 * march_month + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

fn month_length(year: i64, month: i64) -> i64 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{BooleanArray, Int64Array, TimestampMicrosecondArray};

    use super::*;
    use crate::proto;

    const HOUR: i64 = MICROS_PER_HOUR;

    /// Giờ mùa hè của New York năm 2024: từ 2024-03-10 07:00 tới 2024-11-03 06:00 UTC.
    fn new_york() -> TimeZone {
        TimeZone::new(&proto::TimeZoneRules {
            transitions: vec![1_710_054_000, 1_730_613_600],
            offsets: vec![-18_000, -14_400, -18_000],
            repeats: false,
        })
        .unwrap()
    }

    fn utc_micros(month: i64, day: i64, hour: i64) -> i64 {
        days_from_civil(2024, month, day) * MICROS_PER_DAY + hour * HOUR
    }

    #[test]
    fn cong_ngay_qua_lan_doi_gio() {
        let zone = new_york();
        // 2024-03-09 02:30 địa phương cộng một ngày rơi vào khoảng trống nên dời tới 03:30.
        let start = utc_micros(3, 9, 7) + 30 * MICROS_PER_MINUTE;
        let next = add(&zone, start, 1, AddUnit::Days(1));
        assert_eq!(next, Some(utc_micros(3, 10, 7) + 30 * MICROS_PER_MINUTE));
        // Lần thứ hai của 01:30 giữ nguyên chênh lệch khi cộng 0 ngày.
        let repeated = utc_micros(11, 3, 6) + 30 * MICROS_PER_MINUTE;
        assert_eq!(add(&zone, repeated, 0, AddUnit::Days(1)), Some(repeated));
        assert_eq!(add(&zone, 0, i64::MAX, AddUnit::Days(1)), None);
        assert_eq!(add(&zone, 0, i64::from(i32::MAX), AddUnit::Months(1)), None);
    }

    #[test]
    fn cat_thoi_diem_theo_muc() {
        let zone = new_york();
        let time = utc_micros(3, 10, 12) + 5;
        let day = truncate(&zone, time, Level::Local(MICROS_PER_DAY));
        assert_eq!(day, Some(utc_micros(3, 10, 5)));
        let month = truncate(&zone, time, Level::Month);
        assert_eq!(month, Some(utc_micros(3, 1, 5)));
        assert_eq!(
            truncate(&zone, i64::MIN, Level::Utc(MICROS_PER_SECOND)),
            None
        );
        assert_eq!(truncate(&zone, i64::MIN, Level::Utc(1)), Some(i64::MIN));
    }

    #[test]
    fn hieu_thoi_diem_theo_gio_dia_phuong() {
        let zone = new_york();
        let (start, end) = (utc_micros(3, 9, 17), utc_micros(3, 10, 16));
        let hours = difference(&zone, start, end, DiffUnit::Micros(HOUR));
        assert_eq!(hours, Some(24));
        let months = difference(&zone, utc_micros(1, 31, 12), end, DiffUnit::Months(1));
        assert_eq!(months, Some(1));
        let utc = TimeZone::utc();
        let micros = difference(&utc, i64::MIN, i64::MAX, DiffUnit::Micros(1));
        assert_eq!(micros, None);
    }

    #[test]
    fn so_thang_giua_hai_thoi_diem() {
        let utc = TimeZone::utc();
        let (first, second) = (utc_micros(3, 31, 10), utc_micros(2, 29, 0));
        assert_eq!(months_between(&utc, first, second, true), Some(1.0));
        let first = utc_micros(3, 2, 0);
        let second = utc_micros(2, 1, 12);
        let expected = 1.0 + 43_200.0 / 2_678_400.0;
        assert_eq!(months_between(&utc, first, second, false), Some(expected));
    }

    #[test]
    fn dong_loi_va_dong_null_cua_kernel() {
        let zone = Arc::new(TimeZone::utc());
        let kernel = TimestampKernel::Add {
            unit: AddUnit::Micros(1),
            zone: Arc::clone(&zone),
            tz: None,
        };
        let quantities: ArrayRef = Arc::new(Int64Array::from(vec![1, 1]));
        let times: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![0, i64::MAX]));
        let result = kernel.evaluate(&[quantities, times], None);
        assert!(matches!(result, Err(KernelError::Row(1))));

        let kernel = TimestampKernel::MonthsBetween { zone };
        let times: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![i64::MIN]));
        let round: ArrayRef = Arc::new(BooleanArray::from(vec![true]));
        let nulls = NullBuffer::new_null(1);
        let result = kernel.evaluate(&[Arc::clone(&times), times, round], Some(&nulls));
        assert!(matches!(result, Ok(values) if values.null_count() == 1));
    }
}
