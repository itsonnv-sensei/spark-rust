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

//! INTERVAL lịch của Spark, giữ dạng STRUCT gồm tháng, ngày và micro giây.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, BooleanArray, Date32Array, Decimal128Array,
    Int32Array, Int64Array, Int8Array, RecordBatch, StructArray, TimestampMicrosecondArray,
};
use arrow::buffer::NullBuffer;
use arrow::compute::nullif;
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Fields, Float64Type, Int32Type, TimeUnit,
    TimestampMicrosecondType,
};

use super::sequence::add_interval as shift;
use super::timestamp::{add_months, civil_date, to_micros};
use super::{string_more, Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::time_zone::TimeZone;
use crate::expr::{ExprRef, SparkExpr};
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;
use crate::types::MAX_RESULT_BYTES;

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;
const SECONDS_PER_DAY: i64 = 86_400;

/// Số hiệu trường của `DayTimeIntervalType` và `YearMonthIntervalType`.
const DAY: i32 = 0;
const HOUR: i32 = 1;
const MINUTE: i32 = 2;
const SECOND: i32 = 3;
const YEAR: i32 = 0;
const MONTH: i32 = 1;

type Outcome<T> = std::result::Result<T, KernelError>;

/// Một giá trị `CalendarInterval`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Interval {
    months: i32,
    days: i32,
    micros: i64,
}

fn is_interval(data_type: &DataType) -> bool {
    use DataType::{Int32, Int64};
    match data_type {
        DataType::Struct(fields) => fields
            .iter()
            .map(|f| f.data_type())
            .eq([&Int32, &Int32, &Int64]),
        _ => false,
    }
}

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Date32, Decimal128, Float64, Int32, Int64, Int8, Timestamp};
    use TimeUnit::Microsecond;

    if call.function == Function::CalendarIntervalHash {
        return hash(call);
    }
    let mode = call.mode;
    let ansi = mode == EvalMode::Ansi;
    let output = &call.data_type;
    let interval_out = is_interval(output);
    let types = call.arg_types();
    let planned = match (call.function, types.as_slice()) {
        (
            Function::CalendarIntervalMake,
            [Int32, Int32, Int32, Int32, Int32, Int32, Decimal128(18, 6)],
        ) if interval_out => Some((CalendarKernel::Make { mode }, ansi)),
        (Function::CalendarIntervalAdd | Function::CalendarIntervalSubtract, [a, b])
            if interval_out && is_interval(a) && is_interval(b) =>
        {
            let subtract = call.function == Function::CalendarIntervalSubtract;
            Some((CalendarKernel::Combine { subtract, mode }, ansi))
        }
        (Function::CalendarIntervalNegate, [a]) if interval_out && is_interval(a) => {
            Some((CalendarKernel::Negate { mode }, ansi))
        }
        (Function::CalendarIntervalMultiply | Function::CalendarIntervalDivide, [a, Float64])
            if interval_out && is_interval(a) =>
        {
            let divide = call.function == Function::CalendarIntervalDivide;
            Some((CalendarKernel::Scale { divide, mode }, ansi))
        }
        (Function::CalendarIntervalToString, [a]) if is_interval(a) && *output == Binary => {
            Some((CalendarKernel::Text, false))
        }
        (Function::CalendarIntervalFromString, [Binary]) if interval_out => {
            Some((CalendarKernel::Parse, true))
        }
        (Function::CalendarIntervalExtract, [a]) if is_interval(a) => {
            let field = match (call.unit.as_str(), output) {
                ("YEAR", Int32) => Some(Part::Years),
                ("MONTH", Int8) => Some(Part::Months),
                ("DAY", Int32) => Some(Part::Days),
                ("HOUR", Int8) => Some(Part::Hours),
                ("MINUTE", Int8) => Some(Part::Minutes),
                ("SECOND", Decimal128(8, 6)) => Some(Part::Seconds),
                _ => None,
            };
            field.map(|part| {
                let raises = matches!(part, Part::Days);
                (CalendarKernel::Extract(part), raises)
            })
        }
        (Function::CalendarIntervalTimestampAdd, [from @ Timestamp(Microsecond, tz), b])
            if is_interval(b) && *from == output =>
        {
            // TIMESTAMP_NTZ tính theo UTC, còn lại theo múi giờ phiên
            let zone = match tz {
                None => Some(Arc::new(TimeZone::utc())),
                Some(_) => call.zone.clone(),
            };
            zone.map(|zone| (CalendarKernel::TimestampAdd { zone }, true))
        }
        (Function::CalendarIntervalDateAdd, [Date32, b]) if is_interval(b) && *output == Date32 => {
            let strict = call.count != 0;
            let zone = call.zone.clone();
            (strict || zone.is_some()).then_some((CalendarKernel::DateAdd { zone, strict }, true))
        }
        (
            Function::CalendarIntervalSubtractTimestamps,
            [Timestamp(Microsecond, _), Timestamp(Microsecond, _)],
        ) if interval_out => Some((CalendarKernel::SubtractTimestamps, false)),
        (Function::CalendarIntervalSubtractDates, [Date32, Date32]) if interval_out => {
            Some((CalendarKernel::SubtractDates, false))
        }
        (Function::CalendarIntervalStringToYm, [Binary]) if *output == Int32 => {
            let kernel = CalendarKernel::YearMonth {
                start: call.count,
                end: call.index,
            };
            Some((kernel, true))
        }
        (Function::CalendarIntervalStringToDt, [Binary]) if *output == Int64 => {
            let kernel = CalendarKernel::DayTime {
                start: call.count,
                end: call.index,
            };
            Some((kernel, true))
        }
        _ => None,
    };
    let Some((kernel, raises)) = planned else {
        return Err(call.unsupported());
    };
    let fields = match &call.data_type {
        DataType::Struct(fields) => fields.clone(),
        _ => Fields::empty(),
    };
    Ok(call.null_intolerant(raises, CalendarExpr { kernel, fields }))
}

/// Một trường của INTERVAL, null theo struct.
#[derive(Debug)]
struct FieldExpr {
    child: ExprRef,
    index: usize,
    data_type: DataType,
}

impl SparkExpr for FieldExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.child.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let array = self.child.evaluate(batch)?;
        let parts = array
            .as_struct_opt()
            .ok_or_else(|| EngineError::internal("đối số không phải INTERVAL lịch"))?;
        let field = parts.column(self.index);
        match parts.nulls() {
            Some(nulls) if nulls.null_count() > 0 => {
                Ok(nullif(field, &BooleanArray::new(!nulls.inner(), None))?)
            }
            _ => Ok(Arc::clone(field)),
        }
    }
}

/// Spark băm micro giây, rồi ngày, rồi tháng, nên đưa ba trường vào hàm băm thường.
fn hash(mut call: Call) -> Result<ExprRef> {
    let function = match call.data_type {
        DataType::Int32 => Function::Murmur3Hash,
        DataType::Int64 => Function::Xxhash64,
        _ => return Err(call.unsupported()),
    };
    let child = match call.args.as_slice() {
        [child] if is_interval(child.data_type()) => Arc::clone(child),
        _ => return Err(call.unsupported()),
    };
    let field = |index, data_type| -> ExprRef {
        Arc::new(FieldExpr {
            child: Arc::clone(&child),
            index,
            data_type,
        })
    };
    call.args = vec![
        field(2, DataType::Int64),
        field(1, DataType::Int32),
        field(0, DataType::Int32),
    ];
    call.constants = vec![None; 3];
    call.function = function;
    string_more::compile(call)
}

#[derive(Debug, Clone, Copy)]
enum Part {
    Years,
    Months,
    Days,
    Hours,
    Minutes,
    Seconds,
}

#[derive(Debug)]
enum CalendarKernel {
    Make {
        mode: EvalMode,
    },
    Combine {
        subtract: bool,
        mode: EvalMode,
    },
    Negate {
        mode: EvalMode,
    },
    /// ANSI báo lỗi, TRY trả null, LEGACY bão hoà như Java.
    Scale {
        divide: bool,
        mode: EvalMode,
    },
    Text,
    Parse,
    Extract(Part),
    TimestampAdd {
        zone: Arc<TimeZone>,
    },
    DateAdd {
        zone: Option<Arc<TimeZone>>,
        strict: bool,
    },
    SubtractTimestamps,
    SubtractDates,
    YearMonth {
        start: i32,
        end: i32,
    },
    DayTime {
        start: i32,
        end: i32,
    },
}

#[derive(Debug)]
struct CalendarExpr {
    kernel: CalendarKernel,
    /// Trường của struct kết quả, rỗng khi kết quả không phải INTERVAL.
    fields: Fields,
}

/// Ba cột con của một mảng INTERVAL.
struct Columns<'a> {
    months: &'a Int32Array,
    days: &'a Int32Array,
    micros: &'a Int64Array,
}

impl<'a> Columns<'a> {
    fn new(array: &'a ArrayRef) -> Outcome<Self> {
        let wrong = || KernelError::from(EngineError::internal("sai dạng INTERVAL lịch"));
        let parts = array.as_struct_opt().ok_or_else(wrong)?;
        if parts.num_columns() != 3 {
            return Err(wrong());
        }
        Ok(Self {
            months: parts.column(0).as_primitive_opt().ok_or_else(wrong)?,
            days: parts.column(1).as_primitive_opt().ok_or_else(wrong)?,
            micros: parts.column(2).as_primitive_opt().ok_or_else(wrong)?,
        })
    }

    fn get(&self, row: usize) -> Interval {
        Interval {
            months: self.months.value(row),
            days: self.days.value(row),
            micros: self.micros.value(row),
        }
    }
}

/// Tính từng dòng có đủ đối số, dòng có đối số null nhận null.
fn each<T>(
    rows: usize,
    nulls: Option<&NullBuffer>,
    mut op: impl FnMut(usize) -> Outcome<Option<T>>,
) -> Outcome<Vec<Option<T>>> {
    (0..rows)
        .map(|row| {
            if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                Ok(None)
            } else {
                op(row)
            }
        })
        .collect()
}

/// None là phép tính tràn: ANSI báo lỗi ở dòng đó, chế độ khác trả null.
fn checked<T>(value: Option<T>, strict: bool, row: usize) -> Outcome<Option<T>> {
    match value {
        None if strict => Err(KernelError::Row(row)),
        value => Ok(value),
    }
}

impl CalendarExpr {
    fn intervals(&self, values: Vec<Option<Interval>>) -> Outcome<ArrayRef> {
        let valid: Vec<bool> = values.iter().map(Option::is_some).collect();
        let values: Vec<Interval> = values
            .into_iter()
            .map(|v| {
                v.unwrap_or(Interval {
                    months: 0,
                    days: 0,
                    micros: 0,
                })
            })
            .collect();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from_iter_values(
                values.iter().map(|v| v.months),
            )),
            Arc::new(Int32Array::from_iter_values(values.iter().map(|v| v.days))),
            Arc::new(Int64Array::from_iter_values(
                values.iter().map(|v| v.micros),
            )),
        ];
        let nulls = Some(NullBuffer::from(valid));
        let array = StructArray::try_new(self.fields.clone(), columns, nulls)?;
        Ok(Arc::new(array))
    }
}

impl Kernel for CalendarExpr {
    fn evaluate(&self, args: &[ArrayRef], nulls: Option<&NullBuffer>) -> Outcome<ArrayRef> {
        let first = args
            .first()
            .ok_or_else(|| EngineError::internal("hàm thiếu đối số"))?;
        let rows = first.len();
        match &self.kernel {
            CalendarKernel::Make { mode } => {
                let ints: Vec<&Int32Array> = args[..6]
                    .iter()
                    .map(|a| a.as_primitive::<Int32Type>())
                    .collect();
                let seconds = args[6].as_primitive::<Decimal128Type>();
                let strict = *mode == EvalMode::Ansi;
                self.intervals(each(rows, nulls, |row| {
                    let parts: [i32; 6] = std::array::from_fn(|i| ints[i].value(row));
                    checked(make(parts, seconds.value(row)), strict, row)
                })?)
            }
            CalendarKernel::Combine { subtract, mode } => {
                let left = Columns::new(first)?;
                let right = Columns::new(&args[1])?;
                self.intervals(each(rows, nulls, |row| {
                    let (a, b) = (left.get(row), right.get(row));
                    let result = combine(a, b, *subtract, *mode == EvalMode::Legacy);
                    checked(result, *mode == EvalMode::Ansi, row)
                })?)
            }
            CalendarKernel::Negate { mode } => {
                let input = Columns::new(first)?;
                let zero = Interval {
                    months: 0,
                    days: 0,
                    micros: 0,
                };
                self.intervals(each(rows, nulls, |row| {
                    let result = combine(zero, input.get(row), true, *mode == EvalMode::Legacy);
                    checked(result, *mode == EvalMode::Ansi, row)
                })?)
            }
            CalendarKernel::Scale { divide, mode } => {
                let input = Columns::new(first)?;
                let numbers = args[1].as_primitive::<Float64Type>();
                self.intervals(each(rows, nulls, |row| {
                    let (value, number) = (input.get(row), numbers.value(row));
                    if *mode == EvalMode::Legacy {
                        Ok(scale_safe(value, number, *divide))
                    } else {
                        let result = scale_exact(value, number, *divide);
                        checked(result, *mode == EvalMode::Ansi, row)
                    }
                })?)
            }
            CalendarKernel::Text => {
                let input = Columns::new(first)?;
                let mut builder = BinaryBuilder::new();
                for row in 0..rows {
                    if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                        builder.append_null();
                        continue;
                    }
                    let text = to_text(input.get(row));
                    if builder.values_slice().len() + text.len() > MAX_RESULT_BYTES {
                        return Err(EngineError::BatchTooLarge.into());
                    }
                    builder.append_value(text.as_bytes());
                }
                Ok(Arc::new(builder.finish()))
            }
            CalendarKernel::Parse => {
                let input = first.as_binary::<i32>();
                self.intervals(each(rows, nulls, |row| {
                    let text = input.value(row);
                    // Chữ ngoài ASCII có thể đổi thành ASCII khi hạ chữ thường
                    if !text.is_ascii() {
                        return Err(KernelError::Host);
                    }
                    Ok(parse_interval(&trim_all(text).to_ascii_lowercase()))
                })?)
            }
            CalendarKernel::Extract(part) => extract(&Columns::new(first)?, *part, rows, nulls),
            CalendarKernel::TimestampAdd { zone } => {
                let times = first.as_primitive::<TimestampMicrosecondType>();
                let input = Columns::new(&args[1])?;
                let values = each(rows, nulls, |row| {
                    let v = input.get(row);
                    // Tràn số thì để Spark quyết định lỗi hay null
                    shift(zone, times.value(row), v.months, v.days, v.micros)
                        .map(Some)
                        .ok_or(KernelError::Host)
                })?;
                let result = TimestampMicrosecondArray::from(values);
                Ok(Arc::new(result.with_data_type(first.data_type().clone())))
            }
            CalendarKernel::DateAdd { zone, strict } => {
                let dates = first.as_primitive::<Date32Type>();
                let input = Columns::new(&args[1])?;
                let values = each(rows, nulls, |row| {
                    date_add(zone.as_deref(), dates.value(row), input.get(row), *strict)
                        .map(Some)
                        .ok_or(KernelError::Host)
                })?;
                Ok(Arc::new(Date32Array::from(values)))
            }
            CalendarKernel::SubtractTimestamps => {
                let ends = first.as_primitive::<TimestampMicrosecondType>();
                let starts = args[1].as_primitive::<TimestampMicrosecondType>();
                self.intervals(each(rows, nulls, |row| {
                    Ok(Some(Interval {
                        months: 0,
                        days: 0,
                        micros: ends.value(row).wrapping_sub(starts.value(row)),
                    }))
                })?)
            }
            CalendarKernel::SubtractDates => {
                let ends = first.as_primitive::<Date32Type>();
                let starts = args[1].as_primitive::<Date32Type>();
                self.intervals(each(rows, nulls, |row| {
                    between(starts.value(row).into(), ends.value(row).into())
                        .map(Some)
                        .ok_or(KernelError::Host)
                })?)
            }
            CalendarKernel::YearMonth { start, end } => {
                let input = first.as_binary::<i32>();
                let values = each(rows, nulls, |row| {
                    parse_year_month(trim_all(input.value(row)), *start, *end)
                        .map(Some)
                        .ok_or(KernelError::Host)
                })?;
                Ok(Arc::new(Int32Array::from(values)))
            }
            CalendarKernel::DayTime { start, end } => {
                let input = first.as_binary::<i32>();
                let values = each(rows, nulls, |row| {
                    parse_day_time(trim_all(input.value(row)), *start, *end)
                        .map(Some)
                        .ok_or(KernelError::Host)
                })?;
                Ok(Arc::new(Int64Array::from(values)))
            }
        }
    }
}

/// `IntervalUtils.makeInterval`, None khi tràn. Giây là số thập phân sáu chữ số lẻ.
fn make(parts: [i32; 6], seconds: i128) -> Option<Interval> {
    let [years, months, weeks, days, hours, minutes] = parts;
    let months = months.checked_add(years.checked_mul(12)?)?;
    let days = days.checked_add(weeks.checked_mul(7)?)?;
    let micros = i64::try_from(seconds)
        .ok()?
        .checked_add(i64::from(hours).checked_mul(MICROS_PER_HOUR)?)?
        .checked_add(i64::from(minutes).checked_mul(MICROS_PER_MINUTE)?)?;
    Some(Interval {
        months,
        days,
        micros,
    })
}

/// Cộng hoặc trừ từng phần, `wrap` là quay vòng như Java.
fn combine(a: Interval, b: Interval, subtract: bool, wrap: bool) -> Option<Interval> {
    macro_rules! apply {
        ($x:expr, $y:expr) => {
            match (subtract, wrap) {
                (false, false) => $x.checked_add($y)?,
                (false, true) => $x.wrapping_add($y),
                (true, false) => $x.checked_sub($y)?,
                (true, true) => $x.wrapping_sub($y),
            }
        };
    }
    Some(Interval {
        months: apply!(a.months, b.months),
        days: apply!(a.days, b.days),
        micros: apply!(a.micros, b.micros),
    })
}

/// Như `Math.round` của Java: nửa làm tròn lên, NaN thành 0, ngoài miền thì bão hoà.
fn java_round(value: f64) -> i64 {
    let floor = value.floor();
    let rounded = if value - floor >= 0.5 {
        floor + 1.0
    } else {
        floor
    };
    rounded as i64
}

/// Tháng, ngày, micro giây sau khi nhân hoặc chia, chưa làm tròn.
fn scaled(value: Interval, number: f64, divide: bool) -> (f64, f64, f64) {
    let (months, days) = (f64::from(value.months), f64::from(value.days));
    let micros = value.micros as f64;
    if divide {
        (months / number, days / number, micros / number)
    } else {
        (number * months, number * days, number * micros)
    }
}

/// Ghép phần lẻ của ngày vào micro giây.
fn assemble(months: i32, days: i32, fraction_days: f64, micros: f64) -> Interval {
    let micros = micros + MICROS_PER_DAY as f64 * (fraction_days - f64::from(days));
    Interval {
        months,
        days,
        micros: java_round(micros),
    }
}

/// `multiplyExact` và `divideExact`, None khi Spark báo lỗi.
fn scale_exact(value: Interval, number: f64, divide: bool) -> Option<Interval> {
    if divide && number == 0.0 {
        return None;
    }
    let (months, days, micros) = scaled(value, number, divide);
    // Ép sang i64 giống toLong của Java: NaN thành 0, vô cực bão hoà
    let whole_months = i32::try_from(months as i64).ok()?;
    let whole_days = i32::try_from(days as i64).ok()?;
    Some(assemble(whole_months, whole_days, days, micros))
}

/// `multiply` và `divide`, chia cho 0 trả null.
fn scale_safe(value: Interval, number: f64, divide: bool) -> Option<Interval> {
    if divide && number == 0.0 {
        return None;
    }
    let (months, days, micros) = scaled(value, number, divide);
    Some(assemble(months as i32, days as i32, days, micros))
}

/// `CalendarInterval.toString`.
fn to_text(value: Interval) -> String {
    let Interval {
        months,
        days,
        micros,
    } = value;
    if months == 0 && days == 0 && micros == 0 {
        return "0 seconds".to_string();
    }
    let mut parts: Vec<String> = Vec::new();
    let mut unit = |number: i64, name: &str| {
        if number != 0 {
            parts.push(format!("{number} {name}"));
        }
    };
    unit((months / 12).into(), "years");
    unit((months % 12).into(), "months");
    unit(days.into(), "days");
    unit(micros / MICROS_PER_HOUR, "hours");
    unit(micros % MICROS_PER_HOUR / MICROS_PER_MINUTE, "minutes");
    let rest = micros % MICROS_PER_MINUTE;
    if rest != 0 {
        let sign = if rest < 0 { "-" } else { "" };
        let rest = rest.unsigned_abs();
        let second = MICROS_PER_SECOND as u64;
        let mut number = format!("{sign}{}.{:06}", rest / second, rest % second);
        let kept = number.trim_end_matches('0').trim_end_matches('.').len();
        number.truncate(kept);
        parts.push(format!("{number} seconds"));
    }
    parts.join(" ")
}

/// Bỏ khoảng trắng và ký tự điều khiển ASCII ở hai đầu như `trimAll`.
fn trim_all(text: &[u8]) -> &[u8] {
    let keep = |b: &u8| !(*b <= b' ' || *b == 0x7f);
    match (text.iter().position(keep), text.iter().rposition(keep)) {
        (Some(start), Some(end)) => &text[start..=end],
        _ => &[],
    }
}

/// `Character.isWhitespace` trên ASCII.
fn is_space(b: u8) -> bool {
    matches!(b, 9..=13 | 28..=32)
}

#[derive(Clone, Copy)]
enum State {
    Prefix,
    TrimSign,
    Sign,
    TrimValue,
    Value,
    Fraction,
    TrimUnit,
    Unit,
    Suffix,
    End,
}

/// `stringToInterval` trên chuỗi ASCII đã cắt và hạ chữ thường, None khi sai cú pháp.
fn parse_interval(s: &[u8]) -> Option<Interval> {
    const INITIAL_SCALE: i32 = 100_000_000;
    if s.is_empty() {
        return None;
    }
    let mut state = State::Prefix;
    let mut i = 0;
    let mut value: i64 = 0;
    let mut negative = false;
    let mut result = Interval {
        months: 0,
        days: 0,
        micros: 0,
    };
    let mut scale = 0;
    let mut fraction: i32 = 0;
    let mut point_first = false;

    while i < s.len() {
        let b = s[i];
        match state {
            State::Prefix => {
                if s.starts_with(b"interval") {
                    if !s.get(8).is_some_and(|b| is_space(*b)) {
                        return None;
                    }
                    i += 9;
                }
                state = State::TrimSign;
            }
            State::TrimSign | State::TrimValue | State::TrimUnit => {
                if is_space(b) {
                    i += 1;
                } else {
                    state = match state {
                        State::TrimSign => State::Sign,
                        State::TrimValue => State::Value,
                        _ => State::Unit,
                    };
                }
            }
            State::Sign => {
                value = 0;
                fraction = 0;
                scale = -1;
                point_first = false;
                negative = b == b'-';
                state = State::TrimValue;
                match b {
                    b'-' | b'+' => i += 1,
                    b'0'..=b'9' => {}
                    b'.' => {
                        scale = INITIAL_SCALE;
                        point_first = true;
                        i += 1;
                        state = State::Fraction;
                    }
                    _ => return None,
                }
            }
            State::Value => {
                match b {
                    b'0'..=b'9' => {
                        value = value.checked_mul(10)?.checked_add(i64::from(b - b'0'))?;
                    }
                    _ if is_space(b) => state = State::TrimUnit,
                    b'.' => {
                        scale = INITIAL_SCALE;
                        state = State::Fraction;
                    }
                    _ => return None,
                }
                i += 1;
            }
            State::Fraction => {
                if b.is_ascii_digit() && scale > 0 {
                    fraction += i32::from(b - b'0') * scale;
                    scale /= 10;
                } else if is_space(b) && (!point_first || scale < INITIAL_SCALE) {
                    fraction /= 1000;
                    state = State::TrimUnit;
                } else {
                    return None;
                }
                i += 1;
            }
            State::Unit => {
                // Chỉ giây mới được có phần lẻ
                if b != b's' && scale >= 0 {
                    return None;
                }
                if negative {
                    value = -value;
                    fraction = -fraction;
                }
                i += apply_unit(&mut result, &s[i..], value, fraction)?;
                state = State::Suffix;
            }
            State::Suffix => {
                state = match b {
                    b's' => State::End,
                    _ if is_space(b) => State::TrimSign,
                    _ => return None,
                };
                i += 1;
            }
            State::End => {
                if !is_space(b) {
                    return None;
                }
                i += 1;
                state = State::TrimSign;
            }
        }
    }
    matches!(state, State::Suffix | State::End | State::TrimSign).then_some(result)
}

/// Cộng một đơn vị vào kết quả, trả số byte của tên đơn vị.
fn apply_unit(result: &mut Interval, rest: &[u8], value: i64, fraction: i32) -> Option<usize> {
    let add_time = |micros: i64, unit: i64| micros.checked_add(value.checked_mul(unit)?);
    // Năm và tuần cộng trong miền i64 rồi mới đòi vừa i32
    let grow = |current: i32, per: i64| {
        let total = i64::from(current).checked_add(value.checked_mul(per)?)?;
        i32::try_from(total).ok()
    };
    let name: &[u8] = if rest.starts_with(b"year") {
        result.months = grow(result.months, 12)?;
        b"year"
    } else if rest.starts_with(b"week") {
        result.days = grow(result.days, 7)?;
        b"week"
    } else if rest.starts_with(b"day") {
        result.days = result.days.checked_add(i32::try_from(value).ok()?)?;
        b"day"
    } else if rest.starts_with(b"hour") {
        result.micros = add_time(result.micros, MICROS_PER_HOUR)?;
        b"hour"
    } else if rest.starts_with(b"second") {
        result.micros = add_time(result.micros, MICROS_PER_SECOND)?.checked_add(fraction.into())?;
        b"second"
    } else if rest.starts_with(b"month") {
        result.months = result.months.checked_add(i32::try_from(value).ok()?)?;
        b"month"
    } else if rest.starts_with(b"minute") {
        result.micros = add_time(result.micros, MICROS_PER_MINUTE)?;
        b"minute"
    } else if rest.starts_with(b"millisecond") {
        result.micros = add_time(result.micros, 1000)?;
        b"millisecond"
    } else if rest.starts_with(b"microsecond") {
        result.micros = add_time(result.micros, 1)?;
        b"microsecond"
    } else {
        return None;
    };
    Some(name.len())
}

/// Dãy chữ số dài tối đa `width` và không quá `max`.
fn number(text: &[u8], width: usize, max: i64) -> Option<i64> {
    if text.is_empty() || text.len() > width || !text.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let value: i64 = std::str::from_utf8(text).ok()?.parse().ok()?;
    (value <= max).then_some(value)
}

/// Tách dấu, trả true khi âm.
fn signed(text: &[u8]) -> (bool, &[u8]) {
    match text.split_first() {
        Some((b'-', rest)) => (true, rest),
        Some((b'+', rest)) => (false, rest),
        _ => (false, text),
    }
}

fn split_at_byte(text: &[u8], separator: u8) -> Option<(&[u8], &[u8])> {
    let at = text.iter().position(|b| *b == separator)?;
    Some((&text[..at], &text[at + 1..]))
}

/// `castStringToYMInterval` cho dạng không có chữ INTERVAL, None thì để Spark tính.
fn parse_year_month(text: &[u8], start: i32, end: i32) -> Option<i32> {
    let (negative, body) = signed(text);
    let sign: i64 = if negative { -1 } else { 1 };
    let total = if start == YEAR && end == MONTH {
        let (years, months) = split_at_byte(body, b'-')?;
        let years = number(years, usize::MAX, i64::from(i32::MAX / 12))?;
        sign * (years * 12 + number(months, usize::MAX, 11)?)
    } else {
        let value = number(body, usize::MAX, i64::MAX)?;
        if end == YEAR {
            sign * i64::from(i32::try_from(value.checked_mul(12)?).ok()?)
        } else {
            sign * value
        }
    };
    i32::try_from(total).ok()
}

/// Giây và phần lẻ (đã đổi sang micro giây).
fn seconds(text: &[u8], width: usize, max: i64) -> Option<(i64, i64)> {
    let Some((whole, digits)) = split_at_byte(text, b'.') else {
        return Some((number(text, width, max)?, 0));
    };
    let nanos = number(digits, 9, i64::MAX)? * 10_i64.pow(9 - digits.len() as u32);
    Some((number(whole, width, max)?, nanos / 1000))
}

/// `castStringToDTInterval` cho dạng không có chữ INTERVAL, None thì để Spark tính.
fn parse_day_time(text: &[u8], start: i32, end: i32) -> Option<i64> {
    let (negative, body) = signed(text);
    let sign: i64 = if negative { -1 } else { 1 };
    if start == end {
        return match start {
            DAY => (sign * number(body, 9, i64::MAX)?).checked_mul(MICROS_PER_DAY),
            HOUR => (sign * number(body, 10, i64::MAX)?).checked_mul(MICROS_PER_HOUR),
            MINUTE => (sign * number(body, 12, i64::MAX)?).checked_mul(MICROS_PER_MINUTE),
            SECOND => {
                let (whole, fraction) = seconds(body, 13, i64::MAX / MICROS_PER_SECOND)?;
                let whole = sign * whole * MICROS_PER_SECOND;
                // Dấu của phần lẻ theo dấu phần nguyên, nên -0.5 cho kết quả dương như Spark
                whole.checked_add(if whole < 0 { -fraction } else { fraction })
            }
            _ => None,
        };
    }
    let (mut total, clock) = if start == DAY {
        let (days, clock) = split_at_byte(body, b' ')?;
        let days = number(days, 9, i64::MAX / MICROS_PER_DAY)?;
        (sign * days * MICROS_PER_DAY, clock)
    } else {
        (0, body)
    };
    let mut fields = clock.split(|b| *b == b':');
    for unit in start.max(HOUR)..=end {
        let field = fields.next()?;
        let micros = match unit {
            HOUR => {
                let (width, max) = if start == DAY {
                    (2, 23)
                } else {
                    (10, i64::MAX / MICROS_PER_HOUR)
                };
                number(field, width, max)?.checked_mul(MICROS_PER_HOUR)?
            }
            MINUTE => {
                let (width, max) = if start < MINUTE {
                    (2, 59)
                } else {
                    (12, i64::MAX / MICROS_PER_MINUTE)
                };
                number(field, width, max)?.checked_mul(MICROS_PER_MINUTE)?
            }
            SECOND => {
                let (whole, fraction) = seconds(field, 2, 59)?;
                whole * MICROS_PER_SECOND + fraction
            }
            _ => return None,
        };
        total = total.checked_add(sign * micros)?;
    }
    fields.next().is_none().then_some(total)
}

fn extract(
    input: &Columns,
    part: Part,
    rows: usize,
    nulls: Option<&NullBuffer>,
) -> Outcome<ArrayRef> {
    Ok(match part {
        Part::Years => Arc::new(Int32Array::from(each(rows, nulls, |row| {
            Ok(Some(input.months.value(row) / 12))
        })?)),
        Part::Months => Arc::new(Int8Array::from(each(rows, nulls, |row| {
            Ok(Some((input.months.value(row) % 12) as i8))
        })?)),
        Part::Days => Arc::new(Int32Array::from(each(rows, nulls, |row| {
            let v = input.get(row);
            // Phần ngày trong micro giây luôn nằm trong i32
            let whole = (v.micros / MICROS_PER_DAY) as i32;
            checked(v.days.checked_add(whole), true, row)
        })?)),
        Part::Hours => Arc::new(Int8Array::from(each(rows, nulls, |row| {
            let micros = input.micros.value(row);
            Ok(Some((micros % MICROS_PER_DAY / MICROS_PER_HOUR) as i8))
        })?)),
        Part::Minutes => Arc::new(Int8Array::from(each(rows, nulls, |row| {
            let micros = input.micros.value(row);
            Ok(Some((micros % MICROS_PER_HOUR / MICROS_PER_MINUTE) as i8))
        })?)),
        Part::Seconds => {
            let values = each(rows, nulls, |row| {
                Ok(Some(i128::from(
                    input.micros.value(row) % MICROS_PER_MINUTE,
                )))
            })?;
            Arc::new(Decimal128Array::from(values).with_precision_and_scale(8, 6)?)
        }
    })
}

/// `DateAddInterval`, None khi Spark có thể báo lỗi.
fn date_add(zone: Option<&TimeZone>, date: i32, value: Interval, strict: bool) -> Option<i32> {
    if strict || value.micros == 0 {
        if value.micros != 0 {
            return None;
        }
        let moved = add_months(date.into(), value.months.into());
        return i32::try_from(moved + i64::from(value.days)).ok();
    }
    let zone = zone?;
    let start = to_micros(zone.start_of_day(date.into()), 0)?;
    let moved = shift(zone, start, value.months, value.days, value.micros)?;
    let seconds = moved.div_euclid(MICROS_PER_SECOND);
    let local = seconds + zone.offset_at(seconds);
    i32::try_from(local.div_euclid(SECONDS_PER_DAY)).ok()
}

/// `subtractDates`, theo `Period.between` của Java.
fn between(start: i64, end: i64) -> Option<Interval> {
    let (start_year, start_month, start_day) = civil_date(start);
    let (end_year, end_month, end_day) = civil_date(end);
    let mut months = (end_year * 12 + end_month) - (start_year * 12 + start_month);
    let mut days = end_day - start_day;
    if months > 0 && days < 0 {
        months -= 1;
        days = end - add_months(start, months);
    } else if months < 0 && days > 0 {
        months += 1;
        let first = end - end_day + 1;
        days -= add_months(first, 1) - first;
    }
    Some(Interval {
        months: i32::try_from(months).ok()?,
        days: i32::try_from(days).ok()?,
        micros: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::RowError;
    use crate::expr::logic::testing::{batch, col};
    use arrow::datatypes::Field;

    fn interval(months: i32, days: i32, micros: i64) -> Interval {
        Interval {
            months,
            days,
            micros,
        }
    }

    fn struct_type() -> DataType {
        DataType::Struct(Fields::from(vec![
            Field::new("c0", DataType::Int32, true),
            Field::new("c1", DataType::Int32, true),
            Field::new("c2", DataType::Int64, true),
        ]))
    }

    fn column(values: &[Interval]) -> ArrayRef {
        let DataType::Struct(fields) = struct_type() else {
            unreachable!()
        };
        let expr = CalendarExpr {
            kernel: CalendarKernel::Text,
            fields,
        };
        let values = values.iter().copied().map(Some).collect();
        match expr.intervals(values) {
            Ok(array) => array,
            Err(error) => panic!("không dựng được struct: {error:?}"),
        }
    }

    fn add(left: Interval, right: Interval, mode: EvalMode) -> Result<ArrayRef> {
        let input = batch(vec![column(&[left]), column(&[right])]);
        let call = Call {
            id: 1,
            data_type: struct_type(),
            function: Function::CalendarIntervalAdd,
            mode,
            args: vec![col(0, struct_type()), col(1, struct_type())],
            constants: vec![None; 2],
            escape: String::new(),
            zone: None,
            unit: String::new(),
            seed: 0,
            count: 0,
            pattern: String::new(),
            index: 0,
        };
        compile(call)?.evaluate(&input)
    }

    #[test]
    fn cong_theo_che_do() {
        // Nguồn: IntervalUtils.add và addExact
        let (big, one) = (interval(i32::MAX, 0, 0), interval(1, 0, 0));
        let error = add(big, one, EvalMode::Ansi).unwrap_err();
        assert!(matches!(error, EngineError::Row(RowError { row: 0, .. })));
        assert!(add(big, one, EvalMode::Try).unwrap().is_null(0));
        let wrapped = add(big, one, EvalMode::Legacy).unwrap();
        let months = wrapped.as_struct().column(0).as_primitive::<Int32Type>();
        assert_eq!(months.value(0), i32::MIN);
    }

    #[test]
    fn doi_ra_chuoi() {
        // Nguồn: CalendarIntervalSuite.toStringTest
        assert_eq!(to_text(interval(0, 0, 0)), "0 seconds");
        assert_eq!(to_text(interval(34, 0, 0)), "2 years 10 months");
        assert_eq!(to_text(interval(-34, 0, 0)), "-2 years -10 months");
        assert_eq!(to_text(interval(0, 31, 0)), "31 days");
        let micros = 3 * MICROS_PER_HOUR + 13 * MICROS_PER_MINUTE + 123;
        assert_eq!(
            to_text(interval(0, 0, micros)),
            "3 hours 13 minutes 0.000123 seconds"
        );
        assert_eq!(to_text(interval(0, 0, -10_000_000)), "-10 seconds");
    }

    #[test]
    fn doc_chuoi() {
        // Nguồn: IntervalUtilsSuite, các ca string to interval
        let parse = |text: &str| parse_interval(text.as_bytes());
        assert_eq!(parse("interval 1 year 2 months"), Some(interval(14, 0, 0)));
        assert_eq!(parse("-1 week 2 days"), Some(interval(0, -5, 0)));
        assert_eq!(parse(".111 seconds"), Some(interval(0, 0, 111_000)));
        assert_eq!(parse("-1.5 second"), Some(interval(0, 0, -1_500_000)));
        for wrong in [
            "interval",
            "1",
            "1.5 days",
            ". seconds",
            "1 nanosecond",
            "int 1 day",
        ] {
            assert_eq!(parse(wrong), None, "{wrong}");
        }
    }

    #[test]
    fn nhan_chia_va_lam_tron() {
        // Nguồn: IntervalUtilsSuite, các ca multiply và divide
        let value = interval(1, 1, 0);
        assert_eq!(
            scale_exact(value, 1.5, false),
            Some(interval(1, 1, MICROS_PER_DAY / 2))
        );
        assert_eq!(scale_exact(value, 0.0, true), None);
        assert_eq!(scale_safe(value, f64::NAN, false), Some(interval(0, 0, 0)));
        assert_eq!(java_round(-2.5), -2);
        assert_eq!(java_round(2.5), 3);
    }

    #[test]
    fn tru_ngay_theo_period() {
        // 2024-01-31 tới 2024-03-01 là một tháng một ngày theo Period.between
        assert_eq!(between(19_753, 19_783), Some(interval(1, 1, 0)));
        assert_eq!(between(19_783, 19_753), Some(interval(-1, -1, 0)));
    }

    #[test]
    fn chuoi_sang_interval_ansi() {
        // Nguồn: IntervalUtils.castStringToYMInterval và castStringToDTInterval
        assert_eq!(parse_year_month(b"-1-2", YEAR, MONTH), Some(-14));
        assert_eq!(parse_year_month(b"1-12", YEAR, MONTH), None);
        assert_eq!(parse_year_month(b"2", YEAR, YEAR), Some(24));
        let expected = MICROS_PER_DAY + 2 * MICROS_PER_HOUR + 3 * MICROS_PER_MINUTE + 4_500_000;
        assert_eq!(parse_day_time(b"1 2:03:04.5", DAY, SECOND), Some(expected));
        assert_eq!(parse_day_time(b"1 24", DAY, HOUR), None);
        assert_eq!(parse_day_time(b"-0.5", SECOND, SECOND), Some(500_000));
    }
}
