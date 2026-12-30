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

//! TIMESTAMP nano giây giữ dạng STRUCT. `unit` là họ nguồn, `index` là họ đích của CAST.

use std::io::Write;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, Date32Array, Decimal128Array, Int16Array, Int64Array,
    RecordBatch, StructArray, TimestampMicrosecondArray,
};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::{
    DataType, Date32Type, Int16Type, Int32Type, Int64Type, TimeUnit, TimestampMicrosecondType,
};

use super::{timestamp, Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::cast::write_date;
use crate::expr::string_time::cast as cast_string;
use crate::expr::time_zone::TimeZone;
use crate::expr::{ColumnExpr, ExprRef};
use crate::proto;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;
use crate::types::struct_type;

const MICROS_PER_SECOND: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;
const MICROS_PER_DAY: i64 = SECONDS_PER_DAY * MICROS_PER_SECOND;
const NANOS_PER_MICRO: i64 = 1_000;
const NANOS_PER_SECOND: i64 = 1_000_000_000;

/// `unix_nanos` trả DECIMAL(21,0).
const UNIX_NANOS_LIMIT: u128 = 1_000_000_000_000_000_000_000;

/// Chuỗi dài nhất có năm 7 ký tự và 9 chữ số lẻ, dùng để chặn tràn offset.
const MAX_TEXT: usize = 40;

/// LTZ là thời điểm UTC, NTZ là giờ trên đồng hồ.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Family {
    Ltz,
    Ntz,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Source {
    Text,
    Nanos(Family),
    Micros(Family),
    Date,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Target {
    Text,
    Nanos(Family),
    Micros(Family),
    Date,
    Time,
}

#[derive(Debug)]
enum NanosKernel {
    /// STRING sang nano giây, `parser` đọc phần micro giây.
    Parse {
        parser: ExprRef,
        precision: u32,
    },
    Cast {
        source: Source,
        target: Target,
        data_type: DataType,
        zone: Arc<TimeZone>,
        precision: u32,
    },
    SecondFraction {
        zone: Arc<TimeZone>,
    },
    Epoch {
        scale: i64,
    },
    EpochNanos,
    FromNanos,
    /// DATE_TRUNC dùng lại bản micro giây, phần nano thành 0.
    Trunc {
        inner: ExprRef,
    },
    AddDayTime {
        days: ExprRef,
    },
    AddMonths {
        inner: ExprRef,
    },
    /// from_utc_timestamp và to_utc_timestamp.
    Shift {
        zone: Arc<TimeZone>,
        from: Family,
        to: Family,
    },
}

pub(super) fn compile(call: Call, zones: &[proto::TimeZoneRules]) -> Result<ExprRef> {
    let (kernel, raises) = plan(&call, zones)?;
    Ok(call.null_intolerant(raises, kernel))
}

/// Chọn kernel và việc hàm có thể báo lỗi hoặc phải nhờ JVM hay không.
fn plan(call: &Call, zones: &[proto::TimeZoneRules]) -> Result<(NanosKernel, bool)> {
    use DataType::{Binary, Decimal128, Int16, Int32, Int64, Int8};

    if call.function == Function::TimestampNanosCast {
        return plan_cast(call);
    }
    if !matches!(call.mode, EvalMode::Ansi | EvalMode::Legacy) {
        return Err(call.unsupported());
    }
    let types = call.arg_types();
    let result = &call.data_type;
    let nanos_result = is_nanos(result);
    let planned = match (call.function, types.as_slice()) {
        (Function::TimestampNanosSecondFraction, [ts])
            if is_nanos(ts) && *result == Decimal128(11, 9) =>
        {
            let zone = family_zone(call)?;
            (NanosKernel::SecondFraction { zone }, false)
        }
        (Function::TimestampNanosUnixSeconds, [ts]) if is_nanos(ts) && *result == Int64 => {
            let scale = MICROS_PER_SECOND;
            (NanosKernel::Epoch { scale }, false)
        }
        (Function::TimestampNanosUnixMillis, [ts]) if is_nanos(ts) && *result == Int64 => {
            (NanosKernel::Epoch { scale: 1_000 }, false)
        }
        (Function::TimestampNanosUnixMicros, [ts]) if is_nanos(ts) && *result == Int64 => {
            (NanosKernel::Epoch { scale: 1 }, false)
        }
        (Function::TimestampNanosUnixNanos, [ts])
            if is_nanos(ts) && *result == Decimal128(21, 0) =>
        {
            (NanosKernel::EpochNanos, true)
        }
        (Function::TimestampNanosFromEpoch, [Int8 | Int16 | Int32 | Int64]) if nanos_result => {
            (NanosKernel::FromNanos, false)
        }
        (Function::TimestampNanosTrunc, [Binary, ts]) if is_nanos(ts) && nanos_result => {
            let zone = family_zone(call)?;
            let format = call.constants.first().cloned().flatten();
            let constants = vec![format, None];
            let inner =
                micros_function(call, Function::TruncTimestamp, Binary, constants, "", zone)?;
            (NanosKernel::Trunc { inner }, true)
        }
        (Function::TimestampNanosAddDayTime, [ts, Int64]) if is_nanos(ts) && nanos_result => {
            let zone = family_zone(call)?;
            let constants = vec![None, None];
            let days =
                micros_function(call, Function::TimestampAdd, Int64, constants, "DAY", zone)?;
            (NanosKernel::AddDayTime { days }, true)
        }
        (Function::TimestampNanosAddMonths, [ts, Int32]) if is_nanos(ts) && nanos_result => {
            let zone = family_zone(call)?;
            let constants = vec![None, None];
            let inner = micros_function(
                call,
                Function::TimestampAdd,
                Int64,
                constants,
                "MONTH",
                zone,
            )?;
            (NanosKernel::AddMonths { inner }, true)
        }
        (Function::TimestampNanosFromUtc | Function::TimestampNanosToUtc, [ts, Binary])
            if is_nanos(ts) && nanos_result =>
        {
            let [rules] = zones else {
                return Err(call.unsupported());
            };
            let (from, to) = if call.function == Function::TimestampNanosFromUtc {
                (Family::Ltz, Family::Ntz)
            } else {
                (Family::Ntz, Family::Ltz)
            };
            let zone = Arc::new(TimeZone::new(rules)?);
            (NanosKernel::Shift { zone, from, to }, true)
        }
        _ => return Err(call.unsupported()),
    };
    Ok(planned)
}

fn plan_cast(call: &Call) -> Result<(NanosKernel, bool)> {
    use TimeUnit::Microsecond;

    if call.mode == EvalMode::Unspecified {
        return Err(call.unsupported());
    }
    let types = call.arg_types();
    let [from] = types[..] else {
        return Err(call.unsupported());
    };
    let family = |zoned: bool| if zoned { Family::Ltz } else { Family::Ntz };
    let source = match from {
        DataType::Binary => Source::Text,
        DataType::Date32 => Source::Date,
        DataType::Timestamp(Microsecond, tz) => Source::Micros(family(tz.is_some())),
        from if is_nanos(from) => Source::Nanos(family_of(call)?),
        _ => return Err(call.unsupported()),
    };
    let target = match &call.data_type {
        DataType::Binary => Target::Text,
        DataType::Date32 => Target::Date,
        DataType::Int64 => Target::Time,
        DataType::Timestamp(Microsecond, tz) => Target::Micros(family(tz.is_some())),
        to if is_nanos(to) => Target::Nanos(family(call.index == 1)),
        _ => return Err(call.unsupported()),
    };
    // Ít nhất một phía phải là nano giây
    if !matches!(source, Source::Nanos(_)) && !matches!(target, Target::Nanos(_)) {
        return Err(call.unsupported());
    }
    let lowest = if target == Target::Time { 0 } else { 7 };
    let precision = u32::try_from(call.count).map_err(EngineError::internal)?;
    if !(lowest..=9).contains(&precision) {
        return Err(call.unsupported());
    }

    let needs_zone = match (source, target) {
        (Source::Text | Source::Date, Target::Nanos(to)) => to == Family::Ltz,
        (Source::Nanos(from), Target::Text | Target::Date | Target::Time) => from == Family::Ltz,
        (Source::Nanos(from) | Source::Micros(from), Target::Nanos(to) | Target::Micros(to)) => {
            from != to
        }
        _ => return Err(call.unsupported()),
    };
    let zone = session_zone(call, needs_zone)?;

    if source == Source::Text {
        let zoned = target == Target::Nanos(Family::Ltz);
        let tz = zoned.then(|| "UTC".into());
        let child = Arc::new(ColumnExpr {
            index: 0,
            data_type: DataType::Binary,
        });
        let parser = cast_string(
            call.id,
            DataType::Timestamp(Microsecond, tz),
            call.mode,
            child,
            zoned.then_some(zone),
            crate::ffi::host::time_zone,
        )?;
        let kernel = NanosKernel::Parse { parser, precision };
        return Ok((kernel, call.mode == EvalMode::Ansi));
    }
    let kernel = NanosKernel::Cast {
        source,
        target,
        data_type: call.data_type.clone(),
        zone,
        precision,
    };
    Ok((kernel, true))
}

/// STRUCT mà JVM khai cho timestamp nano giây, gồm micro giây và nano dưới micro.
fn nanos_type() -> DataType {
    struct_type(vec![DataType::Int64, DataType::Int16])
}

fn is_nanos(data_type: &DataType) -> bool {
    *data_type == nanos_type()
}

fn family_of(call: &Call) -> Result<Family> {
    match call.unit.as_str() {
        "LTZ" => Ok(Family::Ltz),
        "NTZ" => Ok(Family::Ntz),
        _ => Err(call.unsupported()),
    }
}

/// Múi giờ của phiên khi phép tính phụ thuộc nó, còn lại dùng UTC.
fn session_zone(call: &Call, needed: bool) -> Result<Arc<TimeZone>> {
    if !needed {
        return Ok(Arc::new(TimeZone::utc()));
    }
    call.zone.clone().ok_or_else(|| call.unsupported())
}

/// LTZ tính theo múi giờ phiên, NTZ tính theo UTC.
fn family_zone(call: &Call) -> Result<Arc<TimeZone>> {
    session_zone(call, family_of(call)? == Family::Ltz)
}

/// Kiểu trung gian cho hàm micro giây, họ NTZ được phân biệt bằng múi giờ UTC truyền vào.
fn micros_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

/// Dựng hàm TIMESTAMP micro giây sẵn có, đối số là (`first`, thời điểm micro giây).
fn micros_function(
    call: &Call,
    function: Function,
    first: DataType,
    constants: Vec<Option<proto::Literal>>,
    unit: &str,
    zone: Arc<TimeZone>,
) -> Result<ExprRef> {
    let micros = micros_type();
    let args: Vec<ExprRef> = vec![
        Arc::new(ColumnExpr {
            index: 0,
            data_type: first,
        }),
        Arc::new(ColumnExpr {
            index: 1,
            data_type: micros.clone(),
        }),
    ];
    timestamp::compile(Call {
        id: call.id,
        data_type: micros,
        function,
        mode: call.mode,
        args,
        constants,
        escape: String::new(),
        zone: Some(zone),
        unit: unit.to_owned(),
        seed: 0,
        count: 0,
        pattern: String::new(),
        index: 0,
    })
}

/// Chạy hàm micro giây, dòng tràn để JVM báo đúng lỗi.
fn run_micros(
    function: &ExprRef,
    first: ArrayRef,
    micros: Vec<i64>,
    nulls: Option<&NullBuffer>,
) -> std::result::Result<ArrayRef, KernelError> {
    let micros =
        TimestampMicrosecondArray::new(micros.into(), nulls.cloned()).with_data_type(micros_type());
    let micros: ArrayRef = Arc::new(micros);
    let batch = RecordBatch::try_from_iter([("a", first), ("b", micros)])?;
    function.evaluate(&batch).map_err(|error| match error {
        EngineError::Row(_) => KernelError::Host,
        other => KernelError::Engine(other),
    })
}

/// Hai trường của giá trị nano giây, dòng null chứa giá trị bất kỳ.
fn parts(array: &ArrayRef) -> (&Int64Array, &Int16Array) {
    let parts = array.as_struct();
    (
        parts.column(0).as_primitive::<Int64Type>(),
        parts.column(1).as_primitive::<Int16Type>(),
    )
}

/// Ghép cột STRUCT, `None` là dòng null.
fn build(values: &[Option<(i64, i16)>]) -> std::result::Result<ArrayRef, KernelError> {
    let DataType::Struct(fields) = nanos_type() else {
        return Err(EngineError::internal("kết quả nano giây phải là STRUCT").into());
    };
    let micros: Vec<i64> = values.iter().map(|v| v.map_or(0, |v| v.0)).collect();
    let nanos: Vec<i16> = values.iter().map(|v| v.map_or(0, |v| v.1)).collect();
    let valid: Vec<bool> = values.iter().map(Option::is_some).collect();
    let children: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(micros)),
        Arc::new(Int16Array::from(nanos)),
    ];
    let array = StructArray::try_new(fields, children, Some(NullBuffer::from(valid)))?;
    Ok(Arc::new(array))
}

/// Cắt phần nano theo precision 7, 8 hoặc 9.
fn floor_nanos(nanos: i16, precision: u32) -> i16 {
    let step = match precision {
        7 => 100,
        8 => 10,
        _ => 1,
    };
    nanos - nanos % step
}

/// Chữ số lẻ thứ 7 đến 9 của chuỗi đã đọc được, lúc đó dấu chấm đầu tiên là dấu thập phân.
fn sub_micro(text: &[u8]) -> i16 {
    let Some(dot) = text.iter().position(|&b| b == b'.') else {
        return 0;
    };
    text.iter()
        .skip(dot + 1)
        .take_while(|b| b.is_ascii_digit())
        .skip(6)
        .chain(std::iter::repeat(&b'0'))
        .take(3)
        .fold(0, |value, &b| value * 10 + i16::from(b - b'0'))
}

/// Đổi giữa thời điểm UTC và giờ đồng hồ như `convertTz`, `None` khi tràn.
fn shift(zone: &TimeZone, micros: i64, from: Family, to: Family) -> Option<i64> {
    let seconds = micros.div_euclid(MICROS_PER_SECOND);
    let delta = match (from, to) {
        (Family::Ltz, Family::Ntz) => zone.offset_at(seconds),
        (Family::Ntz, Family::Ltz) => zone.local_to_utc(seconds) - seconds,
        _ => 0,
    };
    micros.checked_add(delta * MICROS_PER_SECOND)
}

/// Ngày tính từ 1970-01-01 và giây trong ngày theo giờ của `zone`.
fn wall(zone: &TimeZone, micros: i64) -> (i64, i64) {
    let seconds = micros.div_euclid(MICROS_PER_SECOND);
    let local = seconds + zone.offset_at(seconds);
    (
        local.div_euclid(SECONDS_PER_DAY),
        local.rem_euclid(SECONDS_PER_DAY),
    )
}

/// Như `FractionTimestampFormatter`: bỏ số 0 cuối, không có phần lẻ thì bỏ cả dấu chấm.
fn write_text(out: &mut Vec<u8>, zone: &TimeZone, micros: i64, nanos: i16) -> Result<()> {
    let (days, second) = wall(zone, micros);
    let days = i32::try_from(days).map_err(EngineError::internal)?;
    write_date(out, days).map_err(EngineError::internal)?;
    let (hour, minute, second) = (second / 3600, second / 60 % 60, second % 60);
    write!(out, " {hour:02}:{minute:02}:{second:02}").map_err(EngineError::internal)?;
    let fraction = micros.rem_euclid(MICROS_PER_SECOND) * NANOS_PER_MICRO + i64::from(nanos);
    if fraction != 0 {
        write!(out, ".{fraction:09}").map_err(EngineError::internal)?;
        while out.last() == Some(&b'0') {
            out.pop();
        }
    }
    Ok(())
}

/// Đọc đầu vào của CAST. NANOS và MICROS đổi từ họ nguồn sang họ đích, DATE dựng thẳng ở họ đích.
fn read_source(
    array: &ArrayRef,
    source: Source,
    target: Target,
    zone: &TimeZone,
) -> std::result::Result<Vec<Option<(i64, i16)>>, KernelError> {
    let to = match target {
        Target::Nanos(to) | Target::Micros(to) => Some(to),
        _ => None,
    };
    let rows = array.len();
    let mut values = Vec::with_capacity(rows);
    for row in 0..rows {
        if array.is_null(row) {
            values.push(None);
            continue;
        }
        let (micros, nanos, from) = match source {
            Source::Nanos(from) => {
                let (micros, nanos) = parts(array);
                (micros.value(row), nanos.value(row), Some(from))
            }
            Source::Micros(from) => {
                let micros = array.as_primitive::<TimestampMicrosecondType>();
                (micros.value(row), 0, Some(from))
            }
            Source::Date => {
                let days = i64::from(array.as_primitive::<Date32Type>().value(row));
                let micros = if to == Some(Family::Ltz) {
                    zone.start_of_day(days).checked_mul(MICROS_PER_SECOND)
                } else {
                    days.checked_mul(MICROS_PER_DAY)
                };
                (micros.ok_or(KernelError::Host)?, 0, None)
            }
            Source::Text => {
                return Err(EngineError::internal("chuỗi phải qua bộ đọc riêng").into());
            }
        };
        let micros = match (from, to) {
            (Some(from), Some(to)) => shift(zone, micros, from, to).ok_or(KernelError::Host)?,
            _ => micros,
        };
        values.push(Some((micros, nanos)));
    }
    Ok(values)
}

/// Dựng cột kết quả của CAST từ giá trị đã đổi họ.
fn cast_output(
    values: &[Option<(i64, i16)>],
    target: Target,
    data_type: &DataType,
    zone: &TimeZone,
    precision: u32,
) -> std::result::Result<ArrayRef, KernelError> {
    Ok(match target {
        Target::Nanos(_) => {
            let values: Vec<_> = values
                .iter()
                .map(|v| v.map(|(micros, nanos)| (micros, floor_nanos(nanos, precision))))
                .collect();
            build(&values)?
        }
        Target::Micros(_) => {
            let micros: TimestampMicrosecondArray = values.iter().map(|v| v.map(|v| v.0)).collect();
            Arc::new(micros.with_data_type(data_type.clone()))
        }
        Target::Date => {
            let days: Date32Array = values
                .iter()
                .map(|v| v.map(|v| wall(zone, v.0).0 as i32))
                .collect();
            Arc::new(days)
        }
        Target::Time => {
            let step = 10_i64.pow(9 - precision);
            let times: Int64Array = values
                .iter()
                .map(|v| {
                    v.map(|(micros, nanos)| {
                        let fraction = micros.rem_euclid(MICROS_PER_SECOND) * NANOS_PER_MICRO;
                        let second = wall(zone, micros).1;
                        let time = second * NANOS_PER_SECOND + fraction + i64::from(nanos);
                        time - time % step
                    })
                })
                .collect();
            Arc::new(times)
        }
        Target::Text => {
            if values.len() > i32::MAX as usize / MAX_TEXT {
                return Err(EngineError::BatchTooLarge.into());
            }
            let mut builder = BinaryBuilder::with_capacity(values.len(), values.len() * 29);
            let mut text = Vec::with_capacity(MAX_TEXT);
            for value in values {
                let Some((micros, nanos)) = *value else {
                    builder.append_null();
                    continue;
                };
                text.clear();
                write_text(&mut text, zone, micros, floor_nanos(nanos, precision))?;
                builder.append_value(&text);
            }
            Arc::new(builder.finish())
        }
    })
}

impl Kernel for NanosKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let rows = args[0].len();
        let valid = |row: usize| !nulls.is_some_and(|nulls| nulls.is_null(row));
        match self {
            Self::Parse { parser, precision } => {
                let batch = RecordBatch::try_from_iter([("c", Arc::clone(&args[0]))])?;
                // Lỗi ANSI của bộ đọc đã mang đúng id và chuỗi đầu vào
                let parsed = parser.evaluate(&batch)?;
                let micros = parsed.as_primitive::<TimestampMicrosecondType>();
                let text = args[0].as_binary::<i32>();
                let values: Vec<_> = (0..rows)
                    .map(|row| {
                        micros.is_valid(row).then(|| {
                            let nanos = floor_nanos(sub_micro(text.value(row)), *precision);
                            (micros.value(row), nanos)
                        })
                    })
                    .collect();
                build(&values)
            }
            Self::Cast {
                source,
                target,
                data_type,
                zone,
                precision,
            } => {
                let values = read_source(&args[0], *source, *target, zone)?;
                cast_output(&values, *target, data_type, zone, *precision)
            }
            Self::SecondFraction { zone } => {
                let (micros, nanos) = parts(&args[0]);
                let values: Decimal128Array = (0..rows)
                    .map(|row| {
                        valid(row).then(|| {
                            let micros = micros.value(row);
                            let second = wall(zone, micros).1 % 60;
                            let fraction = micros.rem_euclid(MICROS_PER_SECOND) * NANOS_PER_MICRO;
                            let total = second * NANOS_PER_SECOND + fraction;
                            i128::from(total) + i128::from(nanos.value(row))
                        })
                    })
                    .collect();
                Ok(Arc::new(values.with_precision_and_scale(11, 9)?))
            }
            Self::Epoch { scale } => {
                let (micros, _) = parts(&args[0]);
                let values: Int64Array = (0..rows)
                    .map(|row| valid(row).then(|| micros.value(row).div_euclid(*scale)))
                    .collect();
                Ok(Arc::new(values))
            }
            Self::EpochNanos => {
                let (micros, nanos) = parts(&args[0]);
                let mut values = Vec::with_capacity(rows);
                for row in 0..rows {
                    if !valid(row) {
                        values.push(None);
                        continue;
                    }
                    let value = i128::from(micros.value(row)) * i128::from(NANOS_PER_MICRO)
                        + i128::from(nanos.value(row));
                    if value.unsigned_abs() >= UNIX_NANOS_LIMIT {
                        return Err(KernelError::Host);
                    }
                    values.push(Some(value));
                }
                let values = Decimal128Array::from(values);
                Ok(Arc::new(values.with_precision_and_scale(21, 0)?))
            }
            Self::FromNanos => {
                let input = cast(&args[0], &DataType::Int64)?;
                let input = input.as_primitive::<Int64Type>();
                let values: Vec<_> = (0..rows)
                    .map(|row| {
                        valid(row).then(|| {
                            let value = input.value(row);
                            let nanos = value.rem_euclid(NANOS_PER_MICRO) as i16;
                            (value.div_euclid(NANOS_PER_MICRO), nanos)
                        })
                    })
                    .collect();
                build(&values)
            }
            Self::Trunc { inner } => {
                let (micros, _) = parts(&args[1]);
                let micros = micros.values().to_vec();
                let result = run_micros(inner, Arc::clone(&args[0]), micros, nulls)?;
                let result = result.as_primitive::<TimestampMicrosecondType>();
                let values: Vec<_> = (0..rows)
                    .map(|row| {
                        let present = valid(row) && result.is_valid(row);
                        present.then(|| (result.value(row), 0))
                    })
                    .collect();
                build(&values)
            }
            Self::AddDayTime { days } => {
                let (micros, nanos) = parts(&args[0]);
                let interval = args[1].as_primitive::<Int64Type>();
                let quantity: Vec<i64> = interval
                    .values()
                    .iter()
                    .map(|&v| v / MICROS_PER_DAY)
                    .collect();
                let quantity = Arc::new(Int64Array::new(quantity.into(), nulls.cloned()));
                let moved = run_micros(days, quantity, micros.values().to_vec(), nulls)?;
                let moved = moved.as_primitive::<TimestampMicrosecondType>();
                let mut values = Vec::with_capacity(rows);
                for row in 0..rows {
                    if !valid(row) {
                        values.push(None);
                        continue;
                    }
                    let rest = interval.value(row) % MICROS_PER_DAY;
                    let micros = moved.value(row).checked_add(rest);
                    values.push(Some((micros.ok_or(KernelError::Host)?, nanos.value(row))));
                }
                build(&values)
            }
            Self::AddMonths { inner } => {
                let (micros, nanos) = parts(&args[0]);
                let months = args[1].as_primitive::<Int32Type>();
                let quantity: Vec<i64> = months.values().iter().map(|&v| i64::from(v)).collect();
                let quantity = Arc::new(Int64Array::new(quantity.into(), nulls.cloned()));
                let moved = run_micros(inner, quantity, micros.values().to_vec(), nulls)?;
                let moved = moved.as_primitive::<TimestampMicrosecondType>();
                let values: Vec<_> = (0..rows)
                    .map(|row| valid(row).then(|| (moved.value(row), nanos.value(row))))
                    .collect();
                build(&values)
            }
            Self::Shift { zone, from, to } => {
                let (micros, nanos) = parts(&args[0]);
                let mut values = Vec::with_capacity(rows);
                for row in 0..rows {
                    if !valid(row) {
                        values.push(None);
                        continue;
                    }
                    let moved = shift(zone, micros.value(row), *from, *to);
                    values.push(Some((moved.ok_or(KernelError::Host)?, nanos.value(row))));
                }
                build(&values)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, Int32Array};
    use arrow::datatypes::Decimal128Type;

    use super::*;

    /// 2020-01-02 03:04:05 tính như giờ UTC, tính bằng micro giây.
    const BASE: i64 = 1_577_934_245_000_000;
    const HOUR: i64 = 3_600_000_000;

    /// Múi giờ cố định cộng 7.
    fn plus_seven() -> Arc<TimeZone> {
        let rules = proto::TimeZoneRules {
            transitions: vec![],
            offsets: vec![25_200],
            repeats: false,
        };
        Arc::new(TimeZone::new(&rules).unwrap())
    }

    fn run(
        function: Function,
        args: Vec<ArrayRef>,
        data_type: DataType,
        unit: &str,
        index: i32,
        count: i32,
    ) -> ArrayRef {
        let exprs: Vec<ExprRef> = args
            .iter()
            .enumerate()
            .map(|(index, array)| {
                Arc::new(ColumnExpr {
                    index,
                    data_type: array.data_type().clone(),
                }) as ExprRef
            })
            .collect();
        let call = Call {
            id: 1,
            data_type,
            function,
            mode: EvalMode::Ansi,
            constants: vec![None; exprs.len()],
            args: exprs,
            escape: String::new(),
            zone: Some(plus_seven()),
            unit: unit.to_owned(),
            seed: 0,
            count,
            pattern: String::new(),
            index,
        };
        let named = args.into_iter().enumerate();
        let batch = RecordBatch::try_from_iter(named.map(|(i, a)| (format!("a{i}"), a))).unwrap();
        compile(call, &[]).unwrap().evaluate(&batch).unwrap()
    }

    fn nanos(values: &[Option<(i64, i16)>]) -> ArrayRef {
        build(values).unwrap()
    }

    fn read(array: &ArrayRef) -> Vec<Option<(i64, i16)>> {
        let (micros, nanos) = parts(array);
        (0..array.len())
            .map(|row| {
                array
                    .is_valid(row)
                    .then(|| (micros.value(row), nanos.value(row)))
            })
            .collect()
    }

    fn texts(array: &ArrayRef) -> Vec<Option<&[u8]>> {
        array.as_binary::<i32>().iter().collect()
    }

    /// Cắt chữ số thừa như `stringToTimestampNTZNanos` trong `SparkDateTimeUtils`.
    #[test]
    fn doc_chuoi_cat_theo_precision() {
        let input: ArrayRef = Arc::new(BinaryArray::from_vec(vec![
            &b"2020-01-02 03:04:05.123456789123"[..],
            &b"2020-01-02 03:04:05.1234567"[..],
            &b"2020-01-02 03:04:05"[..],
        ]));
        let cases = [(7, [700, 700, 0]), (8, [780, 700, 0]), (9, [789, 700, 0])];
        for (precision, expected) in cases {
            let result = run(
                Function::TimestampNanosCast,
                vec![Arc::clone(&input)],
                nanos_type(),
                "",
                0,
                precision,
            );
            let micros = [BASE + 123_456, BASE + 123_456, BASE];
            let expected: Vec<_> = micros.into_iter().zip(expected).map(Some).collect();
            assert_eq!(read(&result), expected);
        }
    }

    /// Định dạng như `FractionTimestampFormatter`, LTZ in theo múi giờ phiên.
    #[test]
    fn in_chuoi_theo_ho() {
        let input = nanos(&[
            Some((BASE + 123_456, 789)),
            Some((BASE, 0)),
            None,
            Some((-1, 999)),
        ]);
        let result = run(
            Function::TimestampNanosCast,
            vec![Arc::clone(&input)],
            DataType::Binary,
            "NTZ",
            0,
            9,
        );
        let expected: [Option<&[u8]>; 4] = [
            Some(b"2020-01-02 03:04:05.123456789"),
            Some(b"2020-01-02 03:04:05"),
            None,
            Some(b"1969-12-31 23:59:59.999999999"),
        ];
        assert_eq!(texts(&result), expected);
        let result = run(
            Function::TimestampNanosCast,
            vec![input.slice(0, 1)],
            DataType::Binary,
            "LTZ",
            0,
            7,
        );
        let expected: [Option<&[u8]>; 1] = [Some(b"2020-01-02 10:04:05.1234567")];
        assert_eq!(texts(&result), expected);
    }

    /// Như `castToTimestampNTZNanos` và `castToTimestampLTZNanos` trong `Cast`.
    #[test]
    fn doi_ho_theo_mui_gio() {
        let input = nanos(&[Some((BASE, 789))]);
        let to_ntz = run(
            Function::TimestampNanosCast,
            vec![Arc::clone(&input)],
            nanos_type(),
            "LTZ",
            0,
            8,
        );
        assert_eq!(read(&to_ntz), [Some((BASE + 7 * HOUR, 780))]);
        let to_ltz = run(
            Function::TimestampNanosCast,
            vec![input],
            nanos_type(),
            "NTZ",
            1,
            9,
        );
        assert_eq!(read(&to_ltz), [Some((BASE - 7 * HOUR, 789))]);
    }

    /// Như `castToDate` và `castToTime` trong `Cast`.
    #[test]
    fn sang_date_va_time() {
        let input = nanos(&[Some((BASE + 123_456, 789))]);
        let date = run(
            Function::TimestampNanosCast,
            vec![Arc::clone(&input)],
            DataType::Date32,
            "NTZ",
            0,
            9,
        );
        assert_eq!(date.as_primitive::<Date32Type>().value(0), 18_263);
        let time = run(
            Function::TimestampNanosCast,
            vec![input],
            DataType::Int64,
            "LTZ",
            0,
            7,
        );
        let expected = (10 * 3600 + 4 * 60 + 5) * NANOS_PER_SECOND + 123_456_700;
        assert_eq!(time.as_primitive::<Int64Type>().value(0), expected);
    }

    /// Như `NanosToTimestamp`, `UnixNanos` và `SecondWithFractionNanos`.
    #[test]
    fn epoch_va_giay_le() {
        let input: ArrayRef = Arc::new(Int64Array::from(vec![-1, 1_500]));
        let made = run(
            Function::TimestampNanosFromEpoch,
            vec![input],
            nanos_type(),
            "",
            0,
            0,
        );
        assert_eq!(read(&made), [Some((-1, 999)), Some((1, 500))]);
        let back = run(
            Function::TimestampNanosUnixNanos,
            vec![Arc::clone(&made)],
            DataType::Decimal128(21, 0),
            "LTZ",
            0,
            0,
        );
        let back = back.as_primitive::<Decimal128Type>();
        assert_eq!((back.value(0), back.value(1)), (-1, 1_500));
        let second = run(
            Function::TimestampNanosSecondFraction,
            vec![made],
            DataType::Decimal128(11, 9),
            "NTZ",
            0,
            0,
        );
        let second = second.as_primitive::<Decimal128Type>();
        assert_eq!((second.value(0), second.value(1)), (59_999_999_999, 1_500));
    }

    /// `timestampNanosAddDayTime` và `timestampNanosAddMonths` giữ nguyên phần nano.
    #[test]
    fn cong_khoang_giu_phan_nano() {
        let input = nanos(&[Some((BASE, 789))]);
        let interval: ArrayRef = Arc::new(Int64Array::from(vec![MICROS_PER_DAY + 1]));
        let result = run(
            Function::TimestampNanosAddDayTime,
            vec![Arc::clone(&input), interval],
            nanos_type(),
            "LTZ",
            0,
            0,
        );
        assert_eq!(read(&result), [Some((BASE + MICROS_PER_DAY + 1, 789))]);
        let months: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        let result = run(
            Function::TimestampNanosAddMonths,
            vec![input, months],
            nanos_type(),
            "NTZ",
            0,
            0,
        );
        assert_eq!(read(&result), [Some((BASE + 31 * MICROS_PER_DAY, 789))]);
    }
}
