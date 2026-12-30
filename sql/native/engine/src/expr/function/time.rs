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

//! Hàm trên TIME, theo `DateTimeUtils` của Spark. TIME là Int64 số nano giây trong ngày.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder, PrimitiveArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{ArrowPrimitiveType, DataType, Decimal128Type, Int32Type, Int64Type};

use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;
use crate::proto::literal::Value;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

const NANOS_PER_MICRO: i64 = 1_000;
const NANOS_PER_SECOND: i64 = 1_000_000_000;
const NANOS_PER_MINUTE: i64 = 60 * NANOS_PER_SECOND;
const NANOS_PER_HOUR: i64 = 60 * NANOS_PER_MINUTE;
const NANOS_PER_DAY: i64 = 24 * NANOS_PER_HOUR;

/// Độ dài tối đa của chuỗi TIME, dùng để chặn tràn offset.
const MAX_TEXT: usize = 18;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Decimal128, Int32, Int64, Int8};

    if !matches!(call.mode, EvalMode::Ansi | EvalMode::Legacy) {
        return Err(call.unsupported());
    }
    let (kernel, result, raises) = match (call.function, call.arg_types().as_slice()) {
        (Function::TimeField, [Int64]) => {
            let (size, modulus) = match call.unit.as_str() {
                "HOUR" => (NANOS_PER_HOUR, 24),
                "MINUTE" => (NANOS_PER_MINUTE, 60),
                "SECOND" => (NANOS_PER_SECOND, 60),
                _ => return Err(call.unsupported()),
            };
            (TimeKernel::Field { size, modulus }, Int32, false)
        }
        (Function::TimeSecondFraction, [Int64]) => match u8::try_from(call.count) {
            Ok(precision @ 0..=9) => {
                let result = Decimal128(2 + precision, precision as i8);
                (TimeKernel::SecondFraction { precision }, result, false)
            }
            _ => return Err(call.unsupported()),
        },
        (Function::MakeTime, [Int32, Int32, Decimal128(16, 6)]) => (TimeKernel::Make, Int64, true),
        (Function::TimeAddInterval, [Int64, Int32, Int64, Int8, Int32]) => {
            let precision = match constant(&call, 4) {
                Some(Value::Integral(p @ 0..=9)) => *p as u32,
                _ => return Err(call.unsupported()),
            };
            let step = 10_i64.pow(9 - precision);
            (TimeKernel::AddInterval { step }, Int64, true)
        }
        (Function::SubtractTimes, [Int64, Int64]) => (TimeKernel::Subtract, Int64, false),
        (Function::TimeDiff, [Binary, Int64, Int64]) => {
            let size = unit_size(&call)?;
            (TimeKernel::Diff { size }, Int64, false)
        }
        (Function::TimeTrunc, [Binary, Int64]) => {
            let size = unit_size(&call)?;
            (TimeKernel::Trunc { size }, Int64, false)
        }
        (Function::TimeToString, [Int64]) => (TimeKernel::Text, Binary, false),
        _ => return Err(call.unsupported()),
    };
    if call.data_type != result {
        return Err(call.unsupported());
    }
    Ok(call.null_intolerant(raises, kernel))
}

fn constant(call: &Call, index: usize) -> Option<&Value> {
    call.constants.get(index)?.as_ref()?.value.as_ref()
}

/// Số nano giây của đơn vị hằng. Đơn vị null thì mọi dòng null nên giá trị không được dùng.
fn unit_size(call: &Call) -> Result<i64> {
    match call.constants.first().and_then(Option::as_ref) {
        Some(literal) => match &literal.value {
            None => Ok(1),
            Some(Value::Bytes(unit)) => parse_unit(unit).ok_or_else(|| call.unsupported()),
            _ => Err(call.unsupported()),
        },
        None => Err(call.unsupported()),
    }
}

fn parse_unit(unit: &[u8]) -> Option<i64> {
    Some(
        match std::str::from_utf8(unit).ok()?.to_uppercase().as_str() {
            "HOUR" => NANOS_PER_HOUR,
            "MINUTE" => NANOS_PER_MINUTE,
            "SECOND" => NANOS_PER_SECOND,
            "MILLISECOND" => 1_000_000,
            "MICROSECOND" => NANOS_PER_MICRO,
            _ => return None,
        },
    )
}

#[derive(Debug)]
enum TimeKernel {
    Field {
        size: i64,
        modulus: i64,
    },
    SecondFraction {
        precision: u8,
    },
    Make,
    /// `step` là số nano giây của chữ số cuối theo độ chính xác kết quả.
    AddInterval {
        step: i64,
    },
    Subtract,
    Diff {
        size: i64,
    },
    Trunc {
        size: i64,
    },
    Text,
}

impl Kernel for TimeKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let rows = args[0].len();
        Ok(match self {
            Self::Field { size, modulus } => {
                let times = args[0].as_primitive::<Int64Type>();
                Arc::new(times.unary::<_, Int32Type>(|nanos| (nanos / size % modulus) as i32))
            }
            Self::SecondFraction { precision } => {
                let times = args[0].as_primitive::<Int64Type>();
                let factor = 10_i64.pow(u32::from(*precision));
                let step = NANOS_PER_SECOND / factor;
                let values = times.unary::<_, Decimal128Type>(|nanos| {
                    let second = nanos / NANOS_PER_SECOND % 60;
                    i128::from(second * factor + nanos % NANOS_PER_SECOND / step)
                });
                Arc::new(values.with_precision_and_scale(2 + precision, *precision as i8)?)
            }
            Self::Make => {
                let hours = args[0].as_primitive::<Int32Type>();
                let minutes = args[1].as_primitive::<Int32Type>();
                let seconds = args[2].as_primitive::<Decimal128Type>();
                Arc::new(map_rows::<Int64Type>(rows, nulls, |row| {
                    make_time(hours.value(row), minutes.value(row), seconds.value(row))
                })?)
            }
            Self::AddInterval { step } => {
                let times = args[0].as_primitive::<Int64Type>();
                let intervals = args[2].as_primitive::<Int64Type>();
                Arc::new(map_rows::<Int64Type>(rows, nulls, |row| {
                    add_interval(times.value(row), intervals.value(row), *step)
                })?)
            }
            Self::Subtract => {
                let ends = args[0].as_primitive::<Int64Type>();
                let starts = args[1].as_primitive::<Int64Type>();
                Arc::new(map_rows::<Int64Type>(rows, nulls, |row| {
                    Some((ends.value(row) - starts.value(row)) / NANOS_PER_MICRO)
                })?)
            }
            Self::Diff { size } => {
                let starts = args[1].as_primitive::<Int64Type>();
                let ends = args[2].as_primitive::<Int64Type>();
                Arc::new(map_rows::<Int64Type>(rows, nulls, |row| {
                    Some((ends.value(row) - starts.value(row)) / size)
                })?)
            }
            Self::Trunc { size } => {
                let times = args[1].as_primitive::<Int64Type>();
                Arc::new(times.unary::<_, Int64Type>(|nanos| nanos - nanos % size))
            }
            Self::Text => {
                if rows > i32::MAX as usize / MAX_TEXT {
                    return Err(EngineError::BatchTooLarge.into());
                }
                let times = args[0].as_primitive::<Int64Type>();
                let mut builder = BinaryBuilder::with_capacity(rows, rows * 8);
                for row in 0..rows {
                    if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                        builder.append_null();
                    } else {
                        builder.append_value(time_text(times.value(row)));
                    }
                }
                Arc::new(builder.finish())
            }
        })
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

/// Như `makeTime`, `seconds` là số micro giây của DECIMAL(16, 6).
fn make_time(hour: i32, minute: i32, seconds: i128) -> Option<i64> {
    let micros = i64::try_from(seconds).ok()?;
    let second = micros.div_euclid(1_000_000);
    let valid = (0..24).contains(&hour) && (0..60).contains(&minute) && (0..60).contains(&second);
    valid.then(|| {
        i64::from(hour) * NANOS_PER_HOUR
            + i64::from(minute) * NANOS_PER_MINUTE
            + micros * NANOS_PER_MICRO
    })
}

/// Như `timeAddInterval`: kết quả phải còn trong ngày rồi mới cắt theo độ chính xác.
pub(super) fn add_interval(time: i64, interval: i64, step: i64) -> Option<i64> {
    let result = time.checked_add(interval.checked_mul(NANOS_PER_MICRO)?)?;
    (0..NANOS_PER_DAY)
        .contains(&result)
        .then(|| result - result % step)
}

/// Như `FractionTimeFormatter`: phần lẻ bỏ số 0 ở cuối.
fn time_text(nanos: i64) -> String {
    let hour = nanos / NANOS_PER_HOUR;
    let minute = nanos / NANOS_PER_MINUTE % 60;
    let second = nanos / NANOS_PER_SECOND % 60;
    let mut text = format!("{hour:02}:{minute:02}:{second:02}");
    let fraction = nanos % NANOS_PER_SECOND;
    if fraction != 0 {
        let digits = format!(".{fraction:09}");
        text.push_str(digits.trim_end_matches('0'));
    }
    text
}

#[cfg(test)]
mod tests {
    use arrow::array::Int64Array;

    use super::*;

    const fn time(hour: i64, minute: i64, second: i64, micros: i64) -> i64 {
        hour * NANOS_PER_HOUR
            + minute * NANOS_PER_MINUTE
            + second * NANOS_PER_SECOND
            + micros * NANOS_PER_MICRO
    }

    // Theo ví dụ của MakeTime trong timeExpressions.scala.
    #[test]
    fn tao_time_kiem_tra_bien() {
        assert_eq!(make_time(6, 30, 45_887_000), Some(time(6, 30, 45, 887_000)));
        assert_eq!(
            make_time(23, 59, 59_999_999),
            Some(time(23, 59, 59, 999_999))
        );
        assert_eq!(make_time(24, 0, 0), None);
        assert_eq!(make_time(0, 60, 0), None);
        assert_eq!(make_time(0, 0, 60_000_000), None);
        assert_eq!(make_time(0, 0, -1), None);
    }

    // Theo DateTimeUtils.timeAddInterval: ra ngoài một ngày thì báo lỗi.
    #[test]
    fn cong_interval_vao_time() {
        let base = time(12, 30, 0, 0);
        assert_eq!(add_interval(base, 1, 1_000), Some(time(12, 30, 0, 1)));
        assert_eq!(add_interval(base, -86_400_000_000, 1_000), None);
        assert_eq!(add_interval(time(23, 59, 59, 999_999), 1, 1_000), None);
        assert_eq!(add_interval(0, i64::MAX, 1_000), None);
    }

    // Theo ví dụ của TimeDiff và TimeTrunc trong timeExpressions.scala.
    #[test]
    fn hieu_va_cat_time() {
        let starts: ArrayRef = Arc::new(Int64Array::from(vec![time(20, 30, 29, 0)]));
        let ends: ArrayRef = Arc::new(Int64Array::from(vec![time(12, 0, 0, 0)]));
        let unit = starts.clone();
        let result = TimeKernel::Diff {
            size: NANOS_PER_HOUR,
        }
        .evaluate(&[unit, starts, ends], None)
        .ok()
        .unwrap();
        assert_eq!(result.as_primitive::<Int64Type>().value(0), -8);
        assert_eq!(parse_unit(b"millisecond"), Some(1_000_000));
        assert_eq!(parse_unit(b"DAY"), None);
    }

    // Theo tài liệu FractionTimeFormatter: 15:00:01.123400 thành 15:00:01.1234.
    #[test]
    fn chuoi_time_bo_so_khong_cuoi() {
        assert_eq!(time_text(time(15, 0, 1, 123_400)), "15:00:01.1234");
        assert_eq!(time_text(0), "00:00:00");
    }
}
