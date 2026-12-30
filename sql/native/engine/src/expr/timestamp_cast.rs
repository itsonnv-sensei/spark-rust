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

//! CAST từ hoặc sang TIMESTAMP và TIMESTAMP_NTZ, theo `Cast.scala` của Spark.

use std::io::{self, Write};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, AsArray, BinaryBuilder, PrimitiveArray, PrimitiveBuilder, RecordBatch,
};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type,
    Int32Type, Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use super::cast::{strings, write_date};
use super::time_zone::TimeZone;
use super::{ExprRef, SparkExpr};
use crate::error::{EngineError, Result};
use crate::proto::EvalMode;

const MICROS: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;

/// Cách đổi, đã xác định xong từ cặp kiểu nguồn và đích.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    /// TIMESTAMP hoặc TIMESTAMP_NTZ sang DATE.
    ToDate,
    /// TIMESTAMP hoặc TIMESTAMP_NTZ sang STRING.
    ToText,
    /// TIMESTAMP sang TIMESTAMP_NTZ.
    ToNtz,
    /// TIMESTAMP_NTZ sang TIMESTAMP.
    FromNtz,
    /// DATE sang TIMESTAMP hoặc TIMESTAMP_NTZ.
    FromDate,
    /// TIMESTAMP sang số.
    ToNumber,
    /// BOOLEAN hoặc số sang TIMESTAMP.
    FromNumber,
}

#[derive(Debug)]
struct TimestampCastExpr {
    id: u32,
    mode: EvalMode,
    kind: Kind,
    data_type: DataType,
    child: ExprRef,
    /// UTC khi phép đổi không phụ thuộc múi giờ phiên.
    zone: Arc<TimeZone>,
}

fn classify(from: &DataType, to: &DataType, mode: EvalMode) -> Option<Kind> {
    use DataType::{Binary, Boolean, Date32, Decimal128, Float32, Float64, Int16, Int32, Int64};
    use DataType::{Int8, Timestamp};
    const US: TimeUnit = TimeUnit::Microsecond;

    let number = |t: &DataType| {
        matches!(
            t,
            Int8 | Int16 | Int32 | Int64 | Float32 | Float64 | Decimal128(_, 0..)
        )
    };
    if mode == EvalMode::Unspecified {
        return None;
    }
    match (from, to) {
        (Timestamp(US, _), Date32) => Some(Kind::ToDate),
        (Timestamp(US, _), Binary) => Some(Kind::ToText),
        (Timestamp(US, Some(_)), Timestamp(US, None)) => Some(Kind::ToNtz),
        (Timestamp(US, None), Timestamp(US, Some(_))) => Some(Kind::FromNtz),
        (Date32, Timestamp(US, _)) => Some(Kind::FromDate),
        (Timestamp(US, Some(_)), t) if number(t) => Some(Kind::ToNumber),
        (t, Timestamp(US, Some(_))) if number(t) => Some(Kind::FromNumber),
        // ANSI và TRY không cho đổi BOOLEAN sang TIMESTAMP.
        (Boolean, Timestamp(US, Some(_))) if mode == EvalMode::Legacy => Some(Kind::FromNumber),
        _ => None,
    }
}

pub(super) fn cast(
    id: u32,
    to: DataType,
    mode: EvalMode,
    child: ExprRef,
    zone: Option<Arc<TimeZone>>,
) -> Result<ExprRef> {
    let from = child.data_type();
    let Some(kind) = classify(from, &to, mode) else {
        return Err(EngineError::internal(format!(
            "không hỗ trợ CAST {from} sang {to} ở chế độ {mode:?}"
        )));
    };
    let session = match kind {
        Kind::ToDate | Kind::ToText => matches!(from, DataType::Timestamp(_, Some(_))),
        Kind::ToNtz | Kind::FromNtz => true,
        Kind::FromDate => matches!(to, DataType::Timestamp(_, Some(_))),
        Kind::ToNumber | Kind::FromNumber => false,
    };
    let zone = match zone {
        Some(zone) if session => zone,
        None if session => {
            return Err(EngineError::internal(format!(
                "CAST {from} sang {to} cần quy tắc múi giờ"
            )));
        }
        _ => Arc::new(TimeZone::utc()),
    };
    Ok(Arc::new(TimestampCastExpr {
        id,
        mode,
        kind,
        data_type: to,
        child,
        zone,
    }))
}

/// Giờ địa phương tính bằng giây của một thời điểm.
fn local_seconds(zone: &TimeZone, micros: i64) -> i64 {
    let seconds = micros.div_euclid(MICROS);
    // Trị tuyệt đối của giây không quá 10^13 nên cộng chênh lệch không tràn.
    seconds + zone.offset_at(seconds)
}

/// Ngày địa phương. Mọi giá trị micro giây đều cho số ngày nằm trong i32.
fn local_days(zone: &TimeZone, micros: i64) -> i32 {
    local_seconds(zone, micros).div_euclid(SECONDS_PER_DAY) as i32
}

/// Đọc lại giờ địa phương của `zone` như giờ UTC, `None` khi tràn như `Math.addExact`.
fn to_ntz(zone: &TimeZone, micros: i64) -> Option<i64> {
    let offset = zone.offset_at(micros.div_euclid(MICROS));
    micros.checked_add(offset * MICROS)
}

/// Coi giá trị là giờ địa phương của `zone` rồi đổi về UTC.
fn from_ntz(zone: &TimeZone, micros: i64) -> Option<i64> {
    let local = micros.div_euclid(MICROS);
    let shift = zone.local_to_utc(local) - local;
    micros.checked_add(shift * MICROS)
}

/// Giống `FractionTimestampFormatter`: phần lẻ giây bỏ các số 0 ở cuối, bằng 0 thì không viết.
fn write_timestamp(out: &mut BinaryBuilder, zone: &TimeZone, micros: i64) -> io::Result<()> {
    let local = local_seconds(zone, micros);
    write_date(out, local.div_euclid(SECONDS_PER_DAY) as i32)?;
    let time = local.rem_euclid(SECONDS_PER_DAY);
    let (hour, minute, second) = (time / 3600, time / 60 % 60, time % 60);
    write!(out, " {hour:02}:{minute:02}:{second:02}")?;
    let mut fraction = micros.rem_euclid(MICROS);
    if fraction != 0 {
        let mut width = 6;
        while fraction % 10 == 0 {
            fraction /= 10;
            width -= 1;
        }
        write!(out, ".{fraction:0width$}")?;
    }
    Ok(())
}

/// `Decimal(micros, 19, 6)` đổi sang `(precision, scale)` với HALF_UP, `None` khi tràn.
fn to_decimal(micros: i64, precision: u8, scale: u32) -> Option<i128> {
    let value = i128::from(micros);
    let result = if scale >= 6 {
        value.checked_mul(10_i128.checked_pow(scale - 6)?)?
    } else {
        let power = 10_i128.pow(6 - scale);
        let away = (value % power).abs() >= power / 2;
        value / power + if away { value.signum() } else { 0 }
    };
    let limit = 10_u128.checked_pow(u32::from(precision))?;
    (result.unsigned_abs() < limit).then_some(result)
}

/// `(d * 1000000).longValue()` của Java: bỏ phần lẻ về phía 0 rồi giữ 64 bit thấp.
fn decimal_micros(value: i128, scale: u32) -> i64 {
    if scale >= 6 {
        // Scale tối đa 38 nên luỹ thừa này luôn nằm trong i128.
        (value / 10_i128.pow(scale - 6)) as i64
    } else {
        value.wrapping_mul(10_i128.pow(6 - scale)) as i64
    }
}

impl TimestampCastExpr {
    /// ANSI báo lỗi khi không đổi được. LEGACY cũng báo lỗi khi phép đổi giờ bị tràn.
    fn raises(&self) -> bool {
        match self.mode {
            EvalMode::Ansi => true,
            EvalMode::Legacy => matches!(self.kind, Kind::ToNtz | Kind::FromNtz | Kind::FromDate),
            EvalMode::Try | EvalMode::Unspecified => false,
        }
    }

    /// Đổi từng dòng khác null. `None` thành lỗi hoặc null tuỳ chế độ.
    fn map<S, T>(
        &self,
        child: &ArrayRef,
        convert: impl Fn(S::Native) -> Option<T::Native>,
    ) -> Result<PrimitiveArray<T>>
    where
        S: ArrowPrimitiveType,
        T: ArrowPrimitiveType,
    {
        let source = child.as_primitive::<S>();
        let raises = self.raises();
        let mut builder = PrimitiveBuilder::<T>::with_capacity(source.len());
        for (row, value) in source.iter().enumerate() {
            let Some(value) = value else {
                builder.append_null();
                continue;
            };
            match convert(value) {
                Some(result) => builder.append_value(result),
                None if raises => return Err(EngineError::at_row(self.id, row, &[child])),
                None => builder.append_null(),
            }
        }
        Ok(builder.finish())
    }

    /// Kết quả TIMESTAMP hoặc TIMESTAMP_NTZ, gắn lại kiểu để giữ múi giờ.
    fn timestamps<S: ArrowPrimitiveType>(
        &self,
        child: &ArrayRef,
        convert: impl Fn(S::Native) -> Option<i64>,
    ) -> Result<ArrayRef> {
        let array = self.map::<S, TimestampMicrosecondType>(child, convert)?;
        Ok(Arc::new(array.with_data_type(self.data_type.clone())))
    }

    fn numbers<S, T>(
        &self,
        child: &ArrayRef,
        convert: impl Fn(S::Native) -> Option<T::Native>,
    ) -> Result<ArrayRef>
    where
        S: ArrowPrimitiveType,
        T: ArrowPrimitiveType,
    {
        Ok(Arc::new(self.map::<S, T>(child, convert)?))
    }

    fn to_number(&self, child: &ArrayRef) -> Result<ArrayRef> {
        type Ts = TimestampMicrosecondType;
        let seconds = |m: i64| m.div_euclid(MICROS);
        let double = |m: i64| m as f64 / MICROS as f64;
        match &self.data_type {
            DataType::Int8 => {
                self.numbers::<Ts, Int8Type>(child, |m| i8::try_from(seconds(m)).ok())
            }
            DataType::Int16 => {
                self.numbers::<Ts, Int16Type>(child, |m| i16::try_from(seconds(m)).ok())
            }
            DataType::Int32 => {
                self.numbers::<Ts, Int32Type>(child, |m| i32::try_from(seconds(m)).ok())
            }
            DataType::Int64 => self.numbers::<Ts, Int64Type>(child, |m| Some(seconds(m))),
            DataType::Float32 => self.numbers::<Ts, Float32Type>(child, |m| Some(double(m) as f32)),
            DataType::Float64 => self.numbers::<Ts, Float64Type>(child, |m| Some(double(m))),
            &DataType::Decimal128(precision, scale) => {
                let target = u32::from(scale.unsigned_abs());
                let array =
                    self.map::<Ts, Decimal128Type>(child, |m| to_decimal(m, precision, target))?;
                Ok(Arc::new(array.with_precision_and_scale(precision, scale)?))
            }
            other => Err(EngineError::internal(format!(
                "không hỗ trợ CAST TIMESTAMP sang {other}"
            ))),
        }
    }

    /// Số giây sang TIMESTAMP, bão hoà ở hai đầu như `TimeUnit.toMicros`.
    fn integers_to_time<S>(&self, child: &ArrayRef) -> Result<ArrayRef>
    where
        S: ArrowPrimitiveType,
        S::Native: Into<i64>,
    {
        self.timestamps::<S>(child, |v| Some(MICROS.saturating_mul(v.into())))
    }

    /// NaN và vô cùng không đổi được. ANSI và TRY không chấp nhận cả giá trị vượt miền.
    fn fractions_to_time<S>(&self, child: &ArrayRef) -> Result<ArrayRef>
    where
        S: ArrowPrimitiveType,
        S::Native: Into<f64>,
    {
        let legacy = self.mode == EvalMode::Legacy;
        self.timestamps::<S>(child, |v| {
            let value: f64 = v.into();
            let micros = value * MICROS as f64;
            // Biên của BIGINT đổi sang double thành 2^63 như Java.
            let fits = micros.floor() <= i64::MAX as f64 && micros.ceil() >= i64::MIN as f64;
            (value.is_finite() && (legacy || fits)).then_some(micros as i64)
        })
    }

    fn number_to_time(&self, child: &ArrayRef) -> Result<ArrayRef> {
        match self.child.data_type() {
            DataType::Boolean => {
                let array: PrimitiveArray<TimestampMicrosecondType> = child
                    .as_boolean()
                    .iter()
                    .map(|v| v.map(i64::from))
                    .collect();
                Ok(Arc::new(array.with_data_type(self.data_type.clone())))
            }
            DataType::Int8 => self.integers_to_time::<Int8Type>(child),
            DataType::Int16 => self.integers_to_time::<Int16Type>(child),
            DataType::Int32 => self.integers_to_time::<Int32Type>(child),
            DataType::Int64 => self.integers_to_time::<Int64Type>(child),
            DataType::Float32 => self.fractions_to_time::<Float32Type>(child),
            DataType::Float64 => self.fractions_to_time::<Float64Type>(child),
            &DataType::Decimal128(_, scale) => {
                let scale = u32::from(scale.unsigned_abs());
                self.timestamps::<Decimal128Type>(child, |v| Some(decimal_micros(v, scale)))
            }
            other => Err(EngineError::internal(format!(
                "không hỗ trợ CAST {other} sang TIMESTAMP"
            ))),
        }
    }
}

impl SparkExpr for TimestampCastExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        let fallible = match self.kind {
            Kind::ToDate | Kind::ToText => false,
            Kind::ToNtz | Kind::FromNtz | Kind::FromDate => true,
            Kind::ToNumber => match self.data_type {
                DataType::Int8 | DataType::Int16 | DataType::Int32 => true,
                // Số giây của TIMESTAMP có tối đa 13 chữ số.
                DataType::Decimal128(p, s) => i16::from(p) - i16::from(s) < 13,
                _ => false,
            },
            Kind::FromNumber => matches!(
                self.child.data_type(),
                DataType::Float32 | DataType::Float64
            ),
        };
        (fallible && self.raises()) || self.child.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        type Ts = TimestampMicrosecondType;
        let child = self.child.evaluate(batch)?;
        let zone = self.zone.as_ref();
        match self.kind {
            Kind::ToDate => self.numbers::<Ts, Date32Type>(&child, |m| Some(local_days(zone, m))),
            Kind::ToText => {
                let values = child.as_primitive::<Ts>().iter();
                strings(values, 26, |out, m| write_timestamp(out, zone, m))
            }
            Kind::ToNtz => self.timestamps::<Ts>(&child, |m| to_ntz(zone, m)),
            Kind::FromNtz => self.timestamps::<Ts>(&child, |m| from_ntz(zone, m)),
            Kind::FromDate => self.timestamps::<Date32Type>(&child, |days| {
                zone.start_of_day(days.into()).checked_mul(MICROS)
            }),
            Kind::ToNumber => self.to_number(&child),
            Kind::FromNumber => self.number_to_time(&child),
        }
    }
}
