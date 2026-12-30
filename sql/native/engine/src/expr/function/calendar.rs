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

//! Đổi giờ giữa các múi giờ hằng và tên thứ, tên tháng.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, PrimitiveArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Date32Type, TimeUnit, TimestampMicrosecondType};

use super::{Call, Kernel, KernelError};
use crate::error::Result;
use crate::expr::time_zone::TimeZone;
use crate::expr::ExprRef;
use crate::proto;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

const MICROS_PER_SECOND: i64 = 1_000_000;

/// Tên viết tắt theo Locale.US, thứ Hai đứng đầu.
const DAY_NAMES: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];

const MONTH_NAMES: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

#[derive(Debug)]
enum CalendarKernel {
    FromUtc(TimeZone),
    ToUtc(TimeZone),
    Convert { source: TimeZone, target: TimeZone },
    DayName,
    MonthName,
}

/// `zones` là quy tắc của các đối số múi giờ hằng, đúng thứ tự đối số.
pub(super) fn compile(call: Call, zones: &[proto::TimeZoneRules]) -> Result<ExprRef> {
    use DataType::{Binary, Date32, Timestamp};
    use TimeUnit::Microsecond;

    if !matches!(call.mode, EvalMode::Legacy | EvalMode::Ansi) {
        return Err(call.unsupported());
    }
    let (kernel, result, raises) = match (call.function, call.arg_types().as_slice(), zones) {
        (Function::FromUtcTimestamp, [ts @ Timestamp(Microsecond, Some(_)), Binary], [zone]) => {
            let kernel = CalendarKernel::FromUtc(TimeZone::new(zone)?);
            (kernel, (*ts).clone(), true)
        }
        (Function::ToUtcTimestamp, [ts @ Timestamp(Microsecond, Some(_)), Binary], [zone]) => {
            let kernel = CalendarKernel::ToUtc(TimeZone::new(zone)?);
            (kernel, (*ts).clone(), true)
        }
        (
            Function::ConvertTimezone,
            [Binary, Binary, ts @ Timestamp(Microsecond, None)],
            [source, target],
        ) => {
            let kernel = CalendarKernel::Convert {
                source: TimeZone::new(source)?,
                target: TimeZone::new(target)?,
            };
            (kernel, (*ts).clone(), true)
        }
        (Function::DayName, [Date32], []) => (CalendarKernel::DayName, Binary, false),
        (Function::MonthName, [Date32], []) => (CalendarKernel::MonthName, Binary, false),
        _ => return Err(call.unsupported()),
    };
    if call.data_type != result {
        return Err(call.unsupported());
    }
    Ok(call.null_intolerant(raises, kernel))
}

impl Kernel for CalendarKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        match self {
            Self::FromUtc(zone) => shift(&args[0], nulls, |micros| from_utc(zone, micros)),
            Self::ToUtc(zone) => shift(&args[0], nulls, |micros| to_utc(zone, micros)),
            Self::Convert { source, target } => shift(&args[2], nulls, |micros| {
                from_utc(target, to_utc(source, micros)?)
            }),
            Self::DayName => names(&args[0], day_name),
            Self::MonthName => names(&args[0], month_name),
        }
    }
}

/// Đổi từng giá trị TIMESTAMP, None là dòng Spark báo tràn.
fn shift(
    times: &ArrayRef,
    nulls: Option<&NullBuffer>,
    op: impl Fn(i64) -> Option<i64>,
) -> std::result::Result<ArrayRef, KernelError> {
    let values = times.as_primitive::<TimestampMicrosecondType>();
    let shifted = (0..values.len())
        .map(|row| {
            if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                return Ok(None);
            }
            op(values.value(row)).map(Some).ok_or(KernelError::Row(row))
        })
        .collect::<std::result::Result<PrimitiveArray<TimestampMicrosecondType>, KernelError>>()?;
    Ok(Arc::new(shifted.with_data_type(times.data_type().clone())))
}

/// Giờ địa phương của `zone` tại thời điểm `micros`, viết như giờ UTC.
fn from_utc(zone: &TimeZone, micros: i64) -> Option<i64> {
    let offset = zone.offset_at(micros.div_euclid(MICROS_PER_SECOND));
    micros.checked_add(offset * MICROS_PER_SECOND)
}

/// Đọc `micros` như giờ địa phương của `zone`, theo `LocalDateTime.atZone`.
fn to_utc(zone: &TimeZone, micros: i64) -> Option<i64> {
    let seconds = zone.local_to_utc(micros.div_euclid(MICROS_PER_SECOND));
    let total = i128::from(seconds) * i128::from(MICROS_PER_SECOND)
        + i128::from(micros.rem_euclid(MICROS_PER_SECOND));
    i64::try_from(total).ok()
}

fn names(
    dates: &ArrayRef,
    name: fn(i32) -> &'static str,
) -> std::result::Result<ArrayRef, KernelError> {
    let dates = dates.as_primitive::<Date32Type>();
    let values: BinaryArray = dates.iter().map(|days| days.map(name)).collect();
    Ok(Arc::new(values))
}

/// 1970-01-01 là thứ Năm.
fn day_name(days: i32) -> &'static str {
    DAY_NAMES[(i64::from(days) + 3).rem_euclid(7) as usize]
}

fn month_name(days: i32) -> &'static str {
    // Dời mốc về 0000-03-01 để ngày nhuận nằm cuối năm, mỗi chu kỳ 400 năm có 146097 ngày.
    let day_of_era = (i64::from(days) + 719_468).rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    // Tháng đếm từ tháng Ba là 0.
    let march_month = (5 * day_of_year + 2) / 153;
    MONTH_NAMES[((march_month + 2) % 12) as usize]
}

/// Dựng và tính một lời gọi hàm trên các cột cho trước, dùng cho test của nhóm hàm này.
#[cfg(test)]
pub(super) fn run_function(
    function: Function,
    columns: Vec<ArrayRef>,
    result: proto::PrimitiveType,
    zones: Vec<proto::TimeZoneRules>,
) -> Result<ArrayRef> {
    use arrow::array::RecordBatch;
    use arrow::datatypes::{Field, Schema};

    use crate::expr::{compile, CompileContext};
    use crate::proto::PrimitiveType;

    let primitive = |value: PrimitiveType| {
        let kind = proto::data_type::Kind::Primitive(value.into());
        Some(proto::DataType { kind: Some(kind) })
    };
    let type_of = |data_type: &DataType| match data_type {
        DataType::Boolean => PrimitiveType::Boolean,
        DataType::Int8 => PrimitiveType::Byte,
        DataType::Int16 => PrimitiveType::Short,
        DataType::Int32 => PrimitiveType::Int,
        DataType::Int64 => PrimitiveType::Long,
        DataType::Float64 => PrimitiveType::Double,
        DataType::Date32 => PrimitiveType::Date,
        DataType::Binary => PrimitiveType::String,
        DataType::Timestamp(_, Some(_)) => PrimitiveType::Timestamp,
        _ => PrimitiveType::TimestampNtz,
    };
    let fields: Vec<Field> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let args = (0u32..)
        .zip(&columns)
        .map(|(i, c)| proto::Expression {
            id: i + 2,
            r#type: primitive(type_of(c.data_type())),
            kind: Some(proto::expression::Kind::Column(i)),
        })
        .collect();
    let call = proto::ScalarFunction {
        function: function.into(),
        mode: EvalMode::Ansi.into(),
        args,
        zones,
        ..Default::default()
    };
    let expr = proto::Expression {
        id: 1,
        r#type: primitive(result),
        kind: Some(proto::expression::Kind::ScalarFunction(call)),
    };
    let context = CompileContext {
        input: &schema,
        time_zone: "UTC",
        zone: None,
    };
    let compiled = compile(&expr, &context)?;
    compiled.evaluate(&RecordBatch::try_new(Arc::clone(&schema), columns)?)
}

#[cfg(test)]
mod tests {
    use arrow::array::{Date32Array, StringArray, TimestampMicrosecondArray};

    use super::*;
    use crate::error::EngineError;
    use crate::proto::PrimitiveType;

    fn rules(transitions: &[i64], offsets: &[i32]) -> proto::TimeZoneRules {
        proto::TimeZoneRules {
            transitions: transitions.to_vec(),
            offsets: offsets.to_vec(),
            repeats: false,
        }
    }

    /// New York năm 2021.
    fn new_york() -> proto::TimeZoneRules {
        rules(
            &[1_615_705_200, 1_636_264_800],
            &[-18_000, -14_400, -18_000],
        )
    }

    fn text(values: &[&str]) -> ArrayRef {
        Arc::new(BinaryArray::from_iter_values(values))
    }

    fn zoned(seconds: &[i64]) -> ArrayRef {
        let values = seconds.iter().map(|s| s * MICROS_PER_SECOND);
        let array = TimestampMicrosecondArray::from_iter_values(values);
        Arc::new(array.with_timezone("UTC"))
    }

    fn seconds_of(array: &ArrayRef) -> Vec<i64> {
        let values = array.as_primitive::<TimestampMicrosecondType>();
        values
            .values()
            .iter()
            .map(|v| v / MICROS_PER_SECOND)
            .collect()
    }

    #[test]
    fn doi_tu_utc_va_ve_utc() {
        let result = run_function(
            Function::FromUtcTimestamp,
            vec![zoned(&[1_472_601_600]), text(&["Asia/Seoul"])],
            PrimitiveType::Timestamp,
            vec![rules(&[], &[32_400])],
        )
        .unwrap();
        assert_eq!(seconds_of(&result), [1_472_634_000]);
        // Giờ không tồn tại dời tới, giờ lặp lại lấy lần đầu.
        let result = run_function(
            Function::ToUtcTimestamp,
            vec![
                zoned(&[1_615_689_000, 1_636_248_600]),
                text(&["America/New_York"; 2]),
            ],
            PrimitiveType::Timestamp,
            vec![new_york()],
        )
        .unwrap();
        assert_eq!(seconds_of(&result), [1_615_707_000, 1_636_263_000]);
    }

    #[test]
    fn doi_giua_hai_mui_gio() {
        // 2021-12-06 00:00 ở Brussels là 2021-12-05 15:00 ở Los Angeles.
        let times = TimestampMicrosecondArray::from(vec![1_638_748_800_000_000]);
        let result = run_function(
            Function::ConvertTimezone,
            vec![
                text(&["Europe/Brussels"]),
                text(&["America/Los_Angeles"]),
                Arc::new(times),
            ],
            PrimitiveType::TimestampNtz,
            vec![rules(&[], &[3600]), rules(&[], &[-28_800])],
        )
        .unwrap();
        assert_eq!(seconds_of(&result), [1_638_716_400]);
    }

    #[test]
    fn vuot_bien_thi_bao_loi_dung_dong() {
        let times = TimestampMicrosecondArray::from(vec![0, i64::MAX]).with_timezone("UTC");
        let error = run_function(
            Function::FromUtcTimestamp,
            vec![Arc::new(times), text(&["+01:00"; 2])],
            PrimitiveType::Timestamp,
            vec![rules(&[], &[3600])],
        )
        .unwrap_err();
        assert!(matches!(error, EngineError::Row(e) if e.row == 1));
    }

    #[test]
    fn ten_thu_va_ten_thang() {
        // 2008-02-20 là thứ Tư, 1969-12-31 cũng là thứ Tư.
        let dates = || -> Vec<ArrayRef> {
            vec![Arc::new(Date32Array::from(vec![
                Some(13_929),
                Some(-1),
                None,
            ]))]
        };
        for (function, expected) in [
            (Function::DayName, [Some("Wed"), Some("Wed"), None]),
            (Function::MonthName, [Some("Feb"), Some("Dec"), None]),
        ] {
            let result = run_function(function, dates(), PrimitiveType::String, vec![]).unwrap();
            let expected = StringArray::from(expected.to_vec());
            assert_eq!(
                result.as_binary::<i32>().value_data(),
                expected.value_data()
            );
            assert_eq!(result.null_count(), 1);
        }
        assert_eq!(month_name(19_782), "Feb");
        assert_eq!(month_name(19_783), "Mar");
    }
}
