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

//! Hàm trên DATE. Lịch Gregorian kéo dài như `java.time.LocalDate`, đúng với mọi giá trị i32.

use std::sync::Arc;

use arrow::array::{new_null_array, Array, ArrayRef, AsArray, PrimitiveArray, RecordBatch};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::{ArrowPrimitiveType, DataType, Date32Type, Int32Type};

use super::{Call, Kernel, KernelError};
use crate::error::Result;
use crate::expr::{ExprRef, SparkExpr};
use crate::proto::literal::Value;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

/// Thứ trong tuần của NEXT_DAY, đánh số như Spark với thứ Năm là 0.
const WEEKDAYS: [(&str, i64); 21] = [
    ("TH", 0),
    ("THU", 0),
    ("THURSDAY", 0),
    ("FR", 1),
    ("FRI", 1),
    ("FRIDAY", 1),
    ("SA", 2),
    ("SAT", 2),
    ("SATURDAY", 2),
    ("SU", 3),
    ("SUN", 3),
    ("SUNDAY", 3),
    ("MO", 4),
    ("MON", 4),
    ("MONDAY", 4),
    ("TU", 5),
    ("TUE", 5),
    ("TUESDAY", 5),
    ("WE", 6),
    ("WED", 6),
    ("WEDNESDAY", 6),
];

#[derive(Debug, Clone, Copy)]
enum Unit {
    Week,
    Month,
    Quarter,
    Year,
}

/// Các mức dưới tuần chỉ dành cho TIMESTAMP nên với DATE cho null như mức lạ.
const UNITS: [(&str, Unit); 8] = [
    ("WEEK", Unit::Week),
    ("MON", Unit::Month),
    ("MONTH", Unit::Month),
    ("MM", Unit::Month),
    ("QUARTER", Unit::Quarter),
    ("YEAR", Unit::Year),
    ("YYYY", Unit::Year),
    ("YY", Unit::Year),
];

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Date32, Int16, Int32, Int8};

    let ansi = match call.mode {
        EvalMode::Ansi => true,
        EvalMode::Legacy => false,
        _ => return Err(call.unsupported()),
    };
    let (kernel, result, raises) = match (call.function, call.arg_types().as_slice()) {
        (Function::Year, [Date32]) => (DateKernel::Field(year), Int32, false),
        (Function::Quarter, [Date32]) => (DateKernel::Field(quarter), Int32, false),
        (Function::Month, [Date32]) => (DateKernel::Field(month), Int32, false),
        (Function::DayOfMonth, [Date32]) => (DateKernel::Field(day_of_month), Int32, false),
        (Function::DayOfWeek, [Date32]) => (DateKernel::Field(day_of_week), Int32, false),
        (Function::WeekDay, [Date32]) => (DateKernel::Field(week_day), Int32, false),
        (Function::DayOfYear, [Date32]) => (DateKernel::Field(day_of_year), Int32, false),
        (Function::WeekOfYear, [Date32]) => (DateKernel::Field(week_of_year), Int32, false),
        (Function::LastDay, [Date32]) => (DateKernel::LastDay, Date32, true),
        (Function::DateAdd, [Date32, Int8 | Int16 | Int32]) => {
            let kernel = DateKernel::Shift {
                subtract: false,
                ansi,
            };
            (kernel, Date32, ansi)
        }
        (Function::DateSub, [Date32, Int8 | Int16 | Int32]) => {
            let kernel = DateKernel::Shift {
                subtract: true,
                ansi,
            };
            (kernel, Date32, ansi)
        }
        (Function::DateDiff, [Date32, Date32]) => (DateKernel::Diff, Int32, true),
        (Function::AddMonths, [Date32, Int32]) => (DateKernel::AddMonths, Date32, true),
        (Function::TruncDate, [Date32, Binary]) => (DateKernel::Trunc, Date32, true),
        // Ngày vượt i32 báo lỗi ở cả hai chế độ.
        (Function::MakeDate, [Int32, Int32, Int32]) => (DateKernel::Make { ansi }, Date32, true),
        (Function::NextDay, [Date32, Binary]) => (DateKernel::NextDay { ansi }, Date32, true),
        _ => return Err(call.unsupported()),
    };
    if call.data_type != result {
        return Err(call.unsupported());
    }
    // Định dạng hằng không dùng được thì Spark trả null mà không tính đối số ngày.
    let always_null = matches!(kernel, DateKernel::Trunc)
        && matches!(
            call.constants.get(1),
            Some(Some(literal)) if !matches!(
                &literal.value,
                Some(Value::Bytes(format)) if lookup(format, &UNITS).is_some()
            )
        );
    if always_null {
        return Ok(Arc::new(NullDate));
    }
    Ok(call.null_intolerant(raises, kernel))
}

#[derive(Debug)]
struct NullDate;

impl SparkExpr for NullDate {
    fn data_type(&self) -> &DataType {
        &DataType::Date32
    }

    fn can_raise(&self) -> bool {
        false
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        Ok(new_null_array(&DataType::Date32, batch.num_rows()))
    }
}

#[derive(Debug)]
enum DateKernel {
    /// Lấy một thành phần của ngày, không bao giờ lỗi.
    Field(fn(i32) -> i32),
    LastDay,
    Shift {
        subtract: bool,
        ansi: bool,
    },
    Diff,
    AddMonths,
    Trunc,
    Make {
        ansi: bool,
    },
    NextDay {
        ansi: bool,
    },
}

/// Dòng phải báo lỗi.
struct Raise;

impl Kernel for DateKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let rows = args[0].len();
        match *self {
            Self::Field(field) => {
                let dates = args[0].as_primitive::<Date32Type>();
                Ok(Arc::new(dates.unary::<_, Int32Type>(field)))
            }
            Self::LastDay => {
                let dates = args[0].as_primitive::<Date32Type>();
                map_rows::<Date32Type>(rows, nulls, |row| {
                    last_day(dates.value(row)).map(Some).ok_or(Raise)
                })
            }
            Self::Shift { subtract, ansi } => {
                let dates = args[0].as_primitive::<Date32Type>();
                let counts = cast(&args[1], &DataType::Int32)?;
                let counts = counts.as_primitive::<Int32Type>();
                map_rows::<Date32Type>(rows, nulls, |row| {
                    let (date, count) = (dates.value(row), counts.value(row));
                    let shifted = if subtract {
                        date.checked_sub(count)
                    } else {
                        date.checked_add(count)
                    };
                    match shifted {
                        None if ansi => Err(Raise),
                        other => Ok(other),
                    }
                })
            }
            Self::Diff => {
                let ends = args[0].as_primitive::<Date32Type>();
                let starts = args[1].as_primitive::<Date32Type>();
                map_rows::<Int32Type>(rows, nulls, |row| {
                    let days = ends.value(row).checked_sub(starts.value(row));
                    days.map(Some).ok_or(Raise)
                })
            }
            Self::AddMonths => {
                let dates = args[0].as_primitive::<Date32Type>();
                let months = args[1].as_primitive::<Int32Type>();
                map_rows::<Date32Type>(rows, nulls, |row| {
                    let added = add_months(dates.value(row), months.value(row));
                    added.map(Some).ok_or(Raise)
                })
            }
            Self::Trunc => {
                let dates = args[0].as_primitive::<Date32Type>();
                let formats = args[1].as_binary::<i32>();
                map_rows::<Date32Type>(rows, nulls, |row| {
                    match lookup(formats.value(row), &UNITS) {
                        Some(unit) => truncate(dates.value(row), unit).map(Some).ok_or(Raise),
                        None => Ok(None),
                    }
                })
            }
            Self::Make { ansi } => {
                let years = args[0].as_primitive::<Int32Type>();
                let months = args[1].as_primitive::<Int32Type>();
                let days = args[2].as_primitive::<Int32Type>();
                map_rows::<Date32Type>(rows, nulls, |row| {
                    match epoch_day(years.value(row), months.value(row), days.value(row)) {
                        Some(day) => i32::try_from(day).map(Some).map_err(|_| Raise),
                        None if ansi => Err(Raise),
                        None => Ok(None),
                    }
                })
            }
            Self::NextDay { ansi } => {
                let dates = args[0].as_primitive::<Date32Type>();
                let names = args[1].as_binary::<i32>();
                map_rows::<Date32Type>(rows, nulls, |row| {
                    match lookup(names.value(row), &WEEKDAYS) {
                        Some(weekday) => next_day(dates.value(row), weekday).map(Some).ok_or(Raise),
                        None if ansi => Err(Raise),
                        None => Ok(None),
                    }
                })
            }
        }
    }
}

/// Tính từng dòng có đủ đối số.
fn map_rows<T: ArrowPrimitiveType>(
    rows: usize,
    nulls: Option<&NullBuffer>,
    op: impl Fn(usize) -> std::result::Result<Option<T::Native>, Raise>,
) -> std::result::Result<ArrayRef, KernelError> {
    let values = (0..rows)
        .map(|row| {
            if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                return Ok(None);
            }
            op(row).map_err(|Raise| KernelError::Row(row))
        })
        .collect::<std::result::Result<PrimitiveArray<T>, KernelError>>()?;
    Ok(Arc::new(values))
}

/// Tìm chuỗi trong bảng, so sau khi đổi hoa như `toUpperCase(Locale.ROOT)` của Java.
fn lookup<T: Copy>(word: &[u8], table: &[(&str, T)]) -> Option<T> {
    // Ngoài ASCII vẫn có chữ đổi hoa thành ASCII, ví dụ ſ thành S. Byte sai UTF-8 không khớp gì.
    let upper = if word.is_ascii() {
        None
    } else {
        Some(std::str::from_utf8(word).ok()?.to_uppercase())
    };
    let word = upper.as_ref().map_or(word, |upper| upper.as_bytes());
    table
        .iter()
        .find(|(name, _)| word.eq_ignore_ascii_case(name.as_bytes()))
        .map(|&(_, value)| value)
}

/// Năm, tháng, ngày của `days` tính từ 1970-01-01.
fn civil_date(days: i64) -> (i64, i64, i64) {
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

fn year(days: i32) -> i32 {
    civil_date(days.into()).0 as i32
}

fn month(days: i32) -> i32 {
    civil_date(days.into()).1 as i32
}

fn quarter(days: i32) -> i32 {
    (month(days) - 1) / 3 + 1
}

fn day_of_month(days: i32) -> i32 {
    civil_date(days.into()).2 as i32
}

/// Thứ Hai là 0, vì 1970-01-01 là thứ Năm.
fn week_day(days: i32) -> i32 {
    (i64::from(days) + 3).rem_euclid(7) as i32
}

/// Chủ nhật là 1.
fn day_of_week(days: i32) -> i32 {
    (week_day(days) + 1) % 7 + 1
}

fn ordinal_day(days: i64) -> i64 {
    let (year, _, _) = civil_date(days);
    days - days_from_civil(year, 1, 1) + 1
}

fn day_of_year(days: i32) -> i32 {
    ordinal_day(days.into()) as i32
}

/// Tuần ISO thuộc về năm chứa ngày thứ Năm của tuần đó.
fn week_of_year(days: i32) -> i32 {
    let thursday = i64::from(days) - i64::from(week_day(days)) + 3;
    ((ordinal_day(thursday) - 1) / 7 + 1) as i32
}

fn last_day(days: i32) -> Option<i32> {
    let (year, month, day) = civil_date(days.into());
    i32::try_from(i64::from(days) - day + month_length(year, month)).ok()
}

/// Như `LocalDate.plusMonths`: ngày quá cuối tháng đích được kéo về cuối tháng.
fn add_months(days: i32, months: i32) -> Option<i32> {
    let (year, month, day) = civil_date(days.into());
    let total = year * 12 + month - 1 + i64::from(months);
    let (year, month) = (total.div_euclid(12), total.rem_euclid(12) + 1);
    let day = day.min(month_length(year, month));
    i32::try_from(days_from_civil(year, month, day)).ok()
}

fn truncate(days: i32, unit: Unit) -> Option<i32> {
    let (year, month, day) = civil_date(days.into());
    let date = i64::from(days);
    let start = match unit {
        Unit::Week => date - i64::from(week_day(days)),
        Unit::Month => date - day + 1,
        Unit::Quarter => days_from_civil(year, (month - 1) / 3 * 3 + 1, 1),
        Unit::Year => days_from_civil(year, 1, 1),
    };
    i32::try_from(start).ok()
}

/// Như `LocalDate.of`: None khi các trường không tạo thành một ngày hợp lệ.
fn epoch_day(year: i32, month: i32, day: i32) -> Option<i64> {
    let (year, month, day) = (i64::from(year), i64::from(month), i64::from(day));
    let valid = (-999_999_999..=999_999_999).contains(&year)
        && (1..=12).contains(&month)
        && (1..=month_length(year, month)).contains(&day);
    valid.then(|| days_from_civil(year, month, day))
}

/// Ngày đầu tiên sau `days` rơi vào thứ `weekday`.
fn next_day(days: i32, weekday: i64) -> Option<i32> {
    let start = i64::from(days);
    i32::try_from(start + 1 + (weekday - 1 - start).rem_euclid(7)).ok()
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, Date32Array, Int32Array, Int8Array};
    use arrow::datatypes::{Field, Schema};

    use super::*;
    use crate::error::EngineError;
    use crate::expr::{column, CompileContext};

    /// Ngày 2024-02-29, thứ Năm.
    const LEAP: i32 = 19_782;

    fn build(
        function: Function,
        mode: EvalMode,
        result: DataType,
        columns: Vec<ArrayRef>,
    ) -> (ExprRef, RecordBatch) {
        let fields: Vec<Field> = columns
            .iter()
            .enumerate()
            .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let context = CompileContext {
            input: &schema,
            time_zone: "UTC",
            zone: None,
        };
        let args: Vec<ExprRef> = (0u32..)
            .zip(batch.columns())
            .map(|(i, c)| column(i, c.data_type().clone(), &context).unwrap())
            .collect();
        let call = Call {
            id: 1,
            data_type: result,
            function,
            mode,
            constants: vec![None; args.len()],
            args,
            escape: String::new(),
            zone: None,
            unit: String::new(),
            seed: 0,
            count: 0,
            pattern: String::new(),
            index: 0,
        };
        (compile(call).unwrap(), batch)
    }

    fn run(
        function: Function,
        mode: EvalMode,
        result: DataType,
        columns: Vec<ArrayRef>,
    ) -> Result<ArrayRef> {
        let (expr, batch) = build(function, mode, result, columns);
        expr.evaluate(&batch)
    }

    fn dates(values: Vec<i32>) -> ArrayRef {
        Arc::new(Date32Array::from(values))
    }

    fn ints(values: Vec<i32>) -> ArrayRef {
        Arc::new(Int32Array::from(values))
    }

    fn texts(values: Vec<&str>) -> ArrayRef {
        Arc::new(BinaryArray::from_iter_values(values))
    }

    fn assert_dates(result: Result<ArrayRef>, expected: Vec<Option<i32>>) {
        let result = result.unwrap();
        assert_eq!(
            result.as_primitive::<Date32Type>(),
            &Date32Array::from(expected)
        );
    }

    fn error_row(result: Result<ArrayRef>) -> usize {
        match result {
            Err(EngineError::Row(error)) => error.row,
            other => panic!("phải lỗi ở một dòng, nhận {other:?}"),
        }
    }

    #[test]
    fn lich_dung_o_bien_i32_va_doi_nguoc_duoc() {
        assert_eq!(civil_date(i32::MAX.into()), (5_881_580, 7, 11));
        assert_eq!(civil_date(i32::MIN.into()), (-5_877_641, 6, 23));
        for days in [i32::MIN, -719_528, -141_428, -1, 0, LEAP, i32::MAX] {
            let (y, m, d) = civil_date(days.into());
            assert_eq!(days_from_civil(y, m, d), i64::from(days));
        }
    }

    #[test]
    fn cac_thanh_phan_cua_ngay() {
        let cases = [
            (Function::Year, [2024, 2021]),
            (Function::Quarter, [1, 1]),
            (Function::Month, [2, 1]),
            (Function::DayOfMonth, [29, 1]),
            (Function::DayOfWeek, [5, 6]),
            (Function::WeekDay, [3, 4]),
            (Function::DayOfYear, [60, 1]),
            (Function::WeekOfYear, [9, 53]),
        ];
        for (function, expected) in cases {
            let input = vec![dates(vec![LEAP, 18_628])];
            let result = run(function, EvalMode::Ansi, DataType::Int32, input).unwrap();
            assert_eq!(
                result.as_primitive::<Int32Type>(),
                &Int32Array::from(expected.to_vec()),
                "{function:?}"
            );
        }
    }

    #[test]
    fn cong_tru_ngay_tran_theo_che_do() {
        for (function, count) in [(Function::DateAdd, 1), (Function::DateSub, -1)] {
            let input = || vec![dates(vec![0, i32::MAX]), ints(vec![count, count])];
            let legacy = run(function, EvalMode::Legacy, DataType::Date32, input());
            assert_dates(legacy, vec![Some(1), None]);
            let ansi = run(function, EvalMode::Ansi, DataType::Date32, input());
            assert_eq!(error_row(ansi), 1);
        }
        let bytes: ArrayRef = Arc::new(Int8Array::from(vec![-2]));
        let input = vec![dates(vec![10]), bytes];
        let result = run(Function::DateAdd, EvalMode::Ansi, DataType::Date32, input);
        assert_dates(result, vec![Some(8)]);
    }

    #[test]
    fn dong_null_khong_gay_loi() {
        let ends: ArrayRef = Arc::new(Date32Array::from(vec![Some(i32::MAX), Some(5), None]));
        let starts: ArrayRef = Arc::new(Date32Array::from(vec![None, Some(2), Some(i32::MIN)]));
        let input = vec![ends, starts];
        let result = run(Function::DateDiff, EvalMode::Ansi, DataType::Int32, input).unwrap();
        assert_eq!(
            result.as_primitive::<Int32Type>(),
            &Int32Array::from(vec![None, Some(3), None])
        );
        let input = vec![dates(vec![0, i32::MAX]), dates(vec![0, -1])];
        let overflow = run(Function::DateDiff, EvalMode::Legacy, DataType::Int32, input);
        assert_eq!(error_row(overflow), 1);
    }

    #[test]
    fn cong_thang_va_ngay_cuoi_thang() {
        let input = vec![dates(vec![17_044, LEAP]), ints(vec![1, -12])];
        let added = run(Function::AddMonths, EvalMode::Ansi, DataType::Date32, input);
        assert_dates(added, vec![Some(17_074), Some(19_416)]);
        let input = vec![dates(vec![0]), ints(vec![i32::MAX])];
        let overflow = run(
            Function::AddMonths,
            EvalMode::Legacy,
            DataType::Date32,
            input,
        );
        assert_eq!(error_row(overflow), 0);

        let input = vec![dates(vec![LEAP - 10])];
        let last = run(Function::LastDay, EvalMode::Ansi, DataType::Date32, input);
        assert_dates(last, vec![Some(LEAP)]);
        let input = vec![dates(vec![0, i32::MAX])];
        let overflow = run(Function::LastDay, EvalMode::Legacy, DataType::Date32, input);
        assert_eq!(error_row(overflow), 1);
    }

    #[test]
    fn cat_ngay_theo_don_vi() {
        let input = vec![
            dates(vec![LEAP; 5]),
            texts(vec!["week", "Mm", "QUARTER", "yy", "DAY"]),
        ];
        let result = run(Function::TruncDate, EvalMode::Ansi, DataType::Date32, input);
        assert_dates(
            result,
            vec![Some(19_779), Some(19_754), Some(19_723), Some(19_723), None],
        );
        let input = vec![dates(vec![i32::MIN]), texts(vec!["MONTH"])];
        let overflow = run(
            Function::TruncDate,
            EvalMode::Legacy,
            DataType::Date32,
            input,
        );
        assert_eq!(error_row(overflow), 0);
    }

    #[test]
    fn tao_ngay_tu_nam_thang_ngay() {
        let input = || vec![ints(vec![2024, 2023]), ints(vec![2, 2]), ints(vec![29, 29])];
        let legacy = run(
            Function::MakeDate,
            EvalMode::Legacy,
            DataType::Date32,
            input(),
        );
        assert_dates(legacy, vec![Some(LEAP), None]);
        let ansi = run(
            Function::MakeDate,
            EvalMode::Ansi,
            DataType::Date32,
            input(),
        );
        assert_eq!(error_row(ansi), 1);
        // Ngày hợp lệ nhưng vượt i32 lỗi ở cả hai chế độ.
        let input = vec![ints(vec![6_000_000]), ints(vec![1]), ints(vec![1])];
        let overflow = run(
            Function::MakeDate,
            EvalMode::Legacy,
            DataType::Date32,
            input,
        );
        assert_eq!(error_row(overflow), 0);
    }

    #[test]
    fn ngay_ke_tiep_theo_thu() {
        let mut bytes: Vec<&[u8]> = vec![b"sunday", "ſu".as_bytes(), b"Th", b"xx"];
        bytes.push(&[0xff]);
        let names: ArrayRef = Arc::new(BinaryArray::from_vec(bytes));
        let input = || vec![dates(vec![LEAP; 5]), Arc::clone(&names)];
        let legacy = run(
            Function::NextDay,
            EvalMode::Legacy,
            DataType::Date32,
            input(),
        );
        assert_dates(
            legacy,
            vec![Some(19_785), Some(19_785), Some(19_789), None, None],
        );
        let ansi = run(Function::NextDay, EvalMode::Ansi, DataType::Date32, input());
        assert_eq!(error_row(ansi), 3);
        let input = vec![dates(vec![i32::MAX]), texts(vec!["MO"])];
        let overflow = run(Function::NextDay, EvalMode::Legacy, DataType::Date32, input);
        assert_eq!(error_row(overflow), 0);
    }
}
