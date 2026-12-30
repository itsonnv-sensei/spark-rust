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

//! `sequence` trên số nguyên, DATE và TIMESTAMP, theo `Sequence` trong mã Spark sinh ra.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Date32Array, Int16Array, Int32Array, Int64Array, Int8Array,
    ListArray, TimestampMicrosecondArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::cast;
use arrow::datatypes::{DataType, FieldRef, Int64Type, TimeUnit, TimestampMicrosecondType};

use super::timestamp::{add_months, resolve, to_micros};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::time_zone::TimeZone;
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;
use crate::types::MAX_RESULT_BYTES;

const MICROS_PER_SECOND: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;
const MICROS_PER_DAY: i64 = SECONDS_PER_DAY * MICROS_PER_SECOND;

/// `ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH`.
const MAX_LENGTH: i128 = (i32::MAX - 15) as i128;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Date32, Int16, Int32, Int64, Int8, Timestamp};

    let field = match &call.data_type {
        DataType::List(field) => Arc::clone(field),
        _ => return Err(call.unsupported()),
    };
    let element = field.data_type();
    let same = call.arg_types().iter().all(|t| *t == element);
    if call.mode != EvalMode::Legacy || !same {
        return Err(call.unsupported());
    }
    let temporal = match (element, call.args.len()) {
        (Int8 | Int16 | Int32 | Int64, 2 | 3) => None,
        (Date32 | Timestamp(TimeUnit::Microsecond, _), 2) => Some(Temporal {
            date: *element == Date32,
            default: call.unit == "DEFAULT",
            months: call.count,
            days: call.index,
            micros: call.seed,
            // TIMESTAMP_NTZ tính theo UTC, còn lại theo múi giờ phiên
            zone: match element {
                Timestamp(_, None) => Some(Arc::new(TimeZone::utc())),
                _ => call.zone.clone(),
            },
        }),
        _ => return Err(call.unsupported()),
    };
    Ok(call.null_intolerant(true, SequenceKernel { field, temporal }))
}

/// Số phần tử, None khi bước sai chiều hoặc dãy dài quá mức của Spark.
fn sequence_length(start: i64, stop: i64, step: i64) -> Option<u64> {
    let valid =
        (step > 0 && start <= stop) || (step < 0 && start >= stop) || (step == 0 && start == stop);
    if !valid {
        return None;
    }
    if start == stop {
        return Some(1);
    }
    let length = 1 + (i128::from(stop) - i128::from(start)) / i128::from(step);
    (length <= MAX_LENGTH).then_some(length as u64)
}

/// Phần tử của mọi dòng, dạng i64 trước khi đổi về kiểu đích.
struct Output {
    values: Vec<i64>,
    offsets: Vec<i32>,
    width: u64,
}

impl Output {
    /// Kiểm tra trước khi thêm `extra` phần tử.
    fn check(&self, extra: u64) -> Result<()> {
        let elements = (self.values.len() as u64).saturating_add(extra);
        let bytes = elements
            .saturating_mul(self.width)
            .saturating_add(4 * self.offsets.len() as u64);
        if bytes > MAX_RESULT_BYTES as u64 {
            return Err(EngineError::BatchTooLarge);
        }
        Ok(())
    }

    /// Dãy cách đều, dùng cho số nguyên và các bước chỉ có ngày hoặc chỉ có micro giây.
    fn range(
        &mut self,
        start: i64,
        stop: i64,
        step: i64,
        row: usize,
    ) -> std::result::Result<(), KernelError> {
        let length = sequence_length(start, stop, step).ok_or(KernelError::Row(row))?;
        self.check(length)?;
        // Mọi phần tử nằm giữa start và stop nên không tràn
        let items = (0..length as i64).map(|i| start.wrapping_add(step.wrapping_mul(i)));
        self.values.extend(items);
        Ok(())
    }
}

/// Bước INTERVAL hằng của DATE và TIMESTAMP, đã tách thành ba phần.
#[derive(Debug)]
struct Temporal {
    date: bool,
    /// Không ghi bước: một ngày, chiều theo start và stop.
    default: bool,
    months: i32,
    days: i32,
    micros: i64,
    zone: Option<Arc<TimeZone>>,
}

impl Temporal {
    fn fill(
        &self,
        out: &mut Output,
        start: i64,
        stop: i64,
        row: usize,
    ) -> std::result::Result<(), KernelError> {
        let (months, days, micros) = if self.default {
            (0, if start <= stop { 1 } else { -1 }, 0)
        } else {
            (self.months, self.days, self.micros)
        };
        // DATE bắt buộc bước có tháng hoặc ngày
        if self.date && months == 0 && days == 0 {
            return Err(KernelError::Row(row));
        }
        if months == 0 && self.date && micros == 0 {
            return out.range(start, stop, days.into(), row);
        }
        if months == 0 && !self.date && days == 0 {
            return out.range(start, stop, micros, row);
        }

        let zone = self
            .zone
            .as_deref()
            .ok_or_else(|| EngineError::internal("sequence thiếu múi giờ"))?;
        let (from, to) = if self.date {
            let from = day_start(zone, start).ok_or(KernelError::Row(row))?;
            (from, day_start(zone, stop).ok_or(KernelError::Row(row))?)
        } else {
            (start, stop)
        };
        // Ước lượng mỗi tháng 28 ngày, phép tính quay vòng như long của Java
        let estimate = micros
            .wrapping_add(i64::from(months).wrapping_mul(28 * MICROS_PER_DAY))
            .wrapping_add(i64::from(days).wrapping_mul(MICROS_PER_DAY));
        sequence_length(from, to, estimate).ok_or(KernelError::Row(row))?;

        let sign: i64 = if estimate > 0 { 1 } else { -1 };
        let bound = to.wrapping_add(sign);
        let mut time = from;
        let mut i = 0i32;
        // Điều kiện dừng giữ đúng như mã Spark sinh ra, kể cả khi đi lùi
        while (time < bound) != (sign < 0) {
            out.check(1)?;
            out.values.push(if self.date {
                local_day(zone, time)
            } else {
                time
            });
            i = i.wrapping_add(1);
            // Luôn cộng từ điểm đầu nên ngày cuối tháng không bị trôi
            time = add_interval(
                zone,
                from,
                i.wrapping_mul(months),
                i.wrapping_mul(days),
                i64::from(i).wrapping_mul(micros),
            )
            .ok_or(KernelError::Row(row))?;
        }
        Ok(())
    }
}

/// `daysToMicros`, None khi vượt i64.
fn day_start(zone: &TimeZone, days: i64) -> Option<i64> {
    zone.start_of_day(days).checked_mul(MICROS_PER_SECOND)
}

/// `microsToDays`.
fn local_day(zone: &TimeZone, micros: i64) -> i64 {
    let seconds = micros.div_euclid(MICROS_PER_SECOND);
    (seconds + zone.offset_at(seconds)).div_euclid(SECONDS_PER_DAY)
}

/// `timestampAddInterval`: cộng tháng, rồi ngày theo giờ địa phương, rồi micro giây thẳng.
pub(super) fn add_interval(
    zone: &TimeZone,
    micros: i64,
    months: i32,
    days: i32,
    delta: i64,
) -> Option<i64> {
    let mut utc = micros.div_euclid(MICROS_PER_SECOND);
    if months != 0 {
        let offset = zone.offset_at(utc);
        let local = utc + offset;
        let date = local.div_euclid(SECONDS_PER_DAY);
        let moved = add_months(date, months.into());
        utc = resolve(zone, local + (moved - date) * SECONDS_PER_DAY, offset);
    }
    if days != 0 {
        let offset = zone.offset_at(utc);
        let local = utc + offset + i64::from(days) * SECONDS_PER_DAY;
        utc = resolve(zone, local, offset);
    }
    to_micros(utc, micros.rem_euclid(MICROS_PER_SECOND))?.checked_add(delta)
}

/// `TimestampAddInterval` với khoảng lịch hằng.
#[derive(Debug)]
struct ShiftKernel {
    months: i32,
    days: i32,
    micros: i64,
    zone: Arc<TimeZone>,
    strict: bool,
}

pub(super) fn compile_shift(call: Call) -> Result<ExprRef> {
    use DataType::Timestamp;

    let zone = match (call.function, call.arg_types().as_slice(), &call.data_type) {
        (
            Function::TimestampAddCalendar,
            [Timestamp(TimeUnit::Microsecond, from)],
            Timestamp(TimeUnit::Microsecond, to),
        ) if from == to => match to {
            None => Some(Arc::new(TimeZone::utc())),
            Some(_) => call.zone.clone(),
        },
        _ => None,
    };
    let (Some(zone), EvalMode::Ansi | EvalMode::Try) = (zone, call.mode) else {
        return Err(call.unsupported());
    };
    let strict = call.mode == EvalMode::Ansi;
    let kernel = ShiftKernel {
        months: call.count,
        days: call.index,
        micros: call.seed,
        zone,
        strict,
    };
    Ok(call.null_intolerant(strict, kernel))
}

impl Kernel for ShiftKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let [input] = args else {
            return Err(EngineError::internal("hàm cần đúng một đối số").into());
        };
        let times = input.as_primitive::<TimestampMicrosecondType>();
        let shifted = (0..times.len())
            .map(|row| {
                if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                    return Ok(None);
                }
                let time = times.value(row);
                match add_interval(&self.zone, time, self.months, self.days, self.micros) {
                    None if self.strict => Err(KernelError::Row(row)),
                    moved => Ok(moved),
                }
            })
            .collect::<std::result::Result<TimestampMicrosecondArray, _>>()?;
        Ok(Arc::new(shifted.with_data_type(input.data_type().clone())))
    }
}

#[derive(Debug)]
struct SequenceKernel {
    field: FieldRef,
    temporal: Option<Temporal>,
}

/// Đọc số nguyên, DATE hoặc TIMESTAMP thành i64.
fn longs(array: &ArrayRef) -> std::result::Result<Int64Array, KernelError> {
    let array = match array.data_type() {
        DataType::Date32 => cast(array, &DataType::Int32)?,
        _ => Arc::clone(array),
    };
    let array = cast(&array, &DataType::Int64)?;
    Ok(array.as_primitive::<Int64Type>().clone())
}

/// Đổi về kiểu phần tử. Giá trị luôn nằm trong miền của kiểu.
fn narrow(values: Vec<i64>, to: &DataType) -> Result<ArrayRef> {
    let values = values.into_iter();
    Ok(match to {
        DataType::Int8 => Arc::new(Int8Array::from_iter_values(values.map(|v| v as i8))),
        DataType::Int16 => Arc::new(Int16Array::from_iter_values(values.map(|v| v as i16))),
        DataType::Int32 => Arc::new(Int32Array::from_iter_values(values.map(|v| v as i32))),
        DataType::Int64 => Arc::new(Int64Array::from_iter_values(values)),
        DataType::Date32 => Arc::new(Date32Array::from_iter_values(values.map(|v| v as i32))),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => Arc::new(
            TimestampMicrosecondArray::from_iter_values(values).with_timezone_opt(zone.clone()),
        ),
        other => {
            return Err(EngineError::internal(format!(
                "sequence không tạo được kiểu {other}"
            )))
        }
    })
}

impl Kernel for SequenceKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let [start, stop, rest @ ..] = args else {
            return Err(EngineError::internal("sequence cần ít nhất hai đối số").into());
        };
        let starts = longs(start)?;
        let stops = longs(stop)?;
        let steps = rest.first().map(longs).transpose()?;
        let rows = starts.len();
        let element = self.field.data_type();
        let mut out = Output {
            values: Vec::new(),
            offsets: Vec::with_capacity(rows + 1),
            width: element.primitive_width().unwrap_or(8) as u64,
        };
        out.offsets.push(0);
        for row in 0..rows {
            if !nulls.is_some_and(|nulls| nulls.is_null(row)) {
                let (start, stop) = (starts.value(row), stops.value(row));
                match &self.temporal {
                    Some(temporal) => temporal.fill(&mut out, start, stop, row)?,
                    None => {
                        let step = match &steps {
                            Some(steps) => steps.value(row),
                            None if start <= stop => 1,
                            None => -1,
                        };
                        out.range(start, stop, step, row)?;
                    }
                }
            }
            // Đã chặn ở MAX_RESULT_BYTES nên vừa i32
            out.offsets.push(out.values.len() as i32);
        }
        let values = narrow(out.values, element)?;
        let offsets = OffsetBuffer::new(out.offsets.into());
        let list = ListArray::try_new(Arc::clone(&self.field), offsets, values, None)?;
        Ok(Arc::new(list))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::RecordBatch;

    use super::*;
    use crate::error::RowError;
    use crate::expr::logic::testing::{batch, col};
    use crate::proto;
    use crate::proto::scalar_function::Function;
    use crate::types::list_type;

    /// Bước gồm tháng, ngày, micro giây; None là bước mặc định.
    fn run_on(
        input: RecordBatch,
        step: Option<(i32, i32, i64)>,
        zone: Option<Arc<TimeZone>>,
    ) -> Result<ArrayRef> {
        let types: Vec<DataType> = input
            .columns()
            .iter()
            .map(|c| c.data_type().clone())
            .collect();
        let (months, days, micros) = step.unwrap_or_default();
        let call = Call {
            id: 1,
            data_type: list_type(types[0].clone()),
            function: Function::Sequence,
            mode: EvalMode::Legacy,
            constants: vec![None; types.len()],
            args: types
                .into_iter()
                .enumerate()
                .map(|(i, t)| col(i, t))
                .collect(),
            escape: String::new(),
            zone,
            unit: if step.is_none() { "DEFAULT" } else { "" }.to_string(),
            seed: micros,
            count: months,
            pattern: String::new(),
            index: days,
        };
        compile(call)?.evaluate(&input)
    }

    /// Cộng khoảng gồm tháng, ngày, micro giây vào TIMESTAMP_NTZ.
    fn shift(times: Vec<Option<i64>>, step: (i32, i32, i64), mode: EvalMode) -> Result<ArrayRef> {
        let input: ArrayRef = Arc::new(TimestampMicrosecondArray::from(times));
        let data_type = input.data_type().clone();
        let call = Call {
            id: 1,
            data_type: data_type.clone(),
            function: Function::TimestampAddCalendar,
            mode,
            constants: vec![None],
            args: vec![col(0, data_type)],
            escape: String::new(),
            zone: None,
            unit: String::new(),
            seed: step.2,
            count: step.0,
            pattern: String::new(),
            index: step.1,
        };
        compile_shift(call)?.evaluate(&batch(vec![input]))
    }

    #[test]
    fn cong_khoang_lich_vao_timestamp() {
        const DAY: i64 = 86_400_000_000;
        // 1970-01-31 cộng một tháng là ngày cuối tháng 2, rồi mới cộng ngày và micro giây
        let moved = shift(vec![Some(30 * DAY), None], (1, 2, 5), EvalMode::Ansi).unwrap();
        let moved = moved.as_primitive::<TimestampMicrosecondType>();
        assert_eq!(moved.value(0), 60 * DAY + 5);
        assert!(moved.is_null(1));
    }

    #[test]
    fn cong_khoang_lich_tran_so() {
        let times = vec![Some(0), Some(i64::MAX)];
        let moved = shift(times.clone(), (0, 0, 1), EvalMode::Try).unwrap();
        assert!(moved.is_valid(0) && moved.is_null(1));
        let error = shift(times.clone(), (0, 0, 1), EvalMode::Ansi).unwrap_err();
        assert!(matches!(error, EngineError::Row(RowError { row: 1, .. })));
        assert!(shift(times, (0, 0, 1), EvalMode::Legacy).is_err());
    }

    fn longs_of(values: &[Option<i64>]) -> ArrayRef {
        Arc::new(Int64Array::from(values.to_vec()))
    }

    fn dates(values: &[i32]) -> ArrayRef {
        Arc::new(Date32Array::from(values.to_vec()))
    }

    fn read(array: &ArrayRef) -> Vec<Option<Vec<i64>>> {
        let list = array.as_list::<i32>();
        (0..list.len())
            .map(|row| {
                list.is_valid(row).then(|| {
                    let Ok(values) = longs(&list.value(row)) else {
                        panic!("không đọc được phần tử");
                    };
                    values.values().to_vec()
                })
            })
            .collect()
    }

    fn failed_row(result: Result<ArrayRef>) -> usize {
        match result {
            Err(EngineError::Row(RowError { row, .. })) => row,
            other => panic!("phải lỗi theo dòng: {other:?}"),
        }
    }

    #[test]
    fn so_nguyen_tang_giam_null_va_slice() {
        let input = batch(vec![
            longs_of(&[Some(9), Some(1), Some(5), None, Some(3)]),
            longs_of(&[Some(9), Some(4), Some(2), Some(1), None]),
        ]);
        let result = run_on(input.slice(1, 4), None, None).unwrap();
        let expected = vec![Some(vec![1, 2, 3, 4]), Some(vec![5, 4, 3, 2]), None, None];
        assert_eq!(read(&result), expected);
        let empty = run_on(input.slice(0, 0), None, None).unwrap();
        assert_eq!(empty.len(), 0);
    }

    #[test]
    fn buoc_duong_am_va_khong() {
        let input = batch(vec![
            longs_of(&[Some(1), Some(10), Some(7), Some(i64::MIN)]),
            longs_of(&[Some(6), Some(1), Some(7), Some(i64::MAX)]),
            longs_of(&[Some(2), Some(-4), Some(0), Some(i64::MAX)]),
        ]);
        let expected = vec![
            Some(vec![1, 3, 5]),
            Some(vec![10, 6, 2]),
            Some(vec![7]),
            Some(vec![i64::MIN, -1, i64::MAX - 1]),
        ];
        assert_eq!(read(&run_on(input, None, None).unwrap()), expected);
    }

    #[test]
    fn sai_chieu_va_qua_dai_thi_bao_loi_dong() {
        let wrong = batch(vec![
            longs_of(&[Some(1), Some(1)]),
            longs_of(&[Some(1), Some(5)]),
            longs_of(&[Some(1), Some(-1)]),
        ]);
        assert_eq!(failed_row(run_on(wrong, None, None)), 1);
        let zero = batch(vec![
            longs_of(&[Some(1)]),
            longs_of(&[Some(2)]),
            longs_of(&[Some(0)]),
        ]);
        assert_eq!(failed_row(run_on(zero, None, None)), 0);
        let long = batch(vec![longs_of(&[Some(0)]), longs_of(&[Some(i64::MAX)])]);
        assert_eq!(failed_row(run_on(long, None, None)), 0);
        let large = batch(vec![longs_of(&[Some(0)]), longs_of(&[Some(100_000_000)])]);
        assert_eq!(
            run_on(large, None, None).unwrap_err(),
            EngineError::BatchTooLarge
        );
    }

    #[test]
    fn ngay_theo_thang_khong_troi_cuoi_thang() {
        // 2024-01-31 tới 2024-04-30
        let input = batch(vec![dates(&[19_753]), dates(&[19_843])]);
        let utc = Some(Arc::new(TimeZone::utc()));
        let result = run_on(input, Some((1, 0, 0)), utc).unwrap();
        assert_eq!(
            read(&result),
            vec![Some(vec![19_753, 19_782, 19_813, 19_843])]
        );
    }

    #[test]
    fn ngay_voi_buoc_ngay_va_buoc_sai() {
        let input = || batch(vec![dates(&[10]), dates(&[7])]);
        let result = run_on(input(), None, None).unwrap();
        assert_eq!(read(&result), vec![Some(vec![10, 9, 8, 7])]);
        let result = run_on(input(), Some((0, -2, 0)), None).unwrap();
        assert_eq!(read(&result), vec![Some(vec![10, 8])]);
        assert_eq!(failed_row(run_on(input(), Some((0, 1, 0)), None)), 0);
        // Bước chỉ có micro giây không dùng được cho DATE
        assert_eq!(failed_row(run_on(input(), Some((0, 0, -1)), None)), 0);
    }

    #[test]
    fn thoi_diem_qua_gio_mua_he() {
        let rules = proto::TimeZoneRules {
            transitions: vec![1_710_054_000, 1_730_613_600],
            offsets: vec![-18_000, -14_400, -18_000],
            repeats: false,
        };
        let zone = Some(Arc::new(TimeZone::new(&rules).unwrap()));
        // 12:00 địa phương các ngày 9, 10, 11 tháng 3 năm 2024
        let times = [1_710_003_600, 1_710_086_400, 1_710_172_800].map(|s| s * MICROS_PER_SECOND);
        let column = |value| -> ArrayRef {
            let array = TimestampMicrosecondArray::from(vec![value]);
            Arc::new(array.with_timezone("America/New_York"))
        };
        let input = batch(vec![column(times[0]), column(times[2])]);
        let result = run_on(input, None, zone).unwrap();
        assert_eq!(read(&result), vec![Some(times.to_vec())]);
    }

    #[test]
    fn thoi_diem_khong_mui_gio_theo_micro_giay() {
        let column = |value| -> ArrayRef { Arc::new(TimestampMicrosecondArray::from(vec![value])) };
        let input = batch(vec![column(0), column(10)]);
        let result = run_on(input, Some((0, 0, 4)), None).unwrap();
        assert_eq!(read(&result), vec![Some(vec![0, 4, 8])]);
    }
}
