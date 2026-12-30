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

//! `counter_diff` theo `CounterDiffBase`: hiệu với giá trị khác null gần nhất trong nhóm.

use std::sync::Arc;

use arrow::array::{
    new_null_array, Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, AsArray, PrimitiveArray,
};
use arrow::compute::{cast, interleave};
use arrow::datatypes::{
    DataType, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type,
};

use super::{Input, Output, Running, WindowCall};
use crate::error::{EngineError, Result};

/// Giá trị của dòng trước và của dòng khác null trước đó, mỗi mảng một phần tử.
struct Carried {
    previous: ArrayRef,
    current: ArrayRef,
}

impl Carried {
    fn new(data_type: &DataType) -> Self {
        Self {
            previous: new_null_array(data_type, 1),
            current: new_null_array(data_type, 1),
        }
    }

    /// Lấy giá trị theo chỉ số (nguồn, dòng): 0 và 1 là giá trị cũ, 2 là đoạn này, 3 là null.
    fn gather(&self, values: &ArrayRef, indices: &[(usize, usize)]) -> Result<ArrayRef> {
        let null = new_null_array(values.data_type(), 1);
        let sources = [
            self.previous.as_ref(),
            self.current.as_ref(),
            values.as_ref(),
            null.as_ref(),
        ];
        Ok(interleave(&sources, indices)?)
    }
}

pub(super) struct CounterDiff {
    counter: Carried,
    /// Chỉ có ở dạng hai đối số.
    start: Option<Carried>,
    expression_id: u32,
}

/// Kết quả so giá trị của từng dòng.
struct Checked {
    values: ArrayRef,
    /// Dòng đầu tiên phải báo lỗi.
    error: Option<usize>,
}

/// So như Spark: NaN lớn nhất, -0.0 bằng 0.0.
#[allow(clippy::eq_op)]
fn less<T: PartialOrd>(a: &T, b: &T) -> bool {
    a == a && (b != b || a < b)
}

/// `starts` là (thời điểm của dòng, thời điểm trước đó) đã đổi sang BIGINT.
fn check<T>(
    current: &ArrayRef,
    previous: &ArrayRef,
    starts: Option<(&ArrayRef, &ArrayRef)>,
) -> Result<Checked>
where
    T: ArrowPrimitiveType,
    T::Native: ArrowNativeTypeOp,
{
    let data_type = current.data_type().clone();
    let current = current.as_primitive::<T>();
    let previous = previous.as_primitive::<T>();
    let starts = match starts {
        Some((now, before)) => Some((
            cast(now, &DataType::Int64)?,
            cast(before, &DataType::Int64)?,
        )),
        None => None,
    };
    let zero = T::Native::default();
    let mut error = None;
    let mut results = Vec::with_capacity(current.len());
    for row in 0..current.len() {
        if current.is_null(row) {
            results.push(None);
            continue;
        }
        let value = current.value(row);
        let mut failed = less(&value, &zero);
        let mut reset = false;
        if let Some((now, before)) = &starts {
            if now.is_valid(row) && before.is_valid(row) {
                let now = now.as_primitive::<Int64Type>().value(row);
                let before = before.as_primitive::<Int64Type>().value(row);
                failed |= now < before;
                reset = before < now;
            }
        }
        if failed {
            error = error.or(Some(row));
            results.push(None);
            continue;
        }
        let diff = (!reset && previous.is_valid(row))
            .then(|| previous.value(row))
            .filter(|before| !less(&value, before))
            .map(|before| value.sub_wrapping(before));
        results.push(diff);
    }
    let values: PrimitiveArray<T> = results.into_iter().collect();
    Ok(Checked {
        values: Arc::new(values.with_data_type(data_type)),
        error,
    })
}

impl CounterDiff {
    pub(super) fn new(call: &WindowCall) -> Result<Self> {
        let types: Vec<&DataType> = call.args.iter().map(|a| a.data_type()).collect();
        Self::of(&types, call.expression_id)
    }

    fn of(types: &[&DataType], expression_id: u32) -> Result<Self> {
        let (counter, start) = match types {
            [counter] => (*counter, None),
            [counter, start @ DataType::Timestamp(_, _)] => (*counter, Some(*start)),
            _ => return Err(EngineError::internal("counter_diff nhận sai đối số")),
        };
        Ok(Self {
            counter: Carried::new(counter),
            start: start.map(Carried::new),
            expression_id,
        })
    }
}

impl Running for CounterDiff {
    fn run(&mut self, input: &Input) -> Result<Output> {
        const NONE: (usize, usize) = (3, 0);
        let missing = || EngineError::internal("counter_diff thiếu đối số");
        let values = input.args.first().ok_or_else(missing)?;
        let starts = match self.start {
            Some(_) => Some(input.args.get(1).ok_or_else(missing)?),
            None => None,
        };
        // Vị trí của dòng trước khác null và của dòng liền trước
        let (mut previous, mut current) = ((0, 0), (1, 0));
        let mut indices = Vec::with_capacity(input.starts.len());
        let carried_valid = self.counter.current.is_valid(0);
        for (row, &start) in input.starts.iter().enumerate() {
            if start {
                (previous, current) = (NONE, NONE);
            }
            let valid = match current {
                (1, _) => carried_valid,
                (2, at) => values.is_valid(at),
                _ => false,
            };
            if valid {
                previous = current;
            }
            current = (2, row);
            indices.push(previous);
        }
        let before = self.counter.gather(values, &indices)?;
        let start_values = match (&self.start, starts) {
            (Some(carried), Some(now)) => Some((now, carried.gather(now, &indices)?)),
            _ => None,
        };
        let pair = start_values.as_ref().map(|(now, old)| (*now, old));
        let checked = match values.data_type() {
            DataType::Int8 => check::<Int8Type>(values, &before, pair)?,
            DataType::Int16 => check::<Int16Type>(values, &before, pair)?,
            DataType::Int32 => check::<Int32Type>(values, &before, pair)?,
            DataType::Int64 => check::<Int64Type>(values, &before, pair)?,
            DataType::Float32 => check::<Float32Type>(values, &before, pair)?,
            DataType::Float64 => check::<Float64Type>(values, &before, pair)?,
            DataType::Decimal128(_, _) => check::<Decimal128Type>(values, &before, pair)?,
            other => {
                return Err(EngineError::internal(format!(
                    "counter_diff không nhận kiểu {other}"
                )))
            }
        };
        let fatal = checked.error.map(|row| {
            let mut operands = vec![values, &before];
            if let Some((now, old)) = &start_values {
                operands.extend([*now, old]);
            }
            let error = EngineError::at_row(self.expression_id, row, &operands);
            (row, error)
        });
        if !indices.is_empty() {
            let last = [previous];
            let next = [current];
            let previous_value = self.counter.gather(values, &last)?;
            self.counter.current = self.counter.gather(values, &next)?;
            self.counter.previous = previous_value;
            if let (Some(carried), Some(now)) = (&mut self.start, starts) {
                let previous_value = carried.gather(now, &last)?;
                carried.current = carried.gather(now, &next)?;
                carried.previous = previous_value;
            }
        }
        Ok(Output {
            values: checked.values,
            fatal,
            failures: Vec::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int32Array, TimestampMicrosecondArray};
    use arrow::datatypes::TimeUnit;

    use super::*;

    fn run(diff: &mut CounterDiff, args: &[ArrayRef], first: bool) -> Output {
        let rows = args[0].len();
        let mut starts = vec![false; rows];
        starts[0] = first;
        diff.run(&Input {
            args,
            starts: &starts,
            peers: &starts,
            size: 0,
        })
        .unwrap()
    }

    fn ints(values: &ArrayRef) -> Vec<Option<i32>> {
        values.as_primitive::<Int32Type>().iter().collect()
    }

    // Ví dụ thứ nhất trong ExpressionDescription của CounterDiff.scala, cắt thành hai đoạn.
    #[test]
    fn hieu_va_dat_lai_qua_hai_doan() {
        let mut diff = CounterDiff::of(&[&DataType::Int32], 1).unwrap();
        let first: ArrayRef = Arc::new(Int32Array::from(vec![Some(100), Some(200), None]));
        let second: ArrayRef = Arc::new(Int32Array::from(vec![400, 50, 100]));
        let output = run(&mut diff, &[first], true);
        assert_eq!(ints(&output.values), vec![None, Some(100), None]);
        let output = run(&mut diff, &[second], false);
        assert_eq!(ints(&output.values), vec![Some(200), None, Some(50)]);
        assert!(output.fatal.is_none());
    }

    // Ví dụ thứ hai: thời điểm bắt đầu tăng là đặt lại, giảm là lỗi.
    #[test]
    fn thoi_diem_bat_dau() {
        let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        let mut diff = CounterDiff::of(&[&DataType::Int32, &timestamp], 1).unwrap();
        let counter: ArrayRef = Arc::new(Int32Array::from(vec![400, 500, 600, 700]));
        let start: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![0, 135, 135, 0]));
        let output = run(&mut diff, &[counter, start], true);
        assert_eq!(ints(&output.values), vec![None, None, Some(100), None]);
        assert_eq!(output.fatal.map(|(row, _)| row), Some(3));
    }

    // withCounterNullAndNegativeChecks: số âm báo lỗi ngay cả ở dòng đầu nhóm.
    #[test]
    fn gia_tri_am() {
        let mut diff = CounterDiff::of(&[&DataType::Int32], 1).unwrap();
        let counter: ArrayRef = Arc::new(Int32Array::from(vec![-1]));
        let output = run(&mut diff, &[counter], true);
        assert_eq!(output.fatal.map(|(row, _)| row), Some(0));
    }
}
