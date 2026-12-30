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

//! `interpolate_ffill`, `bfill`, `linear` theo `InterpolateWindowFunctionFrame` của Spark.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{
    new_null_array, Array, ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveArray, RecordBatch,
};
use arrow::compute::{cast, interleave};
use arrow::datatypes::{
    i256, DataType, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
    Int8Type,
};

use super::{Reader, Sealed};
use crate::error::{EngineError, Result};
use crate::proto::window_call::Function;

/// Giá trị ở một dòng kèm thời điểm của dòng đó, ngày hoặc micro giây.
#[derive(Clone)]
struct Point {
    values: ArrayRef,
    row: usize,
    time: i64,
}

/// Cách lấy kết quả của một dòng.
enum Pick {
    Null,
    Copy(ArrayRef, usize),
    /// Hai nguồn hai bên và thời điểm của dòng.
    Line(Point, Point, i64),
}

pub(super) struct Interpolate {
    function: Function,
    args: Range<usize>,
    /// Đọc trước để tìm nguồn đứng sau.
    reader: Reader,
    loaded: usize,
    /// Các nguồn đã đọc đứng sau dòng hiện tại, kèm vị trí trong nhóm.
    ahead: VecDeque<(usize, Point)>,
    /// Nguồn gần nhất đứng trước.
    previous: Option<Point>,
}

/// Đổi khoá thứ tự sang BIGINT.
fn times(order: &ArrayRef) -> Result<ArrayRef> {
    Ok(cast(order, &DataType::Int64)?)
}

impl Interpolate {
    /// `args` gồm giá trị rồi khoá thứ tự.
    pub(super) fn new(
        function: Function,
        args: Range<usize>,
        sealed: &Arc<Sealed>,
    ) -> Result<Self> {
        if args.len() != 2 {
            return Err(EngineError::internal(
                "interpolate cần giá trị và khoá thứ tự",
            ));
        }
        Ok(Self {
            function,
            args,
            reader: Reader::new(sealed)?,
            loaded: 0,
            ahead: VecDeque::new(),
            previous: None,
        })
    }

    /// Nguồn đầu tiên đứng sau dòng `current`.
    fn next(&mut self, current: usize) -> Result<Option<Point>> {
        while self.ahead.front().is_some_and(|(at, _)| *at <= current) {
            self.ahead.pop_front();
        }
        let size = self.reader.sealed.rows;
        while self.ahead.is_empty() && self.loaded < size {
            let batch = self.reader.required()?;
            let values = batch.column(self.args.start);
            let order = times(batch.column(self.args.start + 1))?;
            let order = order.as_primitive::<Int64Type>();
            for row in 0..batch.num_rows() {
                let at = self.loaded + row;
                if at > current && values.is_valid(row) && order.is_valid(row) {
                    let point = Point {
                        values: Arc::clone(values),
                        row,
                        time: order.value(row),
                    };
                    self.ahead.push_back((at, point));
                }
            }
            self.loaded += batch.num_rows();
        }
        Ok(self.ahead.front().map(|(_, point)| point.clone()))
    }

    /// Kết quả cho đoạn `batch` bắt đầu ở dòng `position` của nhóm.
    pub(super) fn run(&mut self, batch: &RecordBatch, position: usize) -> Result<ArrayRef> {
        let values = batch.column(self.args.start);
        let order = times(batch.column(self.args.start + 1))?;
        let order = order.as_primitive::<Int64Type>();
        let copy = |point: &Point| Pick::Copy(Arc::clone(&point.values), point.row);
        let mut picks = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let current = position + row;
            let pick = if values.is_valid(row) || order.is_null(row) {
                let source = values.is_valid(row) && order.is_valid(row);
                if source && self.function != Function::InterpolateBfill {
                    self.previous = Some(Point {
                        values: Arc::clone(values),
                        row,
                        time: order.value(row),
                    });
                }
                Pick::Copy(Arc::clone(values), row)
            } else if self.function == Function::InterpolateBfill {
                self.next(current)?.as_ref().map_or(Pick::Null, copy)
            } else if self.function == Function::InterpolateFfill {
                self.previous.as_ref().map_or(Pick::Null, copy)
            } else {
                match self.previous.clone() {
                    Some(previous) => match self.next(current)? {
                        Some(next) => Pick::Line(previous, next, order.value(row)),
                        None => Pick::Null,
                    },
                    None => Pick::Null,
                }
            };
            picks.push(pick);
        }
        match self.function {
            Function::InterpolateLinear => linear(values.data_type(), &picks),
            _ => gather(values.data_type(), &picks),
        }
    }
}

/// Chép các giá trị được chọn, nguồn 0 dành cho null.
fn gather(data_type: &DataType, picks: &[Pick]) -> Result<ArrayRef> {
    let null = new_null_array(data_type, 1);
    let mut sources: Vec<&ArrayRef> = vec![&null];
    let mut indices = Vec::with_capacity(picks.len());
    for pick in picks {
        let Pick::Copy(array, row) = pick else {
            indices.push((0, 0));
            continue;
        };
        if !sources.last().is_some_and(|last| Arc::ptr_eq(last, array)) {
            sources.push(array);
        }
        indices.push((sources.len() - 1, *row));
    }
    let sources: Vec<&dyn Array> = sources.iter().map(|s| s.as_ref()).collect();
    Ok(interleave(&sources, &indices)?)
}

fn linear(data_type: &DataType, picks: &[Pick]) -> Result<ArrayRef> {
    Ok(match data_type {
        DataType::Int8 => lines::<Int8Type>(data_type, picks),
        DataType::Int16 => lines::<Int16Type>(data_type, picks),
        DataType::Int32 => lines::<Int32Type>(data_type, picks),
        DataType::Int64 => lines::<Int64Type>(data_type, picks),
        DataType::Float32 => lines::<Float32Type>(data_type, picks),
        DataType::Float64 => lines::<Float64Type>(data_type, picks),
        DataType::Decimal128(_, _) => lines::<Decimal128Type>(data_type, picks),
        other => {
            return Err(EngineError::internal(format!(
                "interpolate_linear không nhận kiểu {other}"
            )))
        }
    })
}

fn lines<T>(data_type: &DataType, picks: &[Pick]) -> ArrayRef
where
    T: ArrowPrimitiveType,
    T::Native: Linear,
{
    let value = |array: &ArrayRef, row: usize| array.as_primitive::<T>().value(row);
    let results = picks.iter().map(|pick| match pick {
        Pick::Null => None,
        Pick::Copy(array, row) => array.is_valid(*row).then(|| value(array, *row)),
        Pick::Line(first, second, time) => {
            // Xếp hai nguồn theo thời gian, thứ tự giảm cũng ra cùng đường thẳng
            let (earlier, later) = if second.time < first.time {
                (second, first)
            } else {
                (first, second)
            };
            let from = value(&earlier.values, earlier.row);
            if earlier.time == later.time {
                return Some(value(&first.values, first.row));
            }
            let to = value(&later.values, later.row);
            Some(Linear::between(
                (from, earlier.time),
                (to, later.time),
                *time,
            ))
        }
    });
    let values: PrimitiveArray<T> = results.collect();
    Arc::new(values.with_data_type(data_type.clone()))
}

/// Giá trị tại `time` trên đường thẳng qua hai điểm có thời điểm khác nhau.
trait Linear: Copy {
    fn between(earlier: (Self, i64), later: (Self, i64), time: i64) -> Self;
}

/// Giá trị đúng tuyệt đối, làm tròn một lần HALF_UP.
fn exact(earlier: (i128, i64), later: (i128, i64), time: i64) -> i128 {
    let wide = |v: i64| i256::from_i128(i128::from(v));
    let span = wide(later.1).wrapping_sub(wide(earlier.1));
    let step = wide(time).wrapping_sub(wide(earlier.1));
    let from = i256::from_i128(earlier.0);
    let change = i256::from_i128(later.0).wrapping_sub(from);
    let numerator = from
        .wrapping_mul(span)
        .wrapping_add(change.wrapping_mul(step));
    // Hai thời điểm khác nhau nên số chia dương
    let mut quotient = numerator.checked_div(span).unwrap_or(i256::ZERO);
    let rest = numerator
        .checked_rem(span)
        .unwrap_or(i256::ZERO)
        .wrapping_abs();
    if rest.wrapping_add(rest) >= span {
        let away = if numerator < i256::ZERO {
            i256::MINUS_ONE
        } else {
            i256::ONE
        };
        quotient = quotient.wrapping_add(away);
    }
    // Kết quả nằm giữa hai giá trị nên vừa 128 bit
    quotient.as_i128()
}

macro_rules! exact_linear {
    ($($type:ty),*) => {$(
        impl Linear for $type {
            #[allow(clippy::useless_conversion, clippy::unnecessary_cast)]
            fn between(earlier: (Self, i64), later: (Self, i64), time: i64) -> Self {
                let from = (i128::from(earlier.0), earlier.1);
                exact(from, (i128::from(later.0), later.1), time) as $type
            }
        }
    )*};
}

exact_linear!(i8, i16, i32, i64, i128);

impl Linear for f64 {
    fn between(earlier: (Self, i64), later: (Self, i64), time: i64) -> Self {
        let ((from, start), (to, end)) = (earlier, later);
        if time == start {
            return from;
        }
        if time == end {
            return to;
        }
        if !from.is_finite() || !to.is_finite() {
            return match (from.is_infinite(), to.is_infinite()) {
                _ if from.is_nan() || to.is_nan() => f64::NAN,
                (true, true) if from == to => from,
                (true, true) => f64::NAN,
                (true, false) => from,
                _ => to,
            };
        }
        let difference = |a: i64, b: i64| (i128::from(a) - i128::from(b)) as f64;
        let fraction = difference(time, start) / difference(end, start);
        let change = to - from;
        let line = if change.is_infinite() {
            (1.0 - fraction) * from + fraction * to
        } else {
            from + change * fraction
        };
        if fraction != 1.0 {
            return line;
        }
        let lowest = if to < from { to } else { from };
        let highest = if from < to { to } else { from };
        if line < lowest {
            lowest
        } else if highest < line {
            highest
        } else {
            line
        }
    }
}

impl Linear for f32 {
    fn between(earlier: (Self, i64), later: (Self, i64), time: i64) -> Self {
        let from = (f64::from(earlier.0), earlier.1);
        f64::between(from, (f64::from(later.0), later.1), time) as f32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Javadoc của integral trong LinearInterpolation.scala: giữa -2 và 1 là -1.
    #[test]
    fn so_nguyen_lam_tron_ra_xa_so_khong() {
        assert_eq!(i32::between((-2, 0), (1, 2), 1), -1);
        assert_eq!(i32::between((-1, 0), (2, 2), 1), 1);
        assert_eq!(
            i64::between((i64::MIN, i64::MIN), (i64::MAX, i64::MAX), 0),
            0
        );
    }

    // Ví dụ của InterpolateLinear trong interpolateExpressions.scala.
    #[test]
    fn theo_khoang_cach_thoi_gian() {
        assert_eq!(i32::between((10, 0), (40, 3), 1), 20);
        assert_eq!(f64::between((10.0, 0), (40.0, 3), 1), 20.0);
    }

    // Javadoc của object LinearInterpolation: các luật cho NaN, vô cực và hai đầu.
    #[test]
    fn so_thuc_dac_biet() {
        let at = |a: f64, b: f64| f64::between((a, 0), (b, 2), 1);
        assert!(at(f64::NAN, 1.0).is_nan());
        assert!(at(f64::INFINITY, f64::NEG_INFINITY).is_nan());
        assert_eq!(at(f64::INFINITY, 1.0), f64::INFINITY);
        assert_eq!(at(1.0, f64::NEG_INFINITY), f64::NEG_INFINITY);
        assert_eq!(at(f64::MAX, -f64::MAX), 0.0);
        assert_eq!(f64::between((1e20, 0), (1.0, 2), 2), 1.0);
    }
}
