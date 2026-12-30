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

//! Moment, tương quan, `max_by`, `min_by`, SUM và AVG INTERVAL trong window.

use std::sync::Arc;

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, Float64Array, Int32Array, Int64Array, StructArray,
};
use arrow::compute::interleave;
use arrow::datatypes::{DataType, Float64Type, Int32Type, Int64Type};
use arrow::row::{OwnedRow, Rows};

use super::super::aggregate::{add_comoment, add_moment};
use super::{Input, Output, Running, WindowCall};
use crate::error::{EngineError, Result};
use crate::expr::keys::KeyEncoder;
use crate::proto::window_call::Function;
use crate::types::struct_type;

/// Kiểu của cột mà hàm trả ra. `order` là bậc moment, hàm số thực trả cả vùng đệm dạng STRUCT.
pub(super) fn result_type(function: Function, order: i64, args: &DataType) -> Result<DataType> {
    let doubles = |width: usize| struct_type(vec![DataType::Float64; width]);
    let unsupported = || EngineError::internal(format!("{function:?} không nhận kiểu {args}"));
    let interval = matches!(args, DataType::Int32 | DataType::Int64);
    Ok(match function {
        Function::CentralMoment if (2..=4).contains(&order) => doubles(order as usize + 1),
        Function::Covariance => doubles(4),
        Function::Correlation => doubles(6),
        Function::MaxBy | Function::MinBy => args.clone(),
        Function::IntervalSum if interval => args.clone(),
        Function::IntervalAvg if interval => struct_type(vec![args.clone(), DataType::Int64]),
        _ => return Err(unsupported()),
    })
}

/// Trạng thái của một khung.
pub(super) struct Fold {
    function: Function,
    order: usize,
    expression_id: u32,
    data_type: DataType,
    moments: [f64; 5],
    comoments: [f64; 6],
    /// Khoá thứ tự tốt nhất và dòng giá trị được chọn của MAX_BY, MIN_BY.
    best: Option<OwnedRow>,
    chosen: Option<(ArrayRef, usize)>,
    encoder: Option<KeyEncoder>,
    /// Khoá đã đổi của mảng thứ tự đang đọc.
    encoded: Option<(ArrayRef, Rows)>,
    sum: i64,
    count: i64,
}

/// Cột kết quả đang dựng.
pub(super) struct Sink {
    data_type: DataType,
    data: Data,
}

enum Data {
    Doubles(Vec<Vec<f64>>),
    /// Nguồn 0 dành cho null.
    Picks(Vec<ArrayRef>, Vec<(usize, usize)>),
    Sums(Vec<Option<i64>>),
    Averages(Vec<i64>, Vec<i64>),
}

impl Fold {
    pub(super) fn new(call: &WindowCall) -> Result<Self> {
        let arg = call
            .args
            .first()
            .ok_or_else(|| EngineError::internal("hàm window thiếu đối số"))?;
        let data_type = result_type(call.function, call.offset, arg.data_type())?;
        let by = matches!(call.function, Function::MaxBy | Function::MinBy);
        let encoder = match (by, call.args.get(1)) {
            (true, Some(ordering)) => Some(KeyEncoder::new(ordering.data_type())?),
            (true, None) => return Err(EngineError::internal("MAX_BY, MIN_BY cần hai đối số")),
            (false, _) => None,
        };
        let mut fold = Self::empty(call.function, data_type);
        fold.order = usize::try_from(call.offset).unwrap_or(0);
        fold.expression_id = call.expression_id;
        fold.encoder = encoder;
        Ok(fold)
    }

    fn empty(function: Function, data_type: DataType) -> Self {
        Self {
            function,
            order: 0,
            expression_id: 0,
            data_type,
            moments: [0.0; 5],
            comoments: [0.0; 6],
            best: None,
            chosen: None,
            encoder: None,
            encoded: None,
            sum: 0,
            count: 0,
        }
    }

    pub(super) fn reset(&mut self) {
        self.moments = [0.0; 5];
        self.comoments = [0.0; 6];
        self.best = None;
        self.chosen = None;
        self.sum = 0;
        self.count = 0;
    }

    /// Cộng một dòng, trả lỗi tràn của INTERVAL.
    pub(super) fn add(&mut self, args: &[ArrayRef], row: usize) -> Result<Option<EngineError>> {
        let missing = || EngineError::internal("hàm window thiếu đối số");
        let first = args.first().ok_or_else(missing)?;
        match self.function {
            Function::CentralMoment => {
                if first.is_valid(row) {
                    let x = double(first, row)?;
                    self.moments = add_moment(self.moments, x, self.order);
                }
            }
            Function::Covariance | Function::Correlation => {
                let second = args.get(1).ok_or_else(missing)?;
                if first.is_valid(row) && second.is_valid(row) {
                    let (x, y) = (double(first, row)?, double(second, row)?);
                    self.comoments = add_comoment(self.comoments, x, y);
                }
            }
            Function::MaxBy | Function::MinBy => {
                let second = args.get(1).ok_or_else(missing)?;
                self.pick(first, second, row)?;
            }
            _ => {
                if first.is_valid(row) {
                    return self.add_interval(first, row);
                }
            }
        }
        Ok(None)
    }

    /// Như `MaxMinBy.updateExpressions`: bỏ thứ tự null, bằng nhau thì lấy dòng sau.
    fn pick(&mut self, value: &ArrayRef, ordering: &ArrayRef, row: usize) -> Result<()> {
        if ordering.is_null(row) {
            return Ok(());
        }
        let cached = self
            .encoded
            .as_ref()
            .is_some_and(|(array, _)| Arc::ptr_eq(array, ordering));
        if !cached {
            let encoder = self
                .encoder
                .as_ref()
                .ok_or_else(|| EngineError::internal("thiếu bộ đổi khoá"))?;
            self.encoded = Some((Arc::clone(ordering), encoder.encode(ordering)?));
        }
        let Some((_, keys)) = &self.encoded else {
            return Ok(());
        };
        let new = keys.row(row);
        let greatest = self.function == Function::MaxBy;
        let (old_wins, new_wins) = match &self.best {
            Some(old) if greatest => (old.row() > new, new > old.row()),
            Some(old) => (old.row() < new, new < old.row()),
            None => (false, true),
        };
        if !old_wins {
            self.chosen = Some((Arc::clone(value), row));
        }
        if new_wins {
            self.best = Some(new.owned());
        }
        Ok(())
    }

    /// Phép cộng INTERVAL của Spark luôn báo lỗi khi tràn.
    fn add_interval(&mut self, array: &ArrayRef, row: usize) -> Result<Option<EngineError>> {
        let (value, narrow) = match array.data_type() {
            DataType::Int32 => (
                i64::from(array.as_primitive::<Int32Type>().value(row)),
                true,
            ),
            _ => (long(array, row)?, false),
        };
        let sum = self
            .sum
            .checked_add(value)
            .filter(|&sum| !narrow || i32::try_from(sum).is_ok());
        let Some(sum) = sum else {
            let left: ArrayRef = Arc::new(Int64Array::from(vec![self.sum]));
            let right: ArrayRef = Arc::new(Int64Array::from(vec![value]));
            let error = EngineError::at_row(self.expression_id, 0, &[&left, &right]);
            return Ok(Some(error));
        };
        self.sum = sum;
        self.count += 1;
        Ok(None)
    }

    pub(super) fn sink(&self, capacity: usize) -> Sink {
        let data = match self.function {
            Function::CentralMoment => Data::Doubles(vec![Vec::new(); self.order + 1]),
            Function::Covariance => Data::Doubles(vec![Vec::new(); 4]),
            Function::Correlation => Data::Doubles(vec![Vec::new(); 6]),
            Function::MaxBy | Function::MinBy => {
                Data::Picks(Vec::new(), Vec::with_capacity(capacity))
            }
            Function::IntervalAvg => Data::Averages(Vec::new(), Vec::new()),
            _ => Data::Sums(Vec::with_capacity(capacity)),
        };
        Sink {
            data_type: self.data_type.clone(),
            data,
        }
    }

    /// Ghi giá trị của khung hiện tại.
    pub(super) fn write(&self, sink: &mut Sink) {
        match &mut sink.data {
            Data::Doubles(columns) => {
                let state: &[f64] = match self.function {
                    Function::CentralMoment => &self.moments,
                    _ => &self.comoments,
                };
                for (column, value) in columns.iter_mut().zip(state) {
                    column.push(*value);
                }
            }
            Data::Picks(sources, indices) => match &self.chosen {
                Some((array, row)) => {
                    if sources.last().is_none_or(|last| !Arc::ptr_eq(last, array)) {
                        sources.push(Arc::clone(array));
                    }
                    indices.push((sources.len(), *row));
                }
                None => indices.push((0, 0)),
            },
            Data::Sums(values) => values.push((self.count > 0).then_some(self.sum)),
            Data::Averages(sums, counts) => {
                sums.push(self.sum);
                counts.push(self.count);
            }
        }
    }
}

fn double(array: &ArrayRef, row: usize) -> Result<f64> {
    array
        .as_primitive_opt::<Float64Type>()
        .map(|values| values.value(row))
        .ok_or_else(|| EngineError::internal("đối số không phải DOUBLE"))
}

fn long(array: &ArrayRef, row: usize) -> Result<i64> {
    array
        .as_primitive_opt::<Int64Type>()
        .map(|values| values.value(row))
        .ok_or_else(|| EngineError::internal("đối số không phải BIGINT"))
}

/// Cột INTERVAL đúng kiểu lưu trữ. Tổng năm tháng đã được kiểm tra nằm trong i32.
fn intervals(data_type: &DataType, values: Vec<Option<i64>>) -> Result<ArrayRef> {
    if data_type != &DataType::Int32 {
        return Ok(Arc::new(Int64Array::from(values)));
    }
    let narrow = values
        .into_iter()
        .map(|v| v.map(i32::try_from).transpose())
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(EngineError::internal)?;
    Ok(Arc::new(Int32Array::from(narrow)))
}

impl Sink {
    /// Đủ `len` dòng, các dòng thêm vào nằm sau dòng lỗi nên sẽ bị cắt bỏ.
    pub(super) fn pad(&mut self, len: usize) {
        match &mut self.data {
            Data::Doubles(columns) => columns.iter_mut().for_each(|c| c.resize(len, 0.0)),
            Data::Picks(_, indices) => indices.resize(len, (0, 0)),
            Data::Sums(values) => values.resize(len, None),
            Data::Averages(sums, counts) => {
                sums.resize(len, 0);
                counts.resize(len, 0);
            }
        }
    }

    pub(super) fn finish(self) -> Result<ArrayRef> {
        let data_type = self.data_type;
        let structure = |columns: Vec<ArrayRef>| -> Result<ArrayRef> {
            let DataType::Struct(fields) = &data_type else {
                return Err(EngineError::internal("kết quả window phải là STRUCT"));
            };
            Ok(Arc::new(StructArray::try_new(
                fields.clone(),
                columns,
                None,
            )?))
        };
        match self.data {
            Data::Doubles(columns) => {
                let columns = columns
                    .into_iter()
                    .map(|c| Arc::new(Float64Array::from(c)) as ArrayRef)
                    .collect();
                structure(columns)
            }
            Data::Picks(sources, indices) => {
                let null = new_null_array(&data_type, 1);
                let mut arrays: Vec<&dyn Array> = vec![null.as_ref()];
                arrays.extend(sources.iter().map(|s| s.as_ref()));
                Ok(interleave(&arrays, &indices)?)
            }
            Data::Sums(values) => intervals(&data_type, values),
            Data::Averages(sums, counts) => {
                let DataType::Struct(fields) = &data_type else {
                    return Err(EngineError::internal("kết quả window phải là STRUCT"));
                };
                let sums = sums.into_iter().map(Some).collect();
                let sums = intervals(fields[0].data_type(), sums)?;
                structure(vec![sums, Arc::new(Int64Array::from(counts))])
            }
        }
    }
}

impl Running for Fold {
    fn run(&mut self, input: &Input) -> Result<Output> {
        let len = input.starts.len();
        let mut sink = self.sink(len);
        let mut fatal = None;
        for (i, &start) in input.starts.iter().enumerate() {
            if start {
                self.reset();
            }
            if fatal.is_none() {
                fatal = self.add(input.args, i)?.map(|error| (i, error));
            }
            self.write(&mut sink);
        }
        Ok(Output {
            values: sink.finish()?,
            fatal,
            failures: Vec::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // CentralMomentAgg.updateExpressions: n, avg, m2 của các giá trị 1, 2, 3
    #[test]
    fn moment_cong_don_bo_qua_null() {
        let data_type = result_type(Function::CentralMoment, 2, &DataType::Float64).unwrap();
        let mut state = Fold::empty(Function::CentralMoment, data_type);
        state.order = 2;
        let input: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(1.0),
            None,
            Some(2.0),
            Some(3.0),
        ]));
        let args = [input];
        let mut sink = state.sink(4);
        for row in 0..4 {
            state.add(&args, row).unwrap();
            state.write(&mut sink);
        }
        let result = sink.finish().unwrap();
        let columns = result.as_struct();
        let last = |i: usize| columns.column(i).as_primitive::<Float64Type>().value(3);
        assert_eq!((last(0), last(1), last(2)), (3.0, 2.0, 2.0));
    }

    #[test]
    fn tong_interval_nam_thang_tran_bao_loi() {
        let mut state = Fold::empty(Function::IntervalSum, DataType::Int32);
        let args: [ArrayRef; 1] = [Arc::new(Int32Array::from(vec![i32::MAX, 1]))];
        assert!(state.add(&args, 0).unwrap().is_none());
        assert!(state.add(&args, 1).unwrap().is_some());
    }
}
