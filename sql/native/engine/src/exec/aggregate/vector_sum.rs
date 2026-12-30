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

//! Vùng đệm của `vector_sum`, `vector_avg` theo `VectorAggregateBase`: byte của vector và số dòng.

use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder, Int64Array};
use arrow::datatypes::{DataType, Float32Type, Float64Type, Int64Type};

use super::accumulator::{unsupported, Accumulator, Built};
use super::AggregateCall;
use crate::error::{EngineError, Result, RowError};
use crate::proto;
use crate::proto::aggregate_call::Function;
use crate::proto::literal::Value;

fn corrupt() -> EngineError {
    EngineError::internal("đầu vào của vector_sum, vector_avg không đúng định dạng")
}

#[derive(Default)]
struct Group {
    /// Các phần tử dạng little-endian như Spark.
    acc: Vec<u8>,
    count: i64,
}

struct VectorSum {
    /// Số byte của một phần tử: 4 là FLOAT, 8 là DOUBLE.
    width: usize,
    average: bool,
    merge: bool,
    expression_id: u32,
    groups: Vec<Group>,
    held: usize,
}

/// `call.hll_precision` mang số byte của một phần tử.
pub(super) fn vector_sum(call: &AggregateCall) -> Result<Built> {
    let average = call.function == Function::VectorAvg;
    let width = match call.hll_precision {
        4 => 4,
        8 if !average => 8,
        _ => {
            return Err(EngineError::internal(
                "kiểu phần tử của vector không hợp lệ",
            ))
        }
    };
    let types: Vec<&DataType> = call.args.iter().map(|arg| arg.data_type()).collect();
    match (call.merge, types.as_slice()) {
        (true, [DataType::Binary, DataType::Int64]) => {}
        (false, [data_type @ DataType::List(field)]) => {
            let matches = match field.data_type() {
                DataType::Float32 => width == 4,
                DataType::Float64 => width == 8,
                _ => false,
            };
            if !matches {
                return Err(unsupported(data_type));
            }
        }
        _ => {
            return Err(EngineError::internal(
                "vector_sum, vector_avg nhận sai đối số",
            ))
        }
    }
    let buffer = VectorSum {
        width,
        average,
        merge: call.merge,
        expression_id: call.expression_id,
        groups: Vec::new(),
        held: 0,
    };
    Ok((Box::new(buffer), vec![DataType::Binary, DataType::Int64]))
}

/// Gộp từng phần tử FLOAT của `input` vào `acc`.
fn combine_float(acc: &mut [u8], input: impl Iterator<Item = f32>, op: impl Fn(f32, f32) -> f32) {
    let (chunks, _) = acc.as_chunks_mut::<4>();
    for (chunk, value) in chunks.iter_mut().zip(input) {
        *chunk = op(f32::from_le_bytes(*chunk), value).to_le_bytes();
    }
}

fn combine_double(acc: &mut [u8], input: impl Iterator<Item = f64>) {
    let (chunks, _) = acc.as_chunks_mut::<8>();
    for (chunk, value) in chunks.iter_mut().zip(input) {
        *chunk = (f64::from_le_bytes(*chunk) + value).to_le_bytes();
    }
}

/// Trung bình chạy của `VectorAvg.updateElement`.
fn average_step(old: f32, value: f32, inverse: f32) -> f32 {
    let delta = value - old;
    if delta.is_finite() {
        old + delta * inverse
    } else if old.is_finite() && value.is_finite() {
        old + (value * inverse - old * inverse)
    } else {
        old + value
    }
}

impl VectorSum {
    fn mismatch(&self, row: usize, current: usize, input: usize) -> RowError {
        let operand = |dimension: usize| proto::Literal {
            value: Some(Value::Integral(dimension as i64)),
        };
        RowError {
            row,
            expression_id: self.expression_id,
            operands: vec![operand(current), operand(input)],
        }
    }

    fn update_rows(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let list = args.first().and_then(|a| a.as_list_opt::<i32>());
        let list = list.ok_or_else(corrupt)?;
        let elements = list.values().as_ref();
        let floats = elements.as_primitive_opt::<Float32Type>();
        let doubles = elements.as_primitive_opt::<Float64Type>();
        for row in 0..rows {
            if list.is_null(row) {
                continue;
            }
            let start = list.value_offsets()[row] as usize;
            let length = list.value_length(row) as usize;
            // Vector có phần tử null bị bỏ qua cả vector
            if elements.null_count() > 0 && (start..start + length).any(|i| elements.is_null(i)) {
                continue;
            }
            let index = ids.map_or(0, |ids| ids[row]);
            let group = &self.groups[index];
            let dimension = group.acc.len() / self.width;
            if group.count != 0 && dimension != length {
                return Ok(Some(self.mismatch(row, dimension, length)));
            }
            let group = &mut self.groups[index];
            let count = group.count.wrapping_add(1);
            let first = group.count == 0;
            if first {
                group.acc.clear();
                self.held += length * self.width;
            }
            if let Some(floats) = floats {
                let values = floats.values()[start..start + length].iter().copied();
                if first {
                    group.acc.extend(values.flat_map(f32::to_le_bytes));
                } else if self.average {
                    let inverse = 1.0_f32 / count as f32;
                    combine_float(&mut group.acc, values, |a, b| average_step(a, b, inverse));
                } else {
                    combine_float(&mut group.acc, values, |a, b| a + b);
                }
            } else {
                let doubles = doubles.ok_or_else(corrupt)?;
                let values = doubles.values()[start..start + length].iter().copied();
                if first {
                    group.acc.extend(values.flat_map(f64::to_le_bytes));
                } else {
                    combine_double(&mut group.acc, values);
                }
            }
            group.count = count;
        }
        Ok(None)
    }

    fn merge_rows(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let [buffers, counts] = args else {
            return Err(corrupt());
        };
        let buffers = buffers.as_binary_opt::<i32>().ok_or_else(corrupt)?;
        let counts = counts.as_primitive_opt::<Int64Type>().ok_or_else(corrupt)?;
        for row in 0..rows {
            let input_count = counts.value(row);
            if counts.is_null(row) || input_count == 0 {
                continue;
            }
            let input = buffers.value(row);
            let index = ids.map_or(0, |ids| ids[row]);
            let group = &self.groups[index];
            let dimension = group.acc.len() / self.width;
            let input_dimension = input.len() / self.width;
            if group.count != 0 && dimension != input_dimension {
                return Ok(Some(self.mismatch(row, dimension, input_dimension)));
            }
            let group = &mut self.groups[index];
            let count = group.count.wrapping_add(input_count);
            if group.count == 0 {
                self.held += input.len();
                group.acc.clear();
                group.acc.extend_from_slice(input);
            } else if self.width == 8 {
                let (values, _) = input.as_chunks::<8>();
                combine_double(
                    &mut group.acc,
                    values.iter().map(|v| f64::from_le_bytes(*v)),
                );
            } else {
                let (values, _) = input.as_chunks::<4>();
                let values = values.iter().map(|v| f32::from_le_bytes(*v));
                if self.average {
                    let left = group.count as f32 / count as f32;
                    let right = input_count as f32 / count as f32;
                    combine_float(&mut group.acc, values, |a, b| a * left + b * right);
                } else {
                    combine_float(&mut group.acc, values, |a, b| a + b);
                }
            }
            group.count = count;
        }
        Ok(None)
    }
}

impl Accumulator for VectorSum {
    fn resize(&mut self, groups: usize) {
        self.groups.resize_with(groups, Group::default);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        if self.merge {
            self.merge_rows(args, ids, rows)
        } else {
            self.update_rows(args, ids, rows)
        }
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let groups = take(&mut self.groups);
        let bytes = take(&mut self.held);
        if bytes > i32::MAX as usize {
            return Err(EngineError::BatchTooLarge);
        }
        let mut buffers = BinaryBuilder::with_capacity(groups.len(), bytes);
        for group in &groups {
            if group.count == 0 {
                buffers.append_null();
            } else {
                buffers.append_value(&group.acc);
            }
        }
        let counts: Int64Array = groups.iter().map(|g| Some(g.count)).collect();
        Ok(vec![Arc::new(buffers.finish()), Arc::new(counts)])
    }

    fn size(&self) -> usize {
        self.groups
            .capacity()
            .saturating_mul(size_of::<Group>())
            .saturating_add(self.held)
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::ListArray;

    use super::super::StateColumn;
    use super::*;

    fn call(function: Function, types: &[DataType], merge: bool) -> AggregateCall {
        AggregateCall {
            function,
            mode: proto::EvalMode::Legacy,
            args: types
                .iter()
                .enumerate()
                .map(|(index, data_type)| {
                    Arc::new(StateColumn {
                        index,
                        data_type: data_type.clone(),
                    }) as _
                })
                .collect(),
            expression_id: 3,
            filter: None,
            ignore_nulls: false,
            late_overflow: false,
            merge,
            hll_precision: 4,
            interval: false,
            bulk_merge: false,
            value_type: None,
        }
    }

    fn vectors(values: Vec<Option<Vec<Option<f32>>>>) -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(values))
    }

    fn pair(a: f32, b: f32) -> Option<Vec<Option<f32>>> {
        Some(vec![Some(a), Some(b)])
    }

    fn run(function: Function, args: &[ArrayRef], merge: bool) -> Vec<ArrayRef> {
        let types: Vec<DataType> = args.iter().map(|a| a.data_type().clone()).collect();
        let (mut buffer, _) = vector_sum(&call(function, &types, merge)).unwrap();
        buffer.resize(1);
        assert_eq!(buffer.update(args, None, args[0].len()).unwrap(), None);
        buffer.finish().unwrap()
    }

    fn floats(state: &[ArrayRef]) -> Vec<f32> {
        let (chunks, _) = state[0].as_binary::<i32>().value(0).as_chunks::<4>();
        chunks.iter().map(|c| f32::from_le_bytes(*c)).collect()
    }

    // Ví dụ trong VectorSum và VectorAvg của vectorExpressions.scala
    #[test]
    fn tong_va_trung_binh() {
        let input = vectors(vec![
            pair(1.0, 2.0),
            None,
            Some(vec![Some(9.0), None]),
            pair(3.0, 4.0),
        ]);
        for (function, wanted) in [
            (Function::VectorSum, [4.0, 6.0]),
            (Function::VectorAvg, [2.0, 3.0]),
        ] {
            let partial = run(function, &[Arc::clone(&input)], false);
            assert_eq!(floats(&partial), wanted);
            assert_eq!(partial[1].as_primitive::<Int64Type>().value(0), 2);
            assert_eq!(floats(&run(function, &partial, true)), wanted);
        }
    }

    // VectorAvg.updateElement: hai giá trị hữu hạn trái dấu làm hiệu tràn
    #[test]
    fn hieu_tran_van_ra_trung_binh_dung() {
        assert_eq!(average_step(f32::MAX, -f32::MAX, 0.5), 0.0);
        assert!(average_step(f32::INFINITY, f32::NEG_INFINITY, 0.5).is_nan());
    }

    #[test]
    fn lech_so_chieu_bao_loi_va_nhom_rong_cho_null() {
        let input = vectors(vec![pair(1.0, 2.0), Some(vec![Some(1.0)])]);
        let types = [input.data_type().clone()];
        let (mut buffer, _) = vector_sum(&call(Function::VectorSum, &types, false)).unwrap();
        buffer.resize(1);
        let error = buffer.update(&[input], None, 2).unwrap().unwrap();
        assert_eq!((error.row, error.expression_id), (1, 3));
        let empty = run(Function::VectorSum, &[vectors(vec![None])], false);
        assert!(empty[0].is_null(0));
    }
}
