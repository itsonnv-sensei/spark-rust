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

//! Hàm `vector_*` theo `VectorFunctionImplUtils`, giữ đúng thứ tự cộng số thực của Java.

use std::ops::Range;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Float32Array, ListArray};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Float32Type};

use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Float32, List};

    let floats = |t: &DataType| matches!(t, List(field) if *field.data_type() == Float32);
    // Đối số cuối là tên hàm dùng cho thông báo lỗi của Spark
    let valid = match (call.function, call.arg_types().as_slice()) {
        (Function::VectorCosineSimilarity | Function::VectorInnerProduct, [a, b, Binary]) => {
            floats(a) && floats(b) && call.data_type == Float32
        }
        (Function::VectorL2Distance, [a, b, Binary]) => {
            floats(a) && floats(b) && call.data_type == Float32
        }
        (Function::VectorNorm, [a, Float32, Binary]) => floats(a) && call.data_type == Float32,
        (Function::VectorNormalize, [a, Float32, Binary]) => floats(a) && floats(&call.data_type),
        _ => false,
    };
    if !valid || !matches!(call.mode, EvalMode::Legacy | EvalMode::Ansi) {
        return Err(call.unsupported());
    }
    let kernel = VectorKernel {
        function: call.function,
        data_type: call.data_type.clone(),
    };
    Ok(call.null_intolerant(true, kernel))
}

/// Cộng như Java: từng khối 8 số được cộng dồn trước rồi mới cộng vào tổng, phần dư cộng từng số.
fn unrolled(len: usize, term: impl Fn(usize) -> f64) -> f64 {
    let limit = len / 8 * 8;
    let mut sum = 0.0;
    for base in (0..limit).step_by(8) {
        let mut block = term(base);
        for i in base + 1..base + 8 {
            block += term(i);
        }
        sum += block;
    }
    for i in limit..len {
        sum += term(i);
    }
    sum
}

/// Chuẩn L1, L2 hoặc vô cùng. `None` khi bậc không được hỗ trợ.
fn norm(values: &[f32], degree: f32) -> Option<f64> {
    let at = |i: usize| f64::from(values[i]);
    if degree == 1.0 {
        Some(unrolled(values.len(), |i| at(i).abs()))
    } else if degree == 2.0 {
        Some(unrolled(values.len(), |i| at(i) * at(i)).sqrt())
    } else if degree == f32::INFINITY {
        // `Math.max` lan truyền NaN
        Some(values.iter().fold(0.0, |max: f64, &v| {
            let v = f64::from(v).abs();
            if v.is_nan() || max.is_nan() {
                f64::NAN
            } else {
                max.max(v)
            }
        }))
    } else {
        None
    }
}

/// Kết quả của hai vectơ cùng độ dài, không có phần tử null.
fn pair(function: Function, a: &[f32], b: &[f32]) -> Option<f32> {
    let len = a.len();
    let x = |i: usize| f64::from(a[i]);
    let y = |i: usize| f64::from(b[i]);
    match function {
        Function::VectorInnerProduct => Some(unrolled(len, |i| x(i) * y(i)) as f32),
        Function::VectorL2Distance => {
            let squares = unrolled(len, |i| {
                let diff = x(i) - y(i);
                diff * diff
            });
            Some(squares.sqrt() as f32)
        }
        _ => {
            if len == 0 {
                return None;
            }
            let dot = unrolled(len, |i| x(i) * y(i));
            let first = unrolled(len, |i| x(i) * x(i));
            let second = unrolled(len, |i| y(i) * y(i));
            let product = (first * second).sqrt();
            (product != 0.0).then(|| (dot / product) as f32)
        }
    }
}

/// Phần tử của các vectơ trong một cột.
struct Vectors<'a> {
    list: &'a ListArray,
    values: &'a Float32Array,
}

impl<'a> Vectors<'a> {
    fn new(array: &'a ArrayRef) -> Self {
        let list = array.as_list::<i32>();
        Self {
            list,
            values: list.values().as_primitive::<Float32Type>(),
        }
    }

    fn range(&self, row: usize) -> Range<usize> {
        let offsets = self.list.value_offsets();
        offsets[row] as usize..offsets[row + 1] as usize
    }

    /// `None` khi vectơ có phần tử null.
    fn get(&self, row: usize) -> Option<&'a [f32]> {
        let values: &'a Float32Array = self.values;
        let range = self.range(row);
        if range.clone().any(|i| values.is_null(i)) {
            return None;
        }
        Some(&values.values()[range])
    }
}

#[derive(Debug)]
struct VectorKernel {
    function: Function,
    data_type: DataType,
}

impl VectorKernel {
    fn normalize(
        &self,
        vectors: &Vectors,
        degrees: &Float32Array,
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let DataType::List(field) = &self.data_type else {
            return Err(EngineError::internal("vector_normalize phải trả ARRAY").into());
        };
        let rows = degrees.len();
        let mut values: Vec<f32> = Vec::new();
        let mut offsets = vec![0i32];
        let mut valid = Vec::with_capacity(rows);
        for row in 0..rows {
            let mut present = false;
            if nulls.is_none_or(|n| n.is_valid(row)) {
                // Bậc sai báo lỗi trước khi xét phần tử
                if norm(&[], degrees.value(row)).is_none() {
                    return Err(KernelError::Row(row));
                }
                if let Some(input) = vectors.get(row) {
                    let length = norm(input, degrees.value(row)).unwrap_or(0.0);
                    // Vectơ rỗng trả lại chính nó, chuẩn bằng 0 thì null
                    if input.is_empty() || length != 0.0 {
                        present = true;
                        values.extend(input.iter().map(|&v| (f64::from(v) / length) as f32));
                    }
                }
            }
            valid.push(present);
            offsets.push(i32::try_from(values.len()).map_err(EngineError::internal)?);
        }
        let list = ListArray::try_new(
            Arc::clone(field),
            OffsetBuffer::new(offsets.into()),
            Arc::new(Float32Array::from(values)),
            Some(NullBuffer::from(valid)),
        )?;
        Ok(Arc::new(list))
    }
}

impl Kernel for VectorKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let [first, second, _] = args else {
            return Err(EngineError::internal("hàm vectơ sai số đối số").into());
        };
        let vectors = Vectors::new(first);
        let valid = |row: usize| nulls.is_none_or(|n| n.is_valid(row));
        let result: Float32Array = match self.function {
            Function::VectorNormalize => {
                let degrees = second.as_primitive::<Float32Type>();
                return self.normalize(&vectors, degrees, nulls);
            }
            Function::VectorNorm => {
                let degrees = second.as_primitive::<Float32Type>();
                let mut results = Vec::with_capacity(degrees.len());
                for row in 0..degrees.len() {
                    if !valid(row) {
                        results.push(None);
                        continue;
                    }
                    if norm(&[], degrees.value(row)).is_none() {
                        return Err(KernelError::Row(row));
                    }
                    let input = vectors.get(row);
                    let length = input.and_then(|v| norm(v, degrees.value(row)));
                    results.push(length.map(|v| v as f32));
                }
                results.into_iter().collect()
            }
            function => {
                let others = Vectors::new(second);
                let rows = first.len();
                let mut results = Vec::with_capacity(rows);
                for row in 0..rows {
                    if !valid(row) {
                        results.push(None);
                        continue;
                    }
                    if vectors.range(row).len() != others.range(row).len() {
                        return Err(KernelError::Row(row));
                    }
                    let both = vectors.get(row).zip(others.get(row));
                    results.push(both.and_then(|(a, b)| pair(function, a, b)));
                }
                results.into_iter().collect()
            }
        };
        Ok(Arc::new(result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Giá trị theo ví dụ trong vectorExpressions.scala của Spark
    #[test]
    fn chuan_va_khoang_cach() {
        let (a, b) = ([1.0f32, 2.0, 3.0], [4.0f32, 5.0, 6.0]);
        assert_eq!(pair(Function::VectorInnerProduct, &a, &b), Some(32.0));
        assert_eq!(
            pair(Function::VectorL2Distance, &a, &b),
            Some(27f64.sqrt() as f32)
        );
        assert_eq!(pair(Function::VectorCosineSimilarity, &[], &[]), None);
        assert_eq!(pair(Function::VectorInnerProduct, &[], &[]), Some(0.0));
        assert_eq!(norm(&[3.0, 4.0], 2.0), Some(5.0));
        assert_eq!(norm(&[3.0, 4.0], 1.0), Some(7.0));
        assert_eq!(norm(&[3.0, -4.0], f32::INFINITY), Some(4.0));
        assert!(norm(&[f32::NAN, 1.0], f32::INFINITY).is_some_and(f64::is_nan));
        assert_eq!(norm(&[1.0], 3.0), None);
    }
}
