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

//! `bit_count`, `bit_get` và các hàm số cho kết quả giống Java từng bit.

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Float64Array, Int32Array, Int64Array, Int8Array};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::{DataType, Float64Type, Int32Type, Int64Type};

use super::{Call, Kernel, KernelError};
use crate::error::Result;
use crate::expr::position::{java_log, java_log10};
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

/// Hằng số mà `Math.toDegrees` và `Math.toRadians` của Java dùng.
const RADIANS_TO_DEGREES: f64 = 57.295_779_513_082_32;
const DEGREES_TO_RADIANS: f64 = 0.017_453_292_519_943_295;

#[derive(Debug)]
enum BitsKernel {
    Count,
    /// Số bit của kiểu đích.
    Get(i32),
    Factorial,
    /// Hàm DOUBLE không bao giờ cho null.
    Total(fn(f64) -> f64),
    /// Logarit: đối số không lớn hơn 0 cho null.
    Log(fn(f64) -> f64),
}

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Boolean, Float64, Int16, Int32, Int64, Int8};

    if !matches!(call.mode, EvalMode::Legacy | EvalMode::Ansi) {
        return Err(call.unsupported());
    }
    let (kernel, result, raises) = match (call.function, call.arg_types().as_slice()) {
        (Function::BitCount, [Boolean | Int8 | Int16 | Int32 | Int64]) => {
            (BitsKernel::Count, Int32, false)
        }
        (Function::BitGet, [target @ (Int8 | Int16 | Int32 | Int64), Int32]) => {
            let size = match target {
                Int8 => 8,
                Int16 => 16,
                Int32 => 32,
                _ => 64,
            };
            (BitsKernel::Get(size), Int8, true)
        }
        (Function::Factorial, [Int32]) => (BitsKernel::Factorial, Int64, false),
        (Function::Rint, [Float64]) => (BitsKernel::Total(f64::round_ties_even), Float64, false),
        (Function::Degrees, [Float64]) => (BitsKernel::Total(to_degrees), Float64, false),
        (Function::Radians, [Float64]) => (BitsKernel::Total(to_radians), Float64, false),
        (Function::Ln, [Float64]) => (BitsKernel::Log(java_log), Float64, false),
        (Function::Log2, [Float64]) => (BitsKernel::Log(log2), Float64, false),
        (Function::Log10, [Float64]) => (BitsKernel::Log(java_log10), Float64, false),
        _ => return Err(call.unsupported()),
    };
    if call.data_type != result {
        return Err(call.unsupported());
    }
    Ok(call.null_intolerant(raises, kernel))
}

fn to_degrees(radians: f64) -> f64 {
    radians * RADIANS_TO_DEGREES
}

fn to_radians(degrees: f64) -> f64 {
    degrees * DEGREES_TO_RADIANS
}

/// Như Spark: `StrictMath.log(x) / StrictMath.log(2)`.
fn log2(x: f64) -> f64 {
    java_log(x) / java_log(2.0)
}

/// Từ 21 trở lên tràn BIGINT nên Spark cho null.
fn factorial(n: i32) -> Option<i64> {
    (0..=20).contains(&n).then(|| (1..=i64::from(n)).product())
}

impl Kernel for BitsKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        match *self {
            Self::Count => {
                // Số âm được mở rộng dấu thành 64 bit như Long.bitCount.
                let values = cast(&args[0], &DataType::Int64)?;
                let values = values.as_primitive::<Int64Type>();
                let counts: Int32Array = values.unary(|v| v.count_ones() as i32);
                Ok(Arc::new(counts))
            }
            Self::Get(size) => {
                let targets = cast(&args[0], &DataType::Int64)?;
                let targets = targets.as_primitive::<Int64Type>();
                let positions = args[1].as_primitive::<Int32Type>();
                let bits = (0..targets.len())
                    .map(|row| {
                        if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                            return Ok(None);
                        }
                        let position = positions.value(row);
                        if !(0..size).contains(&position) {
                            return Err(KernelError::Row(row));
                        }
                        Ok(Some(((targets.value(row) >> position) & 1) as i8))
                    })
                    .collect::<std::result::Result<Int8Array, KernelError>>()?;
                Ok(Arc::new(bits))
            }
            Self::Factorial => {
                let values = args[0].as_primitive::<Int32Type>();
                let result: Int64Array = values.iter().map(|v| v.and_then(factorial)).collect();
                Ok(Arc::new(result))
            }
            Self::Total(op) => {
                let values = args[0].as_primitive::<Float64Type>();
                let result: Float64Array = values.unary(op);
                Ok(Arc::new(result))
            }
            Self::Log(op) => {
                let values = args[0].as_primitive::<Float64Type>();
                let result: Float64Array = values
                    .iter()
                    // NaN không thoả x <= 0 nên vẫn đi vào hàm, như Java.
                    .map(|v| v.and_then(|x| if x <= 0.0 { None } else { Some(op(x)) }))
                    .collect();
                Ok(Arc::new(result))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, BooleanArray};
    use arrow::datatypes::Int8Type;

    use super::super::calendar::run_function;
    use super::*;
    use crate::error::EngineError;
    use crate::proto::PrimitiveType;

    fn ints(values: Vec<i32>) -> ArrayRef {
        Arc::new(Int32Array::from(values))
    }

    fn doubles(values: Vec<Option<f64>>) -> ArrayRef {
        Arc::new(Float64Array::from(values))
    }

    fn call(function: Function, columns: Vec<ArrayRef>, result: PrimitiveType) -> ArrayRef {
        run_function(function, columns, result, vec![]).unwrap()
    }

    #[test]
    fn dem_bit_ca_so_am_va_boolean() {
        let bytes: ArrayRef = Arc::new(Int8Array::from(vec![0, -1, 7]));
        let result = call(Function::BitCount, vec![bytes], PrimitiveType::Int);
        assert_eq!(result.as_primitive::<Int32Type>().values(), &[0, 64, 3]);
        let flags: ArrayRef = Arc::new(BooleanArray::from(vec![true, false]));
        let result = call(Function::BitCount, vec![flags], PrimitiveType::Int);
        assert_eq!(result.as_primitive::<Int32Type>().values(), &[1, 0]);
    }

    #[test]
    fn lay_bit_va_bao_loi_vi_tri() {
        let input = vec![ints(vec![11, 11, -1]), ints(vec![0, 2, 31])];
        let result = call(Function::BitGet, input, PrimitiveType::Byte);
        assert_eq!(result.as_primitive::<Int8Type>().values(), &[1, 0, 1]);
        for position in [-1, 32] {
            let input = vec![ints(vec![1, 1]), ints(vec![0, position])];
            let error = run_function(Function::BitGet, input, PrimitiveType::Byte, vec![]);
            assert!(matches!(error, Err(EngineError::Row(e)) if e.row == 1));
        }
    }

    #[test]
    fn giai_thua_ngoai_mien_la_null() {
        let result = call(
            Function::Factorial,
            vec![ints(vec![-1, 0, 5, 20, 21])],
            PrimitiveType::Long,
        );
        assert_eq!(
            result.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![
                None,
                Some(1),
                Some(120),
                Some(2_432_902_008_176_640_000),
                None
            ])
        );
    }

    #[test]
    fn lam_tron_chan_va_doi_goc() {
        let input = vec![doubles(vec![Some(2.5), Some(-0.4), Some(12.3456)])];
        let result = call(Function::Rint, input, PrimitiveType::Double);
        let values = result.as_primitive::<Float64Type>().values();
        assert_eq!(values[0].to_bits(), 2.0f64.to_bits());
        assert_eq!(values[1].to_bits(), (-0.0f64).to_bits());
        assert_eq!(values[2], 12.0);
        let input = vec![doubles(vec![Some(std::f64::consts::PI)])];
        let result = call(Function::Degrees, input, PrimitiveType::Double);
        assert_eq!(result.as_primitive::<Float64Type>().value(0), 180.0);
        let input = vec![doubles(vec![Some(180.0)])];
        let result = call(Function::Radians, input, PrimitiveType::Double);
        assert_eq!(
            result.as_primitive::<Float64Type>().value(0),
            std::f64::consts::PI
        );
    }

    #[test]
    fn logarit_cua_so_khong_duong_la_null() {
        let input = vec![doubles(vec![Some(0.0), Some(-1.0), None, Some(1.0)])];
        let result = call(Function::Ln, input, PrimitiveType::Double);
        assert_eq!(result.null_count(), 3);
        assert_eq!(result.as_primitive::<Float64Type>().value(3), 0.0);
        let input = vec![doubles(vec![Some(8.0), Some(f64::INFINITY)])];
        let result = call(Function::Log2, input, PrimitiveType::Double);
        let values = result.as_primitive::<Float64Type>().values();
        assert_eq!(values, &[3.0, f64::INFINITY]);
        let input = vec![doubles(vec![Some(1000.0), Some(f64::NAN)])];
        let result = call(Function::Log10, input, PrimitiveType::Double);
        let values = result.as_primitive::<Float64Type>().values();
        assert_eq!(values[0], 3.0);
        assert!(values[1].is_nan());
    }
}
