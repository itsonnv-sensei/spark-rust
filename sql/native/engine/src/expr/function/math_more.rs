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

//! `gcd` và `lcm` theo `MathUtils` của Spark.

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Int64Array};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::{DataType, Int64Type};

use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let ansi = match call.mode {
        EvalMode::Ansi => true,
        EvalMode::Legacy => false,
        _ => return Err(call.unsupported()),
    };
    let integral = |t: &&DataType| {
        matches!(
            t,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        )
    };
    let types = call.arg_types();
    if types.len() != 2 || !types.iter().all(integral) || call.data_type != DataType::Int64 {
        return Err(call.unsupported());
    }
    let kernel = NumberTheory {
        lcm: call.function == Function::Lcm,
        ansi,
    };
    Ok(call.null_intolerant(ansi, kernel))
}

/// Ước chung lớn nhất, `None` khi kết quả là 2^63.
fn gcd(a: i64, b: i64) -> Option<i64> {
    let (mut x, mut y) = (a, b);
    while y != 0 {
        // Java cho MIN % -1 bằng 0
        (x, y) = (y, x.wrapping_rem(y));
    }
    x.checked_abs()
}

/// Bội chung nhỏ nhất, `None` khi vượt BIGINT.
fn lcm(a: i64, b: i64) -> Option<i64> {
    if a == 0 || b == 0 {
        return Some(0);
    }
    let divisor = gcd(a, b)?;
    a.checked_div(divisor)?
        .checked_abs()?
        .checked_mul(b.checked_abs()?)
}

#[derive(Debug)]
struct NumberTheory {
    lcm: bool,
    ansi: bool,
}

impl Kernel for NumberTheory {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let [left, right] = args else {
            return Err(EngineError::internal("gcd và lcm cần hai đối số").into());
        };
        let left = cast(left, &DataType::Int64)?;
        let right = cast(right, &DataType::Int64)?;
        let left = left.as_primitive::<Int64Type>();
        let right = right.as_primitive::<Int64Type>();
        let mut values = Vec::with_capacity(left.len());
        for row in 0..left.len() {
            if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                values.push(None);
                continue;
            }
            let (a, b) = (left.value(row), right.value(row));
            let result = if self.lcm { lcm(a, b) } else { gcd(a, b) };
            if result.is_none() && self.ansi {
                return Err(KernelError::Row(row));
            }
            values.push(result);
        }
        Ok(Arc::new(Int64Array::from(values)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Giá trị theo ví dụ của Gcd, Lcm và chú thích trong MathUtils.scala
    #[test]
    fn gcd_va_lcm() {
        assert_eq!(gcd(-24, 36), Some(12));
        assert_eq!(gcd(0, 0), Some(0));
        assert_eq!(gcd(i64::MIN, -1), Some(1));
        assert_eq!(gcd(i64::MIN, 0), None);
        assert_eq!(lcm(-4, 6), Some(12));
        assert_eq!(lcm(0, 5), Some(0));
        assert_eq!(lcm(i64::MIN, i64::MIN), None);
        assert_eq!(lcm(i64::MAX, 2), None);
    }
}
