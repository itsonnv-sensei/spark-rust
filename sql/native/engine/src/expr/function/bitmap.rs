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

//! Hàm bitmap vô hướng theo `BitmapExpressionUtils` của Spark.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Int64Type};

use super::binary_text::binaries;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

const NUM_BYTES: usize = 4 * 1024;
const NUM_BITS: i64 = 8 * NUM_BYTES as i64;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Int64};

    let binary = match (call.function, call.arg_types().as_slice(), &call.data_type) {
        (Function::BitmapBucketNumber | Function::BitmapBitPosition, [Int64], Int64) => false,
        (Function::BitmapCount, [Binary], Int64) => false,
        (Function::BitmapAnd | Function::BitmapOr, [Binary, Binary], Binary) => true,
        (Function::BitmapXor | Function::BitmapAndnot, [Binary, Binary], Binary) => true,
        _ => return Err(call.unsupported()),
    };
    if !matches!(call.mode, EvalMode::Legacy | EvalMode::Ansi) {
        return Err(call.unsupported());
    }
    let kernel = BitmapKernel(call.function);
    // Phép gộp hai bitmap báo lỗi khi đầu vào dài quá
    Ok(call.null_intolerant(binary, kernel))
}

fn bucket_number(value: i64) -> i64 {
    if value > 0 {
        1 + (value - 1) / NUM_BITS
    } else {
        value / NUM_BITS
    }
}

fn bit_position(value: i64) -> i64 {
    if value > 0 {
        (value - 1) % NUM_BITS
    } else {
        value.wrapping_neg() % NUM_BITS
    }
}

/// Kết quả luôn dài 4096 byte, byte thiếu coi là 0. Hai đầu vào không dài quá 4096 byte.
fn combine(function: Function, left: &[u8], right: &[u8], out: &mut Vec<u8>) {
    out.extend((0..NUM_BYTES).map(|i| {
        let a = left.get(i).copied().unwrap_or(0);
        let b = right.get(i).copied().unwrap_or(0);
        match function {
            Function::BitmapAnd => a & b,
            Function::BitmapOr => a | b,
            Function::BitmapXor => a ^ b,
            _ => a & !b,
        }
    }));
}

#[derive(Debug)]
struct BitmapKernel(Function);

impl Kernel for BitmapKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let function = self.0;
        let Some(first) = args.first() else {
            return Err(EngineError::internal("hàm bitmap thiếu đối số").into());
        };
        Ok(match function {
            Function::BitmapBucketNumber | Function::BitmapBitPosition => {
                let values = first.as_primitive::<Int64Type>();
                let apply = if function == Function::BitmapBucketNumber {
                    bucket_number
                } else {
                    bit_position
                };
                Arc::new(values.unary::<_, Int64Type>(apply))
            }
            Function::BitmapCount => {
                let input = first.as_binary::<i32>();
                let counts: Int64Array = (0..input.len())
                    .map(|row| {
                        let bits = input.value(row).iter().map(|b| i64::from(b.count_ones()));
                        Some(bits.sum::<i64>())
                    })
                    .collect();
                Arc::new(counts)
            }
            _ => {
                let [left, right] = args else {
                    return Err(EngineError::internal("phép gộp bitmap cần hai đối số").into());
                };
                let (left, right) = (left.as_binary::<i32>(), right.as_binary::<i32>());
                binaries(left.len(), nulls, |row, out| {
                    let (a, b) = (left.value(row), right.value(row));
                    if a.len() > NUM_BYTES || b.len() > NUM_BYTES {
                        return Err(KernelError::Row(row));
                    }
                    combine(function, a, b, out);
                    Ok(())
                })?
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Giá trị theo ví dụ trong bitmapExpressions.scala của Spark
    #[test]
    fn vi_tri_va_phep_gop() {
        assert_eq!(bucket_number(123), 1);
        assert_eq!(bucket_number(0), 0);
        assert_eq!(bit_position(1), 0);
        assert_eq!(bit_position(123), 122);
        assert_eq!(bit_position(i64::MIN), 0);

        let first = |function, a: &[u8], b: &[u8]| {
            let mut out = Vec::new();
            combine(function, a, b, &mut out);
            assert_eq!(out.len(), NUM_BYTES);
            out[0]
        };
        assert_eq!(first(Function::BitmapAnd, b"\xf0", b"\x70"), 0x70);
        assert_eq!(first(Function::BitmapOr, b"\x10", b"\x20"), 0x30);
        assert_eq!(first(Function::BitmapXor, b"\xf0", b"\x70"), 0x80);
        assert_eq!(first(Function::BitmapAndnot, b"\xf0", b"\x70"), 0x80);
    }
}
