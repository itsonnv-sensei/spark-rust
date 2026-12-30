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

//! `bitmap_construct_agg`, `bitmap_or_agg`, `bitmap_and_agg` và `bitmap_xor_agg`.

use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder};
use arrow::datatypes::{DataType, Int64Type};

use super::accumulator::{unsupported, Accumulator, Built};
use super::AggregateCall;
use crate::error::{EngineError, Result, RowError};
use crate::proto::aggregate_call::Function;

/// `BitmapExpressionUtils.NUM_BYTES`.
const BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Operation {
    Or,
    And,
    Xor,
}

struct Bitmaps {
    operation: Operation,
    /// Đầu vào là số nguyên, vị trí bit tính theo `bitmap_bit_position`.
    construct: bool,
    groups: Vec<Vec<u8>>,
}

/// `bitmapBitPosition` của Spark, kết quả luôn nằm trong bitmap.
fn position(value: i64) -> usize {
    let bits = 8 * BYTES as i64;
    let position = if value > 0 {
        (value - 1) % bits
    } else {
        value.wrapping_neg() % bits
    };
    position as usize
}

/// Gộp như `bitmapMerge`, `bitmapXorMerge` và `bitmapAndMerge`.
fn combine(operation: Operation, target: &mut [u8], input: &[u8]) {
    let pairs = target.iter_mut().zip(input);
    match operation {
        Operation::Or => pairs.for_each(|(a, b)| *a |= b),
        Operation::Xor => pairs.for_each(|(a, b)| *a ^= b),
        Operation::And => {
            pairs.for_each(|(a, b)| *a &= b);
            // Phần đầu vào không có được coi là bit 0
            if input.len() < target.len() {
                target[input.len()..].fill(0);
            }
        }
    }
}

pub(super) fn bitmap(call: &AggregateCall) -> Result<Built> {
    let (operation, construct) = match call.function {
        Function::BitmapConstruct => (Operation::Or, !call.merge),
        Function::BitmapOr => (Operation::Or, false),
        Function::BitmapAnd => (Operation::And, false),
        Function::BitmapXor => (Operation::Xor, false),
        other => {
            return Err(EngineError::internal(format!(
                "hàm {other:?} không phải hàm bitmap"
            )))
        }
    };
    let [arg] = call.args.as_slice() else {
        return Err(EngineError::internal("hàm bitmap cần một đối số"));
    };
    let expected = if construct {
        DataType::Int64
    } else {
        DataType::Binary
    };
    if arg.data_type() != &expected {
        return Err(unsupported(arg.data_type()));
    }
    let buffer = Bitmaps {
        operation,
        construct,
        groups: Vec::new(),
    };
    Ok((Box::new(buffer), vec![DataType::Binary]))
}

impl Accumulator for Bitmaps {
    fn resize(&mut self, groups: usize) {
        let initial = if self.operation == Operation::And {
            0xff
        } else {
            0
        };
        self.groups.resize_with(groups, || vec![initial; BYTES]);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let arg = args
            .first()
            .ok_or_else(|| EngineError::internal("hàm gộp thiếu đối số"))?;
        let valid = (0..rows).filter(|&row| arg.is_valid(row));
        if self.construct {
            let values = arg
                .as_primitive_opt::<Int64Type>()
                .ok_or_else(|| unsupported(arg.data_type()))?;
            for row in valid {
                let bit = position(values.value(row));
                let group = ids.map_or(0, |ids| ids[row]);
                self.groups[group][bit / 8] |= 1 << (bit % 8);
            }
        } else {
            let values = arg
                .as_binary_opt::<i32>()
                .ok_or_else(|| unsupported(arg.data_type()))?;
            for row in valid {
                let group = ids.map_or(0, |ids| ids[row]);
                combine(self.operation, &mut self.groups[group], values.value(row));
            }
        }
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let groups = take(&mut self.groups);
        if groups.len().saturating_mul(BYTES) > i32::MAX as usize {
            return Err(EngineError::BatchTooLarge);
        }
        let mut builder = BinaryBuilder::new();
        for bitmap in groups {
            builder.append_value(&bitmap);
        }
        Ok(vec![Arc::new(builder.finish())])
    }

    fn size(&self) -> usize {
        self.groups.capacity() * size_of::<Vec<u8>>() + self.groups.len() * BYTES
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Công thức của bitmapBitPosition trong BitmapExpressionUtils.java.
    #[test]
    fn vi_tri_bit_nhu_spark() {
        assert_eq!(position(1), 0);
        assert_eq!(position(123), 122);
        assert_eq!(position(0), 0);
        assert_eq!(position(-5), 5);
        assert_eq!(position(32769), 0);
        assert_eq!(position(i64::MIN), 0);
    }

    // Ví dụ trong ExpressionDescription của BitmapAndAgg và BitmapXorAgg.
    #[test]
    fn gop_nhu_spark() {
        let mut and = vec![0xff; 4];
        for input in [[0xf0], [0x70], [0x30]] {
            combine(Operation::And, &mut and, &input);
        }
        assert_eq!(and, vec![0x30, 0, 0, 0]);
        let mut xor = vec![0; 2];
        for input in [[0x10], [0x30], [0x40]] {
            combine(Operation::Xor, &mut xor, &input);
        }
        assert_eq!(xor, vec![0x60, 0]);
    }
}
