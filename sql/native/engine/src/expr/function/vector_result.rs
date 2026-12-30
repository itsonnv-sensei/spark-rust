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

//! Kết quả của `vector_sum`, `vector_avg`: byte của vùng đệm đổi thành mảng FLOAT hoặc DOUBLE.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Float32Array, Float64Array, ListArray};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::DataType;

use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;

#[derive(Debug)]
struct VectorResult {
    data_type: DataType,
}

impl Kernel for VectorResult {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        _nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("kết quả vector thiếu đối số"))?
            .as_binary::<i32>();
        let DataType::List(field) = &self.data_type else {
            return Err(EngineError::internal("kết quả vector phải là mảng").into());
        };
        let double = *field.data_type() == DataType::Float64;
        let width = if double { 8 } else { 4 };
        let bytes: Vec<&[u8]> = (0..input.len())
            .map(|row| {
                if input.is_null(row) {
                    &[][..]
                } else {
                    input.value(row)
                }
            })
            .collect();
        let offsets = OffsetBuffer::from_lengths(bytes.iter().map(|value| value.len() / width));
        let values: ArrayRef = if double {
            let chunks = bytes.iter().flat_map(|value| value.as_chunks::<8>().0);
            let values: Vec<f64> = chunks.map(|chunk| f64::from_le_bytes(*chunk)).collect();
            Arc::new(Float64Array::from(values))
        } else {
            let chunks = bytes.iter().flat_map(|value| value.as_chunks::<4>().0);
            let values: Vec<f32> = chunks.map(|chunk| f32::from_le_bytes(*chunk)).collect();
            Arc::new(Float32Array::from(values))
        };
        let list = ListArray::try_new(Arc::clone(field), offsets, values, None)?;
        Ok(Arc::new(list))
    }
}

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let supported = call.arg_types().as_slice() == [&DataType::Binary]
        && matches!(
            &call.data_type,
            DataType::List(field)
                if matches!(field.data_type(), DataType::Float32 | DataType::Float64)
        );
    if !supported {
        return Err(call.unsupported());
    }
    let data_type = call.data_type.clone();
    Ok(call.null_intolerant(false, VectorResult { data_type }))
}

#[cfg(test)]
mod tests {
    use arrow::array::BinaryArray;
    use arrow::datatypes::Float32Type;

    use super::*;
    use crate::types::list_type;

    // VectorAggregateKernel.toArrayData: mỗi 4 byte little-endian là một FLOAT
    #[test]
    fn byte_thanh_mang() {
        let bytes: Vec<u8> = [1.5_f32, -0.0]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        let input: ArrayRef = Arc::new(BinaryArray::from(vec![Some(bytes.as_slice()), None]));
        let kernel = VectorResult {
            data_type: list_type(DataType::Float32),
        };
        let result = kernel.evaluate(&[input], None).unwrap();
        let first = result.as_list::<i32>().value(0);
        let values = first.as_primitive::<Float32Type>().values();
        assert_eq!(values[0], 1.5);
        assert_eq!(values[1].to_bits(), (-0.0_f32).to_bits());
    }
}
