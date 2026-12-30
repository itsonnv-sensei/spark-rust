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

//! `MaxMinByK.eval`: lấy kết quả của `max_by`, `min_by` k giá trị từ ba cột đệm.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, ListArray, UInt32Array};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::take;
use arrow::datatypes::{DataType, FieldRef};

use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::keys::KeyEncoder;
use crate::expr::ExprRef;

fn corrupt() -> EngineError {
    EngineError::internal("vùng đệm của max_by, min_by không đúng định dạng")
}

#[derive(Debug)]
struct TopByResult {
    field: FieldRef,
    encoder: KeyEncoder,
    /// true là `min_by`, sắp tăng dần.
    reverse: bool,
}

impl Kernel for TopByResult {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let [values, orderings, heaps] = args else {
            return Err(corrupt().into());
        };
        let values = values.as_list_opt::<i32>().ok_or_else(corrupt)?;
        let orderings = orderings.as_list_opt::<i32>().ok_or_else(corrupt)?;
        let heaps = heaps.as_binary_opt::<i32>().ok_or_else(corrupt)?;
        let keys = self.encoder.encode(orderings.values())?;
        let mut indices = Vec::new();
        let mut offsets = vec![0_i32];
        let mut valid = Vec::with_capacity(heaps.len());
        for row in 0..heaps.len() {
            let size = if nulls.is_some_and(|n| n.is_null(row)) {
                0
            } else {
                let bytes = heaps.value(row).get(..4);
                let bytes = bytes.and_then(|b| <[u8; 4]>::try_from(b).ok());
                let size = i32::from_le_bytes(bytes.ok_or_else(corrupt)?);
                usize::try_from(size).map_err(|_| corrupt())?
            };
            if size > values.value_length(row) as usize
                || size > orderings.value_length(row) as usize
            {
                return Err(corrupt().into());
            }
            let value_start = values.value_offsets()[row] as usize;
            let ordering_start = orderings.value_offsets()[row] as usize;
            // Sắp ổn định từ thứ tự ô như `sortWith`
            let mut order: Vec<usize> = (0..size).collect();
            order.sort_by(|&a, &b| {
                let (a, b) = (keys.row(ordering_start + a), keys.row(ordering_start + b));
                if self.reverse {
                    a.cmp(&b)
                } else {
                    b.cmp(&a)
                }
            });
            for slot in order {
                let index = u32::try_from(value_start + slot).map_err(|_| corrupt())?;
                indices.push(index);
            }
            offsets.push(i32::try_from(indices.len()).map_err(|_| EngineError::BatchTooLarge)?);
            valid.push(size > 0);
        }
        let items = take(values.values().as_ref(), &UInt32Array::from(indices), None)?;
        Ok(Arc::new(ListArray::try_new(
            Arc::clone(&self.field),
            OffsetBuffer::new(offsets.into()),
            items,
            Some(NullBuffer::from(valid)),
        )?))
    }
}

/// `count` bằng 1 là `min_by`.
pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let (field, ordering) = match (call.arg_types().as_slice(), &call.data_type) {
        (
            [DataType::List(values), DataType::List(orderings), DataType::Binary],
            DataType::List(field),
        ) if values.data_type() == field.data_type() => {
            (Arc::clone(field), orderings.data_type().clone())
        }
        _ => return Err(call.unsupported()),
    };
    let kernel = TopByResult {
        field,
        encoder: KeyEncoder::new(&ordering)?,
        reverse: call.count == 1,
    };
    Ok(call.null_intolerant(false, kernel))
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, Int32Array};
    use arrow::datatypes::Int32Type;

    use super::*;
    use crate::types::list_type;

    fn list(items: Vec<Option<i32>>) -> ArrayRef {
        let DataType::List(field) = list_type(DataType::Int32) else {
            unreachable!()
        };
        let offsets = OffsetBuffer::from_lengths([items.len()]);
        let values = Arc::new(Int32Array::from(items));
        Arc::new(ListArray::try_new(field, offsets, values, None).unwrap())
    }

    fn run(size: i32, reverse: bool) -> ArrayRef {
        let DataType::List(field) = list_type(DataType::Int32) else {
            unreachable!()
        };
        let kernel = TopByResult {
            field,
            encoder: KeyEncoder::new(&DataType::Int32).unwrap(),
            reverse,
        };
        let mut heap = size.to_le_bytes().to_vec();
        heap.resize(16, 0);
        let args: Vec<ArrayRef> = vec![
            list(vec![Some(1), Some(2), None]),
            list(vec![Some(10), Some(50), None]),
            Arc::new(BinaryArray::from_iter_values([heap])),
        ];
        kernel.evaluate(&args, None).unwrap()
    }

    // MaxMinByK.eval: max_by giảm dần theo khoá, min_by tăng dần, heap rỗng trả null.
    #[test]
    fn sap_theo_khoa() {
        for (reverse, expected) in [(false, [2, 1]), (true, [1, 2])] {
            let result = run(2, reverse);
            let items = result.as_list::<i32>().value(0);
            assert_eq!(
                items.as_primitive::<Int32Type>().values(),
                &expected.to_vec()
            );
        }
        assert!(run(0, false).is_null(0));
    }
}
