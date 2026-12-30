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

//! `trim_array` theo `TrimArray` trong `collectionOperations.scala`.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, Int32Type};

use super::array::{build, element, Input, Picker};
use super::{Call, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let valid = match call.arg_types().as_slice() {
        [list, DataType::Int32] => element(list).is_some() && **list == call.data_type,
        _ => false,
    };
    if !valid {
        return Err(call.unsupported());
    }
    // Số phần tử cần bỏ ngoài khoảng thì Spark báo lỗi ở mọi chế độ
    Ok(build(call, 2, true, trim_array))
}

/// Số phần tử giữ lại, None khi Spark báo lỗi.
fn kept(length: usize, trimmed: i32) -> Option<usize> {
    length.checked_sub(usize::try_from(trimmed).ok()?)
}

fn trim_array(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let lists = input.list(0)?;
    let data_type = input.args[0].array.data_type();
    let item = element(data_type)
        .ok_or_else(|| EngineError::internal("đối số của trim_array không phải ARRAY"))?;
    let counts = &input.args[1];
    let trimmed = counts.array.as_primitive::<Int32Type>();
    let mut picker = Picker::new(vec![Arc::clone(lists.values())], item);
    for row in 0..input.rows {
        let valid = input.valid(row);
        if valid {
            let range = lists.range(row);
            let length =
                kept(range.len(), trimmed.value(counts.at(row))).ok_or(KernelError::Row(row))?;
            for index in range.start..range.start + length {
                picker.push(0, index)?;
            }
        }
        picker.end_row(valid);
    }
    Ok(picker.finish(data_type)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Ví dụ và điều kiện lỗi của TrimArray
    #[test]
    fn so_phan_tu_giu_lai() {
        assert_eq!(kept(5, 2), Some(3));
        assert_eq!(kept(3, 0), Some(3));
        assert_eq!(kept(3, 3), Some(0));
        assert_eq!(kept(3, 4), None);
        assert_eq!(kept(3, -1), None);
    }
}
