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

//! CHAR và VARCHAR theo `CharVarcharCodegenUtils` của Spark.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Int32Type};

use super::string::{data_len, num_chars};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;
use crate::types::MAX_RESULT_BYTES;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let types = call.arg_types();
    let valid = matches!(
        (types.as_slice(), &call.data_type),
        ([DataType::Binary, DataType::Int32], DataType::Binary)
    ) && matches!(call.mode, EvalMode::Legacy | EvalMode::Ansi);
    let function = call.function;
    let raises = match function {
        Function::CharTypeWriteSideCheck | Function::VarcharTypeWriteSideCheck => true,
        Function::ReadSidePadding => false,
        _ => return Err(call.unsupported()),
    };
    if !valid {
        return Err(call.unsupported());
    }
    Ok(call.null_intolerant(raises, CharVarcharKernel(function)))
}

/// Phần giữ lại của chuỗi và số dấu cách thêm vào cuối, None khi vượt độ dài cho phép.
fn apply(function: Function, value: &[u8], limit: usize) -> Option<(&[u8], usize)> {
    let chars = num_chars(value);
    if function == Function::ReadSidePadding {
        return Some((value, limit.saturating_sub(chars)));
    }
    if chars <= limit {
        let spaces = if function == Function::CharTypeWriteSideCheck {
            limit - chars
        } else {
            0
        };
        return Some((value, spaces));
    }
    // Chỉ được bỏ tối đa chừng này dấu cách ở cuối
    let floor = value.len().saturating_sub(chars - limit);
    let mut end = value.len();
    while end > floor && value[end - 1] == b' ' {
        end -= 1;
    }
    let trimmed = &value[..end];
    (num_chars(trimmed) <= limit).then_some((trimmed, 0))
}

#[derive(Debug)]
struct CharVarcharKernel(Function);

impl Kernel for CharVarcharKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args[0].as_binary::<i32>();
        let limits = args[1].as_primitive::<Int32Type>();
        let rows = input.len();
        let mut builder = BinaryBuilder::with_capacity(rows, data_len(input));
        let mut buffer = Vec::new();
        let mut total = 0_usize;
        for row in 0..rows {
            if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                builder.append_null();
                continue;
            }
            let limit = usize::try_from(limits.value(row)).unwrap_or(0);
            let (kept, spaces) =
                apply(self.0, input.value(row), limit).ok_or(KernelError::Row(row))?;
            let length = kept.len().saturating_add(spaces);
            total = total.saturating_add(length);
            if total > MAX_RESULT_BYTES {
                return Err(EngineError::BatchTooLarge.into());
            }
            buffer.clear();
            buffer.extend_from_slice(kept);
            buffer.resize(length, b' ');
            builder.append_value(&buffer);
        }
        Ok(Arc::new(builder.finish()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(function: Function, value: &str, limit: usize) -> Option<String> {
        apply(function, value.as_bytes(), limit).map(|(kept, spaces)| {
            format!("{}{}", String::from_utf8_lossy(kept), " ".repeat(spaces))
        })
    }

    /// Giá trị mong đợi theo `CharVarcharCodegenUtils.java`.
    #[test]
    fn ghi_char_va_varchar_nhu_spark() {
        use Function::{CharTypeWriteSideCheck as Char, VarcharTypeWriteSideCheck as Varchar};
        assert_eq!(text(Char, "ab", 4).as_deref(), Some("ab  "));
        assert_eq!(text(Char, "éé", 3).as_deref(), Some("éé "));
        assert_eq!(text(Char, "abc    ", 4).as_deref(), Some("abc "));
        assert_eq!(text(Char, "abcde", 4), None);
        assert_eq!(text(Varchar, "ab", 4).as_deref(), Some("ab"));
        assert_eq!(text(Varchar, "ab     ", 4).as_deref(), Some("ab  "));
        assert_eq!(text(Varchar, "abcde ", 4), None);
    }

    #[test]
    fn doc_char_chi_dem_them() {
        let pad = Function::ReadSidePadding;
        assert_eq!(text(pad, "ab", 3).as_deref(), Some("ab "));
        assert_eq!(text(pad, "abcd", 3).as_deref(), Some("abcd"));
    }
}
