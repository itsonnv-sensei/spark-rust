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

//! Bước cuối của `schema_of_variant_agg`: vùng đệm thành chuỗi kiểu như `printSchema`.

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::DataType;

use super::encoding::strings;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::variant::schema::print_schema;
use crate::expr::variant::schema_json::read_schema;
use crate::expr::ExprRef;
use crate::proto::EvalMode;

#[derive(Debug)]
struct SchemaText;

impl Kernel for SchemaText {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .and_then(|arg| arg.as_binary_opt::<i32>())
            .ok_or_else(|| EngineError::internal("thiếu vùng đệm của schema_of_variant_agg"))?;
        strings(input.len(), nulls, |row, out| {
            // Vùng đệm Rust không đọc được thì JVM in cả batch
            let schema = read_schema(input.value(row)).ok_or(KernelError::Host)?;
            let mut text = String::new();
            print_schema(&schema, &mut text);
            out.extend_from_slice(text.as_bytes());
            Ok(true)
        })
    }
}

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let binary = DataType::Binary;
    if call.arg_types() != [&binary] || call.data_type != binary || call.mode != EvalMode::Legacy {
        return Err(call.unsupported());
    }
    Ok(call.null_intolerant(true, SchemaText))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::BinaryArray;

    use super::*;

    // Ví dụ của schema_of_variant_agg: các khoá gộp thành một OBJECT
    #[test]
    fn in_nhu_spark() {
        let json = concat!(
            r#"{"type":"struct","fields":["#,
            r#"{"name":"a","type":"long","nullable":true,"metadata":{}}]}"#
        );
        let input: ArrayRef = Arc::new(BinaryArray::from(vec![json.as_bytes(), br#""void""#]));
        let result = SchemaText.evaluate(&[input], None).unwrap();
        let result = result.as_binary::<i32>();
        assert_eq!(result.value(0), b"OBJECT<a: BIGINT>");
        assert_eq!(result.value(1), b"VOID");
    }
}
