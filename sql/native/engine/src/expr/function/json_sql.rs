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

//! `json_typeof` và `json_array` theo `JsonExpressionUtils.java` và `jsonExpressions.scala`.

use std::io::Write as _;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Int16Type, Int32Type, Int64Type, Int8Type};

use super::encoding::{java_text, strings};
use super::json::{decode, Parser, Token};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::{ExprRef, SparkExpr};
use crate::proto::scalar_function::Function;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Boolean, Int16, Int32, Int64, Int8};

    let types = call.arg_types();
    match call.function {
        Function::JsonTypeof if types.as_slice() == [&Binary] && call.data_type == Binary => {
            Ok(call.null_intolerant(false, TypeofKernel))
        }
        Function::JsonArray
            if call.data_type == Binary
                && types
                    .iter()
                    .all(|t| matches!(**t, Boolean | Int8 | Int16 | Int32 | Int64 | Binary)) =>
        {
            Ok(Arc::new(JsonArrayExpr {
                can_raise: call.args.iter().any(|arg| arg.can_raise()),
                // count bằng 1 là NULL ON NULL
                keep_nulls: call.count == 1,
                args: call.args,
            }))
        }
        _ => Err(call.unsupported()),
    }
}

/// Loại của giá trị JSON duy nhất trong chuỗi, None khi chuỗi rỗng hoặc sai.
fn json_type(input: &[u16]) -> Option<&'static str> {
    let mut parser = Parser::new(input);
    let name = match parser.next().ok()?? {
        Token::StartObject => "object",
        Token::StartArray => "array",
        Token::Text => "string",
        Token::Int | Token::Float => "number",
        Token::True | Token::False => "boolean",
        Token::Null => "null",
        Token::EndObject | Token::EndArray | Token::Name => return None,
    };
    parser.skip_children().ok()?;
    parser.only_space().then_some(name)
}

#[derive(Debug)]
struct TypeofKernel;

impl Kernel for TypeofKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args[0].as_binary::<i32>();
        let mut units = Vec::new();
        strings(input.len(), nulls, |row, out| {
            decode(input.value(row), &mut units);
            let name = json_type(&units);
            if let Some(name) = name {
                out.extend_from_slice(name.as_bytes());
            }
            Ok(name.is_some())
        })
    }
}

/// Chuỗi JSON của Jackson: chỉ thoát ký tự điều khiển, nháy kép và gạch chéo ngược.
fn write_string(out: &mut Vec<u8>, text: &[u8]) -> std::io::Result<()> {
    out.push(b'"');
    for &byte in text {
        match byte {
            0x08 => out.extend_from_slice(b"\\b"),
            0x09 => out.extend_from_slice(b"\\t"),
            0x0A => out.extend_from_slice(b"\\n"),
            0x0C => out.extend_from_slice(b"\\f"),
            0x0D => out.extend_from_slice(b"\\r"),
            b'"' | b'\\' => out.extend_from_slice(&[b'\\', byte]),
            0..=0x1F => write!(out, "\\u{byte:04X}")?,
            _ => out.push(byte),
        }
    }
    out.push(b'"');
    Ok(())
}

/// Ghi một phần tử khác null của mảng.
fn write_element(out: &mut Vec<u8>, array: &ArrayRef, row: usize) -> Result<()> {
    let written = match array.data_type() {
        DataType::Boolean => write!(out, "{}", array.as_boolean().value(row)),
        DataType::Int8 => write!(out, "{}", array.as_primitive::<Int8Type>().value(row)),
        DataType::Int16 => write!(out, "{}", array.as_primitive::<Int16Type>().value(row)),
        DataType::Int32 => write!(out, "{}", array.as_primitive::<Int32Type>().value(row)),
        DataType::Int64 => write!(out, "{}", array.as_primitive::<Int64Type>().value(row)),
        DataType::Binary => {
            let text = java_text(array.as_binary::<i32>().value(row));
            write_string(out, text.as_bytes())
        }
        other => {
            return Err(EngineError::internal(format!(
                "json_array không ghi được kiểu {other}"
            )))
        }
    };
    written.map_err(EngineError::internal)
}

fn write_array(out: &mut Vec<u8>, arrays: &[ArrayRef], row: usize, keep_nulls: bool) -> Result<()> {
    out.push(b'[');
    let mut first = true;
    for array in arrays {
        let null = array.is_null(row);
        if null && !keep_nulls {
            continue;
        }
        if !first {
            out.push(b',');
        }
        first = false;
        if null {
            out.extend_from_slice(b"null");
        } else {
            write_element(out, array, row)?;
        }
    }
    out.push(b']');
    Ok(())
}

/// JSON_ARRAY không bao giờ trả null, đối số null bị bỏ hoặc ghi thành `null`.
#[derive(Debug)]
struct JsonArrayExpr {
    args: Vec<ExprRef>,
    keep_nulls: bool,
    can_raise: bool,
}

impl SparkExpr for JsonArrayExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Binary
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let arrays = self
            .args
            .iter()
            .map(|arg| arg.evaluate(batch))
            .collect::<Result<Vec<_>>>()?;
        strings(batch.num_rows(), None, |row, out| {
            write_array(out, &arrays, row, self.keep_nulls)?;
            Ok(true)
        })
        .map_err(|error| error.unexpected("json_array"))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, BooleanArray, Int32Array};

    use super::*;

    fn kind(json: &str) -> Option<&'static str> {
        let units: Vec<u16> = json.encode_utf16().collect();
        json_type(&units)
    }

    // Theo JsonExpressionUtils.jsonTypeof
    #[test]
    fn loai_cua_gia_tri_json() {
        assert_eq!(kind(r#"{"a":[1]}"#), Some("object"));
        assert_eq!(kind(" [1, 2] "), Some("array"));
        assert_eq!(kind("\"a\""), Some("string"));
        assert_eq!(kind("1.5e3"), Some("number"));
        assert_eq!(kind("false"), Some("boolean"));
        assert_eq!(kind("null"), Some("null"));
        assert_eq!(kind("123 true"), None);
        assert_eq!(kind("[1,"), None);
        assert_eq!(kind("{} x"), None);
        assert_eq!(kind(""), None);
    }

    // Theo ví dụ của JsonArray
    #[test]
    fn mang_json_bo_hoac_giu_null() {
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![None::<i32>])),
            Arc::new(BinaryArray::from(vec![b"x\"\n\x01".as_ref()])),
            Arc::new(BooleanArray::from(vec![true])),
        ];
        let write = |arrays: &[ArrayRef], keep| {
            let mut out = Vec::new();
            write_array(&mut out, arrays, 0, keep).unwrap();
            String::from_utf8(out).unwrap()
        };
        assert_eq!(write(&arrays, false), r#"[1,"x\"\n\u0001",true]"#);
        assert_eq!(write(&arrays, true), r#"[1,null,"x\"\n\u0001",true]"#);
        assert_eq!(write(&[], false), "[]");
    }
}
