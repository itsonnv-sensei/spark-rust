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

//! `to_csv`, và cách viết một ô số, BOOLEAN, DATE. Quy tắc ngoặc kép nằm ở `csv_text`.

use std::io::Write;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type,
};

use super::csv_text::CsvRows;
use super::encoding::strings;
use super::json::java_double;
use super::json_write::java_float;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::cast::write_date;
use crate::expr::decimal_cast::write_decimal;
use crate::expr::ExprRef;
use crate::proto::EvalMode;

pub(crate) fn supported(data_type: &DataType) -> bool {
    match data_type {
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Date32 => true,
        DataType::Decimal128(_, scale) => *scale >= 0,
        _ => false,
    }
}

fn failed(error: impl std::fmt::Display) -> EngineError {
    EngineError::internal(error)
}

/// Ghi một ô khác null như `UnivocityGenerator.makeConverter`.
pub(crate) fn write_field(array: &dyn Array, row: usize, out: &mut Vec<u8>) -> Result<()> {
    match array.data_type() {
        DataType::Boolean => {
            let value = array.as_boolean().value(row);
            write!(out, "{value}").map_err(failed)?;
        }
        DataType::Int8 => {
            let value = array.as_primitive::<Int8Type>().value(row);
            write!(out, "{value}").map_err(failed)?;
        }
        DataType::Int16 => {
            let value = array.as_primitive::<Int16Type>().value(row);
            write!(out, "{value}").map_err(failed)?;
        }
        DataType::Int32 => {
            let value = array.as_primitive::<Int32Type>().value(row);
            write!(out, "{value}").map_err(failed)?;
        }
        DataType::Int64 => {
            let value = array.as_primitive::<Int64Type>().value(row);
            write!(out, "{value}").map_err(failed)?;
        }
        DataType::Float32 => {
            let value = array.as_primitive::<Float32Type>().value(row);
            out.extend_from_slice(java_float(value).as_bytes());
        }
        DataType::Float64 => {
            let value = array.as_primitive::<Float64Type>().value(row);
            if value.is_finite() {
                out.extend_from_slice(java_double(value).as_bytes());
            } else if value.is_nan() {
                out.extend_from_slice(b"NaN");
            } else if value > 0.0 {
                out.extend_from_slice(b"Infinity");
            } else {
                out.extend_from_slice(b"-Infinity");
            }
        }
        &DataType::Decimal128(_, scale) => {
            let value = array.as_primitive::<Decimal128Type>().value(row);
            let scale = u32::try_from(scale).map_err(failed)?;
            write_decimal(out, value, scale, false).map_err(failed)?;
        }
        DataType::Date32 => {
            let days = array.as_primitive::<Date32Type>().value(row);
            write_date(out, days).map_err(failed)?;
        }
        other => return Err(failed(format!("CSV không nhận kiểu {other}"))),
    }
    Ok(())
}

#[derive(Debug)]
struct ToCsv(CsvRows);

impl Kernel for ToCsv {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("to_csv thiếu đối số"))?
            .as_struct();
        let columns: Vec<&dyn Array> = input.columns().iter().map(|c| c.as_ref()).collect();
        strings(input.len(), nulls, |row, out| {
            let start = out.len();
            self.0.write(&columns, row, out)?;
            // writeToString trả null cho dòng rỗng, để JVM tính đúng như Spark
            if out.len() == start {
                return Err(KernelError::Host);
            }
            Ok(true)
        })
    }
}

/// Cấu hình của `CSVOptions` nằm ở `pattern`.
pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let rows = match (call.args.as_slice(), &call.data_type, call.mode) {
        ([input], DataType::Binary, EvalMode::Legacy) => match input.data_type() {
            DataType::Struct(fields) if !fields.is_empty() => {
                let types: Vec<&DataType> = fields.iter().map(|f| f.data_type()).collect();
                Some(CsvRows::new(&call.pattern, &types, call.zone.clone())?)
            }
            _ => None,
        },
        _ => None,
    };
    let Some(rows) = rows else {
        return Err(call.unsupported());
    };
    Ok(call.null_intolerant(true, ToCsv(rows)))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int32Array, StructArray};
    use arrow::datatypes::Field;

    use super::*;

    /// Cấu hình mặc định của `CSVOptions` cho các cột kiểu số.
    fn settings(columns: usize) -> String {
        let parts = [
            ",",
            "\"",
            "\\",
            "\0",
            "#",
            "\n",
            "01110",
            "-1",
            "",
            "\"\"",
            "yyyy-MM-dd",
            "yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
            "yyyy-MM-dd'T'HH:mm:ss[.SSS]",
        ];
        parts
            .into_iter()
            .chain(std::iter::repeat_n("p", columns))
            .map(|p| format!("{}:{p}", p.len()))
            .collect()
    }

    /// Mẫu theo ví dụ của `StructsToCsv`, ô null để trống.
    #[test]
    fn ghi_cac_o_cach_nhau_dau_phay() {
        let column = |name: &str, value: Option<i32>| {
            let array: ArrayRef = Arc::new(Int32Array::from(vec![value]));
            (Arc::new(Field::new(name, DataType::Int32, true)), array)
        };
        let input: ArrayRef = Arc::new(StructArray::from(vec![
            column("a", Some(1)),
            column("b", None),
            column("c", Some(-2)),
        ]));
        let types = [&DataType::Int32; 3];
        let kernel = ToCsv(CsvRows::new(&settings(3), &types, None).unwrap());
        let result = kernel.evaluate(&[input], None).unwrap();
        assert_eq!(result.as_binary::<i32>().value(0), b"1,,-2");
    }

    /// `UnivocityGenerator.writeToString` trả null khi dòng không có ký tự nào.
    #[test]
    fn dong_rong_nho_jvm_tinh() {
        let array: ArrayRef = Arc::new(Int32Array::from(vec![None::<i32>]));
        let field = Arc::new(Field::new("a", DataType::Int32, true));
        let input: ArrayRef = Arc::new(StructArray::from(vec![(field, array)]));
        let types = [&DataType::Int32];
        let kernel = ToCsv(CsvRows::new(&settings(1), &types, None).unwrap());
        let result = kernel.evaluate(&[input], None);
        assert!(matches!(result, Err(KernelError::Host)));
    }
}
