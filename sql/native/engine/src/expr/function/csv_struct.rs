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

//! `from_csv` theo `CsvToStructs`, dùng lại bộ đọc file CSV. Dòng không chắc thì JVM tính.

use std::sync::{Arc, Mutex};

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, StructArray, UInt32Array};
use arrow::buffer::NullBuffer;
use arrow::compute::take;
use arrow::datatypes::{DataType, Fields};
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use prost::Message as _;

use super::string::MAX_BYTES;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;
use crate::proto;
use crate::scan::{CsvParser, LineParser};

const BOM: &[u8] = &[0xEF, 0xBB, 0xBF];
/// U+FFFF là dấu xuống dòng mà `CsvToStructs` đặt cho Univocity.
const LINE_END: &[u8] = &[0xEF, 0xBF, 0xBF];

/// Chuỗi mà `parseLine` có thể xử lý khác một dòng của file.
fn hard(line: &[u8]) -> bool {
    // Chuỗi rỗng hay toàn dấu cách là bản ghi hỏng, còn đọc file thì bỏ qua
    line.iter().all(|&b| b <= b' ')
        || line.iter().any(|&b| b == b'\n' || b == b'\r')
        || line.starts_with(BOM)
        || line.windows(LINE_END.len()).any(|w| w == LINE_END)
}

#[derive(Debug)]
struct FromCsv {
    fields: Fields,
    parser: Mutex<CsvParser>,
}

impl FromCsv {
    /// Chèn dòng null của đầu vào trở lại rồi ghép thành STRUCT.
    fn assemble(
        &self,
        columns: Vec<ArrayRef>,
        len: usize,
        nulls: Option<&NullBuffer>,
    ) -> Result<ArrayRef> {
        let columns = match nulls.filter(|n| n.null_count() > 0) {
            Some(nulls) => {
                let mut next = 0_u32;
                let indices: UInt32Array = (0..len)
                    .map(|row| {
                        nulls.is_valid(row).then(|| {
                            next += 1;
                            next - 1
                        })
                    })
                    .collect();
                columns
                    .iter()
                    .map(|column| take(column, &indices, None))
                    .collect::<std::result::Result<Vec<_>, _>>()?
            }
            None => columns,
        };
        let array = StructArray::try_new(self.fields.clone(), columns, nulls.cloned())?;
        Ok(Arc::new(array))
    }
}

impl Kernel for FromCsv {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("from_csv thiếu đối số"))?
            .as_binary::<i32>();
        let mut lines = Vec::with_capacity(input.len());
        for row in 0..input.len() {
            if nulls.is_some_and(|n| n.is_null(row)) {
                continue;
            }
            let line = input.value(row);
            if hard(line) {
                return Err(KernelError::Host);
            }
            lines.push(line);
        }
        let count = lines.len();
        let parsed = self
            .parser
            .lock()
            .map_err(|_| EngineError::internal("bộ đọc from_csv đã hỏng"))?
            .parse(&BinaryArray::from_vec(lines));
        let parsed = match parsed {
            Ok(parsed) => parsed,
            // Dòng khó hoặc bản ghi hỏng ở FAILFAST
            Err(EngineError::UnsupportedFile(_)) => return Err(KernelError::Host),
            Err(error) => return Err(error.into()),
        };
        // Dòng chú thích bị bộ đọc file bỏ qua, còn from_csv coi là bản ghi hỏng
        if parsed.rows != count {
            return Err(KernelError::Host);
        }
        let size: usize = parsed
            .columns
            .iter()
            .map(|column| column.get_buffer_memory_size())
            .sum();
        if size as u64 > MAX_BYTES {
            return Err(EngineError::BatchTooLarge.into());
        }
        Ok(self.assemble(parsed.columns, input.len(), nulls)?)
    }
}

/// `pattern` là `CsvFormat` mã hoá base64, không có dòng tiêu đề.
pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let DataType::Struct(fields) = &call.data_type else {
        return Err(call.unsupported());
    };
    if call.arg_types().as_slice() != [&DataType::Binary] {
        return Err(call.unsupported());
    }
    let spec = STANDARD
        .decode(&call.pattern)
        .ok()
        .and_then(|bytes| proto::CsvFormat::decode(bytes.as_slice()).ok())
        .ok_or_else(|| call.unsupported())?;
    let types: Vec<DataType> = fields.iter().map(|f| f.data_type().clone()).collect();
    let kernel = FromCsv {
        fields: fields.clone(),
        parser: Mutex::new(CsvParser::new(&spec, &types, false)?),
    };
    Ok(call.null_intolerant(true, kernel))
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{Field, Float64Type, Int32Type};

    use super::*;

    fn kernel() -> FromCsv {
        let spec = proto::CsvFormat {
            delimiter: u32::from(b','),
            quote: u32::from(b'"'),
            escape: u32::from(b'\\'),
            nan_value: "NaN".into(),
            positive_inf: "Inf".into(),
            negative_inf: "-Inf".into(),
            mode: proto::csv_format::Mode::Permissive as i32,
            enforce_schema: true,
            data_columns: vec!["a".into(), "b".into()],
            columns: vec![0, 1],
            column_pruning: true,
            max_columns: 20480,
            ..Default::default()
        };
        let fields = Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Float64, true),
        ]);
        let types = [DataType::Int32, DataType::Float64];
        FromCsv {
            fields,
            parser: Mutex::new(CsvParser::new(&spec, &types, false).unwrap()),
        }
    }

    fn run(lines: Vec<Option<&[u8]>>) -> std::result::Result<ArrayRef, KernelError> {
        let input = Arc::new(BinaryArray::from(lines)) as ArrayRef;
        let nulls = input.nulls().cloned();
        kernel().evaluate(&[input], nulls.as_ref())
    }

    /// Theo ví dụ `from_csv('1, 0.8', 'a INT, b DOUBLE')` trong `csvExpressions.scala`.
    #[test]
    fn mot_dong_mot_ban_ghi() {
        let result = run(vec![Some(b"1, 0.8"), None, Some(b"x,2")]).unwrap();
        let rows = result.as_struct();
        assert!(rows.is_null(1));
        let a = rows.column(0).as_primitive::<Int32Type>();
        let b = rows.column(1).as_primitive::<Float64Type>();
        assert_eq!((a.value(0), b.value(0)), (1, 0.8));
        // Ô hỏng thành null, ô còn lại vẫn được giữ
        assert!(a.is_null(2));
        assert_eq!(b.value(2), 2.0);
    }

    #[test]
    fn chuoi_rong_va_dong_la_de_jvm() {
        for line in [&b""[..], b"  ", b"1,2\n", b"\xEF\xBB\xBF1,2", b"\"1,2"] {
            assert!(matches!(run(vec![Some(line)]), Err(KernelError::Host)));
        }
    }
}
