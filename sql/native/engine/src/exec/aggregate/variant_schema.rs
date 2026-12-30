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

//! Vùng đệm của `SchemaOfVariantAgg`: `DataType.json` dạng BINARY, đúng như Spark.

use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder};
use arrow::datatypes::DataType;

use super::accumulator::{unsupported, Accumulator, Built};
use super::AggregateCall;
use crate::error::{EngineError, Result, RowError};
use crate::expr::variant::schema::{merge_schema, schema_of, Schema};
use crate::expr::variant::schema_json::{read_schema, write_schema};
use crate::expr::variant::value::Variant;

fn corrupt() -> EngineError {
    EngineError::internal("đầu vào của schema_of_variant_agg không đúng định dạng")
}

enum State {
    Known(Schema),
    /// Vùng đệm JVM trả về mà Rust không đọc lại được, các bước sau đều nhờ JVM.
    Raw(Vec<u8>),
}

impl State {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Known(schema) => write_schema(schema, out),
            Self::Raw(bytes) => out.extend_from_slice(bytes),
        }
    }

    /// Ước lượng phần bộ nhớ nằm ngoài chính giá trị này.
    fn heap_size(&self) -> usize {
        match self {
            Self::Known(schema) => heap_size(schema),
            Self::Raw(bytes) => bytes.len(),
        }
    }
}

fn heap_size(schema: &Schema) -> usize {
    match schema {
        Schema::Array(element) => size_of::<Schema>() + heap_size(element),
        Schema::Object(fields) => fields
            .iter()
            .map(|(name, field)| size_of::<(String, Schema)>() + name.len() + heap_size(field))
            .sum(),
        _ => 0,
    }
}

/// None khi Rust không chắc cho cùng kết quả với Spark, kể cả khi giá trị VARIANT hỏng.
/// `metadata` là None khi `next` là một vùng đệm khác.
fn merged(current: &Schema, next: &[u8], metadata: Option<&[u8]>) -> Option<Schema> {
    let next = match metadata {
        Some(metadata) => schema_of(&Variant::new(next, metadata).ok()?).ok()?,
        None => read_schema(next)?,
    };
    merge_schema(current, &next).ok()
}

struct Schemas {
    merge: bool,
    /// Mã biểu thức gộp hai vùng đệm ở phía JVM.
    expression_id: u32,
    groups: Vec<State>,
    held: usize,
}

pub(super) fn variant_schema(call: &AggregateCall) -> Result<Built> {
    let [arg] = call.args.as_slice() else {
        return Err(EngineError::internal(
            "schema_of_variant_agg nhận một đối số",
        ));
    };
    match (call.merge, arg.data_type()) {
        (true, DataType::Binary) => {}
        (false, DataType::Struct(fields))
            if fields.len() == 2 && fields.iter().all(|f| f.data_type() == &DataType::Binary) => {}
        (_, other) => return Err(unsupported(other)),
    }
    let buffer = Schemas {
        merge: call.merge,
        expression_id: call.expression_id,
        groups: Vec::new(),
        held: 0,
    };
    Ok((Box::new(buffer), vec![DataType::Binary]))
}

impl Schemas {
    /// Nhờ JVM gộp. Lỗi `EngineError::Row` khi chính Spark báo lỗi ở giá trị này.
    fn merge_on_host(
        &self,
        current: &State,
        next: &[u8],
        metadata: Option<&[u8]>,
    ) -> Result<State> {
        let mut buffer = Vec::new();
        current.encode(&mut buffer);
        let columns: [ArrayRef; 3] = [
            Arc::new(BinaryArray::from(vec![Some(buffer.as_slice())])),
            Arc::new(BinaryArray::from(vec![Some(next)])),
            Arc::new(BinaryArray::from(vec![metadata])),
        ];
        let result =
            crate::ffi::evaluate_on_host(self.expression_id, &columns, 1, &DataType::Binary)?;
        let result = result.as_binary_opt::<i32>().ok_or_else(corrupt)?;
        if result.is_null(0) {
            return Err(corrupt());
        }
        let bytes = result.value(0);
        Ok(match read_schema(bytes) {
            Some(schema) => State::Known(schema),
            None => State::Raw(bytes.to_vec()),
        })
    }

    fn add(&mut self, index: usize, next: &[u8], metadata: Option<&[u8]>) -> Result<()> {
        let current = &self.groups[index];
        let known = match current {
            State::Known(schema) => merged(schema, next, metadata),
            State::Raw(_) => None,
        };
        let state = match known {
            Some(schema) => State::Known(schema),
            None => self.merge_on_host(current, next, metadata)?,
        };
        self.held = self.held.saturating_sub(current.heap_size()) + state.heap_size();
        self.groups[index] = state;
        Ok(())
    }
}

impl Accumulator for Schemas {
    fn resize(&mut self, groups: usize) {
        self.groups
            .resize_with(groups, || State::Known(Schema::Null));
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let arg = args.first().ok_or_else(corrupt)?;
        let (values, metadata) = if self.merge {
            (arg.as_binary_opt::<i32>().ok_or_else(corrupt)?, None)
        } else {
            let parts = arg.as_struct_opt().ok_or_else(corrupt)?;
            let values = parts.column(0).as_binary_opt::<i32>();
            let metadata = parts.column(1).as_binary_opt::<i32>();
            (
                values.ok_or_else(corrupt)?,
                Some(metadata.ok_or_else(corrupt)?),
            )
        };
        // Giá trị VARIANT null là struct null, các trường con ở dòng đó không được đọc
        for row in (0..rows).filter(|&row| arg.is_valid(row)) {
            let index = ids.map_or(0, |ids| ids[row]);
            let metadata = metadata.map(|metadata| metadata.value(row));
            match self.add(index, values.value(row), metadata) {
                Ok(()) => {}
                Err(EngineError::Row(error)) => return Ok(Some(RowError { row, ..error })),
                Err(other) => return Err(other),
            }
        }
        Ok(None)
    }

    /// Vùng đệm không bao giờ null, nhóm chưa nhận giá trị là kiểu VOID.
    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let groups = take(&mut self.groups);
        self.held = 0;
        let mut buffers = BinaryBuilder::new();
        let mut encoded = Vec::new();
        for group in groups {
            encoded.clear();
            group.encode(&mut encoded);
            // Builder của Arrow panic khi offset tràn nên phải kiểm tra trước
            if buffers.values_slice().len() + encoded.len() > i32::MAX as usize {
                return Err(EngineError::BatchTooLarge);
            }
            buffers.append_value(&encoded);
        }
        Ok(vec![Arc::new(buffers.finish())])
    }

    fn size(&self) -> usize {
        self.groups
            .capacity()
            .saturating_mul(size_of::<State>())
            .saturating_add(self.held)
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::StructArray;
    use arrow::datatypes::Field;

    use super::super::StateColumn;
    use super::*;
    use crate::expr::variant::parse::parse_json;
    use crate::proto;
    use crate::proto::aggregate_call::Function;

    fn binary_fields() -> Vec<Field> {
        ["c0", "c1"]
            .map(|name| Field::new(name, DataType::Binary, true))
            .to_vec()
    }

    fn call(data_type: DataType, merge: bool) -> AggregateCall {
        AggregateCall {
            function: Function::SchemaOfVariantAgg,
            mode: proto::EvalMode::Legacy,
            args: vec![Arc::new(StateColumn {
                index: 0,
                data_type,
            }) as _],
            expression_id: 0,
            filter: None,
            ignore_nulls: false,
            late_overflow: false,
            merge,
            hll_precision: 0,
            interval: false,
            bulk_merge: false,
            value_type: None,
        }
    }

    fn variants(texts: &[&str]) -> ArrayRef {
        let (mut values, mut metadata) = (Vec::new(), Vec::new());
        for text in texts {
            let parsed = parse_json(text.as_bytes(), false).unwrap();
            let variant = parsed.as_variant().unwrap();
            values.push(variant.get_value().unwrap().to_vec());
            metadata.push(variant.get_metadata().to_vec());
        }
        let column = |items: &[Vec<u8>]| -> ArrayRef {
            let items: Vec<&[u8]> = items.iter().map(Vec::as_slice).collect();
            Arc::new(BinaryArray::from(items))
        };
        let columns = vec![column(&values), column(&metadata)];
        Arc::new(StructArray::new(binary_fields().into(), columns, None))
    }

    // Ví dụ trong @ExpressionDescription của SchemaOfVariantAgg
    #[test]
    fn vi_du_cua_spark() {
        let input = variants(&[r#"{"a": 1}"#, r#"{"b": true}"#, r#"{"c": 1.23}"#]);
        let data_type = DataType::Struct(binary_fields().into());
        let (mut partial, _) = variant_schema(&call(data_type, false)).unwrap();
        partial.resize(2);
        partial.update(&[input], None, 3).unwrap();
        let state = partial.finish().unwrap();
        let (mut last, _) = variant_schema(&call(DataType::Binary, true)).unwrap();
        last.resize(2);
        last.update(&state, Some(&[0, 1]), 2).unwrap();
        let result = last.finish().unwrap();
        let result = result[0].as_binary::<i32>();
        let wanted = concat!(
            r#"{"type":"struct","fields":["#,
            r#"{"name":"a","type":"long","nullable":true,"metadata":{}},"#,
            r#"{"name":"b","type":"boolean","nullable":true,"metadata":{}},"#,
            r#"{"name":"c","type":"decimal(3,2)","nullable":true,"metadata":{}}]}"#
        );
        assert_eq!(result.value(0), wanted.as_bytes());
        // Nhóm không nhận giá trị là NullType
        assert_eq!(result.value(1), br#""void""#);
    }
}
