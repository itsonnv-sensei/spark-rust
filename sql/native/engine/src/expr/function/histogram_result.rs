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

//! Kết quả của `histogram_numeric`: ARRAY các STRUCT (x, y) từ vùng đệm BINARY.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Date32Array, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, Int8Array, ListArray, StructArray, TimestampMicrosecondArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, FieldRef, Fields, TimeUnit};

use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::exec::query_histogram;
use crate::expr::ExprRef;
use crate::types::MAX_RESULT_BYTES;

#[derive(Debug)]
struct HistogramResult {
    list: FieldRef,
    fields: Fields,
}

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    if call.args.first().map(|arg| arg.data_type()) != Some(&DataType::Binary) {
        return Err(call.unsupported());
    }
    let DataType::List(list) = &call.data_type else {
        return Err(call.unsupported());
    };
    let DataType::Struct(fields) = list.data_type() else {
        return Err(call.unsupported());
    };
    if fields.len() != 2
        || !is_supported(fields[0].data_type())
        || fields[1].data_type() != &DataType::Float64
    {
        return Err(call.unsupported());
    }
    let kernel = HistogramResult {
        list: Arc::clone(list),
        fields: fields.clone(),
    };
    Ok(call.null_intolerant(false, kernel))
}

fn is_supported(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::Timestamp(TimeUnit::Microsecond, _)
    )
}

/// Ép x về kiểu đầu vào như `eval` của Spark, BYTE và SHORT đi qua INT rồi cắt bit.
fn typed(values: Vec<f64>, data_type: &DataType) -> Result<ArrayRef> {
    let values = values.into_iter();
    Ok(match data_type {
        DataType::Int8 => Arc::new(Int8Array::from_iter_values(values.map(|v| v as i32 as i8))),
        DataType::Int16 => Arc::new(Int16Array::from_iter_values(
            values.map(|v| v as i32 as i16),
        )),
        DataType::Int32 => Arc::new(Int32Array::from_iter_values(values.map(|v| v as i32))),
        DataType::Int64 => Arc::new(Int64Array::from_iter_values(values.map(|v| v as i64))),
        DataType::Date32 => Arc::new(Date32Array::from_iter_values(values.map(|v| v as i32))),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => Arc::new(
            TimestampMicrosecondArray::from_iter_values(values.map(|v| v as i64))
                .with_timezone_opt(zone.clone()),
        ),
        DataType::Float32 => Arc::new(Float32Array::from_iter_values(values.map(|v| v as f32))),
        DataType::Float64 => Arc::new(Float64Array::from_iter_values(values)),
        other => {
            return Err(EngineError::internal(format!(
                "histogram_numeric không trả được kiểu {other}"
            )))
        }
    })
}

impl Kernel for HistogramResult {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        _nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let buffers = args[0]
            .as_binary_opt::<i32>()
            .ok_or_else(|| EngineError::internal("vùng đệm không phải BINARY"))?;
        let (mut xs, mut ys) = (Vec::new(), Vec::new());
        let mut lengths = Vec::with_capacity(buffers.len());
        let mut valid = Vec::with_capacity(buffers.len());
        for row in 0..buffers.len() {
            let bins = if buffers.is_valid(row) {
                query_histogram(buffers.value(row))?.1
            } else {
                Vec::new()
            };
            valid.push(!bins.is_empty());
            lengths.push(bins.len());
            for (x, y) in bins {
                xs.push(x);
                ys.push(y);
            }
            if xs.len() > MAX_RESULT_BYTES / 16 {
                return Err(EngineError::BatchTooLarge.into());
            }
        }
        let columns = vec![
            typed(xs, self.fields[0].data_type())?,
            Arc::new(Float64Array::from(ys)) as ArrayRef,
        ];
        let pairs = StructArray::try_new(self.fields.clone(), columns, None)?;
        let list = ListArray::try_new(
            Arc::clone(&self.list),
            OffsetBuffer::from_lengths(lengths),
            Arc::new(pairs),
            Some(NullBuffer::from(valid)),
        )?;
        Ok(Arc::new(list))
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::Int8Type;

    use super::*;

    // HistogramNumeric.eval: coord.x.toByte đi qua toInt rồi cắt bit.
    #[test]
    fn ep_kieu_nhu_jvm() {
        let bytes = typed(vec![200.9, -1.5], &DataType::Int8).unwrap();
        assert_eq!(bytes.as_primitive::<Int8Type>().values(), &[-56, -1]);
    }
}
