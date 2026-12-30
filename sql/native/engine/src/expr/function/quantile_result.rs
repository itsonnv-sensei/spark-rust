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

//! Kết quả của `percentile_approx` từ vùng đệm: đối số là vùng đệm rồi từng phần trăm hằng.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, ArrowPrimitiveType, AsArray, ListArray, PrimitiveArray};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, FieldRef, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::exec::query_quantiles;
use crate::expr::ExprRef;
use crate::proto::literal::Value;
use crate::types::MAX_RESULT_BYTES;

#[derive(Debug)]
struct Quantile {
    percentages: Vec<f64>,
    /// Kiểu của từng giá trị.
    element: DataType,
    /// Có khi kết quả là ARRAY.
    list: Option<FieldRef>,
}

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    if call.args.first().map(|arg| arg.data_type()) != Some(&DataType::Binary) {
        return Err(call.unsupported());
    }
    let mut percentages = Vec::with_capacity(call.constants.len());
    for constant in call.constants.iter().skip(1) {
        match constant.as_ref().and_then(|literal| literal.value.as_ref()) {
            Some(Value::Double(value)) => percentages.push(*value),
            _ => return Err(call.unsupported()),
        }
    }
    let (element, list) = match &call.data_type {
        DataType::List(field) => (field.data_type().clone(), Some(Arc::clone(field))),
        other => (other.clone(), None),
    };
    if !is_supported(&element) || (list.is_none() && percentages.len() != 1) {
        return Err(call.unsupported());
    }
    let kernel = Quantile {
        percentages,
        element,
        list,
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
    ) || matches!(data_type, DataType::Decimal128(p, s) if *p <= 15 && *s >= 0)
}

fn convert<T: ArrowPrimitiveType>(
    values: &[Option<f64>],
    data_type: &DataType,
    to: impl Fn(f64) -> T::Native,
) -> ArrayRef {
    let array: PrimitiveArray<T> = values.iter().map(|value| value.map(&to)).collect();
    Arc::new(array.with_data_type(data_type.clone()))
}

/// Ép kiểu như `eval` của Spark: số nguyên hẹp đi qua INT rồi cắt bit.
fn typed(values: &[Option<f64>], data_type: &DataType) -> Result<ArrayRef> {
    Ok(match data_type {
        DataType::Int8 => convert::<Int8Type>(values, data_type, |v| v as i32 as i8),
        DataType::Int16 => convert::<Int16Type>(values, data_type, |v| v as i32 as i16),
        DataType::Int32 => convert::<Int32Type>(values, data_type, |v| v as i32),
        DataType::Int64 => convert::<Int64Type>(values, data_type, |v| v as i64),
        DataType::Date32 => convert::<Date32Type>(values, data_type, |v| v as i32),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            convert::<TimestampMicrosecondType>(values, data_type, |v| v as i64)
        }
        DataType::Float32 => convert::<Float32Type>(values, data_type, |v| v as f32),
        DataType::Float64 => convert::<Float64Type>(values, data_type, |v| v),
        &DataType::Decimal128(_, scale) => {
            // Giá trị vốn là số có tối đa 15 chữ số nên làm tròn trả lại đúng số đó
            let unit = 10_f64.powi(scale.into());
            convert::<Decimal128Type>(values, data_type, |v| (v * unit).round() as i128)
        }
        other => {
            return Err(EngineError::internal(format!(
                "percentile_approx không trả được kiểu {other}"
            )))
        }
    })
}

impl Kernel for Quantile {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        _nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let buffers = args[0]
            .as_binary_opt::<i32>()
            .ok_or_else(|| EngineError::internal("vùng đệm không phải BINARY"))?;
        let mut values: Vec<Option<f64>> = Vec::with_capacity(buffers.len());
        let mut lengths = Vec::with_capacity(buffers.len());
        let mut valid = Vec::with_capacity(buffers.len());
        for row in 0..buffers.len() {
            let found = if buffers.is_valid(row) {
                query_quantiles(buffers.value(row), &self.percentages)?
            } else {
                None
            };
            valid.push(found.is_some());
            match (found, &self.list) {
                (Some(found), _) => {
                    lengths.push(found.len());
                    values.extend(found.into_iter().map(Some));
                }
                (None, Some(_)) => lengths.push(0),
                (None, None) => values.push(None),
            }
            if values.len() > MAX_RESULT_BYTES / 16 {
                return Err(EngineError::BatchTooLarge.into());
            }
        }
        let elements = typed(&values, &self.element)?;
        let Some(field) = &self.list else {
            return Ok(elements);
        };
        let list = ListArray::try_new(
            Arc::clone(field),
            OffsetBuffer::from_lengths(lengths),
            elements,
            Some(NullBuffer::from(valid)),
        )?;
        Ok(Arc::new(list))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int64Array, Int8Array};

    use super::*;

    // Theo eval của ApproximatePercentile: toByte cắt bit của toInt, toLong bão hoà.
    #[test]
    fn ep_kieu_nhu_jvm() {
        let values = [Some(200.9), None];
        let bytes = typed(&values, &DataType::Int8).unwrap();
        let expected = Int8Array::from(vec![Some(-56), None]);
        assert_eq!(bytes.as_primitive::<Int8Type>(), &expected);
        let longs = typed(&[Some(1e30)], &DataType::Int64).unwrap();
        let expected = Int64Array::from(vec![i64::MAX]);
        assert_eq!(longs.as_primitive::<Int64Type>(), &expected);
    }
}
