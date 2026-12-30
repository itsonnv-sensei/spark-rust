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

//! Khoá nhóm kiểu MAP: engine gộp theo mảng các cặp rồi trả lại MAP, và luật null của `MapSort`.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, MapArray, PrimitiveArray, StructArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, FieldRef, Float32Type, Float64Type, Int16Type,
    Int32Type, Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

/// Đổi ARRAY của STRUCT hai trường thành MAP, giữ nguyên thứ tự và không xét khoá trùng.
pub(super) fn compile(call: Call) -> Result<ExprRef> {
    if call.mode != EvalMode::Legacy || call.function != Function::EntriesAsMap {
        return Err(call.unsupported());
    }
    let DataType::Map(entries, sorted) = &call.data_type else {
        return Err(call.unsupported());
    };
    let (entries, sorted) = (Arc::clone(entries), *sorted);
    let valid = match (call.arg_types().as_slice(), entries.data_type()) {
        ([DataType::List(element)], DataType::Struct(expected)) => match element.data_type() {
            DataType::Struct(fields) => {
                fields.len() == expected.len()
                    && fields
                        .iter()
                        .zip(expected.iter())
                        .all(|(a, b)| a.data_type() == b.data_type())
            }
            _ => false,
        },
        _ => false,
    };
    if !valid {
        return Err(call.unsupported());
    }
    Ok(call.null_intolerant(false, EntriesAsMap { entries, sorted }))
}

#[derive(Debug)]
struct EntriesAsMap {
    entries: FieldRef,
    sorted: bool,
}

impl Kernel for EntriesAsMap {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        _nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let list = args.first().and_then(|array| array.as_list_opt::<i32>());
        let list = list.ok_or_else(|| EngineError::internal("đối số không phải ARRAY"))?;
        let pairs = list.values().as_struct_opt();
        let pairs = pairs.ok_or_else(|| EngineError::internal("phần tử không phải STRUCT"))?;
        let DataType::Struct(fields) = self.entries.data_type() else {
            return Err(EngineError::internal("kiểu MAP thiếu các cặp").into());
        };
        if pairs.null_count() > 0 {
            return Err(EngineError::internal("cặp của MAP không được null").into());
        }
        let entries = StructArray::try_new(fields.clone(), pairs.columns().to_vec(), None)?;
        // Dùng lại offset và mặt nạ null, không chép phần tử
        let map = MapArray::try_new(
            Arc::clone(&self.entries),
            list.offsets().clone(),
            entries,
            list.nulls().cloned(),
            self.sorted,
        )?;
        Ok(Arc::new(map))
    }
}

/// Mã Spark sinh cho `MapSort` đọc giá trị null kiểu nguyên thuỷ của Java thành 0 hoặc false.
pub(super) fn zero_values(entries: &StructArray) -> Result<StructArray> {
    let [keys, values] = entries.columns() else {
        return Err(EngineError::internal("MAP cần đúng hai cột"));
    };
    if values.null_count() == 0 {
        return Ok(entries.clone());
    }
    let columns = vec![Arc::clone(keys), zero_nulls(values)?];
    Ok(StructArray::try_new(
        entries.fields().clone(),
        columns,
        None,
    )?)
}

fn zero_nulls(values: &ArrayRef) -> Result<ArrayRef> {
    Ok(match values.data_type() {
        DataType::Boolean => {
            let flags = values.as_boolean();
            let bits = match flags.nulls() {
                Some(nulls) => flags.values() & nulls.inner(),
                None => flags.values().clone(),
            };
            Arc::new(BooleanArray::new(bits, None))
        }
        DataType::Int8 => zeroed::<Int8Type>(values),
        DataType::Int16 => zeroed::<Int16Type>(values),
        DataType::Int32 => zeroed::<Int32Type>(values),
        DataType::Int64 => zeroed::<Int64Type>(values),
        DataType::Float32 => zeroed::<Float32Type>(values),
        DataType::Float64 => zeroed::<Float64Type>(values),
        DataType::Date32 => zeroed::<Date32Type>(values),
        DataType::Timestamp(TimeUnit::Microsecond, _) => zeroed::<TimestampMicrosecondType>(values),
        other => {
            return Err(EngineError::internal(format!(
                "không đổi được null thành 0 cho kiểu {other}"
            )));
        }
    })
}

fn zeroed<T: ArrowPrimitiveType>(values: &ArrayRef) -> ArrayRef {
    let native = values.as_primitive::<T>().iter();
    let filled = PrimitiveArray::<T>::from_iter_values(native.map(Option::unwrap_or_default));
    Arc::new(filled.with_data_type(values.data_type().clone()))
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, Int32Array, ListArray};
    use arrow::buffer::OffsetBuffer;

    use super::super::array::testing::{call, inputs};
    use super::*;
    use crate::types::{list_type, map_type, struct_type};

    fn pairs(values: ArrayRef) -> StructArray {
        let keys: ArrayRef = Arc::new(Int32Array::from_iter_values(0..values.len() as i32));
        let types = vec![DataType::Int32, values.data_type().clone()];
        let DataType::Struct(fields) = struct_type(types) else {
            unreachable!()
        };
        StructArray::try_new(fields, vec![keys, values], None).unwrap()
    }

    #[test]
    fn mang_cac_cap_thanh_map_giu_thu_tu_va_dong_null() {
        let entries = pairs(Arc::new(Int32Array::from(vec![Some(10), None])));
        let DataType::List(element) = list_type(entries.data_type().clone()) else {
            unreachable!()
        };
        let offsets = OffsetBuffer::from_lengths([2, 0, 0]);
        let nulls = NullBuffer::from(vec![true, true, false]);
        let list = ListArray::try_new(element, offsets, Arc::new(entries), Some(nulls)).unwrap();
        let list: ArrayRef = Arc::new(list);
        let data_type = map_type(DataType::Int32, DataType::Int32);
        let (batch, args) = inputs(&[list]);
        let call = call(Function::EntriesAsMap, data_type.clone(), args, 0, 0);
        let out = compile(call).unwrap().evaluate(&batch).unwrap();
        assert_eq!(out.data_type(), &data_type);
        let map = out.as_map();
        assert_eq!((map.value_length(0), map.value_length(1)), (2, 0));
        assert!(map.is_null(2));
        assert!(map.value(0).column(1).is_null(1));
    }

    // Theo `CodeGenerator.getValue` trong `MapSort.sortCodegen`: null nguyên thuỷ đọc thành 0
    #[test]
    fn gia_tri_null_nguyen_thuy_thanh_khong() {
        let entries = pairs(Arc::new(Int32Array::from(vec![Some(7), None])));
        let out = zero_values(&entries).unwrap();
        let values = out.column(1).as_primitive::<Int32Type>();
        assert_eq!(values, &Int32Array::from(vec![7, 0]));

        let entries = pairs(Arc::new(BooleanArray::from(vec![None, Some(true)])));
        let out = zero_values(&entries).unwrap();
        assert_eq!(
            out.column(1).as_boolean(),
            &BooleanArray::from(vec![false, true])
        );
    }

    #[test]
    fn kieu_doi_tuong_khong_doi_duoc() {
        let entries = pairs(Arc::new(BinaryArray::from(vec![None, Some(&b"a"[..])])));
        assert!(zero_values(&entries).is_err());
    }
}
