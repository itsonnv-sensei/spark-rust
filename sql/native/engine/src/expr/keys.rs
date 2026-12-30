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

//! Chuyển kiểu và giá trị giữa protobuf và Arrow.
//! So sánh giá trị đúng như Spark, kể cả bên trong ARRAY và STRUCT.

use std::sync::Arc;

use arrow::array::{make_array, Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, Float32Type, Float64Type};
use arrow::row::{RowConverter, Rows, SortField};

use crate::error::{EngineError, Result};

/// Đổi giá trị thành dãy byte mà thứ tự và phép bằng trùng với ordering của Spark.
///
/// Null nhỏ nhất, mọi NaN bằng nhau và lớn nhất, -0.0 bằng 0.0, chuỗi so theo byte không dấu.
/// Chỉ so được các dãy byte do cùng một bộ đổi tạo ra.
#[derive(Debug)]
pub struct KeyEncoder {
    converter: RowConverter,
}

impl KeyEncoder {
    /// Báo lỗi với kiểu Spark không so được là MAP.
    pub fn new(data_type: &DataType) -> Result<Self> {
        let field = SortField::new(data_type.clone());
        if !RowConverter::supports_fields(std::slice::from_ref(&field)) {
            return Err(EngineError::internal(format!(
                "không so được giá trị kiểu {data_type}"
            )));
        }
        Ok(Self {
            converter: RowConverter::new(vec![field])?,
        })
    }

    /// Mỗi phần tử của mảng, kể cả null, thành một dãy byte.
    pub fn encode(&self, array: &ArrayRef) -> Result<Rows> {
        let columns = [normalize_floats(array)?];
        Ok(self.converter.convert_columns(&columns)?)
    }
}

/// Đưa -0.0 về 0.0 và mọi NaN về một dạng ở mọi tầng. Chỉ dùng cho giá trị đem so.
pub fn normalize_floats(array: &ArrayRef) -> Result<ArrayRef> {
    if !has_float(array.data_type()) {
        return Ok(Arc::clone(array));
    }
    match array.data_type() {
        DataType::Float32 => {
            let values = array.as_primitive::<Float32Type>();
            Ok(Arc::new(values.unary::<_, Float32Type>(|v| {
                if v.is_nan() {
                    f32::from_bits(0x7fc0_0000)
                } else if v == 0.0 {
                    0.0
                } else {
                    v
                }
            })))
        }
        DataType::Float64 => {
            let values = array.as_primitive::<Float64Type>();
            Ok(Arc::new(values.unary::<_, Float64Type>(|v| {
                if v.is_nan() {
                    f64::from_bits(0x7ff8_0000_0000_0000)
                } else if v == 0.0 {
                    0.0
                } else {
                    v
                }
            })))
        }
        _ => {
            let data = array.to_data();
            let children = data
                .child_data()
                .iter()
                .map(|child| Ok(normalize_floats(&make_array(child.clone()))?.to_data()))
                .collect::<Result<Vec<_>>>()?;
            let builder = data.into_builder().child_data(children);
            // SAFETY: cột con giữ nguyên kiểu, số phần tử và mặt nạ null.
            Ok(make_array(unsafe { builder.build_unchecked() }))
        }
    }
}

fn has_float(data_type: &DataType) -> bool {
    match data_type {
        DataType::Float32 | DataType::Float64 => true,
        DataType::List(field) | DataType::Map(field, _) => has_float(field.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| has_float(field.data_type())),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Float64Array, Int32Array, ListArray, StructArray};

    use super::*;
    use crate::types::{list_type, map_type, relabel_array, struct_type};

    #[test]
    fn so_sanh_giong_ordering_cua_spark() {
        let negative_nan = f64::from_bits(0xfff8_0000_0000_0001);
        let values = [None, Some(-1.0), Some(-0.0), Some(0.0), Some(f64::INFINITY)];
        let values = values
            .into_iter()
            .chain([Some(f64::NAN), Some(negative_nan)]);
        let array: ArrayRef = Arc::new(Float64Array::from_iter(values));
        let rows = KeyEncoder::new(&DataType::Float64)
            .unwrap()
            .encode(&array)
            .unwrap();
        assert!(rows.row(0) < rows.row(1));
        assert!(rows.row(1) < rows.row(2));
        assert!(rows.row(2) == rows.row(3));
        assert!(rows.row(3) < rows.row(4));
        assert!(rows.row(4) < rows.row(5));
        assert!(rows.row(5) == rows.row(6));
    }

    #[test]
    fn so_sanh_long_nhau_theo_tu_dien() {
        let floats = [
            Some(vec![Some(-0.0), None]),
            Some(vec![Some(0.0), None]),
            Some(vec![Some(0.0)]),
            Some(vec![]),
            None,
        ];
        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(floats));
        let list = relabel_array(&list, &list_type(DataType::Float64)).unwrap();
        let numbers: ArrayRef = Arc::new(Int32Array::from(vec![1, 1, 1, 1, 1]));
        let data_type = struct_type(vec![DataType::Int32, list.data_type().clone()]);
        let DataType::Struct(fields) = &data_type else {
            unreachable!()
        };
        let array = StructArray::try_new(fields.clone(), vec![numbers, list], None).unwrap();
        let array: ArrayRef = Arc::new(array);
        let rows = KeyEncoder::new(&data_type).unwrap().encode(&array).unwrap();
        assert!(rows.row(0) == rows.row(1));
        assert!(rows.row(2) < rows.row(1));
        assert!(rows.row(3) < rows.row(2));
        assert!(rows.row(4) < rows.row(3));
    }

    #[test]
    fn map_khong_so_duoc() {
        assert!(KeyEncoder::new(&map_type(DataType::Int32, DataType::Int32)).is_err());
    }
}
