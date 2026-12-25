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

use std::sync::Arc;

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Decimal128Array,
    PrimitiveArray,
};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type,
    Int32Type, Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use crate::error::{EngineError, Result};
use crate::proto::literal::Value;
use crate::proto::{self, PrimitiveType};

/// Đổi kiểu của Spark sang kiểu Arrow dùng bên trong engine. STRING thành Binary.
pub fn to_arrow_type(data_type: Option<&proto::DataType>, time_zone: &str) -> Result<DataType> {
    use proto::data_type::Kind;
    let kind = data_type
        .and_then(|t| t.kind.as_ref())
        .ok_or_else(|| EngineError::internal("kế hoạch thiếu kiểu dữ liệu"))?;
    let primitive = match kind {
        Kind::Decimal(d) => return decimal_type(d),
        Kind::Primitive(p) => PrimitiveType::try_from(*p).map_err(EngineError::internal)?,
    };
    Ok(match primitive {
        PrimitiveType::Boolean => DataType::Boolean,
        PrimitiveType::Byte => DataType::Int8,
        PrimitiveType::Short => DataType::Int16,
        PrimitiveType::Int => DataType::Int32,
        PrimitiveType::Long => DataType::Int64,
        PrimitiveType::Float => DataType::Float32,
        PrimitiveType::Double => DataType::Float64,
        PrimitiveType::String | PrimitiveType::Binary => DataType::Binary,
        PrimitiveType::Date => DataType::Date32,
        PrimitiveType::Timestamp => {
            DataType::Timestamp(TimeUnit::Microsecond, Some(time_zone.into()))
        }
        PrimitiveType::TimestampNtz => DataType::Timestamp(TimeUnit::Microsecond, None),
        PrimitiveType::Unspecified => {
            return Err(EngineError::internal("kế hoạch thiếu kiểu dữ liệu"));
        }
    })
}

fn decimal_type(decimal: &proto::DecimalType) -> Result<DataType> {
    match (u8::try_from(decimal.precision), i8::try_from(decimal.scale)) {
        (Ok(p @ 1..=38), Ok(s)) if s as u8 <= p => Ok(DataType::Decimal128(p, s)),
        _ => Err(EngineError::internal(format!(
            "kiểu decimal({}, {}) không hợp lệ",
            decimal.precision, decimal.scale
        ))),
    }
}

/// Tạo mảng `len` phần tử cùng mang một giá trị hằng.
pub fn literal_array(
    literal: &proto::Literal,
    data_type: &DataType,
    len: usize,
) -> Result<ArrayRef> {
    let Some(value) = &literal.value else {
        return Ok(new_null_array(data_type, len));
    };
    let mismatch =
        || EngineError::internal(format!("hằng số {value:?} không khớp kiểu {data_type}"));
    Ok(match (data_type, value) {
        (DataType::Boolean, Value::Boolean(v)) => Arc::new(BooleanArray::from(vec![*v; len])),
        (DataType::Int8, Value::Integral(v)) => integral::<Int8Type>(*v, len, data_type)?,
        (DataType::Int16, Value::Integral(v)) => integral::<Int16Type>(*v, len, data_type)?,
        (DataType::Int32, Value::Integral(v)) => integral::<Int32Type>(*v, len, data_type)?,
        (DataType::Int64, Value::Integral(v)) => integral::<Int64Type>(*v, len, data_type)?,
        (DataType::Date32, Value::Integral(v)) => integral::<Date32Type>(*v, len, data_type)?,
        (DataType::Timestamp(TimeUnit::Microsecond, _), Value::Integral(v)) => {
            integral::<TimestampMicrosecondType>(*v, len, data_type)?
        }
        (DataType::Float32, Value::Float(v)) => {
            Arc::new(PrimitiveArray::<Float32Type>::from_value(*v, len))
        }
        (DataType::Float64, Value::Double(v)) => {
            Arc::new(PrimitiveArray::<Float64Type>::from_value(*v, len))
        }
        (DataType::Binary, Value::Bytes(v)) => {
            Arc::new(BinaryArray::from_iter_values(std::iter::repeat_n(v, len)))
        }
        (DataType::Decimal128(p, s), Value::Bytes(v)) => {
            let unscaled = decimal_from_bytes(v).ok_or_else(mismatch)?;
            let array = Decimal128Array::from_value(unscaled, len);
            Arc::new(array.with_precision_and_scale(*p, *s)?)
        }
        _ => return Err(mismatch()),
    })
}

fn integral<T>(value: i64, len: usize, data_type: &DataType) -> Result<ArrayRef>
where
    T: ArrowPrimitiveType,
    T::Native: TryFrom<i64>,
{
    let value = T::Native::try_from(value)
        .map_err(|_| EngineError::internal(format!("hằng số {value} vượt kiểu {data_type}")))?;
    let array = PrimitiveArray::<T>::from_value(value, len);
    // Gắn lại kiểu để giữ múi giờ của TIMESTAMP.
    Ok(Arc::new(array.with_data_type(data_type.clone())))
}

/// Lấy giá trị ở một dòng để gửi về JVM.
pub fn literal_at(array: &ArrayRef, row: usize) -> Result<proto::Literal> {
    if array.is_null(row) {
        return Ok(proto::Literal { value: None });
    }
    let value = match array.data_type() {
        DataType::Boolean => Value::Boolean(array.as_boolean().value(row)),
        DataType::Int8 => Value::Integral(array.as_primitive::<Int8Type>().value(row).into()),
        DataType::Int16 => Value::Integral(array.as_primitive::<Int16Type>().value(row).into()),
        DataType::Int32 => Value::Integral(array.as_primitive::<Int32Type>().value(row).into()),
        DataType::Int64 => Value::Integral(array.as_primitive::<Int64Type>().value(row)),
        DataType::Date32 => Value::Integral(array.as_primitive::<Date32Type>().value(row).into()),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            Value::Integral(array.as_primitive::<TimestampMicrosecondType>().value(row))
        }
        DataType::Float32 => Value::Float(array.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => Value::Double(array.as_primitive::<Float64Type>().value(row)),
        DataType::Binary => Value::Bytes(array.as_binary::<i32>().value(row).to_vec()),
        DataType::Decimal128(_, _) => {
            let value = array.as_primitive::<Decimal128Type>().value(row);
            Value::Bytes(value.to_be_bytes().to_vec())
        }
        other => {
            return Err(EngineError::internal(format!(
                "không đọc được giá trị kiểu {other}"
            )))
        }
    };
    Ok(proto::Literal { value: Some(value) })
}

/// Đọc số nguyên bù hai, byte cao trước, dài từ 1 tới 16 byte như `BigInteger.toByteArray`.
fn decimal_from_bytes(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    let fill = if bytes[0] & 0x80 == 0 { 0 } else { 0xff };
    let mut full = [fill; 16];
    full[16 - bytes.len()..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(full))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(value: Value, data_type: DataType) {
        let literal = proto::Literal { value: Some(value) };
        let array = literal_array(&literal, &data_type, 3).unwrap();
        assert_eq!(array.data_type(), &data_type);
        assert_eq!(array.len(), 3);
        let read = literal_at(&array, 2).unwrap();
        assert_eq!(
            literal_array(&read, &data_type, 3).unwrap().as_ref(),
            array.as_ref()
        );
    }

    #[test]
    fn hang_so_di_va_ve_giu_nguyen_gia_tri() {
        let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("Asia/Ho_Chi_Minh".into()));
        round_trip(Value::Boolean(true), DataType::Boolean);
        round_trip(Value::Integral(i8::MIN.into()), DataType::Int8);
        round_trip(Value::Integral(i16::MAX.into()), DataType::Int16);
        round_trip(Value::Integral(i32::MIN.into()), DataType::Int32);
        round_trip(Value::Integral(i64::MIN), DataType::Int64);
        round_trip(Value::Integral(-719_162), DataType::Date32);
        round_trip(Value::Integral(i64::MAX), utc);
        round_trip(Value::Float(-0.0), DataType::Float32);
        round_trip(Value::Double(f64::INFINITY), DataType::Float64);
        // Byte không hợp lệ UTF-8 vẫn phải đi qua nguyên vẹn.
        round_trip(Value::Bytes(vec![0xff, 0x00, 0xc3]), DataType::Binary);
        round_trip(Value::Bytes(vec![0x85]), DataType::Decimal128(38, 10));
    }

    #[test]
    fn hang_so_sai_kieu_bao_loi_thay_vi_panic() {
        let big = proto::Literal {
            value: Some(Value::Integral(300)),
        };
        assert!(literal_array(&big, &DataType::Int8, 1).is_err());
        assert!(literal_array(&big, &DataType::Float64, 1).is_err());
        let empty = proto::Literal {
            value: Some(Value::Bytes(vec![])),
        };
        assert!(literal_array(&empty, &DataType::Decimal128(5, 2), 1).is_err());
    }

    #[test]
    fn decimal_ngan_duoc_mo_rong_dau() {
        assert_eq!(decimal_from_bytes(&[0xff]), Some(-1));
        assert_eq!(decimal_from_bytes(&[0x00, 0xff]), Some(255));
        assert_eq!(decimal_from_bytes(&[0; 17]), None);
    }
}
