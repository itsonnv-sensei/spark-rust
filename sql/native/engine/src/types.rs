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
    make_array, new_empty_array, new_null_array, Array, ArrayData, ArrayRef, AsArray, BinaryArray,
    BooleanArray, Decimal128Array, ListArray, MapArray, PrimitiveArray, StructArray, UInt32Array,
};
use arrow::buffer::OffsetBuffer;
use arrow::compute::{concat, take};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Decimal128Type, Field, FieldRef, Fields, Float32Type,
    Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use crate::error::{EngineError, Result};
use crate::proto::literal::Value;
use crate::proto::{self, PrimitiveType};

/// Kết quả một biểu thức trên một batch vượt mức này thì batch phải cắt nhỏ hơn.
pub const MAX_RESULT_BYTES: usize = 256 << 20;

/// Đổi kiểu của Spark sang kiểu Arrow dùng bên trong engine. STRING thành Binary.
pub fn to_arrow_type(data_type: Option<&proto::DataType>, time_zone: &str) -> Result<DataType> {
    use proto::data_type::Kind;
    let kind = data_type
        .and_then(|t| t.kind.as_ref())
        .ok_or_else(|| EngineError::internal("kế hoạch thiếu kiểu dữ liệu"))?;
    let primitive = match kind {
        Kind::Decimal(d) => return decimal_type(d),
        Kind::Primitive(p) => PrimitiveType::try_from(*p).map_err(EngineError::internal)?,
        Kind::Array(array) => {
            return to_arrow_type(array.element.as_deref(), time_zone).map(list_type);
        }
        Kind::Map(map) => {
            let key = to_arrow_type(map.key.as_deref(), time_zone)?;
            return Ok(map_type(
                key,
                to_arrow_type(map.value.as_deref(), time_zone)?,
            ));
        }
        Kind::Struct(fields) => {
            let types = fields.fields.iter();
            let types = types.map(|field| to_arrow_type(Some(field), time_zone));
            return types.collect::<Result<Vec<_>>>().map(struct_type);
        }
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
        PrimitiveType::YearMonthInterval => DataType::Int32,
        PrimitiveType::DayTimeInterval | PrimitiveType::Time => DataType::Int64,
        PrimitiveType::Unspecified => {
            return Err(EngineError::internal("kế hoạch thiếu kiểu dữ liệu"));
        }
    })
}

/// ARRAY là List, phần tử luôn được phép null.
pub fn list_type(element: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("element", element, true)))
}

/// MAP giữ các cặp theo đúng thứ tự của Spark, khoá không bao giờ null.
pub fn map_type(key: DataType, value: DataType) -> DataType {
    let entries = Fields::from(vec![
        Field::new("key", key, false),
        Field::new("value", value, true),
    ]);
    let entries = Field::new("entries", DataType::Struct(entries), false);
    DataType::Map(Arc::new(entries), false)
}

/// Trường của STRUCT mang tên theo vị trí, vì tên trong Spark có thể trùng hoặc khác hoa thường.
pub fn struct_type(types: Vec<DataType>) -> DataType {
    let fields = types.into_iter().enumerate();
    DataType::Struct(
        fields
            .map(|(index, data_type)| Field::new(format!("c{index}"), data_type, true))
            .collect(),
    )
}

pub fn is_nested(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_) | DataType::Map(_, _) | DataType::Struct(_)
    )
}

/// Đổi nhãn kiểu mà không chép dữ liệu và không đọc nội dung chuỗi.
///
/// Hai kiểu chỉ được khác nhau ở Utf8 với Binary, ở tên và tính nullable của trường lồng nhau.
pub fn relabel(data: ArrayData, target: &DataType) -> Result<ArrayData> {
    if data.data_type() == target {
        return Ok(data);
    }
    let fields: Vec<&FieldRef> = match (data.data_type(), target) {
        (DataType::Utf8, DataType::Binary) | (DataType::Binary, DataType::Utf8) => vec![],
        (DataType::List(_), DataType::List(field)) => vec![field],
        (DataType::Map(_, _), DataType::Map(field, _)) => vec![field],
        (DataType::Struct(from), DataType::Struct(to)) if from.len() == to.len() => {
            to.iter().collect()
        }
        (actual, expected) => {
            return Err(EngineError::internal(format!(
                "dữ liệu có kiểu {actual} thay vì {expected}"
            )));
        }
    };
    let children = data
        .child_data()
        .iter()
        .zip(fields)
        .map(|(child, field)| relabel(child.clone(), field.data_type()))
        .collect::<Result<Vec<_>>>()?;
    let builder = data
        .into_builder()
        .data_type(target.clone())
        .child_data(children);
    // SAFETY: bố trí bộ nhớ giữ nguyên, byte sai UTF-8 không bao giờ bị đọc như str.
    Ok(unsafe { builder.build_unchecked() })
}

/// Như [`relabel`] nhưng nhận và trả mảng.
pub fn relabel_array(array: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    if array.data_type() == target {
        return Ok(Arc::clone(array));
    }
    relabel(array.to_data(), target).map(make_array)
}

/// Số byte chuỗi và phần tử lồng nhau của một dòng, không tính phần có độ rộng cố định.
pub fn dynamic_bytes(array: &dyn Array, row: usize) -> usize {
    match array.data_type() {
        DataType::Binary => array.as_binary::<i32>().value_length(row) as usize,
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let start = list.value_offsets()[row] as usize;
            range_bytes(
                list.values().as_ref(),
                start,
                list.value_length(row) as usize,
            )
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let start = map.value_offsets()[row] as usize;
            range_bytes(map.entries(), start, map.value_length(row) as usize)
        }
        DataType::Struct(_) => {
            let columns = array.as_struct().columns().iter();
            columns.map(|c| dynamic_bytes(c.as_ref(), row)).sum()
        }
        _ => 0,
    }
}

/// Giá trị lớn nhất của [`dynamic_bytes`] trên mọi dòng.
pub fn widest_bytes(array: &dyn Array) -> usize {
    if let Some(binary) = array.as_binary_opt::<i32>() {
        let lengths = binary.value_offsets().windows(2);
        return lengths.map(|w| (w[1] - w[0]) as usize).max().unwrap_or(0);
    }
    if !is_nested(array.data_type()) {
        return 0;
    }
    let rows = 0..array.len();
    rows.map(|row| dynamic_bytes(array, row)).max().unwrap_or(0)
}

/// Số byte mà `length` phần tử liền nhau chiếm, gồm cả phần có độ rộng cố định.
pub fn range_bytes(array: &dyn Array, start: usize, length: usize) -> usize {
    match array.data_type() {
        DataType::Binary => {
            let offsets = array.as_binary::<i32>().value_offsets();
            let bytes = (offsets[start + length] - offsets[start]) as usize;
            bytes.saturating_add(length.saturating_mul(size_of::<i32>()))
        }
        DataType::Struct(_) => {
            let columns = array.as_struct().columns().iter();
            columns
                .map(|c| range_bytes(c.as_ref(), start, length))
                .fold(length / 8, usize::saturating_add)
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            let (first, last) = (offsets[start] as usize, offsets[start + length] as usize);
            range_bytes(list.values().as_ref(), first, last - first)
                .saturating_add(length.saturating_mul(size_of::<i32>()))
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let offsets = map.value_offsets();
            let (first, last) = (offsets[start] as usize, offsets[start + length] as usize);
            range_bytes(map.entries(), first, last - first)
                .saturating_add(length.saturating_mul(size_of::<i32>()))
        }
        other => length.saturating_mul(other.primitive_width().unwrap_or(1)),
    }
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
        (nested, Value::Items(items)) if is_nested(nested) => {
            repeat(&nested_value(&items.values, nested)?, len)?
        }
        _ => return Err(mismatch()),
    })
}

/// Mảng một dòng từ các phần của hằng: phần tử, trường, hoặc hai danh sách khoá và giá trị.
fn nested_value(items: &[proto::Literal], data_type: &DataType) -> Result<ArrayRef> {
    let mismatch = || EngineError::internal(format!("hằng số không khớp kiểu {data_type}"));
    Ok(match data_type {
        DataType::List(field) => {
            let values = literals_array(items, field.data_type())?;
            let offsets = OffsetBuffer::from_lengths([values.len()]);
            Arc::new(ListArray::try_new(
                Arc::clone(field),
                offsets,
                values,
                None,
            )?)
        }
        DataType::Struct(fields) if fields.len() == items.len() => {
            let columns = fields.iter().zip(items);
            let columns = columns
                .map(|(field, item)| literal_array(item, field.data_type(), 1))
                .collect::<Result<Vec<_>>>()?;
            Arc::new(StructArray::try_new(fields.clone(), columns, None)?)
        }
        DataType::Map(entries, sorted) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return Err(mismatch());
            };
            let columns = fields
                .iter()
                .zip(items)
                .map(|(field, item)| match &item.value {
                    Some(Value::Items(part)) => literals_array(&part.values, field.data_type()),
                    _ => Err(mismatch()),
                })
                .collect::<Result<Vec<_>>>()?;
            let pairs = StructArray::try_new(fields.clone(), columns, None)?;
            let offsets = OffsetBuffer::from_lengths([pairs.len()]);
            let entries = Arc::clone(entries);
            Arc::new(MapArray::try_new(entries, offsets, pairs, None, *sorted)?)
        }
        _ => return Err(mismatch()),
    })
}

/// Mỗi hằng thành một phần tử của mảng.
pub fn literals_array(literals: &[proto::Literal], data_type: &DataType) -> Result<ArrayRef> {
    let parts = literals
        .iter()
        .map(|literal| literal_array(literal, data_type, 1))
        .collect::<Result<Vec<_>>>()?;
    let parts: Vec<&dyn Array> = parts.iter().map(|part| part.as_ref()).collect();
    if parts.is_empty() {
        return Ok(new_empty_array(data_type));
    }
    Ok(concat(&parts)?)
}

/// Lặp lại mảng một dòng thành `len` dòng.
pub fn repeat(row: &ArrayRef, len: usize) -> Result<ArrayRef> {
    if dynamic_bytes(row.as_ref(), 0).saturating_mul(len) > MAX_RESULT_BYTES {
        return Err(EngineError::BatchTooLarge);
    }
    Ok(take(row.as_ref(), &UInt32Array::from(vec![0; len]), None)?)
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
        DataType::List(_) => items_of(&array.as_list::<i32>().value(row))?,
        DataType::Map(_, _) => {
            let entries = array.as_map().value(row);
            let parts = entries.columns().iter().map(|column| {
                Ok(proto::Literal {
                    value: Some(items_of(column)?),
                })
            });
            Value::Items(proto::literal::Items {
                values: parts.collect::<Result<_>>()?,
            })
        }
        DataType::Struct(_) => {
            let columns = array.as_struct().columns().iter();
            Value::Items(proto::literal::Items {
                values: columns.map(|c| literal_at(c, row)).collect::<Result<_>>()?,
            })
        }
        other => {
            return Err(EngineError::internal(format!(
                "không đọc được giá trị kiểu {other}"
            )))
        }
    };
    Ok(proto::Literal { value: Some(value) })
}

fn items_of(array: &ArrayRef) -> Result<Value> {
    let values = (0..array.len()).map(|row| literal_at(array, row));
    Ok(Value::Items(proto::literal::Items {
        values: values.collect::<Result<_>>()?,
    }))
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
    use arrow::array::StringArray;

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

    fn items(values: Vec<Value>) -> Value {
        let values = values
            .into_iter()
            .map(|v| proto::Literal { value: Some(v) });
        Value::Items(proto::literal::Items {
            values: values.collect(),
        })
    }

    #[test]
    fn hang_so_long_nhau_di_va_ve_giu_nguyen_gia_tri() {
        let pair = struct_type(vec![DataType::Int32, DataType::Binary]);
        let row = |n, s: &[u8]| items(vec![Value::Integral(n), Value::Bytes(s.to_vec())]);
        round_trip(row(1, b"a"), pair.clone());
        round_trip(items(vec![]), list_type(DataType::Int64));
        round_trip(
            items(vec![row(1, b""), row(2, b"\xff")]),
            list_type(pair.clone()),
        );
        let keys = items(vec![
            Value::Bytes(b"k".to_vec()),
            Value::Bytes(b"a".to_vec()),
        ]);
        let values = items(vec![row(1, b"x"), row(2, b"y")]);
        round_trip(items(vec![keys, values]), map_type(DataType::Binary, pair));
        let none = items(vec![items(vec![]), items(vec![])]);
        round_trip(none, map_type(DataType::Int32, DataType::Int32));
    }

    #[test]
    fn doi_nhan_kieu_long_nhau_giu_nguyen_du_lieu() {
        let field = Arc::new(Field::new("item", DataType::Utf8, false));
        let strings: ArrayRef = Arc::new(StringArray::from(vec!["a", "bc", "def"]));
        let offsets = OffsetBuffer::from_lengths([1, 0, 2]);
        let list = ListArray::try_new(field, offsets, strings, None).unwrap();
        let outer = Fields::from(vec![Field::new("X", list.data_type().clone(), false)]);
        let column: ArrayRef =
            Arc::new(StructArray::try_new(outer, vec![Arc::new(list)], None).unwrap());
        let target = struct_type(vec![list_type(DataType::Binary)]);
        let column = relabel_array(&column.slice(1, 2), &target).unwrap();
        assert_eq!(column.data_type(), &target);
        let last = column.as_struct().column(0).as_list::<i32>().value(1);
        assert_eq!(
            last.as_binary::<i32>(),
            &BinaryArray::from(vec![&b"bc"[..], b"def"])
        );
        // 5 byte chuỗi và hai offset
        assert_eq!(dynamic_bytes(column.as_ref(), 1), 5 + 8);
        assert_eq!(dynamic_bytes(column.as_ref(), 0), 0);
        assert!(relabel_array(&column, &list_type(DataType::Binary)).is_err());
    }

    #[test]
    fn decimal_ngan_duoc_mo_rong_dau() {
        assert_eq!(decimal_from_bytes(&[0xff]), Some(-1));
        assert_eq!(decimal_from_bytes(&[0x00, 0xff]), Some(255));
        assert_eq!(decimal_from_bytes(&[0; 17]), None);
    }
}
