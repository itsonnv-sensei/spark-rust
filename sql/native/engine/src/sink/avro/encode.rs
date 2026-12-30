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

//! Mã hoá dòng Arrow thành byte Avro như AvroSerializer và GenericDatumWriter.

use std::collections::HashMap;
use std::ops::Range;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use crate::error::{EngineError, Result};
use crate::expr::java_text;
use crate::proto;

/// Chuỗi trong ô dài hơn mức này thì HashMap của Java xét đổi thành cây.
const TREEIFY: usize = 8;
/// Bảng nhỏ hơn mức này thì chỉ nhân đôi thay vì đổi thành cây.
const MIN_TREEIFY_CAPACITY: usize = 64;

/// Một nút schema đã ghép với kiểu Arrow.
#[derive(Debug)]
struct Node {
    /// Schema là union [kiểu, null].
    nullable: bool,
    value: Value,
}

#[derive(Debug)]
enum Value {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Float,
    Double,
    /// Có giá trị nhỏ nhất khi chế độ rebase là EXCEPTION.
    Date(Option<i32>),
    Timestamp(Option<i64>),
    TimestampNtz,
    Time,
    /// Số byte của kiểu fixed.
    Decimal(usize),
    Bytes,
    Array(Box<Node>),
    /// Chỉ giữ nút của giá trị, khoá luôn là chuỗi.
    Map(Box<Node>),
    Struct(Record),
}

/// Các trường của một record.
#[derive(Debug)]
pub(super) struct Record {
    fields: Vec<Member>,
}

#[derive(Debug)]
struct Member {
    node: Node,
    /// Tên và schema cách nhau một dấu xuống dòng, JVM dùng để dựng lỗi null.
    error: Vec<u8>,
}

/// Chỗ đầu tiên mà Spark báo lỗi khi ghi.
pub(super) enum Violation<'a> {
    NullField(&'a [u8]),
    Rebase,
}

fn mismatch() -> EngineError {
    EngineError::internal("schema của AvroWrite không khớp kiểu đầu vào")
}

/// Số nguyên kiểu zigzag varint của BinaryEncoder.
pub(super) fn long(value: i64, out: &mut Vec<u8>) {
    let mut bits = ((value << 1) ^ (value >> 63)) as u64;
    while bits >= 0x80 {
        out.push(bits as u8 | 0x80);
        bits >>= 7;
    }
    out.push(bits as u8);
}

/// Số byte rồi tới nội dung.
fn bytes(value: &[u8], out: &mut Vec<u8>) {
    long(value.len() as i64, out);
    out.extend_from_slice(value);
}

/// Đoạn phần tử của một dòng ARRAY hay MAP.
fn range(offsets: &[i32], row: usize) -> Range<usize> {
    offsets[row] as usize..offsets[row + 1] as usize
}

/// `hashCode` của String rồi trộn bit cao như `HashMap.hash`.
fn java_hash(key: &str) -> u32 {
    let hash = key.encode_utf16().fold(0u32, |hash, unit| {
        hash.wrapping_mul(31).wrapping_add(u32::from(unit))
    });
    hash ^ (hash >> 16)
}

/// Độ dài chuỗi của từng ô sau khi đổi cỡ bảng.
fn chains(entries: &[(usize, usize, u32)], capacity: usize) -> Vec<usize> {
    let mut bins = vec![0; capacity];
    for &(_, _, hash) in entries {
        bins[hash as usize & (capacity - 1)] += 1;
    }
    bins
}

/// Thứ tự lặp của HashMap Java do AvroSerializer tạo, trả vị trí khoá và giá trị.
/// Khoá trùng lấy giá trị sau cùng.
fn hash_map_order<K: AsRef<str>>(keys: &[K]) -> Result<Vec<(usize, usize)>> {
    if keys.len() <= 1 {
        return Ok((0..keys.len()).map(|index| (index, index)).collect());
    }
    let mut capacity = keys.len().next_power_of_two();
    let mut bins = vec![0usize; capacity];
    // Vị trí khoá đầu tiên, vị trí giá trị cuối cùng và mã băm
    let mut entries: Vec<(usize, usize, u32)> = Vec::with_capacity(keys.len());
    let mut seen: HashMap<&str, usize> = HashMap::with_capacity(keys.len());
    for (index, key) in keys.iter().enumerate() {
        let key = key.as_ref();
        if let Some(&entry) = seen.get(key) {
            entries[entry].1 = index;
            continue;
        }
        let hash = java_hash(key);
        seen.insert(key, entries.len());
        entries.push((index, index, hash));
        let bin = hash as usize & (capacity - 1);
        bins[bin] += 1;
        if bins[bin] > TREEIFY {
            // Cây đổi thứ tự lặp nên để Spark ghi
            if capacity >= MIN_TREEIFY_CAPACITY {
                return Err(EngineError::internal(
                    "MAP có quá nhiều khoá trùng băm, hãy tắt \
                     spark.sql.nativeEngine.avro.write.enabled để Spark ghi",
                ));
            }
            capacity *= 2;
            bins = chains(&entries, capacity);
        }
        if entries.len() > capacity * 3 / 4 {
            capacity *= 2;
            bins = chains(&entries, capacity);
        }
    }
    // Đổi cỡ bảng giữ thứ tự chèn trong mỗi ô nên chỉ cần xếp ổn định theo ô cuối
    entries.sort_by_key(|entry| entry.2 as usize & (capacity - 1));
    Ok(entries
        .into_iter()
        .map(|(key, value, _)| (key, value))
        .collect())
}

impl Record {
    /// Ghép record của schema với kiểu các cột hay các trường.
    pub(super) fn new(
        schema: &proto::AvroWriteType,
        types: &[&DataType],
        write: &proto::AvroWrite,
    ) -> Result<Self> {
        if schema.kind() != proto::avro_write_type::Kind::Struct
            || schema.children.len() != types.len()
        {
            return Err(mismatch());
        }
        let fields = schema
            .children
            .iter()
            .zip(types)
            .map(|(child, data_type)| -> Result<Member> {
                Ok(Member {
                    node: Node::new(child, data_type, write)?,
                    error: format!("{}\n{}", child.field_name, child.field_schema).into_bytes(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { fields })
    }

    /// Có chỗ nào làm Spark báo lỗi được không, không có thì khỏi dò từng dòng.
    pub(super) fn needs_check(&self) -> bool {
        self.fields
            .iter()
            .any(|field| !field.node.nullable || field.node.needs_check())
    }

    /// Lỗi đầu tiên của một dòng theo đúng thứ tự AvroSerializer đổi các trường.
    pub(super) fn violation(&self, columns: &[ArrayRef], row: usize) -> Option<Violation<'_>> {
        self.fields.iter().zip(columns).find_map(|(field, column)| {
            if column.is_null(row) {
                (!field.node.nullable).then_some(Violation::NullField(&field.error))
            } else {
                field.node.violation(column.as_ref(), row)
            }
        })
    }

    /// Ghi các trường của một dòng nối tiếp nhau.
    pub(super) fn write(&self, columns: &[ArrayRef], row: usize, out: &mut Vec<u8>) -> Result<()> {
        for (field, column) in self.fields.iter().zip(columns) {
            field.node.write(column.as_ref(), row, out)?;
        }
        Ok(())
    }
}

impl Node {
    fn new(
        node: &proto::AvroWriteType,
        data_type: &DataType,
        write: &proto::AvroWrite,
    ) -> Result<Self> {
        use proto::avro_write_type::Kind;
        let only_child = |data_type: &DataType| match node.children.as_slice() {
            [child] => Self::new(child, data_type, write).map(Box::new),
            _ => Err(mismatch()),
        };
        let value = match (node.kind(), data_type) {
            (Kind::Boolean, DataType::Boolean) => Value::Boolean,
            (Kind::Int, DataType::Int8) => Value::Int8,
            (Kind::Int, DataType::Int16) => Value::Int16,
            (Kind::Int, DataType::Int32) => Value::Int32,
            (Kind::Long, DataType::Int64) => Value::Int64,
            (Kind::Long, DataType::Timestamp(TimeUnit::Microsecond, None)) => Value::TimestampNtz,
            (Kind::Float, DataType::Float32) => Value::Float,
            (Kind::Double, DataType::Float64) => Value::Double,
            (Kind::Date, DataType::Date32) => Value::Date(write.min_date),
            (Kind::Timestamp, DataType::Timestamp(TimeUnit::Microsecond, Some(_))) => {
                Value::Timestamp(write.min_timestamp)
            }
            (Kind::Time, DataType::Int64) => Value::Time,
            (Kind::Decimal, DataType::Decimal128(_, _)) => Value::Decimal(
                usize::try_from(node.size)
                    .ok()
                    .filter(|size| (1..=16).contains(size))
                    .ok_or_else(mismatch)?,
            ),
            (Kind::Bytes, DataType::Binary) => Value::Bytes,
            (Kind::Array, DataType::List(element)) => {
                Value::Array(only_child(element.data_type())?)
            }
            (Kind::Map, DataType::Map(entries, _)) => match entries.data_type() {
                DataType::Struct(pair)
                    if pair.len() == 2 && pair[0].data_type() == &DataType::Binary =>
                {
                    Value::Map(only_child(pair[1].data_type())?)
                }
                _ => return Err(mismatch()),
            },
            (Kind::Struct, DataType::Struct(fields)) => {
                let types: Vec<&DataType> = fields.iter().map(|field| field.data_type()).collect();
                Value::Struct(Record::new(node, &types, write)?)
            }
            _ => return Err(mismatch()),
        };
        Ok(Self {
            nullable: node.nullable,
            value,
        })
    }

    fn needs_check(&self) -> bool {
        match &self.value {
            Value::Date(min) => min.is_some(),
            Value::Timestamp(min) => min.is_some(),
            Value::Array(child) | Value::Map(child) => child.needs_check(),
            Value::Struct(record) => record.needs_check(),
            _ => false,
        }
    }

    /// Dòng `row` của `array` không null.
    fn violation(&self, array: &dyn Array, row: usize) -> Option<Violation<'_>> {
        match &self.value {
            Value::Date(Some(min)) => {
                (array.as_primitive::<Date32Type>().value(row) < *min).then_some(Violation::Rebase)
            }
            Value::Timestamp(Some(min)) => {
                (array.as_primitive::<TimestampMicrosecondType>().value(row) < *min)
                    .then_some(Violation::Rebase)
            }
            Value::Array(child) => {
                let list = array.as_list::<i32>();
                child.items(list.values().as_ref(), range(list.value_offsets(), row))
            }
            Value::Map(child) => {
                let map = array.as_map();
                child.items(map.values().as_ref(), range(map.value_offsets(), row))
            }
            Value::Struct(record) => record.violation(array.as_struct().columns(), row),
            _ => None,
        }
    }

    /// Lỗi đầu tiên của các phần tử không null.
    fn items(&self, values: &dyn Array, mut indices: Range<usize>) -> Option<Violation<'_>> {
        indices.find_map(|index| {
            values
                .is_valid(index)
                .then(|| self.violation(values, index))
                .flatten()
        })
    }

    fn write(&self, array: &dyn Array, row: usize, out: &mut Vec<u8>) -> Result<()> {
        if array.is_null(row) {
            if !self.nullable {
                return Err(EngineError::internal(
                    "AvroWrite gặp null ở chỗ schema không cho null",
                ));
            }
            // Nhánh null đứng thứ hai trong union
            long(1, out);
            return Ok(());
        }
        if self.nullable {
            long(0, out);
        }
        macro_rules! value {
            ($type:ty) => {
                array.as_primitive::<$type>().value(row)
            };
        }
        match &self.value {
            Value::Boolean => out.push(u8::from(array.as_boolean().value(row))),
            Value::Int8 => long(i64::from(value!(Int8Type)), out),
            Value::Int16 => long(i64::from(value!(Int16Type)), out),
            Value::Int32 => long(i64::from(value!(Int32Type)), out),
            Value::Int64 => long(value!(Int64Type), out),
            Value::Float => out.extend_from_slice(&value!(Float32Type).to_le_bytes()),
            Value::Double => out.extend_from_slice(&value!(Float64Type).to_le_bytes()),
            Value::Date(_) => long(i64::from(value!(Date32Type)), out),
            Value::Timestamp(_) | Value::TimestampNtz => {
                long(value!(TimestampMicrosecondType), out)
            }
            // Giống DateTimeUtils.nanosToMicros
            Value::Time => long(value!(Int64Type).div_euclid(1000), out),
            // Số bù hai big endian mở rộng dấu cho đủ cỡ fixed
            Value::Decimal(size) => {
                out.extend_from_slice(&value!(Decimal128Type).to_be_bytes()[16 - *size..])
            }
            Value::Bytes => bytes(array.as_binary::<i32>().value(row), out),
            Value::Array(child) => {
                let list = array.as_list::<i32>();
                let indices = range(list.value_offsets(), row);
                if !indices.is_empty() {
                    long(indices.len() as i64, out);
                }
                for index in indices {
                    child.write(list.values().as_ref(), index, out)?;
                }
                out.push(0);
            }
            Value::Map(child) => {
                let map = array.as_map();
                let indices = range(map.value_offsets(), row);
                let keys = map.keys().as_binary::<i32>();
                let texts: Vec<_> = indices
                    .clone()
                    .map(|index| java_text(keys.value(index)))
                    .collect();
                let order = hash_map_order(&texts)?;
                if !order.is_empty() {
                    long(order.len() as i64, out);
                }
                for (key, value) in order {
                    bytes(texts[key].as_bytes(), out);
                    child.write(map.values().as_ref(), indices.start + value, out)?;
                }
                out.push(0);
            }
            Value::Struct(record) => record.write(array.as_struct().columns(), row, out)?,
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        BinaryBuilder, Int32Array, Int32Builder, ListArray, MapBuilder, StructArray,
    };
    use arrow::datatypes::Field;

    use super::*;

    fn encoded(value: i64) -> Vec<u8> {
        let mut out = Vec::new();
        long(value, &mut out);
        out
    }

    fn node(kind: proto::avro_write_type::Kind, nullable: bool) -> proto::AvroWriteType {
        proto::AvroWriteType {
            kind: kind as i32,
            nullable,
            ..Default::default()
        }
    }

    fn written(schema: &proto::AvroWriteType, column: ArrayRef, row: usize) -> Vec<u8> {
        let write = proto::AvroWrite::default();
        let node = Node::new(schema, column.data_type(), &write).unwrap();
        let mut out = Vec::new();
        node.write(column.as_ref(), row, &mut out).unwrap();
        out
    }

    #[test]
    fn zigzag_theo_dac_ta_avro() {
        // Bảng ví dụ trong đặc tả Avro, mục Binary Encoding
        assert_eq!(encoded(0), [0x00]);
        assert_eq!(encoded(-1), [0x01]);
        assert_eq!(encoded(1), [0x02]);
        assert_eq!(encoded(-2), [0x03]);
        assert_eq!(encoded(2), [0x04]);
        assert_eq!(encoded(63), [0x7e]);
        assert_eq!(encoded(64), [0x80, 0x01]);
        assert_eq!(encoded(-64), [0x7f]);
        assert_eq!(encoded(-65), [0x81, 0x01]);
    }

    #[test]
    fn thu_tu_khoa_nhu_hash_map_cua_java() {
        // Tính tay theo HashMap.putVal và resize của Java
        assert_eq!(hash_map_order(&["b", "a"]).unwrap(), [(1, 1), (0, 0)]);
        assert_eq!(hash_map_order(&["b", "a", "b"]).unwrap(), [(1, 1), (0, 2)]);
        // BB và Aa cùng mã băm nên giữ thứ tự chèn
        assert_eq!(hash_map_order(&["BB", "Aa"]).unwrap(), [(0, 0), (1, 1)]);
        let order = hash_map_order(&["e", "b", "a"]).unwrap();
        assert_eq!(order, [(0, 0), (2, 2), (1, 1)]);
    }

    #[test]
    fn nhieu_khoa_trung_bam_thi_bao_loi() {
        let colliding = |blocks: u32| -> Vec<String> {
            (0..1u32 << blocks)
                .map(|bits| {
                    (0..blocks)
                        .map(|block| if (bits >> block) & 1 == 0 { "Aa" } else { "BB" })
                        .collect()
                })
                .collect()
        };
        let few = colliding(3);
        let order = hash_map_order(&few).unwrap();
        assert!(order.iter().map(|entry| entry.0).eq(0..8));
        assert!(hash_map_order(&colliding(4)).is_err());
    }

    #[test]
    fn map_va_array_ghi_theo_khoi() {
        use proto::avro_write_type::Kind;
        let mut builder = MapBuilder::new(None, BinaryBuilder::new(), Int32Builder::new());
        builder.keys().append_value(b"b");
        builder.values().append_value(1);
        builder.keys().append_value(b"a");
        builder.values().append_null();
        builder.append(true).unwrap();
        let mut schema = node(Kind::Map, false);
        schema.children = vec![node(Kind::Int, true)];
        let output = written(&schema, Arc::new(builder.finish()), 0);
        assert_eq!(
            output,
            [0x04, 0x02, b'a', 0x02, 0x02, b'b', 0x00, 0x02, 0x00]
        );

        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), None]),
            Some(vec![]),
        ]));
        schema.kind = Kind::Array as i32;
        let output = written(&schema, Arc::clone(&list), 0);
        assert_eq!(output, [0x04, 0x00, 0x02, 0x02, 0x00]);
        assert_eq!(written(&schema, list, 1), [0x00]);
    }

    #[test]
    fn truong_null_chon_nhanh_thu_hai() {
        use proto::avro_write_type::Kind;
        let child: ArrayRef = Arc::new(Int32Array::from(vec![Some(3), None]));
        let field = Arc::new(Field::new("c0", DataType::Int32, true));
        let column: ArrayRef = Arc::new(StructArray::from(vec![(field, child)]));
        let mut schema = node(Kind::Struct, true);
        schema.children = vec![node(Kind::Int, true)];
        assert_eq!(written(&schema, Arc::clone(&column), 0), [0x00, 0x00, 0x06]);
        assert_eq!(written(&schema, column, 1), [0x00, 0x02]);
    }
}
