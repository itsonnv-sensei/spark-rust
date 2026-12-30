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

//! VARIANT không shred của Parquet, đọc thành STRUCT gồm value rồi metadata.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, StructArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Fields};
use parquet::basic::{ConvertedType, Repetition, Type as PhysicalType};
use parquet::schema::types::Type;

use super::schema::Shape;

/// Đối chiếu một nhóm VARIANT của file. None là dạng để Spark đọc, gồm cả dạng shred.
pub(super) fn walk(
    node: &Type,
    first: usize,
    targets: &Fields,
    limit: u32,
    leaves: &mut Vec<(usize, DataType)>,
) -> Option<Shape> {
    let converted = node.get_basic_info().converted_type();
    if !node.is_group() || converted != ConvertedType::NONE || targets.len() != 2 {
        return None;
    }
    let [one, two] = node.get_fields() else {
        return None;
    };
    if !is_raw_binary(one) || !is_raw_binary(two) {
        return None;
    }
    let value = match (one.name(), two.name()) {
        ("value", "metadata") => 0,
        ("metadata", "value") => 1,
        _ => return None,
    };
    leaves.extend([(first, DataType::Binary), (first + 1, DataType::Binary)]);
    Some(Shape::Variant { value, limit })
}

/// BYTE_ARRAY bắt buộc và không chú thích.
fn is_raw_binary(field: &Type) -> bool {
    let info = field.get_basic_info();
    field.is_primitive()
        && field.get_physical_type() == PhysicalType::BYTE_ARRAY
        && info.has_repetition()
        && info.repetition() == Repetition::REQUIRED
        && info.converted_type() == ConvertedType::NONE
        && info.logical_type_ref().is_none()
}

/// Xếp value rồi metadata, `value` là 0 hoặc 1. None khi hàm dựng Variant của Spark sẽ báo lỗi.
pub(super) fn assemble(
    array: &ArrayRef,
    fields: &Fields,
    value: usize,
    limit: u32,
) -> Option<ArrayRef> {
    let read = array.as_struct_opt()?;
    let metadata = read.columns().get(1 - value)?;
    let value = read.columns().get(value)?;
    if limit > 0 && !well_formed(value, metadata, read.nulls(), limit) {
        return None;
    }
    let columns = vec![Arc::clone(value), Arc::clone(metadata)];
    let nulls = read.nulls().cloned();
    Some(Arc::new(
        StructArray::try_new(fields.clone(), columns, nulls).ok()?,
    ))
}

/// Bọc VARIANT thành STRUCT một trường, VARIANT null thì cả struct bọc là null như Spark.
pub(super) fn wrap(column: ArrayRef, fields: &Fields) -> Option<ArrayRef> {
    let nulls = column.nulls().cloned();
    Some(Arc::new(
        StructArray::try_new(fields.clone(), vec![column], nulls).ok()?,
    ))
}

/// Điều kiện của hàm dựng Variant: metadata phiên bản 1, hai phần không quá giới hạn.
fn well_formed(
    value: &ArrayRef,
    metadata: &ArrayRef,
    nulls: Option<&NullBuffer>,
    limit: u32,
) -> bool {
    let (Some(value), Some(metadata)) = (
        value.as_binary_opt::<i32>(),
        metadata.as_binary_opt::<i32>(),
    ) else {
        return false;
    };
    let limit = limit as usize;
    (0..metadata.len())
        .filter(|&row| !nulls.is_some_and(|n| n.is_null(row)))
        .all(|row| {
            let header = metadata.value(row);
            header.first().is_some_and(|byte| byte & 0x0F == 1)
                && header.len() <= limit
                && value.value(row).len() <= limit
        })
}

#[cfg(test)]
mod tests {
    use arrow::array::BinaryArray;
    use arrow::datatypes::Field;
    use parquet::schema::parser::parse_message_type;

    use super::*;

    fn targets() -> Fields {
        Fields::from(vec![
            Field::new("c0", DataType::Binary, false),
            Field::new("c1", DataType::Binary, false),
        ])
    }

    fn walk_one(group: &str) -> Option<Shape> {
        let message = format!("message schema {{ optional group f {{ {group} }} }}");
        let schema = parse_message_type(&message).unwrap();
        walk(&schema.get_fields()[0], 0, &targets(), 0, &mut Vec::new())
    }

    /// Theo `convertVariantField` của `ParquetSchemaConverter`: đúng hai trường value, metadata.
    #[test]
    fn nhan_dang_khong_shred() {
        for (group, value) in [
            ("required binary value; required binary metadata;", 0),
            ("required binary metadata; required binary value;", 1),
        ] {
            let expected = Shape::Variant { value, limit: 0 };
            assert_eq!(walk_one(group), Some(expected), "{group}");
        }
        for group in [
            "required binary metadata; optional binary value; optional int64 typed_value;",
            "required binary metadata; optional binary value;",
            "required binary metadata; required int32 value;",
            "required binary metadata; required binary value (UTF8);",
        ] {
            assert_eq!(walk_one(group), None, "{group}");
        }
    }

    /// Như hàm dựng `Variant`: nửa thấp byte đầu của metadata là phiên bản 1.
    #[test]
    fn metadata_hong_bi_tu_choi() {
        let check = |metadata: &[u8]| {
            let column = |name: &str, bytes: &[u8]| {
                let field = Arc::new(Field::new(name, DataType::Binary, false));
                let array: ArrayRef = Arc::new(BinaryArray::from(vec![bytes]));
                (field, array)
            };
            let columns = vec![column("value", &[0]), column("metadata", metadata)];
            let read: ArrayRef = Arc::new(StructArray::from(columns));
            assemble(&read, &targets(), 0, 16)
        };
        assert!(check(&[1, 0, 0]).is_some());
        assert!(check(&[2, 0, 0]).is_none());
        assert!(check(&[]).is_none());
        assert!(check(&[1; 17]).is_none());
    }
}
