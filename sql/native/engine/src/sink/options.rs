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

//! Cấu hình riêng từng cột và field ID khi ghi, theo ParquetOutputFormat của parquet-java.

use std::sync::Arc;

use ::parquet::basic::{LogicalType, Type as PhysicalType};
use ::parquet::file::properties::WriterPropertiesBuilder;
use ::parquet::schema::types::{ColumnPath, SchemaDescriptor, Type as SchemaType, TypePtr};

use crate::error::{EngineError, Result};
use crate::proto;

/// Số bit lớn nhất và nhỏ nhất của BlockSplitBloomFilter.
const MAX_BITS: u64 = (128 << 20) * 8;
const MIN_BITS: u64 = 256;
/// Giá trị mặc định của parquet.bloom.filter.max.bytes và parquet.bloom.filter.fpp.
const DEFAULT_MAX_BYTES: u64 = 1 << 20;
const DEFAULT_FPP: f64 = 0.01;

/// Cấu hình của đúng cột này, đường dẫn nối bằng dấu chấm như khoá key#column.
fn setting<'a>(
    write: &'a proto::ParquetWrite,
    path: &ColumnPath,
) -> Option<&'a proto::ParquetColumnSetting> {
    write.column_settings.iter().find(|setting| {
        let parts = path.parts().iter().map(String::as_str);
        parts.eq(setting.path.split('.'))
    })
}

/// Bật tắt từ điển cho từng cột có cấu hình riêng.
pub(super) fn dictionary(
    write: &proto::ParquetWrite,
    schema: &SchemaDescriptor,
    mut builder: WriterPropertiesBuilder,
) -> WriterPropertiesBuilder {
    for column in schema.columns() {
        if let Some(enabled) = setting(write, column.path()).and_then(|s| s.dictionary) {
            builder = builder.set_column_dictionary_enabled(column.path().clone(), enabled);
        }
    }
    builder
}

/// Số byte bloom filter của từng cột lá, None là cột không ghi.
pub(super) fn bloom_sizes(
    write: &proto::ParquetWrite,
    schema: &SchemaDescriptor,
) -> Vec<Option<usize>> {
    let max = match write.bloom_max_bytes {
        0 => DEFAULT_MAX_BYTES,
        max => max,
    };
    schema
        .columns()
        .iter()
        .map(|column| {
            // parquet-java không băm giá trị BOOLEAN
            if column.physical_type() == PhysicalType::BOOLEAN {
                return None;
            }
            let setting = setting(write, column.path());
            let enabled = setting
                .and_then(|s| s.bloom_filter)
                .unwrap_or(write.bloom_filter);
            enabled.then(|| {
                let ndv = setting.and_then(|s| s.bloom_ndv);
                let fpp = setting.and_then(|s| s.bloom_fpp).unwrap_or(DEFAULT_FPP);
                bloom_bytes(ndv, fpp, max)
            })
        })
        .collect()
}

/// Cỡ bitset theo BlockSplitBloomFilter, không khai ndv thì lấy trần max.
fn bloom_bytes(ndv: Option<u64>, fpp: f64, max: u64) -> usize {
    let bytes = match ndv {
        None => max,
        Some(ndv) => {
            let bits = -8.0 * ndv as f64 / (1.0 - fpp.powf(1.0 / 8.0)).ln();
            // Âm hoặc vượt trần thì lấy trần của parquet-java
            let bits = if bits < 0.0 || bits > MAX_BITS as f64 {
                MAX_BITS
            } else {
                bits as u64
            };
            (bits.max(MIN_BITS).next_power_of_two() / 8).min(max)
        }
    };
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

/// Gắn field ID vào schema theo đường dẫn của kế hoạch, như SparkToParquetSchemaConverter.
pub(super) fn with_field_ids(
    fields: Vec<TypePtr>,
    write: &proto::ParquetWrite,
) -> Result<Vec<TypePtr>> {
    if write.field_ids.is_empty() {
        return Ok(fields);
    }
    fields
        .iter()
        .zip(&write.columns)
        .enumerate()
        .map(|(at, (field, column))| tag(field, column, &mut vec![at as u32], write))
        .collect()
}

fn missing() -> EngineError {
    EngineError::internal("schema ghi thiếu trường con")
}

/// Trường con thứ `at` của một nhóm trong schema Parquet.
fn child_of(node: &TypePtr, at: usize) -> Result<&TypePtr> {
    node.is_group()
        .then(|| node.get_fields().get(at))
        .flatten()
        .ok_or_else(missing)
}

/// Dựng lại một nhóm với các trường con và field ID mới.
fn regroup(node: &TypePtr, fields: Vec<TypePtr>, id: Option<i32>) -> Result<TypePtr> {
    let info = node.get_basic_info();
    let mut builder = SchemaType::group_type_builder(info.name())
        .with_converted_type(info.converted_type())
        .with_logical_type(info.logical_type_ref().cloned())
        .with_fields(fields)
        .with_id(id);
    if info.has_repetition() {
        builder = builder.with_repetition(info.repetition());
    }
    builder.build().map(Arc::new).map_err(EngineError::internal)
}

/// Gắn field ID cho con thứ `at` của một nút.
fn tag_child(
    node: &TypePtr,
    parent: &proto::ParquetWriteColumn,
    at: usize,
    path: &mut Vec<u32>,
    write: &proto::ParquetWrite,
) -> Result<TypePtr> {
    let column = parent.children.get(at).ok_or_else(missing)?;
    path.push(at as u32);
    let tagged = tag(node, column, path, write);
    path.pop();
    tagged
}

/// Gắn field ID cho nút ở `path` rồi tới các nút con.
fn tag(
    node: &TypePtr,
    column: &proto::ParquetWriteColumn,
    path: &mut Vec<u32>,
    write: &proto::ParquetWrite,
) -> Result<TypePtr> {
    let id = write
        .field_ids
        .iter()
        .find(|field| field.path == *path)
        .map(|field| field.id);
    let info = node.get_basic_info();
    let fields = match node.as_ref() {
        SchemaType::PrimitiveType {
            physical_type,
            type_length,
            scale,
            precision,
            ..
        } => {
            let Some(id) = id else {
                return Ok(Arc::clone(node));
            };
            let primitive = SchemaType::primitive_type_builder(info.name(), *physical_type)
                .with_repetition(info.repetition())
                .with_converted_type(info.converted_type())
                .with_logical_type(info.logical_type_ref().cloned())
                .with_length(*type_length)
                .with_precision(*precision)
                .with_scale(*scale)
                .with_id(Some(id))
                .build();
            return primitive.map(Arc::new).map_err(EngineError::internal);
        }
        SchemaType::GroupType { fields, .. } => fields,
    };
    let children = match info.logical_type_ref() {
        Some(LogicalType::List) => {
            let repeated = child_of(node, 0)?;
            let element = column.children.first().ok_or_else(missing)?;
            // Dạng hai lớp cũ thì chính trường lặp là phần tử
            if write.legacy_decimal && !element.nullable {
                vec![tag_child(repeated, column, 0, path, write)?]
            } else {
                let item = tag_child(child_of(repeated, 0)?, column, 0, path, write)?;
                vec![regroup(repeated, vec![item], None)?]
            }
        }
        Some(LogicalType::Map) => {
            let entries = child_of(node, 0)?;
            let key = tag_child(child_of(entries, 0)?, column, 0, path, write)?;
            let value = tag_child(child_of(entries, 1)?, column, 1, path, write)?;
            vec![regroup(entries, vec![key, value], None)?]
        }
        _ => {
            let mut children = Vec::with_capacity(fields.len());
            for (at, field) in fields.iter().enumerate() {
                children.push(tag_child(field, column, at, path, write)?);
            }
            children
        }
    };
    regroup(node, children, id)
}

#[cfg(test)]
mod tests {
    use ::parquet::file::properties::WriterProperties;
    use ::parquet::schema::parser::parse_message_type;

    use super::*;

    fn column(name: &str, children: Vec<proto::ParquetWriteColumn>) -> proto::ParquetWriteColumn {
        proto::ParquetWriteColumn {
            name: name.to_string(),
            nullable: true,
            children,
            ..Default::default()
        }
    }

    #[test]
    fn co_bitset_nhu_block_split_bloom_filter() {
        // ndv 1000 và fpp 0.01 cần 9682 bit, làm tròn lên 16384 bit
        assert_eq!(bloom_bytes(Some(1000), 0.01, 1 << 20), 2048);
        assert_eq!(bloom_bytes(Some(1), 0.01, 1 << 20), 32);
        assert_eq!(bloom_bytes(None, 0.01, 1 << 20), 1 << 20);
        assert_eq!(bloom_bytes(Some(u64::MAX), 0.01, 1 << 20), 1 << 20);
    }

    #[test]
    fn cau_hinh_rieng_tung_cot() {
        // ColumnConfigParser: khoá key#column thắng giá trị chung
        let message = "message m { optional boolean b; optional int32 i; \
                       optional group s { optional binary t; } }";
        let schema = Arc::new(parse_message_type(message).unwrap());
        let schema = SchemaDescriptor::new(schema);
        let setting = |path: &str| proto::ParquetColumnSetting {
            path: path.to_string(),
            ..Default::default()
        };
        let mut counted = setting("i");
        counted.bloom_filter = Some(true);
        counted.bloom_ndv = Some(1000);
        let mut nested = setting("s.t");
        nested.dictionary = Some(false);
        let write = proto::ParquetWrite {
            column_settings: vec![counted, nested],
            ..Default::default()
        };
        assert_eq!(bloom_sizes(&write, &schema), vec![None, Some(2048), None]);
        let properties = dictionary(&write, &schema, WriterProperties::builder()).build();
        let path = ColumnPath::from(vec!["s".to_string(), "t".to_string()]);
        assert!(!properties.dictionary_enabled(&path));
        assert!(properties.dictionary_enabled(&ColumnPath::from("i")));

        let write = proto::ParquetWrite {
            bloom_filter: true,
            ..Default::default()
        };
        let all = Some(1 << 20);
        assert_eq!(bloom_sizes(&write, &schema), vec![None, all, all]);
    }

    #[test]
    fn gan_field_id_theo_duong_dan() {
        let message = "message spark_schema { optional group s { optional int32 a; } \
                       optional group l (LIST) { repeated group list { \
                       optional group element { optional int32 x; } } } }";
        let schema = parse_message_type(message).unwrap();
        let leaf = |name: &str| column(name, vec![]);
        let id_of = |path: Vec<u32>, id: i32| proto::ParquetFieldId { path, id };
        let write = proto::ParquetWrite {
            columns: vec![
                column("s", vec![leaf("a")]),
                column("l", vec![column("element", vec![leaf("x")])]),
            ],
            field_ids: vec![
                id_of(vec![0], 1),
                id_of(vec![0, 0], 2),
                id_of(vec![1, 0, 0], 3),
            ],
            ..Default::default()
        };
        let fields = with_field_ids(schema.get_fields().to_vec(), &write).unwrap();
        let id = |node: &TypePtr| {
            let info = node.get_basic_info();
            info.has_id().then(|| info.id())
        };
        assert_eq!(id(&fields[0]), Some(1));
        assert_eq!(id(&fields[0].get_fields()[0]), Some(2));
        assert_eq!(id(&fields[1]), None);
        let element = &fields[1].get_fields()[0].get_fields()[0];
        assert_eq!(id(element), None);
        assert_eq!(id(&element.get_fields()[0]), Some(3));
    }
}
