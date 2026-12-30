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

//! Đối chiếu schema file Parquet với kế hoạch theo mục 10.2 của `HO_TRO.md`.

use std::sync::Arc;

use arrow::array::{new_null_array, Array, ArrayRef, AsArray, ListArray, MapArray, StructArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, FieldRef, Fields, Float32Type, Float64Type, Int16Type,
    Int32Type, Int64Type, Int8Type, Schema, TimeUnit, TimestampMicrosecondType,
};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::basic::{ConvertedType, LogicalType, TimeUnit as ParquetTimeUnit};
use parquet::basic::{Repetition, Type as PhysicalType};
use parquet::file::metadata::{
    ColumnChunkMetaData, ParquetMetaData, ParquetMetaDataOptions, ParquetMetaDataReader,
};
use parquet::schema::types::{BasicTypeInfo, SchemaDescriptor, Type, TypePtr};

use crate::error::{EngineError, Result};
use crate::proto;

use super::{calendar, field_id, variant};

const SPARK_VERSION: &str = "org.apache.spark.version";
const LEGACY_DATETIME: &str = "org.apache.spark.legacyDateTime";
const LEGACY_INT96: &str = "org.apache.spark.legacyINT96";

/// Cột Spark tự sinh số thứ tự dòng trong file.
pub(super) const ROW_INDEX: &str = "_tmp_metadata_row_index";

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Trước bản này parquet-mr ghi sai chuỗi DELTA_BYTE_ARRAY và kích thước cột, crate không sửa lại.
const FIRST_SAFE_PARQUET_MR: (u32, u32) = (1, 8);

/// Vị trí của một cột cần đọc trong file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Column {
    /// Vị trí trong các trường gốc của schema.
    pub root: usize,
    /// Cột lá đầu tiên được đọc, dùng để tra metadata của row group.
    pub leaf: usize,
}

/// Cách ghép mảng đọc được thành kiểu của kế hoạch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Shape {
    Leaf,
    /// Số nguyên không dấu, bit cao nhất không phải bit dấu.
    Unsigned,
    /// TIME đổi sang nano giây bằng `scale` rồi cắt về bội của `unit`.
    Time {
        scale: i64,
        unit: i64,
    },
    List(Box<Shape>),
    Map(Box<Shape>, Box<Shape>),
    /// Mỗi trường gồm vị trí trong struct đọc được, None là trường file không có.
    Struct(Vec<(Option<usize>, Shape)>),
    /// VARIANT không shred, `value` là vị trí cột value trong struct đọc được.
    Variant {
        value: usize,
        limit: u32,
    },
    /// Struct một trường bọc VARIANT.
    Wrap(Box<Shape>),
    /// Ngày giờ phải đổi đơn vị hoặc đổi lịch.
    Datetime(calendar::Datetime),
}

impl Shape {
    /// Cột không lồng nhau.
    pub(super) fn is_flat(&self) -> bool {
        matches!(
            self,
            Shape::Leaf | Shape::Unsigned | Shape::Time { .. } | Shape::Datetime(_)
        )
    }
}

/// Một cột lá phải đọc.
#[derive(Debug)]
pub(super) struct Leaf {
    /// Vị trí trong các cột lá của file.
    pub index: usize,
    /// Vị trí cột của kế hoạch chứa lá này.
    pub column: usize,
    pub data_type: DataType,
}

/// Kết quả đối chiếu các cột cần đọc.
#[derive(Debug)]
pub(super) struct Mapping {
    /// Theo thứ tự cột của kế hoạch, None là cột không đọc từ file.
    pub columns: Vec<Option<Column>>,
    /// Song song với `columns`.
    pub shapes: Vec<Option<Shape>>,
    /// Tăng dần theo vị trí trong file.
    pub leaves: Vec<Leaf>,
}

/// Tìm từng cột theo tên. `widen` chỉ bật khi Spark đọc bằng bộ đọc vector.
pub(super) fn map_columns(
    descriptor: &SchemaDescriptor,
    fields: &[FieldRef],
    names: &[proto::ParquetField],
    case_sensitive: bool,
    widen: bool,
) -> Result<Mapping> {
    // Java toLowerCase(Locale.ROOT) và to_lowercase của Rust cùng theo bảng Unicode.
    let key = |name: &str| {
        if case_sensitive {
            name.to_string()
        } else {
            name.to_lowercase()
        }
    };
    let roots = descriptor.root_schema().get_fields();
    let root_names: Vec<String> = roots.iter().map(|root| key(root.name())).collect();
    let requested: Vec<String> = fields.iter().map(|f| key(f.name())).collect();
    let mut mapping = Mapping {
        columns: Vec::with_capacity(fields.len()),
        shapes: Vec::with_capacity(fields.len()),
        leaves: Vec::new(),
    };
    for (position, field) in fields.iter().enumerate() {
        let wanted = key(field.name());
        if field.name() == ROW_INDEX {
            // File có sẵn cột trùng tên thì để Spark quyết định.
            if root_names.contains(&wanted) || field.data_type() != &DataType::Int64 {
                return Err(unsupported(format!("cột {ROW_INDEX} không sinh được")));
            }
            mapping.columns.push(None);
            mapping.shapes.push(None);
            continue;
        }
        let id = names.get(position).and_then(|name| name.field_id);
        let Some(found) = field_id::find(roots, &root_names, &wanted, id, &requested) else {
            let message = format!("cột {} khớp nhiều trường trong file", field.name());
            return Err(unsupported(message));
        };
        let Some(root) = found else {
            if !field.is_nullable() {
                // Spark báo lỗi thay vì trả null.
                return Err(unsupported(format!("thiếu cột NOT NULL {}", field.name())));
            }
            mapping.columns.push(None);
            mapping.shapes.push(None);
            continue;
        };
        // Đọc theo field ID thì một trường của file không phục vụ hai cột
        let twice = mapping.columns.iter().zip(names).any(|(column, name)| {
            let same = column.is_some_and(|c| c.root == root);
            same && (id.is_some() || name.field_id.is_some())
        });
        if twice {
            let message = format!("cột {} dùng chung một trường của file", field.name());
            return Err(unsupported(message));
        }
        let mismatch = || {
            unsupported(format!(
                "cột {} không đọc được thành kiểu {}",
                field.name(),
                field.data_type()
            ))
        };
        let node = roots
            .get(root)
            .filter(|t| is_single(t))
            .ok_or_else(mismatch)?;
        let first = (0..descriptor.num_columns())
            .find(|&leaf| descriptor.get_column_root_idx(leaf) == root)
            .ok_or_else(|| unsupported(format!("cột {} không có dữ liệu", node.name())))?;
        let mut picked = Vec::new();
        let walker = Walker { key: &key, widen };
        let shape = walker
            .walk(
                node,
                first,
                field.data_type(),
                names.get(position),
                &mut picked,
            )
            .ok_or_else(mismatch)?;
        let leaf = picked
            .iter()
            .map(|(index, _)| *index)
            .min()
            .ok_or_else(mismatch)?;
        mapping.columns.push(Some(Column { root, leaf }));
        mapping.shapes.push(Some(shape));
        mapping
            .leaves
            .extend(picked.into_iter().map(|(index, data_type)| Leaf {
                index,
                column: position,
                data_type,
            }));
    }
    check_shared_roots(&mapping, fields)?;
    mapping.leaves.sort_by_key(|leaf| leaf.index);
    Ok(mapping)
}

/// Hai cột cùng đọc một trường gốc chỉ nhận khi cả hai là cột phẳng.
fn check_shared_roots(mapping: &Mapping, fields: &[FieldRef]) -> Result<()> {
    let present: Vec<(usize, bool, &FieldRef)> = mapping
        .columns
        .iter()
        .zip(&mapping.shapes)
        .zip(fields)
        .filter_map(|((column, shape), field)| {
            Some(((*column)?.root, shape.as_ref()?.is_flat(), field))
        })
        .collect();
    for (position, &(root, flat, field)) in present.iter().enumerate() {
        let shared = present
            .iter()
            .skip(position + 1)
            .any(|&(other, other_flat, _)| other == root && !(flat && other_flat));
        if shared {
            let message = format!("cột {} bị đọc hai lần", field.name());
            return Err(unsupported(message));
        }
    }
    Ok(())
}

/// Duyệt song song cây schema của file và kiểu của kế hoạch.
struct Walker<'a> {
    key: &'a dyn Fn(&str) -> String,
    widen: bool,
}

impl Walker<'_> {
    /// `first` là cột lá đầu tiên của `node`. None khi file có dạng không đọc được.
    fn walk(
        &self,
        node: &Type,
        first: usize,
        target: &DataType,
        names: Option<&proto::ParquetField>,
        leaves: &mut Vec<(usize, DataType)>,
    ) -> Option<Shape> {
        match target {
            DataType::Struct(fields) => {
                let names = names?;
                if names.variant {
                    variant::walk(node, first, fields, names.variant_limit, leaves)
                } else if names.variant_struct {
                    let ([field], [inner]) = (&fields[..], names.children.as_slice()) else {
                        return None;
                    };
                    let shape = self.walk(node, first, field.data_type(), Some(inner), leaves)?;
                    Some(Shape::Wrap(Box::new(shape)))
                } else {
                    self.walk_struct(node, first, fields, names, leaves)
                }
            }
            DataType::List(element) => {
                let [name] = names?.children.as_slice() else {
                    return None;
                };
                let repeated = list_child(node)?;
                let item = if repeated_is_element(node.name(), repeated)? {
                    repeated
                } else {
                    repeated.get_fields().first()?
                };
                let shape = self.walk(item, first, element.data_type(), Some(name), leaves)?;
                Some(Shape::List(Box::new(shape)))
            }
            DataType::Map(entries, _) => {
                let DataType::Struct(pair) = entries.data_type() else {
                    return None;
                };
                let ([key_target, value_target], [key_name, value_name]) =
                    (&pair[..], names?.children.as_slice())
                else {
                    return None;
                };
                let (key, value) = map_children(node)?;
                let data_type = key_target.data_type();
                let key_shape = self.walk(key, first, data_type, Some(key_name), leaves)?;
                let second = first + leaf_count(key);
                let data_type = value_target.data_type();
                let value_shape = self.walk(value, second, data_type, Some(value_name), leaves)?;
                Some(Shape::Map(Box::new(key_shape), Box::new(value_shape)))
            }
            _ => {
                if !node.is_primitive() {
                    return None;
                }
                // INTERVAL không nới kiểu và không nhận số không dấu
                let exact = names.is_some_and(|name| name.exact);
                let unsigned = unsigned_width(node.get_basic_info()).is_some();
                if exact && (unsigned || !compatible(node, target)) {
                    return None;
                }
                let precision = names.and_then(|name| name.time_precision);
                let shape = leaf_shape(node, target, precision, self.widen)?;
                leaves.push((first, target.clone()));
                Some(shape)
            }
        }
    }

    /// Trường file không có nhận null. Phải còn một trường có mặt để biết struct nào null.
    fn walk_struct(
        &self,
        node: &Type,
        first: usize,
        targets: &Fields,
        names: &proto::ParquetField,
        leaves: &mut Vec<(usize, DataType)>,
    ) -> Option<Shape> {
        if !is_plain_group(node) || targets.is_empty() || names.children.len() != targets.len() {
            return None;
        }
        let children = node.get_fields();
        let keys: Vec<String> = children.iter().map(|c| (self.key)(c.name())).collect();
        let requested: Vec<String> = names
            .children
            .iter()
            .map(|name| (self.key)(&name.name))
            .collect();
        let mut chosen: Vec<Option<usize>> = Vec::with_capacity(targets.len());
        for (position, (name, wanted)) in names.children.iter().zip(&requested).enumerate() {
            if requested.iter().take(position).any(|other| other == wanted) {
                return None;
            }
            match field_id::find(children, &keys, wanted, name.field_id, &requested)? {
                Some(index) if chosen.contains(&Some(index)) => return None,
                Some(index) => chosen.push(Some(index)),
                None if !name.required => chosen.push(None),
                None => return None,
            }
        }
        let mut sorted: Vec<usize> = chosen.iter().flatten().copied().collect();
        sorted.sort_unstable();
        if sorted.is_empty() {
            return None;
        }
        let shapes = chosen
            .iter()
            .zip(targets)
            .zip(&names.children)
            .map(|((&index, target), name)| {
                let Some(index) = index else {
                    return Some((None, Shape::Leaf));
                };
                let child = children.get(index).filter(|c| is_single(c))?;
                let before: usize = children.iter().take(index).map(|c| leaf_count(c)).sum();
                let data_type = target.data_type();
                let shape = self.walk(child, first + before, data_type, Some(name), leaves)?;
                Some((Some(sorted.binary_search(&index).ok()?), shape))
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Shape::Struct(shapes))
    }
}

fn leaf_count(node: &Type) -> usize {
    if node.is_primitive() {
        1
    } else {
        node.get_fields().iter().map(|c| leaf_count(c)).sum()
    }
}

fn is_repeated(node: &Type) -> bool {
    let info = node.get_basic_info();
    info.has_repetition() && info.repetition() == Repetition::REPEATED
}

/// Trường có khai repetition và không lặp.
fn is_single(node: &Type) -> bool {
    node.get_basic_info().has_repetition() && !is_repeated(node)
}

/// Nhóm không có chú thích kiểu, tức STRUCT.
fn is_plain_group(node: &Type) -> bool {
    let info = node.get_basic_info();
    node.is_group()
        && info.converted_type() == ConvertedType::NONE
        && info.logical_type_ref().is_none()
}

/// Trường lặp duy nhất của một nhóm LIST.
fn list_child(node: &Type) -> Option<&TypePtr> {
    if !node.is_group() || node.get_basic_info().converted_type() != ConvertedType::LIST {
        return None;
    }
    match node.get_fields() {
        [child] if is_repeated(child) => Some(child),
        _ => None,
    }
}

/// Khoá và giá trị của một nhóm MAP.
fn map_children(node: &Type) -> Option<(&TypePtr, &TypePtr)> {
    let annotated = matches!(
        node.get_basic_info().converted_type(),
        ConvertedType::MAP | ConvertedType::MAP_KEY_VALUE
    );
    if !node.is_group() || !annotated {
        return None;
    }
    let [pairs] = node.get_fields() else {
        return None;
    };
    if !pairs.is_group() || !is_repeated(pairs) {
        return None;
    }
    let [key, value] = pairs.get_fields() else {
        return None;
    };
    let required = key.get_basic_info().has_repetition()
        && key.get_basic_info().repetition() == Repetition::REQUIRED;
    (required && is_single(value)).then_some((key, value))
}

/// Trường lặp là phần tử hay lớp bọc, theo `isElementType` của Spark. None là dạng không nhận.
fn repeated_is_element(parent: &str, repeated: &Type) -> Option<bool> {
    if repeated.is_primitive() {
        return Some(true);
    }
    let name = repeated.name();
    let named = name == "array" || name.strip_suffix("_tuple") == Some(parent);
    let children = repeated.get_fields();
    if repeated.get_basic_info().converted_type() == ConvertedType::LIST {
        // Mảng lồng nhau không null dạng cũ: phần tử của lớp ngoài là chính nhóm LIST này.
        let [child] = children else {
            return None;
        };
        let element = child.is_primitive()
            || (is_plain_group(child)
                && (child.get_fields().len() > 1
                    || child.name() == "array"
                    || child.name() == format!("{name}_tuple")));
        return (named && is_repeated(child) && element).then_some(true);
    }
    if !is_plain_group(repeated) {
        return None;
    }
    // Chỉ nhận dạng mà crate và Spark hiểu giống nhau.
    match children {
        [] => None,
        [child] => (!is_repeated(child)).then_some(named),
        _ => Some(true),
    }
}

/// Từ chối file do parquet-mr đời cũ ghi, Spark có cách đọc riêng cho các file này.
pub(super) fn check_writer(created_by: Option<&str>) -> Result<()> {
    let Some(version) = created_by.and_then(|name| name.trim().strip_prefix("parquet-mr")) else {
        return Ok(());
    };
    let mut parts = version
        .trim_start()
        .strip_prefix("version")
        .unwrap_or_default()
        .trim_start()
        .split(|c: char| !c.is_ascii_digit())
        .map(|part| part.parse::<u32>().ok());
    match (parts.next().flatten(), parts.next().flatten()) {
        (Some(major), Some(minor)) if (major, minor) >= FIRST_SAFE_PARQUET_MR => Ok(()),
        _ => Err(unsupported(format!("file do parquet-mr{version} ghi"))),
    }
}

fn unsupported(message: String) -> EngineError {
    EngineError::UnsupportedFile(message)
}

fn is_decimal(info: &BasicTypeInfo) -> bool {
    matches!(info.logical_type_ref(), Some(LogicalType::Decimal { .. }))
        || info.converted_type() == ConvertedType::DECIMAL
}

fn is_date(info: &BasicTypeInfo) -> bool {
    match info.logical_type_ref() {
        Some(logical) => *logical == LogicalType::Date,
        None => info.converted_type() == ConvertedType::DATE,
    }
}

/// Số nguyên có dấu, kể cả cột không chú thích.
fn is_signed_integer(info: &BasicTypeInfo) -> bool {
    match info.logical_type_ref() {
        Some(LogicalType::Integer { is_signed, .. }) => *is_signed,
        Some(_) => false,
        None => matches!(
            info.converted_type(),
            ConvertedType::NONE
                | ConvertedType::INT_8
                | ConvertedType::INT_16
                | ConvertedType::INT_32
                | ConvertedType::INT_64
        ),
    }
}

/// Số bit của cột số nguyên không dấu.
fn unsigned_width(info: &BasicTypeInfo) -> Option<u8> {
    match info.logical_type_ref() {
        Some(LogicalType::Integer {
            is_signed: false,
            bit_width,
        }) => u8::try_from(*bit_width).ok(),
        Some(_) => None,
        None => match info.converted_type() {
            ConvertedType::UINT_8 => Some(8),
            ConvertedType::UINT_16 => Some(16),
            ConvertedType::UINT_32 => Some(32),
            ConvertedType::UINT_64 => Some(64),
            _ => None,
        },
    }
}

/// TIME chỉ đọc từ INT64 MICROS hoặc NANOS như `TimeTypeParquetOps.isCompatibleParquetType`.
fn time_shape(field: &Type, target: &DataType, precision: u32) -> Option<Shape> {
    let info = field.get_basic_info();
    if field.get_physical_type() != PhysicalType::INT64 || target != &DataType::Int64 {
        return None;
    }
    let scale = match info.logical_type_ref() {
        Some(LogicalType::Time { unit, .. }) => match unit {
            ParquetTimeUnit::MICROS => 1000,
            ParquetTimeUnit::NANOS => 1,
            _ => return None,
        },
        Some(_) => return None,
        None if info.converted_type() == ConvertedType::TIME_MICROS => 1000,
        None => return None,
    };
    let unit = 10_i64.checked_pow(9_u32.checked_sub(precision)?)?;
    Some(Shape::Time { scale, unit })
}

/// Cách đọc một trường lá thành kiểu của kế hoạch, None là không đọc được.
fn leaf_shape(
    field: &Type,
    target: &DataType,
    time_precision: Option<u32>,
    widen: bool,
) -> Option<Shape> {
    if let Some(precision) = time_precision {
        return time_shape(field, target, precision);
    }
    let unsigned = unsigned_width(field.get_basic_info());
    // Kiểu không dấu đọc theo đúng ánh xạ của Spark, hai bộ đọc đều nhận.
    match (field.get_physical_type(), target, unsigned) {
        (PhysicalType::INT32, DataType::Int16, Some(8))
        | (PhysicalType::INT32, DataType::Int32, Some(8 | 16)) => return Some(Shape::Leaf),
        (PhysicalType::INT32, DataType::Int64, Some(32))
        | (PhysicalType::INT64, DataType::Decimal128(20, 0), Some(64)) => {
            return Some(Shape::Unsigned)
        }
        _ => {}
    }
    let accepted = compatible(field, target) || (widen && widens(field, target));
    accepted.then(|| calendar::shape(field, target))
}

/// Các cặp nới kiểu của `ParquetVectorUpdaterFactory.getUpdater`.
fn widens(field: &Type, target: &DataType) -> bool {
    let info = field.get_basic_info();
    let physical = field.get_physical_type();
    let int32 = physical == PhysicalType::INT32;
    let signed = is_signed_integer(info);
    let unsigned = unsigned_width(info);
    let plain = info.logical_type_ref().is_none() && info.converted_type() == ConvertedType::NONE;
    match target {
        DataType::Int64 => int32 && (signed || matches!(unsigned, Some(8 | 16))),
        DataType::Float64 => {
            (physical == PhysicalType::FLOAT && plain)
                || (int32 && (signed || matches!(unsigned, Some(8 | 16 | 32))))
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => int32 && is_date(info),
        DataType::Decimal128(precision, scale) => {
            let (precision, scale) = (i32::from(*precision), i32::from(*scale));
            if is_decimal(info) {
                let increase = scale - field.get_scale();
                increase >= 0
                    && precision - field.get_precision() >= increase
                    && decimal_storage(field)
            } else {
                // Đủ chữ số nguyên cho mọi giá trị của kiểu vật lý.
                let digits = precision - scale;
                let long = physical == PhysicalType::INT64;
                signed && ((int32 && digits >= 10) || (long && digits >= 20))
            }
        }
        _ => false,
    }
}

/// Kiểu vật lý của DECIMAL mà crate giải mã ra Decimal128.
fn decimal_storage(field: &Type) -> bool {
    match field.get_physical_type() {
        PhysicalType::INT32 | PhysicalType::INT64 => true,
        // Dài hơn 16 byte thì crate đọc ra Decimal256.
        PhysicalType::FIXED_LEN_BYTE_ARRAY => type_length(field) <= 16,
        // BYTE_ARRAY có thể chứa giá trị dài hơn 16 byte mà chỉ biết khi giải mã.
        _ => false,
    }
}

/// Bảng cặp kiểu của mục 10.2. Chỉ gọi với trường lá.
fn compatible(field: &Type, target: &DataType) -> bool {
    let info = field.get_basic_info();
    let physical = field.get_physical_type();
    let logical = info.logical_type_ref();
    let converted = info.converted_type();
    let plain = logical.is_none() && converted == ConvertedType::NONE;
    let signed_integer = is_signed_integer(info);
    match target {
        DataType::Boolean => physical == PhysicalType::BOOLEAN && plain,
        DataType::Int8 | DataType::Int16 | DataType::Int32 => {
            physical == PhysicalType::INT32 && signed_integer
        }
        DataType::Int64 => physical == PhysicalType::INT64 && signed_integer,
        DataType::Float32 => physical == PhysicalType::FLOAT && plain,
        DataType::Float64 => physical == PhysicalType::DOUBLE && plain,
        DataType::Binary => physical == PhysicalType::BYTE_ARRAY && !is_decimal(info),
        DataType::Date32 => physical == PhysicalType::INT32 && is_date(info),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            let utc = zone.is_some();
            match (physical, logical) {
                (PhysicalType::INT96, _) => utc && plain,
                (
                    PhysicalType::INT64,
                    Some(LogicalType::Timestamp {
                        is_adjusted_to_u_t_c,
                        unit: ParquetTimeUnit::MICROS | ParquetTimeUnit::MILLIS,
                    }),
                ) => *is_adjusted_to_u_t_c == utc,
                // Chú thích kiểu cũ luôn được hiểu là theo UTC.
                (PhysicalType::INT64, None) => {
                    let millis = converted == ConvertedType::TIMESTAMP_MILLIS;
                    utc && (millis || converted == ConvertedType::TIMESTAMP_MICROS)
                }
                _ => false,
            }
        }
        DataType::Decimal128(precision, scale) => {
            is_decimal(info)
                && field.get_precision() == i32::from(*precision)
                && field.get_scale() == i32::from(*scale)
                && decimal_storage(field)
        }
        _ => false,
    }
}

fn type_length(field: &Type) -> i32 {
    match field {
        Type::PrimitiveType { type_length, .. } => *type_length,
        Type::GroupType { .. } => i32::MAX,
    }
}

/// Từ chối file ghi ngày giờ theo lịch cũ, giống `DataSourceUtils.getRebaseSpec`.
pub(super) fn check_calendar(
    metadata: &ParquetMetaData,
    scan: &proto::ParquetScan,
    leaves: &[Leaf],
    fields: &[FieldRef],
) -> Result<()> {
    let file = metadata.file_metadata();
    let lookup = |key: &str| {
        file.key_value_metadata()
            .and_then(|pairs| pairs.iter().rev().find(|pair| pair.key == key))
            .and_then(|pair| pair.value.as_deref())
    };
    for leaf in leaves {
        let column = file.schema_descr().column(leaf.index);
        let int96 = column.physical_type() == PhysicalType::INT96;
        // DATE đọc thành TIMESTAMP_NTZ vẫn phải xét lịch của DATE.
        let date = is_date(column.self_type().get_basic_info());
        let (min_version, legacy_key, trusted) = match &leaf.data_type {
            DataType::Date32 | DataType::Timestamp(_, Some(_)) if !int96 => {
                ("3.0.0", LEGACY_DATETIME, scan.trust_datetime)
            }
            DataType::Timestamp(_, None) if date => ("3.0.0", LEGACY_DATETIME, scan.trust_datetime),
            DataType::Timestamp(_, Some(_)) => ("3.1.0", LEGACY_INT96, scan.trust_int96),
            // TIMESTAMP_NTZ không có file lịch cũ nên Spark không chuyển lịch.
            _ => continue,
        };
        let legacy = match lookup(SPARK_VERSION) {
            // So sánh chuỗi như Spark.
            Some(version) => version < min_version || lookup(legacy_key).is_some(),
            None => !trusted,
        };
        if legacy {
            let name = fields.get(leaf.column).map_or("", |f| f.name().as_str());
            return Err(unsupported(format!("cột {name} có thể ghi theo lịch cũ")));
        }
    }
    Ok(())
}

/// Bỏ chú thích kiểu để crate đọc ra kiểu vật lý, nhờ vậy chuỗi không bị kiểm tra UTF-8.
fn plain_schema(descriptor: &SchemaDescriptor) -> parquet::errors::Result<SchemaDescriptor> {
    let root = descriptor.root_schema();
    let fields = root
        .get_fields()
        .iter()
        .map(plain_field)
        .collect::<parquet::errors::Result<Vec<_>>>()?;
    let group = Type::group_type_builder(root.name())
        .with_fields(fields)
        .build()?;
    Ok(SchemaDescriptor::new(Arc::new(group)))
}

/// DECIMAL giữ nguyên chú thích để crate giải mã, nhóm giữ chú thích LIST và MAP.
fn plain_field(field: &TypePtr) -> parquet::errors::Result<TypePtr> {
    match field.as_ref() {
        Type::PrimitiveType {
            basic_info,
            physical_type,
            type_length,
            ..
        } if !is_decimal(basic_info) && basic_info.has_repetition() => {
            let plain = Type::primitive_type_builder(basic_info.name(), *physical_type)
                .with_repetition(basic_info.repetition())
                .with_length(*type_length)
                .build()?;
            Ok(Arc::new(plain))
        }
        Type::GroupType { basic_info, fields } if basic_info.has_repetition() => {
            let fields = fields
                .iter()
                .map(plain_field)
                .collect::<parquet::errors::Result<Vec<_>>>()?;
            let group = Type::group_type_builder(basic_info.name())
                .with_repetition(basic_info.repetition())
                .with_converted_type(basic_info.converted_type())
                .with_logical_type(basic_info.logical_type_ref().cloned())
                .with_id(basic_info.has_id().then(|| basic_info.id()))
                .with_fields(fields)
                .build()?;
            Ok(Arc::new(group))
        }
        _ => Ok(Arc::clone(field)),
    }
}

/// Vị trí bắt đầu của cột theo `getStartingPos` của parquet-mr.
pub(super) fn chunk_start(column: &ColumnChunkMetaData) -> i64 {
    let data = column.data_page_offset();
    match column.dictionary_page_offset() {
        Some(dictionary) if dictionary > 0 && dictionary < data => dictionary,
        _ => data,
    }
}

/// Xoá vị trí từ điển ghi sai, vì crate tin vị trí này tuyệt đối.
fn fix_dictionary_offsets(metadata: ParquetMetaData) -> parquet::errors::Result<ParquetMetaData> {
    let mut builder = metadata.into_builder();
    let groups = builder
        .take_row_groups()
        .into_iter()
        .map(|group| {
            let mut group = group.into_builder();
            let columns = group
                .take_columns()
                .into_iter()
                .map(|column| match column.dictionary_page_offset() {
                    Some(offset) if offset != chunk_start(&column) => column
                        .into_builder()
                        .set_dictionary_page_offset(None)
                        .build(),
                    _ => Ok(column),
                })
                .collect::<parquet::errors::Result<Vec<_>>>()?;
            group.set_column_metadata(columns).build()
        })
        .collect::<parquet::errors::Result<Vec<_>>>()?;
    Ok(builder.set_row_groups(groups).build())
}

/// Đổi các lá INT96 sang micro giây. `next` đếm lá theo thứ tự của file.
fn retype_int96(field: &FieldRef, next: &mut usize, int96: &[usize]) -> FieldRef {
    let data_type = match field.data_type() {
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|child| retype_int96(child, next, int96))
                .collect(),
        ),
        DataType::List(element) => DataType::List(retype_int96(element, next, int96)),
        DataType::Map(entries, sorted) => {
            DataType::Map(retype_int96(entries, next, int96), *sorted)
        }
        other => {
            let index = *next;
            *next += 1;
            if int96.contains(&index) {
                DataType::Timestamp(TimeUnit::Microsecond, None)
            } else {
                other.clone()
            }
        }
    };
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}

/// Metadata dùng để đọc dữ liệu. `int96` là các cột lá cần đọc INT96 theo micro giây.
pub(super) fn reader_metadata(
    footer: &[u8],
    original: &ParquetMetaData,
    int96: &[usize],
) -> parquet::errors::Result<ArrowReaderMetadata> {
    let plain = plain_schema(original.file_metadata().schema_descr())?;
    let options = ParquetMetaDataOptions::new().with_schema(Arc::new(plain));
    let metadata = ParquetMetaDataReader::decode_metadata_with_options(footer, Some(&options))?;
    let metadata = Arc::new(fix_dictionary_offsets(metadata)?);
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    let inferred = ArrowReaderMetadata::try_new(Arc::clone(&metadata), options.clone())?;
    if int96.is_empty() {
        return Ok(inferred);
    }
    // Mặc định INT96 đọc theo nano giây nên tràn với ngày ở xa.
    let mut next = 0;
    let fields: Vec<FieldRef> = inferred
        .schema()
        .fields()
        .iter()
        .map(|field| retype_int96(field, &mut next, int96))
        .collect();
    ArrowReaderMetadata::try_new(metadata, options.with_schema(Arc::new(Schema::new(fields))))
}

/// Đổi mảng kiểu vật lý sang kiểu của kế hoạch.
pub(super) fn convert(array: &ArrayRef, target: &DataType, shape: &Shape) -> Option<ArrayRef> {
    Some(match (shape, target) {
        (Shape::Leaf | Shape::Unsigned | Shape::Time { .. }, _) => {
            convert_leaf(array, target, shape)?
        }
        (Shape::Datetime(datetime), _) => datetime.convert(array, target)?,
        (Shape::List(element), DataType::List(field)) => {
            let list = array.as_list_opt::<i32>()?;
            let values = convert(list.values(), field.data_type(), element)?;
            let offsets = list.offsets().clone();
            let nulls = list.nulls().cloned();
            Arc::new(ListArray::try_new(Arc::clone(field), offsets, values, nulls).ok()?)
        }
        (Shape::Map(key, value), DataType::Map(entries, sorted)) => {
            let map = array.as_map_opt()?;
            let DataType::Struct(fields) = entries.data_type() else {
                return None;
            };
            let [key_field, value_field] = &fields[..] else {
                return None;
            };
            let keys = convert(map.keys(), key_field.data_type(), key)?;
            if keys.null_count() > 0 {
                return None;
            }
            let values = convert(map.values(), value_field.data_type(), value)?;
            let pairs = StructArray::try_new(fields.clone(), vec![keys, values], None).ok()?;
            let offsets = map.offsets().clone();
            let nulls = map.nulls().cloned();
            let entries = Arc::clone(entries);
            Arc::new(MapArray::try_new(entries, offsets, pairs, nulls, *sorted).ok()?)
        }
        (Shape::Variant { value, limit }, DataType::Struct(fields)) => {
            variant::assemble(array, fields, *value, *limit)?
        }
        (Shape::Wrap(inner), DataType::Struct(fields)) => {
            let [field] = &fields[..] else {
                return None;
            };
            variant::wrap(convert(array, field.data_type(), inner)?, fields)?
        }
        (Shape::Struct(children), DataType::Struct(fields)) if children.len() == fields.len() => {
            let read = array.as_struct_opt()?;
            let columns = children
                .iter()
                .zip(fields)
                .map(|((position, shape), field)| match position {
                    Some(position) => {
                        let child = masked(read.columns().get(*position)?, read.nulls(), shape)?;
                        convert(&child, field.data_type(), shape)
                    }
                    None => Some(new_null_array(field.data_type(), read.len())),
                })
                .collect::<Option<Vec<_>>>()?;
            let nulls = read.nulls().cloned();
            Arc::new(StructArray::try_new(fields.clone(), columns, nulls).ok()?)
        }
        _ => return None,
    })
}

/// VARIANT nằm trong các tầng STRUCT, không qua ARRAY hay MAP.
fn has_variant(shape: &Shape) -> bool {
    match shape {
        Shape::Variant { .. } => true,
        Shape::Wrap(inner) => has_variant(inner),
        Shape::Struct(children) => children.iter().any(|(_, shape)| has_variant(shape)),
        _ => false,
    }
}

/// VARIANT bắt buộc trong STRUCT null không có cờ null riêng nên mượn cờ của STRUCT chứa nó.
fn masked(child: &ArrayRef, parent: Option<&NullBuffer>, shape: &Shape) -> Option<ArrayRef> {
    if parent.is_none() || !has_variant(shape) {
        return Some(Arc::clone(child));
    }
    let (fields, columns, nulls) = child.as_struct_opt()?.clone().into_parts();
    let nulls = NullBuffer::union(parent, nulls.as_ref());
    Some(Arc::new(StructArray::try_new(fields, columns, nulls).ok()?))
}

/// Đổi giá trị có `from` chữ số lẻ sang `scale` chữ số lẻ, tràn số thì trả None.
fn rescale(value: i128, from: i8, scale: i8) -> Option<i128> {
    let increase = u32::try_from(i32::from(scale) - i32::from(from)).ok()?;
    value.checked_mul(10_i128.checked_pow(increase)?)
}

/// Phép có thể tràn số chỉ chạy trên dòng khác null.
fn convert_leaf(array: &ArrayRef, target: &DataType, shape: &Shape) -> Option<ArrayRef> {
    if let Shape::Time { scale, unit } = *shape {
        let values = array.as_primitive_opt::<Int64Type>()?;
        let nanos = values.try_unary::<_, Int64Type, _>(|v| {
            let nanos = v.checked_mul(scale).ok_or(())?;
            Ok::<_, ()>(nanos / unit * unit)
        });
        return Some(Arc::new(nanos.ok()?));
    }
    let unsigned = *shape == Shape::Unsigned;
    Some(match (array.data_type(), target) {
        (DataType::Int32, DataType::Int64) if unsigned => Arc::new(
            array
                .as_primitive::<Int32Type>()
                .unary::<_, Int64Type>(|v| i64::from(v as u32)),
        ),
        (DataType::Int64, DataType::Decimal128(p, s)) if unsigned => {
            let values = array
                .as_primitive::<Int64Type>()
                .unary::<_, Decimal128Type>(|v| i128::from(v as u64));
            Arc::new(values.with_precision_and_scale(*p, *s).ok()?)
        }
        (actual, expected) if actual == expected => Arc::clone(array),
        // Cắt bớt bit cao như ByteUpdater và ShortUpdater của Spark.
        (DataType::Int32, DataType::Int8) => Arc::new(
            array
                .as_primitive::<Int32Type>()
                .unary::<_, Int8Type>(|v| v as i8),
        ),
        (DataType::Int32, DataType::Int16) => Arc::new(
            array
                .as_primitive::<Int32Type>()
                .unary::<_, Int16Type>(|v| v as i16),
        ),
        (DataType::Int32, DataType::Int64) => Arc::new(
            array
                .as_primitive::<Int32Type>()
                .unary::<_, Int64Type>(i64::from),
        ),
        (DataType::Int32, DataType::Float64) => Arc::new(
            array
                .as_primitive::<Int32Type>()
                .unary::<_, Float64Type>(f64::from),
        ),
        (DataType::Float32, DataType::Float64) => Arc::new(
            array
                .as_primitive::<Float32Type>()
                .unary::<_, Float64Type>(f64::from),
        ),
        (DataType::Int32, DataType::Decimal128(p, s)) => {
            let values = array
                .as_primitive::<Int32Type>()
                .try_unary::<_, Decimal128Type, _>(|v| rescale(v.into(), 0, *s).ok_or(()))
                .ok()?;
            Arc::new(values.with_precision_and_scale(*p, *s).ok()?)
        }
        (DataType::Int64, DataType::Decimal128(p, s)) => {
            let values = array
                .as_primitive::<Int64Type>()
                .try_unary::<_, Decimal128Type, _>(|v| rescale(v.into(), 0, *s).ok_or(()))
                .ok()?;
            Arc::new(values.with_precision_and_scale(*p, *s).ok()?)
        }
        (DataType::Decimal128(_, from), DataType::Decimal128(p, s)) => {
            let values = array
                .as_primitive::<Decimal128Type>()
                .try_unary::<_, Decimal128Type, _>(|v| rescale(v, *from, *s).ok_or(()))
                .ok()?;
            Arc::new(values.with_precision_and_scale(*p, *s).ok()?)
        }
        (DataType::Int32, DataType::Date32) => Arc::new(
            array
                .as_primitive::<Int32Type>()
                .reinterpret_cast::<Date32Type>(),
        ),
        (DataType::Int32, DataType::Timestamp(TimeUnit::Microsecond, None)) => Arc::new(
            array
                .as_primitive::<Int32Type>()
                .try_unary::<_, TimestampMicrosecondType, _>(|v| {
                    i64::from(v).checked_mul(MICROS_PER_DAY).ok_or(())
                })
                .ok()?,
        ),
        (DataType::Int64, DataType::Timestamp(TimeUnit::Microsecond, zone)) => Arc::new(
            array
                .as_primitive::<Int64Type>()
                .reinterpret_cast::<TimestampMicrosecondType>()
                .with_timezone_opt(zone.clone()),
        ),
        (
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Timestamp(TimeUnit::Microsecond, zone),
        ) => Arc::new(
            array
                .as_primitive::<TimestampMicrosecondType>()
                .clone()
                .with_timezone_opt(zone.clone()),
        ),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use arrow::array::{Decimal128Array, Int32Array, Int64Array};
    use arrow::datatypes::Field;
    use parquet::schema::parser::parse_message_type;

    use super::*;
    use crate::types::{list_type, map_type, struct_type};

    #[test]
    fn chi_nhan_parquet_mr_tu_ban_1_8() {
        for writer in [
            None,
            Some("parquet-rs version 58.4.2"),
            Some("parquet-mr version 1.8.0"),
            Some("parquet-mr version 1.12.3 (build abc)"),
            Some("impala version 3.0"),
        ] {
            assert!(check_writer(writer).is_ok(), "{writer:?}");
        }
        for writer in [
            "parquet-mr version 1.6.0 (build abc)",
            "parquet-mr version 1.7.9",
            "parquet-mr",
            "parquet-mr (build abc)",
        ] {
            assert!(
                matches!(
                    check_writer(Some(writer)),
                    Err(EngineError::UnsupportedFile(_))
                ),
                "{writer}"
            );
        }
    }

    #[test]
    fn vi_tri_tu_dien_sai_bi_bo_qua() {
        let schema = parse_message_type("message m { optional int32 a; }").unwrap();
        let descriptor = SchemaDescriptor::new(Arc::new(schema));
        let start = |dictionary| {
            let column = ColumnChunkMetaData::builder(descriptor.column(0))
                .set_data_page_offset(100)
                .set_dictionary_page_offset(dictionary)
                .build()
                .unwrap();
            chunk_start(&column)
        };
        assert_eq!(start(None), 100);
        assert_eq!(start(Some(4)), 4);
        assert_eq!(start(Some(0)), 100);
        assert_eq!(start(Some(200)), 100);
    }

    fn name(name: &str, children: Vec<proto::ParquetField>) -> proto::ParquetField {
        proto::ParquetField {
            name: name.to_string(),
            children,
            ..Default::default()
        }
    }

    /// Đối chiếu một cột tên `f` với phần khai báo trong message.
    fn map_one(declaration: &str, target: DataType, names: proto::ParquetField) -> Result<Mapping> {
        let message = format!("message m {{ {declaration} }}");
        let schema = parse_message_type(&message).unwrap();
        let descriptor = SchemaDescriptor::new(Arc::new(schema));
        let fields = [Arc::new(Field::new("f", target, true))];
        map_columns(&descriptor, &fields, &[names], true, false)
    }

    fn int_list(declaration: &str) -> Result<Mapping> {
        let names = name("f", vec![name("element", vec![])]);
        map_one(declaration, list_type(DataType::Int32), names)
    }

    /// Các dạng LIST của `ParquetSchemaSuite`, mục tương thích ngược.
    #[test]
    fn mang_chuan_va_dang_cu() {
        let expected = Shape::List(Box::new(Shape::Leaf));
        for declaration in [
            "optional group f (LIST) { repeated group list { optional int32 element; } }",
            "optional group f (LIST) { repeated group bag { optional int32 array; } }",
            "optional group f (LIST) { repeated int32 array; }",
            "optional group f (LIST) { repeated group element { required int32 num; } }",
        ] {
            let mapping = int_list(declaration).unwrap();
            let shapes = [Some(expected.clone())];
            assert_eq!(mapping.shapes, shapes, "{declaration}");
        }
        for declaration in [
            "repeated int32 f;",
            "optional group f { repeated int32 array; }",
            "optional group f (LIST) { optional int32 array; }",
            "optional group f (LIST) { repeated group list { repeated int32 element; } }",
        ] {
            assert!(
                matches!(int_list(declaration), Err(EngineError::UnsupportedFile(_))),
                "{declaration}"
            );
        }
    }

    #[test]
    fn repeated_la_phan_tu_hay_lop_boc() {
        let element = |declaration: &str| {
            let message = format!("message m {{ optional group f (LIST) {{ {declaration} }} }}");
            let schema = parse_message_type(&message).unwrap();
            let outer = Arc::clone(&schema.get_fields()[0]);
            repeated_is_element("f", &outer.get_fields()[0])
        };
        assert_eq!(element("repeated int32 element;"), Some(true));
        let cases = [
            ("array { required int32 a; }", Some(true)),
            ("f_tuple { required int32 a; }", Some(true)),
            ("list { required int32 a; }", Some(false)),
            ("list { required int32 a; required int32 b; }", Some(true)),
            ("array (LIST) { repeated int32 array; }", Some(true)),
        ];
        for (group, expected) in cases {
            let declaration = format!("repeated group {group}");
            assert_eq!(element(&declaration), expected, "{group}");
        }
        // Crate không đọc được hai lớp LIST lồng nhau trong dạng cũ này.
        let deep = "repeated group array (LIST) { repeated group array (LIST) \
                    { repeated int32 array; } }";
        assert_eq!(element(deep), None);
    }

    #[test]
    fn map_va_struct_chi_doc_la_can_thiet() {
        let declaration = "optional group f (MAP) { repeated group key_value { \
                           required binary key (UTF8); \
                           optional group value { optional int32 a; optional int64 b; \
                           optional int32 c; } } }";
        let value = struct_type(vec![DataType::Int32, DataType::Int32]);
        let names = name(
            "f",
            vec![
                name("key", vec![]),
                name("value", vec![name("c", vec![]), name("a", vec![])]),
            ],
        );
        let mapping = map_one(declaration, map_type(DataType::Binary, value), names).unwrap();
        let leaves: Vec<usize> = mapping.leaves.iter().map(|leaf| leaf.index).collect();
        assert_eq!(leaves, [0, 1, 3]);
        let value = Shape::Struct(vec![(Some(1), Shape::Leaf), (Some(0), Shape::Leaf)]);
        let expected = Shape::Map(Box::new(Shape::Leaf), Box::new(value));
        assert_eq!(mapping.shapes, [Some(expected)]);
    }

    /// Trường thiếu nhận null, thiếu hết hoặc thiếu trường bắt buộc thì để Spark.
    #[test]
    fn struct_thieu_truong() {
        let target = || struct_type(vec![DataType::Int32, DataType::Int32]);
        let wanted = |a: &str, b: &str| name("f", vec![name(a, vec![]), name(b, vec![])]);
        let declaration = "optional group f { optional int32 a; }";
        let mapping = map_one(declaration, target(), wanted("moi", "a")).unwrap();
        let shape = Shape::Struct(vec![(None, Shape::Leaf), (Some(0), Shape::Leaf)]);
        assert_eq!(mapping.shapes, [Some(shape)]);
        assert!(map_one(declaration, target(), wanted("b", "c")).is_err());
        assert!(map_one(declaration, target(), wanted("moi", "moi")).is_err());
        let mut required = wanted("moi", "a");
        required.children[0].required = true;
        assert!(map_one(declaration, target(), required).is_err());
        let twice = "optional group f { optional int32 a; optional int32 a; }";
        assert!(map_one(twice, target(), wanted("a", "moi")).is_err());
    }

    fn shape_of(declaration: &str, target: DataType, widen: bool) -> Option<Shape> {
        let message = format!("message m {{ optional {declaration}; }}");
        let schema = parse_message_type(&message).unwrap();
        leaf_shape(&schema.get_fields()[0], &target, None, widen)
    }

    /// Các cặp của `ParquetTypeWideningSuite`.
    #[test]
    fn noi_kieu_chi_khi_doc_vector() {
        let local = DataType::Timestamp(TimeUnit::Microsecond, None);
        for (declaration, target) in [
            ("int32 c", DataType::Int64),
            ("int32 c", DataType::Float64),
            ("int32 c", DataType::Decimal128(10, 0)),
            ("int64 c", DataType::Decimal128(22, 2)),
            ("float c", DataType::Float64),
            ("int32 c (DECIMAL(5,2))", DataType::Decimal128(7, 4)),
            ("int32 c (DATE)", local),
        ] {
            assert_eq!(
                shape_of(declaration, target.clone(), false),
                None,
                "{declaration}"
            );
            let widened = shape_of(declaration, target, true);
            assert!(
                widened.is_some_and(|shape| shape.is_flat()),
                "{declaration}"
            );
        }
        for (declaration, target) in [
            ("int64 c", DataType::Float64),
            ("int32 c", DataType::Decimal128(9, 0)),
            ("int64 c", DataType::Decimal128(19, 0)),
            ("int32 c (DECIMAL(5,2))", DataType::Decimal128(6, 4)),
            ("int32 c (DECIMAL(5,2))", DataType::Decimal128(7, 1)),
            ("int64 c (INTEGER(64,false))", DataType::Decimal128(21, 0)),
        ] {
            assert_eq!(shape_of(declaration, target, true), None, "{declaration}");
        }
    }

    #[test]
    fn so_khong_dau_theo_anh_xa_cua_spark() {
        let unsigned = shape_of("int32 c (UINT_32)", DataType::Int64, false);
        assert_eq!(unsigned, Some(Shape::Unsigned));
        let array: ArrayRef = Arc::new(Int32Array::from(vec![Some(-1), None]));
        let output = convert(&array, &DataType::Int64, &Shape::Unsigned).unwrap();
        let expected = Int64Array::from(vec![Some(4_294_967_295), None]);
        assert_eq!(output.as_primitive::<Int64Type>(), &expected);

        let target = DataType::Decimal128(20, 0);
        let array: ArrayRef = Arc::new(Int64Array::from(vec![-1]));
        let output = convert(&array, &target, &Shape::Unsigned).unwrap();
        let expected = Decimal128Array::from(vec![i128::from(u64::MAX)]);
        let expected = expected.with_precision_and_scale(20, 0).unwrap();
        assert_eq!(output.as_primitive::<Decimal128Type>(), &expected);
    }

    /// Theo `TimeVectorUpdater`: micro giây đổi sang nano rồi cắt theo độ chính xác.
    #[test]
    fn time_doi_sang_nano_va_cat() {
        let message = "message m { optional int64 c (TIME(MICROS,false)); }";
        let schema = parse_message_type(message).unwrap();
        let shape = leaf_shape(&schema.get_fields()[0], &DataType::Int64, Some(3), false).unwrap();
        let array: ArrayRef = Arc::new(Int64Array::from(vec![Some(1_234_567), None]));
        let output = convert(&array, &DataType::Int64, &shape).unwrap();
        let expected = Int64Array::from(vec![Some(1_234_000_000), None]);
        assert_eq!(output.as_primitive::<Int64Type>(), &expected);
        let plain = parse_message_type("message m { optional int64 c; }").unwrap();
        let plain = &plain.get_fields()[0];
        assert_eq!(leaf_shape(plain, &DataType::Int64, Some(6), true), None);
    }
}
