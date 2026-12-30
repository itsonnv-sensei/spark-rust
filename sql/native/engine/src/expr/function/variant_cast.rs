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

//! `variant_get` và CAST từ, sang VARIANT. Không chắc giống Spark thì JVM tính lại cả batch.

use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, BooleanArray,
    Date32Array, Decimal128Array, Float32Array, Float64Array, Int64Array, ListArray, MapArray,
    RecordBatch, StructArray, TimestampMicrosecondArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::interleave;
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Field, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, Schema, TimeUnit, TimestampMicrosecondType,
};

use super::string::{too_long, MAX_BYTES};
use super::{java_double, java_float, Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::cast::cast_child;
use crate::expr::variant::build::{OwnedVariant, VariantBuilder};
use crate::expr::variant::format::{digit_count, Type};
use crate::expr::variant::path::{get_path, parse_path, Found, Segment};
use crate::expr::variant::value::Variant;
use crate::expr::variant::VariantResult;
use crate::expr::{ExprRef, SparkExpr, TimeZone};
use crate::proto::literal::Value as LiteralValue;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

/// Số phần tử tối đa của một tầng, chặn dữ liệu dùng chung offset phình quá to.
const MAX_SLOTS: usize = 1 << 24;
/// Độ sâu tối đa của kiểu đích.
const MAX_TYPE_DEPTH: usize = 64;
const MICROS: i128 = 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tag {
    Boolean,
    Byte,
    Short,
    Int,
    Long,
    Float,
    Double,
    Decimal,
    String,
    Binary,
    Date,
    Timestamp,
    Ntz,
}

#[derive(Debug)]
enum Shape {
    Scalar(Tag),
    Variant,
    Array(Box<Node>),
    /// Khoá luôn là STRING nên chỉ giữ kiểu giá trị.
    Map(Box<Node>),
    Struct(Vec<(String, Node)>),
}

/// Kiểu Spark của một tầng cùng kiểu Arrow tương ứng.
#[derive(Debug)]
struct Node {
    data_type: DataType,
    shape: Shape,
}

fn take_byte(text: &mut &[u8]) -> Option<u8> {
    let (&first, rest) = text.split_first()?;
    *text = rest;
    Some(first)
}

/// Đọc số thập phân đứng trước dấu `end`.
fn take_number(text: &mut &[u8], end: u8) -> Option<usize> {
    let position = text.iter().position(|&byte| byte == end)?;
    let number = std::str::from_utf8(&text[..position]).ok()?.parse().ok()?;
    *text = &text[position + 1..];
    Some(number)
}

/// Đọc mô tả kiểu do JVM gửi, đối chiếu với kiểu Arrow.
fn parse_type(text: &mut &[u8], data_type: &DataType, depth: usize) -> Option<Node> {
    use DataType as D;
    const US: TimeUnit = TimeUnit::Microsecond;

    if depth > MAX_TYPE_DEPTH {
        return None;
    }
    let shape = match (take_byte(text)?, data_type) {
        (b'b', D::Boolean) => Shape::Scalar(Tag::Boolean),
        (b'y', D::Int8) => Shape::Scalar(Tag::Byte),
        (b'h', D::Int16) => Shape::Scalar(Tag::Short),
        (b'i', D::Int32) => Shape::Scalar(Tag::Int),
        (b'l', D::Int64) => Shape::Scalar(Tag::Long),
        (b'f', D::Float32) => Shape::Scalar(Tag::Float),
        (b'd', D::Float64) => Shape::Scalar(Tag::Double),
        (b'm', D::Decimal128(..)) => Shape::Scalar(Tag::Decimal),
        (b's', D::Binary) => Shape::Scalar(Tag::String),
        (b'x', D::Binary) => Shape::Scalar(Tag::Binary),
        (b'a', D::Date32) => Shape::Scalar(Tag::Date),
        (b't', D::Timestamp(US, Some(_))) => Shape::Scalar(Tag::Timestamp),
        (b'n', D::Timestamp(US, None)) => Shape::Scalar(Tag::Ntz),
        (b'v', D::Struct(fields)) if fields.len() == 2 => Shape::Variant,
        (b'A', D::List(field)) => {
            Shape::Array(Box::new(parse_type(text, field.data_type(), depth + 1)?))
        }
        (b'M', D::Map(entries, _)) => match entries.data_type() {
            D::Struct(fields) if fields.len() == 2 => Shape::Map(Box::new(parse_type(
                text,
                fields[1].data_type(),
                depth + 1,
            )?)),
            _ => return None,
        },
        (b'S', D::Struct(fields)) => {
            if take_number(text, b';')? != fields.len() {
                return None;
            }
            let mut children = Vec::with_capacity(fields.len());
            for field in fields {
                let length = take_number(text, b':')?;
                let name = std::str::from_utf8(text.get(..length)?).ok()?.to_string();
                *text = &text[length..];
                children.push((name, parse_type(text, field.data_type(), depth + 1)?));
            }
            Shape::Struct(children)
        }
        _ => return None,
    };
    Some(Node {
        data_type: data_type.clone(),
        shape,
    })
}

fn parse_target(pattern: &str, data_type: &DataType) -> Option<Node> {
    let mut text = pattern.as_bytes();
    let node = parse_type(&mut text, data_type, 0)?;
    text.is_empty().then_some(node)
}

/// Lỗi của thư viện VARIANT thì để Spark chạy lại để có đúng lỗi.
fn host<T>(result: VariantResult<T>) -> std::result::Result<T, KernelError> {
    result.map_err(|_| KernelError::Host)
}

fn add_bytes(total: &mut u64, length: usize) -> std::result::Result<(), KernelError> {
    *total = total.saturating_add(length as u64);
    if *total > MAX_BYTES {
        return Err(too_long());
    }
    Ok(())
}

/// Hai cột value và metadata của một cột VARIANT đang dựng.
struct Packed {
    values: BinaryBuilder,
    metadata: BinaryBuilder,
    valid: Vec<bool>,
    bytes: u64,
}

impl Packed {
    fn new() -> Self {
        Self {
            values: BinaryBuilder::new(),
            metadata: BinaryBuilder::new(),
            valid: Vec::new(),
            bytes: 0,
        }
    }

    fn push(&mut self, variant: Option<OwnedVariant>) -> std::result::Result<(), KernelError> {
        self.valid.push(variant.is_some());
        match variant {
            Some(variant) => {
                add_bytes(
                    &mut self.bytes,
                    variant.value.len() + variant.metadata.len(),
                )?;
                self.values.append_value(&variant.value);
                self.metadata.append_value(&variant.metadata);
            }
            None => {
                self.values.append_null();
                self.metadata.append_null();
            }
        }
        Ok(())
    }

    fn finish(mut self, data_type: &DataType) -> std::result::Result<ArrayRef, KernelError> {
        let DataType::Struct(fields) = data_type else {
            return Err(EngineError::internal("VARIANT phải là STRUCT").into());
        };
        let columns: Vec<ArrayRef> = vec![
            Arc::new(self.values.finish()),
            Arc::new(self.metadata.finish()),
        ];
        let nulls = Some(NullBuffer::from(self.valid));
        let result = StructArray::try_new(fields.clone(), columns, nulls)?;
        Ok(Arc::new(result))
    }
}

/// Một giá trị vô hướng lấy ra từ VARIANT. Số nguyên và bit của FLOAT nằm trong `Int`.
#[derive(Debug)]
enum Item<'a> {
    Int(i64),
    Real(f64),
    Exact(i128),
    Bytes(Cow<'a, [u8]>),
}

/// Một giá trị cùng kiểu nguồn của nó, precision và scale chỉ dùng cho DECIMAL.
struct Read<'a> {
    source: Tag,
    precision: u8,
    scale: u8,
    item: Item<'a>,
}

/// Các dòng cùng kiểu nguồn được đổi một lượt.
struct Group<'a> {
    source: Tag,
    precision: u8,
    scale: u8,
    items: Vec<Item<'a>>,
}

/// Cặp mà `Cast.canAnsiCast` cho phép, trong các kiểu VARIANT có thể chứa.
fn allowed(source: Tag, target: Tag) -> bool {
    use Tag::{Binary, Boolean, Byte, Date, Decimal, Double, Float, Int, Long, Ntz, Short};
    use Tag::{String, Timestamp};

    let number = matches!(target, Byte | Short | Int | Long | Float | Double | Decimal);
    let datetime = matches!(target, Date | Timestamp | Ntz);
    target == String
        || match source {
            Boolean => number || target == Boolean,
            Long | Float | Double | Decimal => number || matches!(target, Boolean | Timestamp),
            String => true,
            Date | Ntz => datetime,
            Timestamp => number || datetime,
            Binary => target == Binary,
            Byte | Short | Int => false,
        }
}

/// `toString` của Decimal, None khi Java viết dạng khoa học nên để Spark.
fn decimal_text(unscaled: i128, scale: u8) -> Option<String> {
    let sign = if unscaled < 0 { "-" } else { "" };
    let digits = unscaled.unsigned_abs().to_string();
    let scale = usize::from(scale);
    if scale == 0 {
        return Some(format!("{sign}{digits}"));
    }
    // Số mũ điều chỉnh nhỏ hơn -6 thì BigDecimal dùng ký hiệu E
    if scale > digits.len() + 5 {
        return None;
    }
    let width = scale + 1;
    let padded = format!("{digits:0>width$}");
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    Some(format!("{sign}{whole}.{fraction}"))
}

fn non_finite(value: f64) -> &'static str {
    if value.is_nan() {
        "NaN"
    } else if value > 0.0 {
        "Infinity"
    } else {
        "-Infinity"
    }
}

/// Chuỗi của BOOLEAN và số, giống CAST sang STRING.
fn scalar_text(source: Tag, scale: u8, item: &Item) -> Option<String> {
    Some(match (source, item) {
        (Tag::Boolean, Item::Int(v)) => (*v != 0).to_string(),
        (Tag::Long, Item::Int(v)) => v.to_string(),
        (Tag::Float, Item::Int(bits)) => {
            let value = f32::from_bits(*bits as u32);
            if value.is_finite() {
                java_float(value)
            } else {
                non_finite(value.into()).to_string()
            }
        }
        (Tag::Double, Item::Real(v)) if v.is_finite() => java_double(*v),
        (Tag::Double, Item::Real(v)) => non_finite(*v).to_string(),
        (Tag::Decimal, Item::Exact(v)) => decimal_text(*v, scale)?,
        _ => return None,
    })
}

/// Micro giây của BIGINT hoặc DECIMAL tính theo giây, None khi tràn.
fn to_micros(item: &Item, scale: u8) -> Option<i64> {
    let micros = match item {
        Item::Int(seconds) => i128::from(*seconds).checked_mul(MICROS)?,
        Item::Exact(value) if scale <= 6 => value.checked_mul(10_i128.pow(u32::from(6 - scale)))?,
        // Phần dưới micro giây bị bỏ về phía 0
        Item::Exact(value) => value / 10_i128.checked_pow(u32::from(scale - 6))?,
        _ => return None,
    };
    i64::try_from(micros).ok()
}

/// Cột đầu vào duy nhất của phép CAST phần tử.
#[derive(Debug)]
struct Input(DataType);

impl SparkExpr for Input {
    fn data_type(&self) -> &DataType {
        &self.0
    }

    fn can_raise(&self) -> bool {
        false
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        Ok(Arc::clone(batch.column(0)))
    }
}

/// Thông tin chung khi đổi một VARIANT sang kiểu đích.
#[derive(Debug)]
struct Converter {
    id: u32,
    /// ANSI và LEGACY báo lỗi khi không đổi được, TRY cho null.
    strict: bool,
    zone: Option<Arc<TimeZone>>,
}

impl Converter {
    fn invalid(&self) -> std::result::Result<(), KernelError> {
        if self.strict {
            Err(KernelError::Host)
        } else {
            Ok(())
        }
    }

    /// Đổi mọi ô sang kiểu của `node`, ô None là null của SQL.
    fn convert(
        &self,
        node: &Node,
        slots: &[Option<Variant<'_>>],
    ) -> std::result::Result<ArrayRef, KernelError> {
        if slots.len() > MAX_SLOTS {
            return Err(too_long());
        }
        match &node.shape {
            Shape::Variant => variants(node, slots),
            Shape::Scalar(tag) => self.scalars(node, *tag, slots),
            Shape::Array(element) => self.list(node, element, slots),
            Shape::Map(value) => self.map(node, value, slots),
            Shape::Struct(fields) => self.structure(node, fields, slots),
        }
    }

    /// Giá trị có đúng dạng container cần đổi, variant null và sai dạng cho null.
    fn matched<'a>(
        &self,
        slot: Option<Variant<'a>>,
        wanted: Type,
    ) -> std::result::Result<Option<Variant<'a>>, KernelError> {
        let Some(variant) = slot else {
            return Ok(None);
        };
        let kind = host(variant.get_type())?;
        if kind == wanted {
            return Ok(Some(variant));
        }
        if kind != Type::Null {
            self.invalid()?;
        }
        Ok(None)
    }

    fn list(
        &self,
        node: &Node,
        element: &Node,
        slots: &[Option<Variant<'_>>],
    ) -> std::result::Result<ArrayRef, KernelError> {
        let DataType::List(field) = &node.data_type else {
            return Err(EngineError::internal("kiểu đích phải là ARRAY").into());
        };
        let mut offsets = vec![0_i32];
        let mut valid = Vec::with_capacity(slots.len());
        let mut children = Vec::new();
        for &slot in slots {
            let array = self.matched(slot, Type::Array)?;
            valid.push(array.is_some());
            if let Some(array) = array {
                for i in 0..host(array.array_size())? {
                    children.push(host(array.get_element_at_index(i))?);
                }
                if children.len() > MAX_SLOTS {
                    return Err(too_long());
                }
            }
            offsets.push(children.len() as i32);
        }
        let values = self.convert(element, &children)?;
        let result = ListArray::try_new(
            Arc::clone(field),
            OffsetBuffer::new(offsets.into()),
            values,
            Some(NullBuffer::from(valid)),
        )?;
        Ok(Arc::new(result))
    }

    fn map(
        &self,
        node: &Node,
        value: &Node,
        slots: &[Option<Variant<'_>>],
    ) -> std::result::Result<ArrayRef, KernelError> {
        let DataType::Map(entries, ordered) = &node.data_type else {
            return Err(EngineError::internal("kiểu đích phải là MAP").into());
        };
        let DataType::Struct(fields) = entries.data_type() else {
            return Err(EngineError::internal("MAP thiếu entries").into());
        };
        let mut offsets = vec![0_i32];
        let mut valid = Vec::with_capacity(slots.len());
        let mut keys: Vec<&str> = Vec::new();
        let mut children = Vec::new();
        let mut bytes = 0_u64;
        for &slot in slots {
            let object = self.matched(slot, Type::Object)?;
            valid.push(object.is_some());
            if let Some(object) = object {
                for i in 0..host(object.object_size())? {
                    let Some((key, child)) = host(object.get_field_at_index(i))? else {
                        return Err(KernelError::Host);
                    };
                    add_bytes(&mut bytes, key.len())?;
                    keys.push(key);
                    children.push(Some(child));
                }
                if children.len() > MAX_SLOTS {
                    return Err(too_long());
                }
            }
            offsets.push(children.len() as i32);
        }
        let keys: ArrayRef = Arc::new(BinaryArray::from_iter_values(keys));
        let values = self.convert(value, &children)?;
        let pairs = StructArray::try_new(fields.clone(), vec![keys, values], None)?;
        let result = MapArray::try_new(
            Arc::clone(entries),
            OffsetBuffer::new(offsets.into()),
            pairs,
            Some(NullBuffer::from(valid)),
            *ordered,
        )?;
        Ok(Arc::new(result))
    }

    /// Ghép trường theo tên, trường thiếu là null, khoá thừa bị bỏ qua.
    fn structure(
        &self,
        node: &Node,
        fields: &[(String, Node)],
        slots: &[Option<Variant<'_>>],
    ) -> std::result::Result<ArrayRef, KernelError> {
        let DataType::Struct(arrow_fields) = &node.data_type else {
            return Err(EngineError::internal("kiểu đích phải là STRUCT").into());
        };
        if slots.len().saturating_mul(fields.len()) > MAX_SLOTS {
            return Err(too_long());
        }
        let mut columns: Vec<_> = fields.iter().map(|_| vec![None; slots.len()]).collect();
        let mut valid = Vec::with_capacity(slots.len());
        for (row, &slot) in slots.iter().enumerate() {
            let object = self.matched(slot, Type::Object)?;
            valid.push(object.is_some());
            let Some(object) = object else {
                continue;
            };
            for i in 0..host(object.object_size())? {
                let Some((key, child)) = host(object.get_field_at_index(i))? else {
                    return Err(KernelError::Host);
                };
                // Tên trùng trong STRUCT thì trường sau cùng nhận giá trị như Spark
                if let Some(index) = fields.iter().rposition(|(name, _)| name == key) {
                    // Khoá trùng chỉ có ở dữ liệu hỏng
                    if columns[index][row].replace(child).is_some() {
                        return Err(KernelError::Host);
                    }
                }
            }
        }
        let children = fields
            .iter()
            .zip(&columns)
            .map(|((_, child), column)| self.convert(child, column))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let nulls = Some(NullBuffer::from(valid));
        let result = StructArray::try_new(arrow_fields.clone(), children, nulls)?;
        Ok(Arc::new(result))
    }

    /// Kiểu nguồn và giá trị, None là kết quả null.
    fn read<'a>(
        &self,
        variant: Variant<'a>,
        target: Tag,
    ) -> std::result::Result<Option<Read<'a>>, KernelError> {
        let plain = |source, item| {
            Some(Read {
                source,
                precision: 0,
                scale: 0,
                item,
            })
        };
        let text = |bytes: Vec<u8>| plain(Tag::String, Item::Bytes(Cow::Owned(bytes)));
        Ok(match host(variant.get_type())? {
            Type::Null => None,
            Type::Object | Type::Array if target == Tag::String => {
                let zone = self.zone.as_deref().ok_or(KernelError::Host)?;
                text(host(variant.to_json(zone))?.into_bytes())
            }
            Type::Uuid if target == Tag::String => {
                let mut out = Vec::with_capacity(36);
                for (i, byte) in host(variant.get_uuid())?.iter().enumerate() {
                    if matches!(i, 4 | 6 | 8 | 10) {
                        out.push(b'-');
                    }
                    out.extend_from_slice(format!("{byte:02x}").as_bytes());
                }
                text(out)
            }
            Type::Object | Type::Array | Type::Uuid => {
                self.invalid()?;
                None
            }
            Type::Boolean => {
                let value = host(variant.get_boolean())?;
                plain(Tag::Boolean, Item::Int(value.into()))
            }
            Type::Long => plain(Tag::Long, Item::Int(host(variant.get_long())?)),
            Type::String => {
                let bytes = host(variant.get_string())?;
                // Java thay ký tự sai UTF-8
                if std::str::from_utf8(bytes).is_err() {
                    return Err(KernelError::Host);
                }
                plain(Tag::String, Item::Bytes(Cow::Borrowed(bytes)))
            }
            Type::Double => plain(Tag::Double, Item::Real(host(variant.get_double())?)),
            Type::Float => {
                let bits = host(variant.get_float())?.to_bits();
                plain(Tag::Float, Item::Int(bits.into()))
            }
            Type::Decimal => {
                let (unscaled, scale) = host(variant.get_decimal())?;
                let precision = digit_count(unscaled).max(u32::from(scale)).max(1);
                if precision > 38 {
                    return Err(KernelError::Host);
                }
                Some(Read {
                    source: Tag::Decimal,
                    precision: precision as u8,
                    scale,
                    item: Item::Exact(unscaled),
                })
            }
            Type::Date => {
                // Java ép long về int
                let days = host(variant.get_long())? as i32;
                plain(Tag::Date, Item::Int(days.into()))
            }
            Type::Timestamp => plain(Tag::Timestamp, Item::Int(host(variant.get_long())?)),
            Type::TimestampNtz => plain(Tag::Ntz, Item::Int(host(variant.get_long())?)),
            Type::Binary => {
                let bytes = host(variant.get_binary())?;
                plain(Tag::Binary, Item::Bytes(Cow::Borrowed(bytes)))
            }
        })
    }

    fn scalars(
        &self,
        node: &Node,
        target: Tag,
        slots: &[Option<Variant<'_>>],
    ) -> std::result::Result<ArrayRef, KernelError> {
        let mut groups: Vec<Group> = Vec::new();
        // Mảng số 0 chỉ có một dòng null
        let mut positions = vec![(0_usize, 0_usize); slots.len()];
        let mut bytes = 0_u64;
        for (row, &slot) in slots.iter().enumerate() {
            let Some(variant) = slot else {
                continue;
            };
            let Some(read) = self.read(variant, target)? else {
                continue;
            };
            if !allowed(read.source, target) {
                self.invalid()?;
                continue;
            }
            if let Item::Bytes(value) = &read.item {
                add_bytes(&mut bytes, value.len())?;
            }
            let found = groups.iter().position(|group| {
                group.source == read.source
                    && group.precision == read.precision
                    && group.scale == read.scale
            });
            let index = found.unwrap_or_else(|| {
                groups.push(Group {
                    source: read.source,
                    precision: read.precision,
                    scale: read.scale,
                    items: Vec::new(),
                });
                groups.len() - 1
            });
            positions[row] = (index + 1, groups[index].items.len());
            groups[index].items.push(read.item);
        }
        let mut arrays = vec![new_null_array(&node.data_type, 1)];
        for group in &groups {
            let array = self.group(node, target, group)?;
            // Giá trị nguồn khác null nên null nghĩa là không đổi được
            if array.null_count() > 0 {
                self.invalid()?;
            }
            arrays.push(array);
        }
        let references: Vec<&dyn Array> = arrays.iter().map(|array| array.as_ref()).collect();
        Ok(interleave(&references, &positions)?)
    }

    fn group(
        &self,
        node: &Node,
        target: Tag,
        group: &Group,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let source = group.source;
        if target == Tag::String
            && matches!(
                source,
                Tag::Boolean | Tag::Long | Tag::Float | Tag::Double | Tag::Decimal
            )
        {
            let mut builder = BinaryBuilder::new();
            let mut bytes = 0_u64;
            for item in &group.items {
                let text = scalar_text(source, group.scale, item).ok_or(KernelError::Host)?;
                add_bytes(&mut bytes, text.len())?;
                builder.append_value(text.as_bytes());
            }
            return Ok(Arc::new(builder.finish()));
        }
        if target == Tag::Timestamp && matches!(source, Tag::Long | Tag::Decimal) {
            let micros: TimestampMicrosecondArray = group
                .items
                .iter()
                .map(|item| to_micros(item, group.scale))
                .collect();
            return Ok(Arc::new(micros.with_data_type(node.data_type.clone())));
        }
        let ints = group.items.iter().filter_map(|item| match item {
            Item::Int(value) => Some(*value),
            _ => None,
        });
        let array: ArrayRef = match source {
            Tag::Boolean => {
                let values: Vec<bool> = ints.map(|v| v != 0).collect();
                Arc::new(BooleanArray::from(values))
            }
            Tag::Long => Arc::new(Int64Array::from_iter_values(ints)),
            Tag::Float => Arc::new(Float32Array::from_iter_values(
                ints.map(|bits| f32::from_bits(bits as u32)),
            )),
            Tag::Double => {
                let values = group.items.iter().filter_map(|item| match item {
                    Item::Real(value) => Some(*value),
                    _ => None,
                });
                Arc::new(Float64Array::from_iter_values(values))
            }
            Tag::Decimal => {
                let values = group.items.iter().filter_map(|item| match item {
                    Item::Exact(value) => Some(*value),
                    _ => None,
                });
                let scale = i8::try_from(group.scale).map_err(EngineError::internal)?;
                let array = Decimal128Array::from_iter_values(values)
                    .with_precision_and_scale(group.precision, scale)?;
                Arc::new(array)
            }
            Tag::Date => Arc::new(Date32Array::from_iter_values(ints.map(|v| v as i32))),
            Tag::Timestamp => {
                let array = TimestampMicrosecondArray::from_iter_values(ints);
                Arc::new(array.with_timezone("UTC"))
            }
            Tag::Ntz => Arc::new(TimestampMicrosecondArray::from_iter_values(ints)),
            Tag::String | Tag::Binary => {
                let values = group.items.iter().filter_map(|item| match item {
                    Item::Bytes(value) => Some(value.as_ref()),
                    _ => None,
                });
                Arc::new(BinaryArray::from_iter_values(values))
            }
            Tag::Byte | Tag::Short | Tag::Int => {
                return Err(EngineError::internal("VARIANT không có kiểu nguồn này").into());
            }
        };
        // STRING và BINARY cùng byte nên giữ nguyên
        let text = |tag: Tag| matches!(tag, Tag::String | Tag::Binary);
        if text(source) && text(target) {
            return Ok(array);
        }
        // Cùng kiểu thì Spark giữ nguyên giá trị
        if source == target {
            if source == Tag::Timestamp {
                let values = array.as_primitive::<TimestampMicrosecondType>().clone();
                return Ok(Arc::new(values.with_data_type(node.data_type.clone())));
            }
            if source != Tag::Decimal || array.data_type() == &node.data_type {
                return Ok(array);
            }
        }
        self.cast(array, &node.data_type)
    }

    /// Phép `Cast` chế độ TRY mà Spark dùng cho giá trị vô hướng.
    fn cast(
        &self,
        array: ArrayRef,
        target: &DataType,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let field = Field::new("c0", array.data_type().clone(), true);
        let child = Arc::new(Input(array.data_type().clone()));
        let cast = cast_child(
            self.id,
            target.clone(),
            EvalMode::Try,
            child,
            self.zone.clone(),
        )?;
        let schema = Arc::new(Schema::new(vec![field]));
        let batch = RecordBatch::try_new(schema, vec![array])?;
        Ok(cast.evaluate(&batch)?)
    }
}

/// Dựng lại từng giá trị để bỏ metadata thừa, variant null vẫn là variant null.
fn variants(
    node: &Node,
    slots: &[Option<Variant<'_>>],
) -> std::result::Result<ArrayRef, KernelError> {
    let mut packed = Packed::new();
    for slot in slots {
        let rebuilt = match slot {
            Some(variant) => {
                let mut builder = VariantBuilder::new(false);
                host(builder.append_variant(variant))?;
                Some(host(builder.result())?)
            }
            None => None,
        };
        packed.push(rebuilt)?;
    }
    packed.finish(&node.data_type)
}

#[derive(Debug)]
enum Route {
    /// CAST lấy cả giá trị.
    Whole,
    Segments(Vec<Segment>),
    /// Đường dẫn Rust không đọc được thì để Spark.
    Spark,
}

#[derive(Debug)]
struct ExtractKernel {
    route: Route,
    target: Node,
    converter: Converter,
}

impl Kernel for ExtractKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        if matches!(self.route, Route::Spark) {
            return Err(KernelError::Host);
        }
        let source = args
            .first()
            .and_then(|array| array.as_struct_opt())
            .filter(|array| array.num_columns() == 2)
            .ok_or_else(|| EngineError::internal("đối số VARIANT phải là STRUCT"))?;
        let column = |index: usize| {
            source
                .column(index)
                .as_binary_opt::<i32>()
                .ok_or_else(|| EngineError::internal("trường của VARIANT phải là BINARY"))
        };
        let (values, metadata) = (column(0)?, column(1)?);
        let mut found = Vec::with_capacity(source.len());
        let mut bytes = 0_u64;
        for row in 0..source.len() {
            if source.is_null(row) || nulls.is_some_and(|nulls| nulls.is_null(row)) {
                found.push(Found::Missing);
                continue;
            }
            let variant = host(Variant::new(values.value(row), metadata.value(row)))?;
            let next = match &self.route {
                Route::Segments(segments) => host(get_path(variant, segments))?,
                Route::Whole | Route::Spark => Found::One(variant),
            };
            if let Found::Many(owned) = &next {
                add_bytes(&mut bytes, owned.value.len() + owned.metadata.len())?;
            }
            found.push(next);
        }
        let slots = found
            .iter()
            .map(|item| match item {
                Found::Missing => Ok(None),
                Found::One(variant) => Ok(Some(*variant)),
                Found::Many(owned) => host(owned.as_variant()).map(Some),
            })
            .collect::<std::result::Result<Vec<_>, KernelError>>()?;
        self.converter.convert(&self.target, &slots)
    }
}

/// `castToVariant` cho kiểu vô hướng.
#[derive(Debug)]
struct BuildKernel {
    source: Tag,
    data_type: DataType,
}

fn append(
    builder: &mut VariantBuilder,
    source: Tag,
    array: &ArrayRef,
    row: usize,
) -> std::result::Result<(), KernelError> {
    let result = match source {
        Tag::Boolean => builder.append_boolean(array.as_boolean().value(row)),
        Tag::Byte => builder.append_long(array.as_primitive::<Int8Type>().value(row).into()),
        Tag::Short => builder.append_long(array.as_primitive::<Int16Type>().value(row).into()),
        Tag::Int => builder.append_long(array.as_primitive::<Int32Type>().value(row).into()),
        Tag::Long => builder.append_long(array.as_primitive::<Int64Type>().value(row)),
        Tag::Float => builder.append_float(array.as_primitive::<Float32Type>().value(row)),
        Tag::Double => builder.append_double(array.as_primitive::<Float64Type>().value(row)),
        Tag::Decimal => {
            let values = array.as_primitive::<Decimal128Type>();
            let scale = u8::try_from(values.scale()).map_err(|_| KernelError::Host)?;
            builder.append_decimal(values.value(row), scale)
        }
        Tag::String => {
            let bytes = array.as_binary::<i32>().value(row);
            let text = std::str::from_utf8(bytes).map_err(|_| KernelError::Host)?;
            builder.append_string(text)
        }
        Tag::Binary => builder.append_binary(array.as_binary::<i32>().value(row)),
        Tag::Date => builder.append_date(array.as_primitive::<Date32Type>().value(row)),
        Tag::Timestamp => {
            builder.append_timestamp(array.as_primitive::<TimestampMicrosecondType>().value(row))
        }
        Tag::Ntz => builder
            .append_timestamp_ntz(array.as_primitive::<TimestampMicrosecondType>().value(row)),
    };
    host(result)
}

impl Kernel for BuildKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        _nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("CAST sang VARIANT thiếu đối số"))?;
        let mut packed = Packed::new();
        for row in 0..input.len() {
            let variant = if input.is_null(row) {
                None
            } else {
                let mut builder = VariantBuilder::new(false);
                append(&mut builder, self.source, input, row)?;
                Some(host(builder.result())?)
            };
            packed.push(variant)?;
        }
        packed.finish(&self.data_type)
    }
}

/// `count` bằng 1 là kiểu đọc đường dẫn cũ, `pattern` mô tả kiểu đích hoặc kiểu nguồn.
pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let arguments = match call.function {
        Function::VariantGet => 2,
        _ => 1,
    };
    if call.args.len() != arguments {
        return Err(call.unsupported());
    }
    if call.function == Function::CastToVariant {
        let source = parse_target(&call.pattern, call.args[0].data_type());
        let Some(Node {
            shape: Shape::Scalar(source),
            ..
        }) = source
        else {
            return Err(call.unsupported());
        };
        let data_type = call.data_type.clone();
        return Ok(call.null_intolerant(true, BuildKernel { source, data_type }));
    }
    let strict = match call.mode {
        EvalMode::Ansi => true,
        EvalMode::Try => false,
        _ => return Err(call.unsupported()),
    };
    let Some(target) = parse_target(&call.pattern, &call.data_type) else {
        return Err(call.unsupported());
    };
    let route = if call.function == Function::VariantGet {
        let path = match call.constants.get(1) {
            Some(Some(literal)) => match &literal.value {
                Some(LiteralValue::Bytes(bytes)) => std::str::from_utf8(bytes).ok(),
                _ => None,
            },
            _ => None,
        };
        path.and_then(|path| parse_path(path, call.count == 1, true).ok())
            .map_or(Route::Spark, Route::Segments)
    } else {
        Route::Whole
    };
    let converter = Converter {
        id: call.id,
        strict,
        zone: call.zone.clone(),
    };
    let kernel = ExtractKernel {
        route,
        target,
        converter,
    };
    Ok(call.null_intolerant(true, kernel))
}

#[cfg(test)]
mod tests {
    use arrow::array::Int32Array;
    use arrow::datatypes::Fields;

    use super::*;
    use crate::expr::variant::parse::parse_json;

    fn list_of(data_type: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("element", data_type, true)))
    }

    /// Đổi một chuỗi JSON theo đường dẫn, giống `variant_get` hoặc `try_variant_get`.
    fn get(
        json: &str,
        path: &str,
        pattern: &str,
        data_type: DataType,
        strict: bool,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let parsed = parse_json(json.as_bytes(), false).unwrap();
        let variant = parsed.as_variant().unwrap();
        let segments = parse_path(path, false, true).unwrap();
        let found = get_path(variant, &segments).unwrap();
        let slot = match &found {
            Found::Missing => None,
            Found::One(value) => Some(*value),
            Found::Many(owned) => Some(owned.as_variant().unwrap()),
        };
        let converter = Converter {
            id: 1,
            strict,
            zone: None,
        };
        let target = parse_target(pattern, &data_type).unwrap();
        converter.convert(&target, &[slot])
    }

    /// Ví dụ trong ExpressionDescription của variant_get và try_variant_get.
    #[test]
    fn vi_du_cua_spark() {
        let value = get(r#"{"a": 1}"#, "$.a", "i", DataType::Int32, true).unwrap();
        assert_eq!(
            value.as_primitive::<Int32Type>(),
            &Int32Array::from(vec![1])
        );
        let missing = get(r#"{"a": 1}"#, "$.b", "i", DataType::Int32, true).unwrap();
        assert!(missing.is_null(0));
        let wrong = get(r#"[1, "hello"]"#, "$[1]", "i", DataType::Int32, false).unwrap();
        assert!(wrong.is_null(0));
        let strict = get(r#"[1, "hello"]"#, "$[1]", "i", DataType::Int32, true);
        assert!(matches!(strict, Err(KernelError::Host)));

        let json = r#"{"a": [{"b": 1}, {"c": 2}, {"b": 3}]}"#;
        let many = get(json, "$.a[*].b", "Ai", list_of(DataType::Int32), true).unwrap();
        let values = many.as_list::<i32>().value(0);
        assert_eq!(
            values.as_primitive::<Int32Type>(),
            &Int32Array::from(vec![1, 3])
        );
    }

    /// Theo `VariantGet.cast`: trường ghép theo tên, giá trị vô hướng sang chuỗi qua `Cast`.
    #[test]
    fn struct_theo_ten_va_chuoi() {
        let fields = Fields::from(vec![
            Field::new("c0", DataType::Binary, true),
            Field::new("c1", DataType::Int64, true),
        ]);
        let data_type = DataType::Struct(fields);
        let json = r#"{"x": 5, "a": 1.50, "extra": true}"#;
        let result = get(json, "$", "S2;1:as1:xl", data_type, true).unwrap();
        let row = result.as_struct();
        assert_eq!(row.column(0).as_binary::<i32>().value(0), b"1.5");
        assert_eq!(row.column(1).as_primitive::<Int64Type>().value(0), 5);
    }

    #[test]
    fn decimal_dang_khoa_hoc_de_spark() {
        assert_eq!(decimal_text(5, 3).as_deref(), Some("0.005"));
        assert_eq!(decimal_text(-1, 6).as_deref(), Some("-0.000001"));
        assert_eq!(decimal_text(1, 7), None);
        assert_eq!(decimal_text(100, 0).as_deref(), Some("100"));
    }

    /// `castLongToTimestamp` và `castDecimalToTimestamp` báo tràn.
    #[test]
    fn giay_sang_micro_giay() {
        assert_eq!(to_micros(&Item::Int(2), 0), Some(2_000_000));
        assert_eq!(to_micros(&Item::Int(i64::MAX), 0), None);
        assert_eq!(to_micros(&Item::Exact(-15), 7), Some(-1));
        assert_eq!(to_micros(&Item::Exact(15), 1), Some(1_500_000));
    }

    #[test]
    fn mo_ta_kieu_sai_bi_tu_choi() {
        assert!(parse_target("i", &DataType::Int64).is_none());
        assert!(parse_target("ii", &DataType::Int32).is_none());
        assert!(parse_target("Ai", &list_of(DataType::Int32)).is_some());
    }
}
