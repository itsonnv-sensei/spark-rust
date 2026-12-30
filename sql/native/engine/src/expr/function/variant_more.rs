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

//! `canonicalize_variant` và `variant_explode` của Spark.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, Int32Array, ListArray, StructArray,
};
use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, FieldRef, Fields};

use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::variant::build::{OwnedVariant, VariantBuilder};
use crate::expr::variant::format::Type;
use crate::expr::variant::value::Variant;
use crate::expr::variant::{check_depth, utf8, VariantError, VariantResult};
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;

/// Spark khi test giới hạn VARIANT ở 16 MiB, gần hoặc vượt mức này thì để JVM tính.
const HOST_LIMIT: usize = 16 * 1024 * 1024 - 1024;

/// Số nút tối đa khi dựng lại một giá trị, chặn dữ liệu dùng chung offset.
const MAX_VISITS: usize = 1 << 22;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let unary = call.args.len() == 1;
    match call.function {
        Function::VariantCanonicalize if unary => {
            let DataType::Struct(fields) = &call.data_type else {
                return Err(call.unsupported());
            };
            let kernel = Canonicalize(fields.clone());
            Ok(call.null_intolerant(true, kernel))
        }
        Function::VariantExplode if unary => {
            let kernel =
                Explode::new(&call.data_type, call.index != 0).ok_or_else(|| call.unsupported())?;
            Ok(call.null_intolerant(true, kernel))
        }
        _ => Err(call.unsupported()),
    }
}

/// Hai cột value và metadata của một cột VARIANT.
fn columns(array: &ArrayRef) -> Result<(&StructArray, &BinaryArray, &BinaryArray)> {
    let invalid = || EngineError::internal("hàm VARIANT cần cột VARIANT");
    let rows = array
        .as_struct_opt()
        .filter(|rows| rows.num_columns() == 2)
        .ok_or_else(invalid)?;
    let value = rows.column(0).as_binary_opt::<i32>().ok_or_else(invalid)?;
    let metadata = rows.column(1).as_binary_opt::<i32>().ok_or_else(invalid)?;
    Ok((rows, value, metadata))
}

/// Gom mọi khoá còn được dùng, `str` so theo byte không dấu.
fn collect_keys<'a>(
    value: &Variant<'a>,
    depth: usize,
    visits: &mut usize,
    keys: &mut BTreeSet<&'a str>,
) -> VariantResult<()> {
    check_depth(depth)?;
    *visits += 1;
    if *visits > MAX_VISITS {
        return Err(VariantError::NeedsSpark);
    }
    match value.get_type()? {
        Type::Object => {
            for i in 0..value.object_size()? {
                let (key, field) = value
                    .get_field_at_index(i)?
                    .ok_or(VariantError::Malformed)?;
                keys.insert(key);
                collect_keys(&field, depth + 1, visits, keys)?;
            }
        }
        Type::Array => {
            for i in 0..value.array_size()? {
                let element = value
                    .get_element_at_index(i)?
                    .ok_or(VariantError::Malformed)?;
                collect_keys(&element, depth + 1, visits, keys)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Dựng lại theo dạng chuẩn như `VariantBuilder.canonicalize`, độ sâu đã kiểm ở collect_keys.
fn rebuild(builder: &mut VariantBuilder, value: &Variant) -> VariantResult<()> {
    match value.get_type()? {
        Type::Object => {
            let mut entries = Vec::new();
            for i in 0..value.object_size()? {
                entries.push(
                    value
                        .get_field_at_index(i)?
                        .ok_or(VariantError::Malformed)?,
                );
            }
            entries.sort_by_key(|(key, _)| *key);
            let start = builder.write_pos();
            let mut fields = Vec::with_capacity(entries.len());
            for (key, field) in &entries {
                builder.add_field(&mut fields, start, key);
                rebuild(builder, field)?;
            }
            builder.finish_writing_object(start, &mut fields)
        }
        Type::Array => {
            let start = builder.write_pos();
            let mut offsets = Vec::new();
            for i in 0..value.array_size()? {
                let element = value
                    .get_element_at_index(i)?
                    .ok_or(VariantError::Malformed)?;
                offsets.push(builder.write_pos() - start);
                rebuild(builder, &element)?;
            }
            builder.finish_writing_array(start, &offsets)
        }
        Type::Long => builder.append_long(value.get_long()?),
        Type::String => builder.append_string(utf8(value.get_string()?)?),
        // get_decimal đã bỏ số 0 cuối phần thập phân
        Type::Decimal => {
            let (unscaled, scale) = value.get_decimal()?;
            match i64::try_from(unscaled) {
                Ok(small) if scale == 0 => builder.append_long(small),
                _ => builder.append_decimal(unscaled, scale),
            }
        }
        // -0.0 về 0.0, builder đã gộp mọi NaN
        Type::Double => {
            let number = value.get_double()?;
            builder.append_double(if number == 0.0 { 0.0 } else { number })
        }
        Type::Float => {
            let number = value.get_float()?;
            builder.append_float(if number == 0.0 { 0.0 } else { number })
        }
        // Các kiểu còn lại chỉ có một cách viết nên chép nguyên byte
        _ => builder.append_variant(value),
    }
}

fn canonical(value: &Variant) -> VariantResult<OwnedVariant> {
    let mut keys = BTreeSet::new();
    collect_keys(value, 0, &mut 0, &mut keys)?;
    let mut builder = VariantBuilder::new(false);
    for key in keys {
        builder.add_key(key);
    }
    rebuild(&mut builder, value)?;
    builder.result()
}

/// Giữ hai cột của kiểu kết quả.
#[derive(Debug)]
struct Canonicalize(Fields);

impl Kernel for Canonicalize {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("canonicalize_variant thiếu đối số"))?;
        let (rows, value, metadata) = columns(input)?;
        let mut values = BinaryBuilder::new();
        let mut dictionaries = BinaryBuilder::new();
        let mut validity = Vec::with_capacity(input.len());
        let mut bytes = (0_usize, 0_usize);
        for row in 0..input.len() {
            let valid = rows.is_valid(row) && nulls.is_none_or(|n| n.is_valid(row));
            validity.push(valid);
            if !valid {
                values.append_value(b"");
                dictionaries.append_value(b"");
                continue;
            }
            let (value, metadata) = (value.value(row), metadata.value(row));
            if value.len() > HOST_LIMIT || metadata.len() > HOST_LIMIT {
                return Err(KernelError::Host);
            }
            // Mọi trường hợp lỗi đều để JVM báo đúng lỗi của Spark
            let result = Variant::new(value, metadata)
                .and_then(|v| canonical(&v))
                .map_err(|_| KernelError::Host)?;
            if result.value.len() > HOST_LIMIT || result.metadata.len() > HOST_LIMIT {
                return Err(KernelError::Host);
            }
            bytes.0 = bytes.0.saturating_add(result.value.len());
            bytes.1 = bytes.1.saturating_add(result.metadata.len());
            if bytes.0 > i32::MAX as usize || bytes.1 > i32::MAX as usize {
                return Err(EngineError::BatchTooLarge.into());
            }
            values.append_value(&result.value);
            dictionaries.append_value(&result.metadata);
        }
        let columns: Vec<ArrayRef> =
            vec![Arc::new(values.finish()), Arc::new(dictionaries.finish())];
        let validity = NullBuffer::from(BooleanBuffer::from(validity));
        Ok(Arc::new(StructArray::try_new(
            self.0.clone(),
            columns,
            Some(validity),
        )?))
    }
}

/// Một phần tử con sẽ thành một dòng.
struct Item<'a> {
    /// Chỉ có khi `recursive`.
    path: Option<String>,
    pos: usize,
    key: Option<&'a str>,
    value: Variant<'a>,
}

/// Khoá viết được dạng `.khoá` như isDotSafeKey.
fn is_dot_safe(key: &str) -> bool {
    let start = |c: char| c.is_ascii_alphabetic() || c == '_' || !c.is_ascii();
    let mut chars = key.chars();
    chars.next().is_some_and(start) && chars.all(|c| start(c) || c.is_ascii_digit())
}

/// Đường dẫn của một trường object, như appendObjectPath và quoteKey.
fn object_path(parent: &str, key: &str) -> String {
    if is_dot_safe(key) {
        return format!("{parent}.{key}");
    }
    let mut path = format!("{parent}['");
    for c in key.chars() {
        match c {
            '\\' | '\'' => {
                path.push('\\');
                path.push(c);
            }
            '\u{8}' => path.push_str("\\b"),
            '\u{c}' => path.push_str("\\f"),
            '\n' => path.push_str("\\n"),
            '\r' => path.push_str("\\r"),
            '\t' => path.push_str("\\t"),
            // Ghi vào String không thể lỗi
            c if c < ' ' => {
                let _ = write!(path, "\\u{:04x}", u32::from(c));
            }
            c => path.push(c),
        }
    }
    path.push_str("']");
    path
}

/// Các con trực tiếp theo thứ tự ngược, để lấy ra bằng pop đúng thứ tự.
fn children<'a>(value: &Variant<'a>, parent: Option<&str>) -> VariantResult<Vec<Item<'a>>> {
    let mut items = Vec::new();
    match value.get_type()? {
        Type::Object => {
            for pos in (0..value.object_size()?).rev() {
                let (key, field) = value
                    .get_field_at_index(pos)?
                    .ok_or(VariantError::Malformed)?;
                items.push(Item {
                    path: parent.map(|parent| object_path(parent, key)),
                    pos,
                    key: Some(key),
                    value: field,
                });
            }
        }
        Type::Array => {
            for pos in (0..value.array_size()?).rev() {
                let element = value
                    .get_element_at_index(pos)?
                    .ok_or(VariantError::Malformed)?;
                items.push(Item {
                    path: parent.map(|parent| format!("{parent}[{pos}]")),
                    pos,
                    key: None,
                    value: element,
                });
            }
        }
        _ => {}
    }
    Ok(items)
}

/// Các cột của mọi dòng sinh ra trong một batch.
#[derive(Default)]
struct Output {
    paths: BinaryBuilder,
    positions: Vec<i32>,
    keys: BinaryBuilder,
    values: BinaryBuilder,
    metadata: BinaryBuilder,
    bytes: usize,
}

impl Output {
    fn push(&mut self, item: &Item) -> std::result::Result<(), KernelError> {
        let value = item.value.get_value().map_err(broken)?;
        let metadata = item.value.get_metadata();
        let path = item.path.as_deref().unwrap_or("");
        let key = item.key.unwrap_or("");
        let size = value.len() + metadata.len() + path.len() + key.len();
        self.bytes = self.bytes.saturating_add(size);
        if self.bytes > i32::MAX as usize {
            return Err(EngineError::BatchTooLarge.into());
        }
        self.paths.append_value(path);
        // Số phần tử của một VARIANT vừa i32
        self.positions.push(item.pos as i32);
        self.keys.append_option(item.key);
        self.values.append_value(value);
        self.metadata.append_value(metadata);
        Ok(())
    }

    /// Thêm mọi dòng của một giá trị, `recursive` duyệt trước theo chiều sâu.
    fn explode(
        &mut self,
        value: &Variant,
        recursive: bool,
    ) -> std::result::Result<(), KernelError> {
        let root = recursive.then_some("$");
        let mut stack = children(value, root).map_err(broken)?;
        while let Some(item) = stack.pop() {
            self.push(&item)?;
            if recursive {
                stack.extend(children(&item.value, item.path.as_deref()).map_err(broken)?);
            }
        }
        Ok(())
    }
}

/// VARIANT hỏng thì để JVM báo đúng lỗi của Spark.
fn broken(_: VariantError) -> KernelError {
    KernelError::Host
}

#[derive(Debug)]
struct Explode {
    element: FieldRef,
    fields: Fields,
    variant: Fields,
    recursive: bool,
}

impl Explode {
    /// Kết quả là ARRAY của STRUCT<path, pos, key, value>, path chỉ có khi `recursive`.
    fn new(data_type: &DataType, recursive: bool) -> Option<Self> {
        let DataType::List(element) = data_type else {
            return None;
        };
        let DataType::Struct(fields) = element.data_type() else {
            return None;
        };
        let DataType::Struct(variant) = fields.last()?.data_type() else {
            return None;
        };
        (fields.len() == 3 + usize::from(recursive)).then(|| Self {
            element: Arc::clone(element),
            fields: fields.clone(),
            variant: variant.clone(),
            recursive,
        })
    }
}

impl Kernel for Explode {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("variant_explode thiếu đối số"))?;
        let (rows, value, metadata) = columns(input)?;
        let mut output = Output::default();
        let mut lengths = Vec::with_capacity(input.len());
        for row in 0..input.len() {
            let before = output.positions.len();
            if rows.is_valid(row) && nulls.is_none_or(|n| n.is_valid(row)) {
                let variant =
                    Variant::new(value.value(row), metadata.value(row)).map_err(broken)?;
                output.explode(&variant, self.recursive)?;
            }
            lengths.push(output.positions.len() - before);
        }
        let variant: Vec<ArrayRef> = vec![
            Arc::new(output.values.finish()),
            Arc::new(output.metadata.finish()),
        ];
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(4);
        if self.recursive {
            columns.push(Arc::new(output.paths.finish()));
        }
        columns.push(Arc::new(Int32Array::from(output.positions)));
        columns.push(Arc::new(output.keys.finish()));
        columns.push(Arc::new(StructArray::try_new(
            self.variant.clone(),
            variant,
            None,
        )?));
        let items = StructArray::try_new(self.fields.clone(), columns, None)?;
        Ok(Arc::new(ListArray::try_new(
            Arc::clone(&self.element),
            OffsetBuffer::from_lengths(lengths),
            Arc::new(items),
            None,
        )?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object() -> OwnedVariant {
        let mut builder = VariantBuilder::new(false);
        let mut fields = Vec::new();
        builder.add_field(&mut fields, 0, "b");
        builder.append_long(1).unwrap();
        builder.add_field(&mut fields, 0, "a");
        builder.append_long(2).unwrap();
        builder.finish_writing_object(0, &mut fields).unwrap();
        builder.result().unwrap()
    }

    /// Byte theo finishWritingObject của VariantBuilder.java, khoá ghi theo thứ tự đã xếp.
    #[test]
    fn dang_chuan_xep_khoa_va_du_lieu() {
        let input = object();
        let result = canonical(&input.as_variant().unwrap()).unwrap();
        assert_eq!(result.value, [2, 2, 0, 1, 0, 2, 4, 12, 2, 12, 1]);
        assert_eq!(result.metadata, [1, 2, 0, 1, 2, b'a', b'b']);
    }

    /// Quy tắc số theo doCanonicalize: DECIMAL nguyên thành số nguyên.
    #[test]
    fn decimal_nguyen_thanh_so_nguyen() {
        let mut builder = VariantBuilder::new(false);
        builder.append_decimal(100, 2).unwrap();
        let input = builder.result().unwrap();
        let result = canonical(&input.as_variant().unwrap()).unwrap();
        assert_eq!(result.value, [12, 1]);
    }

    /// Theo appendObjectPath và quoteKey trong variantExpressions.scala.
    #[test]
    fn duong_dan_theo_khoa() {
        assert_eq!(object_path("$", "a"), "$.a");
        assert_eq!(object_path("$", "tên_1"), "$.tên_1");
        assert_eq!(object_path("$", "1a"), "$['1a']");
        assert_eq!(object_path("$", ""), "$['']");
        assert_eq!(object_path("$", "a'b\\\n\u{1}"), "$['a\\'b\\\\\\n\\u0001']");
    }

    #[test]
    fn con_cua_object_theo_thu_tu_khoa() {
        let input = object();
        let mut items = children(&input.as_variant().unwrap(), Some("$")).unwrap();
        items.reverse();
        let found: Vec<_> = items.iter().map(|i| (i.pos, i.key)).collect();
        assert_eq!(found, [(0, Some("a")), (1, Some("b"))]);
    }
}
