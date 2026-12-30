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

//! Hàm VARIANT của Spark, trừ variant_get và CAST.

use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, BooleanArray, ListArray, RecordBatch,
    StructArray,
};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type,
    Int32Type, Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::variant::build::{FieldEntry, OwnedVariant, VariantBuilder};
use crate::expr::variant::edit::{
    array_append_at_path, build_pick_tree, delete_at_path, insert_at_path, pick_at_paths,
    set_at_path, strip_nulls, PickNode,
};
use crate::expr::variant::format::{self, Type, VERSION, VERSION_MASK};
use crate::expr::variant::parse::parse_json;
use crate::expr::variant::path::{parse_path, Segment};
use crate::expr::variant::schema::schema_of_variant;
use crate::expr::variant::value::Variant;
use crate::expr::variant::{check_depth, utf8, VariantError, VariantResult};
use crate::expr::{evaluate_where, ExprRef, SparkExpr, TimeZone};
use crate::proto;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

/// Spark khi test giới hạn VARIANT ở 16 MiB, gần hoặc vượt mức này thì để JVM tính.
const HOST_LIMIT: usize = 16 * 1024 * 1024 - 1024;

/// Số nút tối đa khi kiểm tra một giá trị, chặn dữ liệu dùng chung offset.
const MAX_VISITS: usize = 1 << 22;

/// Kiểu Spark của giá trị cần đổi sang VARIANT, gửi qua `pattern`.
#[derive(Debug, PartialEq)]
enum Shape {
    /// Kiểu mà Arrow đã phân biệt được.
    Plain,
    Text,
    Bytes,
    Variant,
    List(Box<Shape>),
    /// MAP có khoá chuỗi, chỉ cần kiểu giá trị.
    Map(Box<Shape>),
    Struct(Vec<(String, Shape)>),
}

impl Shape {
    fn parse(pattern: &str) -> Option<Shape> {
        let (shape, rest) = Self::read(pattern)?;
        rest.is_empty().then_some(shape)
    }

    fn read(text: &str) -> Option<(Shape, &str)> {
        let tag = text.get(..1)?;
        let rest = text.get(1..)?;
        match tag {
            "p" => Some((Shape::Plain, rest)),
            "s" => Some((Shape::Text, rest)),
            "x" => Some((Shape::Bytes, rest)),
            "v" => Some((Shape::Variant, rest)),
            "L" => Self::read(rest).map(|(child, next)| (Shape::List(Box::new(child)), next)),
            "M" => Self::read(rest).map(|(child, next)| (Shape::Map(Box::new(child)), next)),
            "S" => {
                let (count, mut rest) = rest.split_once(';')?;
                let count: usize = count.parse().ok()?;
                let mut fields = Vec::new();
                for _ in 0..count {
                    let (length, tail) = rest.split_once(':')?;
                    let length: usize = length.parse().ok()?;
                    let name = tail.get(..length)?;
                    let (child, next) = Self::read(tail.get(length..)?)?;
                    fields.push((name.to_string(), child));
                    rest = next;
                }
                Some((Shape::Struct(fields), rest))
            }
            _ => None,
        }
    }
}

fn primitive<T: ArrowPrimitiveType>(array: &dyn Array, row: usize) -> VariantResult<T::Native> {
    array
        .as_primitive_opt::<T>()
        .map(|values| values.value(row))
        .ok_or(VariantError::NeedsSpark)
}

/// Giá trị vô hướng theo kiểu Arrow, như buildVariant của Spark.
fn append_plain(b: &mut VariantBuilder, array: &dyn Array, row: usize) -> VariantResult<()> {
    let other = VariantError::NeedsSpark;
    match array.data_type() {
        DataType::Boolean => b.append_boolean(array.as_boolean_opt().ok_or(other)?.value(row)),
        DataType::Int8 => b.append_long(i64::from(primitive::<Int8Type>(array, row)?)),
        DataType::Int16 => b.append_long(i64::from(primitive::<Int16Type>(array, row)?)),
        DataType::Int32 => b.append_long(i64::from(primitive::<Int32Type>(array, row)?)),
        DataType::Int64 => b.append_long(primitive::<Int64Type>(array, row)?),
        DataType::Float32 => b.append_float(primitive::<Float32Type>(array, row)?),
        DataType::Float64 => b.append_double(primitive::<Float64Type>(array, row)?),
        DataType::Decimal128(_, scale) => {
            let scale = u8::try_from(*scale).map_err(|_| other)?;
            b.append_decimal(primitive::<Decimal128Type>(array, row)?, scale)
        }
        DataType::Date32 => b.append_date(primitive::<Date32Type>(array, row)?),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            let micros = primitive::<TimestampMicrosecondType>(array, row)?;
            if zone.is_some() {
                b.append_timestamp(micros)
            } else {
                b.append_timestamp_ntz(micros)
            }
        }
        _ => Err(other),
    }
}

/// Ghi phần tử `row` của mảng vào builder, độ sâu đã bị chặn bởi Shape.
fn append_value(
    b: &mut VariantBuilder,
    shape: &Shape,
    array: &dyn Array,
    row: usize,
) -> VariantResult<()> {
    if array.is_null(row) {
        return b.append_null();
    }
    let other = VariantError::NeedsSpark;
    match shape {
        Shape::Plain => append_plain(b, array, row),
        Shape::Text => {
            let bytes = array.as_binary_opt::<i32>().ok_or(other)?.value(row);
            b.append_string(utf8(bytes)?)
        }
        Shape::Bytes => b.append_binary(array.as_binary_opt::<i32>().ok_or(other)?.value(row)),
        Shape::Variant => {
            let parts = array.as_struct_opt().ok_or(other)?;
            if parts.num_columns() != 2 {
                return Err(other);
            }
            let value = parts.column(0).as_binary_opt::<i32>().ok_or(other)?;
            let metadata = parts.column(1).as_binary_opt::<i32>().ok_or(other)?;
            b.append_variant(&Variant::new(value.value(row), metadata.value(row))?)
        }
        Shape::List(element) => {
            let list = array.as_list_opt::<i32>().ok_or(other)?;
            let (from, to) = range(list, row);
            let start = b.write_pos();
            let mut offsets = Vec::with_capacity(to - from);
            for i in from..to {
                offsets.push(b.write_pos() - start);
                append_value(b, element, list.values().as_ref(), i)?;
            }
            b.finish_writing_array(start, &offsets)
        }
        Shape::Map(value) => {
            let map = array.as_map_opt().ok_or(other)?;
            let keys = map.keys().as_binary_opt::<i32>().ok_or(other)?;
            let ends = map.value_offsets();
            let start = b.write_pos();
            let mut fields = Vec::new();
            for i in ends[row] as usize..ends[row + 1] as usize {
                b.add_field(&mut fields, start, utf8(keys.value(i))?);
                append_value(b, value, map.values().as_ref(), i)?;
            }
            b.finish_writing_object(start, &mut fields)
        }
        Shape::Struct(names) => {
            let data = array.as_struct_opt().ok_or(other)?;
            if data.num_columns() != names.len() {
                return Err(other);
            }
            let start = b.write_pos();
            let mut fields = Vec::with_capacity(names.len());
            for ((name, child), column) in names.iter().zip(data.columns()) {
                b.add_field(&mut fields, start, name);
                append_value(b, child, column.as_ref(), row)?;
            }
            b.finish_writing_object(start, &mut fields)
        }
    }
}

/// Khoảng phần tử của một dòng ARRAY.
fn range(list: &ListArray, row: usize) -> (usize, usize) {
    let offsets = list.value_offsets();
    (offsets[row] as usize, offsets[row + 1] as usize)
}

/// Đổi một phần tử sang VARIANT, như castToVariant.
fn to_variant(shape: &Shape, array: &dyn Array, row: usize) -> VariantResult<OwnedVariant> {
    let mut builder = VariantBuilder::new(false);
    append_value(&mut builder, shape, array, row)?;
    builder.result()
}

fn host(_: VariantError) -> KernelError {
    KernelError::Host
}

/// Lỗi khi dựng object hay array: chỉ khoá trùng là chắc chắn Spark cũng báo.
fn strict(error: VariantError, row: usize) -> KernelError {
    match error {
        VariantError::DuplicateKey => KernelError::Row(row),
        _ => KernelError::Host,
    }
}

/// Dựng object từ `length` cặp khoá và giá trị liên tiếp.
fn object(
    row: usize,
    shape: &Shape,
    keys: &BinaryArray,
    key_from: usize,
    values: &dyn Array,
    value_from: usize,
    length: usize,
) -> std::result::Result<OwnedVariant, KernelError> {
    let mut builder = VariantBuilder::new(false);
    let start = builder.write_pos();
    let mut fields: Vec<FieldEntry> = Vec::with_capacity(length);
    for i in 0..length {
        if keys.is_null(key_from + i) {
            return Err(KernelError::Row(row));
        }
        let name = utf8(keys.value(key_from + i)).map_err(host)?;
        builder.add_field(&mut fields, start, name);
        append_value(&mut builder, shape, values, value_from + i).map_err(|e| strict(e, row))?;
    }
    builder
        .finish_writing_object(start, &mut fields)
        .map_err(|e| strict(e, row))?;
    builder.result().map_err(|e| strict(e, row))
}

fn is_variant(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Struct(fields)
        if fields.len() == 2 && fields.iter().all(|f| f.data_type() == &DataType::Binary))
}

fn binary(array: &ArrayRef) -> Result<&BinaryArray> {
    array
        .as_binary_opt::<i32>()
        .ok_or_else(|| EngineError::internal("hàm VARIANT cần cột chuỗi"))
}

fn boolean(array: &ArrayRef) -> Result<&BooleanArray> {
    array
        .as_boolean_opt()
        .ok_or_else(|| EngineError::internal("hàm VARIANT cần cột BOOLEAN"))
}

fn list(array: &ArrayRef) -> Result<&ListArray> {
    array
        .as_list_opt::<i32>()
        .ok_or_else(|| EngineError::internal("hàm VARIANT cần cột ARRAY"))
}

/// Cột VARIANT gồm hai cột value và metadata.
struct Column<'a> {
    rows: &'a StructArray,
    value: &'a BinaryArray,
    metadata: &'a BinaryArray,
}

impl<'a> Column<'a> {
    fn new(array: &'a ArrayRef) -> Result<Self> {
        let rows = array
            .as_struct_opt()
            .filter(|rows| rows.num_columns() == 2)
            .ok_or_else(|| EngineError::internal("hàm VARIANT cần cột VARIANT"))?;
        Ok(Self {
            rows,
            value: binary(rows.column(0))?,
            metadata: binary(rows.column(1))?,
        })
    }

    /// None khi dòng là SQL NULL.
    fn get(&self, row: usize) -> Option<(&'a [u8], &'a [u8])> {
        self.rows
            .is_valid(row)
            .then(|| (self.value.value(row), self.metadata.value(row)))
    }

    /// Giá trị của một dòng khác null, quá lớn hoặc hỏng phần đầu thì để JVM.
    fn variant(&self, row: usize) -> std::result::Result<Variant<'a>, KernelError> {
        let (value, metadata) = self.get(row).ok_or(KernelError::Host)?;
        if value.len() > HOST_LIMIT || metadata.len() > HOST_LIMIT {
            return Err(KernelError::Host);
        }
        Variant::new(value, metadata).map_err(host)
    }
}

fn is_null_row(nulls: Option<&NullBuffer>, row: usize) -> bool {
    nulls.is_some_and(|nulls| nulls.is_null(row))
}

/// Cột VARIANT kết quả, `produce` trả None cho dòng null.
fn variants_out(
    rows: usize,
    nulls: Option<&NullBuffer>,
    data_type: &DataType,
    mut produce: impl FnMut(usize) -> std::result::Result<Option<OwnedVariant>, KernelError>,
) -> std::result::Result<ArrayRef, KernelError> {
    let DataType::Struct(fields) = data_type else {
        return Err(EngineError::internal("kết quả VARIANT phải là STRUCT").into());
    };
    let mut values = BinaryBuilder::new();
    let mut metadata = BinaryBuilder::new();
    let mut validity = Vec::with_capacity(rows);
    let mut bytes = (0_usize, 0_usize);
    for row in 0..rows {
        let result = if is_null_row(nulls, row) {
            None
        } else {
            produce(row)?
        };
        validity.push(result.is_some());
        let Some(result) = result else {
            values.append_value(b"");
            metadata.append_value(b"");
            continue;
        };
        if result.value.len() > HOST_LIMIT || result.metadata.len() > HOST_LIMIT {
            return Err(KernelError::Host);
        }
        bytes.0 = bytes.0.saturating_add(result.value.len());
        bytes.1 = bytes.1.saturating_add(result.metadata.len());
        if bytes.0 > i32::MAX as usize || bytes.1 > i32::MAX as usize {
            return Err(EngineError::BatchTooLarge.into());
        }
        values.append_value(&result.value);
        metadata.append_value(&result.metadata);
    }
    let columns: Vec<ArrayRef> = vec![Arc::new(values.finish()), Arc::new(metadata.finish())];
    let validity = NullBuffer::from(BooleanBuffer::from(validity));
    Ok(Arc::new(StructArray::try_new(
        fields.clone(),
        columns,
        Some(validity),
    )?))
}

/// Cột chuỗi kết quả.
fn strings_out(
    rows: usize,
    nulls: Option<&NullBuffer>,
    mut produce: impl FnMut(usize) -> std::result::Result<String, KernelError>,
) -> std::result::Result<ArrayRef, KernelError> {
    let mut builder = BinaryBuilder::new();
    let mut bytes = 0_usize;
    for row in 0..rows {
        if is_null_row(nulls, row) {
            builder.append_null();
            continue;
        }
        let text = produce(row)?;
        bytes = bytes.saturating_add(text.len());
        if bytes > i32::MAX as usize {
            return Err(EngineError::BatchTooLarge.into());
        }
        builder.append_value(text.as_bytes());
    }
    Ok(Arc::new(builder.finish()))
}

/// Đường dẫn: hằng đúng cú pháp được phân tích sẵn, còn lại đọc theo từng dòng.
#[derive(Debug)]
enum PathArg {
    Constant(Vec<Segment>),
    Column,
}

fn segments(bytes: &[u8], legacy: bool) -> VariantResult<Vec<Segment>> {
    parse_path(utf8(bytes)?, legacy, false)
}

impl PathArg {
    fn new(expr: &ExprRef, legacy: bool) -> Self {
        expr.single_value()
            .filter(|array| array.is_valid(0))
            .and_then(|array| array.as_binary_opt::<i32>())
            .and_then(|array| segments(array.value(0), legacy).ok())
            .map_or(Self::Column, Self::Constant)
    }

    /// Đường dẫn sai thì để JVM báo lỗi của Spark.
    fn get(
        &self,
        array: &BinaryArray,
        row: usize,
        legacy: bool,
    ) -> std::result::Result<Cow<'_, [Segment]>, KernelError> {
        match self {
            Self::Constant(path) => Ok(Cow::Borrowed(path)),
            Self::Column => segments(array.value(row), legacy)
                .map(Cow::Owned)
                .map_err(host),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Edit {
    Insert,
    Set,
    Append,
}

#[derive(Debug)]
struct EditPlan {
    edit: Edit,
    fail: bool,
    legacy: bool,
    path: PathArg,
    shape: Shape,
}

impl EditPlan {
    fn apply(
        &self,
        input: &Variant,
        path: &[Segment],
        values: &dyn Array,
        row: usize,
        create: bool,
    ) -> VariantResult<OwnedVariant> {
        // Spark đổi giá trị sang VARIANT trước rồi mới sửa
        let value = to_variant(&self.shape, values, row)?;
        let value = value.as_variant()?;
        match self.edit {
            Edit::Insert => insert_at_path(input, path, &value),
            Edit::Set => set_at_path(input, path, &value, create),
            Edit::Append => array_append_at_path(input, path, &value),
        }
    }

    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
        result: &DataType,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = Column::new(&args[0])?;
        let paths = binary(&args[1])?;
        let create = match self.edit {
            Edit::Set => Some(boolean(&args[3])?),
            _ => None,
        };
        variants_out(args[0].len(), nulls, result, |row| {
            let variant = input.variant(row)?;
            let path = self.path.get(paths, row, self.legacy)?;
            let create = create.map(|flags| flags.value(row)) != Some(false);
            match self.apply(&variant, &path, args[2].as_ref(), row, create) {
                Ok(output) => Ok(Some(output)),
                Err(VariantError::PathMismatch(_)) if !self.fail => Ok(None),
                // Chỉ try_variant_insert trả null khi trùng khoá
                Err(VariantError::DuplicateKey) if !self.fail && self.edit == Edit::Insert => {
                    Ok(None)
                }
                Err(VariantError::PathMismatch(_) | VariantError::DuplicateKey) => {
                    Err(KernelError::Row(row))
                }
                Err(_) => Err(KernelError::Host),
            }
        })
    }
}

/// Kiểm tra cấu trúc như VariantUtil.validateImpl.
fn validate(
    value: &[u8],
    metadata: &[u8],
    pos: usize,
    depth: usize,
    visits: &mut usize,
) -> VariantResult<()> {
    check_depth(depth)?;
    *visits += 1;
    if *visits > MAX_VISITS {
        return Err(VariantError::NeedsSpark);
    }
    // Phần tử phải nằm trọn trong vùng dữ liệu của cha
    let mut child = |element: usize, offset: usize, data_size: usize| -> VariantResult<()> {
        validate(value, metadata, element, depth + 1, visits)?;
        if offset + format::value_size(value, element)? > data_size {
            return Err(VariantError::Malformed);
        }
        Ok(())
    };
    match format::get_type(value, pos)? {
        Type::Object => {
            let header = format::handle_object(value, pos)?;
            let data_size = header.offset(value, header.size)?;
            if header.data_start + data_size > value.len() {
                return Err(VariantError::Malformed);
            }
            for i in 0..header.size {
                let id = header.id(value, i)?;
                let offset = header.offset(value, i)?;
                format::get_metadata_key(metadata, id)?;
                child(header.data_start + offset, offset, data_size)?;
            }
        }
        Type::Array => {
            let header = format::handle_array(value, pos)?;
            let data_size = header.offset(value, header.size)?;
            if header.data_start + data_size > value.len() {
                return Err(VariantError::Malformed);
            }
            for i in 0..header.size {
                let offset = header.offset(value, i)?;
                child(header.data_start + offset, offset, data_size)?;
            }
        }
        Type::Null => {}
        Type::Boolean => {
            format::get_boolean(value, pos)?;
        }
        Type::Long | Type::Date | Type::Timestamp | Type::TimestampNtz => {
            format::get_long(value, pos)?;
        }
        Type::String => {
            format::get_string(value, pos)?;
        }
        Type::Double => {
            format::get_double(value, pos)?;
        }
        Type::Decimal => {
            format::get_decimal(value, pos)?;
        }
        Type::Float => {
            format::get_float(value, pos)?;
        }
        Type::Binary => {
            format::get_binary(value, pos)?;
        }
        Type::Uuid => {
            format::get_uuid(value, pos)?;
        }
    }
    Ok(())
}

fn is_valid_variant(value: &[u8], metadata: &[u8]) -> VariantResult<bool> {
    if metadata.first().map(|b| b & VERSION_MASK) != Some(VERSION) {
        return Ok(false);
    }
    match validate(value, metadata, 0, 0, &mut 0) {
        Ok(()) => Ok(true),
        Err(VariantError::Malformed | VariantError::UnknownPrimitiveType(_)) => Ok(false),
        Err(other) => Err(other),
    }
}

#[derive(Debug)]
enum Op {
    Parse {
        fail: bool,
        allow_duplicate_keys: bool,
    },
    IsValid,
    SchemaOf,
    ToJson(TimeZone),
    Edit(EditPlan),
    Strip,
    ToObject(Shape),
    FromArrays(Shape),
    FromEntries(Shape),
}

#[derive(Debug)]
struct VariantKernel {
    op: Op,
    result: DataType,
}

impl Kernel for VariantKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let first = args
            .first()
            .ok_or_else(|| EngineError::internal("hàm VARIANT thiếu đối số"))?;
        let rows = first.len();
        let result = &self.result;
        match &self.op {
            &Op::Parse {
                fail,
                allow_duplicate_keys,
            } => {
                let texts = binary(first)?;
                variants_out(rows, nulls, result, |row| {
                    let text = texts.value(row);
                    if text.len() > HOST_LIMIT {
                        return Err(KernelError::Host);
                    }
                    match parse_json(text, allow_duplicate_keys) {
                        Ok(parsed) => Ok(Some(parsed)),
                        Err(VariantError::DuplicateKey) if fail => Err(KernelError::Row(row)),
                        Err(VariantError::DuplicateKey) => Ok(None),
                        // Bộ đọc JSON khác Jackson ở ca hiếm nên để Spark quyết định lỗi
                        Err(_) => Err(KernelError::Host),
                    }
                })
            }
            Op::IsValid => {
                let input = Column::new(first)?;
                let mut output = Vec::with_capacity(rows);
                for row in 0..rows {
                    let valid = match input.get(row) {
                        Some((value, metadata)) if !is_null_row(nulls, row) => {
                            Some(is_valid_variant(value, metadata).map_err(host)?)
                        }
                        _ => None,
                    };
                    output.push(valid);
                }
                Ok(Arc::new(BooleanArray::from(output)))
            }
            Op::SchemaOf => {
                let input = Column::new(first)?;
                strings_out(rows, nulls, |row| {
                    schema_of_variant(&input.variant(row)?).map_err(host)
                })
            }
            Op::ToJson(zone) => {
                let input = Column::new(first)?;
                strings_out(rows, nulls, |row| {
                    input.variant(row)?.to_json(zone).map_err(host)
                })
            }
            Op::Edit(plan) => plan.evaluate(args, nulls, result),
            Op::Strip => {
                let input = Column::new(first)?;
                let include_arrays = boolean(&args[1])?;
                variants_out(rows, nulls, result, |row| {
                    strip_nulls(&input.variant(row)?, include_arrays.value(row))
                        .map(Some)
                        .map_err(host)
                })
            }
            Op::ToObject(shape) => variants_out(rows, nulls, result, |row| {
                to_variant(shape, first.as_ref(), row)
                    .map(Some)
                    .map_err(|e| strict(e, row))
            }),
            Op::FromArrays(shape) => {
                let keys = list(first)?;
                let values = list(&args[1])?;
                let names = binary(keys.values())?;
                variants_out(rows, nulls, result, |row| {
                    let (key_from, key_to) = range(keys, row);
                    let (value_from, value_to) = range(values, row);
                    let length = key_to - key_from;
                    if length != value_to - value_from {
                        return Err(KernelError::Row(row));
                    }
                    let elements = values.values().as_ref();
                    object(row, shape, names, key_from, elements, value_from, length).map(Some)
                })
            }
            Op::FromEntries(shape) => {
                let entries = list(first)?;
                let pairs = entries
                    .values()
                    .as_struct_opt()
                    .filter(|pairs| pairs.num_columns() == 2)
                    .ok_or_else(|| EngineError::internal("variant_from_entries cần cặp"))?;
                let names = binary(pairs.column(0))?;
                variants_out(rows, nulls, result, |row| {
                    let (from, to) = range(entries, row);
                    // Phần tử null cho kết quả null, xét trước mọi giá trị
                    if (from..to).any(|i| pairs.is_null(i)) {
                        return Ok(None);
                    }
                    let elements = pairs.column(1).as_ref();
                    object(row, shape, names, from, elements, from, to - from).map(Some)
                })
            }
        }
    }
}

/// is_variant_null trả false cho SQL NULL nên không đi đường trả null chung.
#[derive(Debug)]
struct IsVariantNull {
    id: u32,
    data_type: DataType,
    input: ExprRef,
}

impl SparkExpr for IsVariantNull {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        true
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let array = self.input.evaluate(batch)?;
        let column = Column::new(&array)?;
        let mut output = Vec::with_capacity(array.len());
        for row in 0..array.len() {
            let is_null = match column.get(row) {
                None => false,
                Some((value, _)) => match value.first() {
                    Some(&header) => header == 0,
                    None => return Err(EngineError::at_row(self.id, row, &[&array])),
                },
            };
            output.push(Some(is_null));
        }
        Ok(Arc::new(BooleanArray::from(output)))
    }
}

/// variant_delete và variant_pick: đường dẫn null được bỏ qua.
#[derive(Debug)]
struct PathsExpr {
    id: u32,
    data_type: DataType,
    args: Vec<ExprRef>,
    pick: bool,
    legacy: bool,
    paths: Vec<PathArg>,
    /// Cây của variant_pick khi mọi đường dẫn là hằng.
    tree: Option<PickNode>,
}

impl PathsExpr {
    fn run(&self, arrays: &[ArrayRef]) -> std::result::Result<ArrayRef, KernelError> {
        let input = Column::new(&arrays[0])?;
        let columns = arrays[1..].iter().map(binary).collect::<Result<Vec<_>>>()?;
        let nulls = arrays[0].nulls();
        variants_out(arrays[0].len(), nulls, &self.data_type, |row| {
            let variant = input.variant(row)?;
            let mut chosen = Vec::with_capacity(columns.len());
            for (path, column) in self.paths.iter().zip(&columns) {
                if column.is_valid(row) {
                    chosen.push(path.get(column, row, self.legacy)?);
                }
            }
            let output = if self.pick {
                self.picked(&variant, &chosen)
            } else {
                deleted(&variant, &chosen)
            };
            output.map(Some).map_err(host)
        })
    }

    fn picked(&self, v: &Variant, chosen: &[Cow<'_, [Segment]>]) -> VariantResult<OwnedVariant> {
        match &self.tree {
            Some(tree) => pick_at_paths(v, tree),
            None => {
                let paths: Vec<Vec<Segment>> = chosen.iter().map(|p| p.to_vec()).collect();
                pick_at_paths(v, &build_pick_tree(&paths)?)
            }
        }
    }
}

/// Xoá lần lượt từng đường dẫn, không có đường dẫn nào thì giữ nguyên byte đầu vào.
fn deleted(v: &Variant, chosen: &[Cow<'_, [Segment]>]) -> VariantResult<OwnedVariant> {
    let Some((first, rest)) = chosen.split_first() else {
        return Ok(OwnedVariant {
            value: v.get_value()?.to_vec(),
            metadata: v.get_metadata().to_vec(),
        });
    };
    let mut current = delete_at_path(v, first)?;
    for path in rest {
        let next = delete_at_path(&current.as_variant()?, path)?;
        current = next;
    }
    Ok(current)
}

impl SparkExpr for PathsExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        true
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let rows = batch.num_rows();
        let input = self.args[0].evaluate(batch)?;
        // Spark không tính đường dẫn khi VARIANT null
        let needed = match input.nulls() {
            Some(nulls) => nulls.inner().clone(),
            None => BooleanBuffer::new_set(rows),
        };
        let mut arrays = vec![input];
        for path in &self.args[1..] {
            arrays.push(evaluate_where(path.as_ref(), batch, || needed.clone())?);
        }
        match self.run(&arrays) {
            Ok(result) => Ok(result),
            Err(KernelError::Host) => {
                crate::ffi::evaluate_on_host(self.id, &arrays, rows, &self.data_type)
            }
            Err(KernelError::Row(row)) => {
                let operands = arrays.iter().collect::<Vec<_>>();
                Err(EngineError::at_row(self.id, row, &operands))
            }
            Err(KernelError::Engine(error)) => Err(error),
        }
    }
}

/// `zones` chỉ dùng cho `to_json`.
pub(super) fn compile(call: Call, zones: &[proto::TimeZoneRules]) -> Result<ExprRef> {
    match call.function {
        Function::VariantIsNull | Function::VariantDelete | Function::VariantPick => own(call),
        _ => scalar(call, zones),
    }
}

/// Các hàm không trả null theo đối số null.
fn own(call: Call) -> Result<ExprRef> {
    let types = call.arg_types();
    let supported = match (call.function, types.as_slice()) {
        (Function::VariantIsNull, [input]) => {
            is_variant(input) && call.data_type == DataType::Boolean
        }
        (Function::VariantDelete | Function::VariantPick, [input, paths @ ..]) => {
            is_variant(input)
                && is_variant(&call.data_type)
                && !paths.is_empty()
                && paths.iter().all(|path| **path == DataType::Binary)
        }
        _ => false,
    };
    drop(types);
    if !supported {
        return Err(call.unsupported());
    }
    if call.function == Function::VariantIsNull {
        let input = call.args.into_iter().next();
        let input = input.ok_or_else(|| EngineError::internal("is_variant_null thiếu đối số"))?;
        return Ok(Arc::new(IsVariantNull {
            id: call.id,
            data_type: call.data_type,
            input,
        }));
    }
    let legacy = call.index != 0;
    let pick = call.function == Function::VariantPick;
    let paths: Vec<PathArg> = call.args[1..]
        .iter()
        .map(|arg| PathArg::new(arg, legacy))
        .collect();
    let constants: Option<Vec<Vec<Segment>>> = paths
        .iter()
        .map(|path| match path {
            PathArg::Constant(segments) => Some(segments.clone()),
            PathArg::Column => None,
        })
        .collect();
    let tree = constants
        .filter(|_| pick)
        .and_then(|paths| build_pick_tree(&paths).ok());
    Ok(Arc::new(PathsExpr {
        id: call.id,
        data_type: call.data_type,
        args: call.args,
        pick,
        legacy,
        paths,
        tree,
    }))
}

/// Các hàm trả null khi có đối số null.
fn scalar(call: Call, zones: &[proto::TimeZoneRules]) -> Result<ExprRef> {
    use DataType::{Binary, Boolean, List};

    if call.mode == EvalMode::Unspecified {
        return Err(call.unsupported());
    }
    let fail = call.mode == EvalMode::Ansi;
    let flag = call.index != 0;
    let shape = Shape::parse(&call.pattern);
    let variant_result = is_variant(&call.data_type);
    let types = call.arg_types();
    let op = match (call.function, types.as_slice()) {
        (Function::VariantParseJson, [Binary, Boolean, Boolean, Boolean]) if variant_result => {
            Some(Op::Parse {
                fail,
                allow_duplicate_keys: flag,
            })
        }
        (Function::VariantIsValid, [input]) if is_variant(input) && call.data_type == Boolean => {
            Some(Op::IsValid)
        }
        (Function::VariantSchemaOf, [input]) if is_variant(input) && call.data_type == Binary => {
            Some(Op::SchemaOf)
        }
        (Function::VariantToJson, [input]) if is_variant(input) && call.data_type == Binary => {
            match zones {
                [rules] => Some(Op::ToJson(TimeZone::new(rules)?)),
                _ => None,
            }
        }
        (Function::VariantInsert, [input, Binary, _])
        | (Function::VariantArrayAppend, [input, Binary, _])
        | (Function::VariantSet, [input, Binary, _, Boolean])
            if is_variant(input) && variant_result =>
        {
            let edit = match call.function {
                Function::VariantInsert => Edit::Insert,
                Function::VariantSet => Edit::Set,
                _ => Edit::Append,
            };
            shape.zip(call.args.get(1)).map(|(shape, path)| {
                Op::Edit(EditPlan {
                    edit,
                    fail,
                    legacy: flag,
                    path: PathArg::new(path, flag),
                    shape,
                })
            })
        }
        (Function::VariantStripNulls, [input, Boolean]) if is_variant(input) && variant_result => {
            Some(Op::Strip)
        }
        (Function::ToVariantObject, [_]) if variant_result => shape.map(Op::ToObject),
        (Function::VariantFromArrays, [List(_), List(_)]) if variant_result => {
            shape.map(Op::FromArrays)
        }
        (Function::VariantFromEntries, [List(_)]) if variant_result => shape.map(Op::FromEntries),
        _ => None,
    };
    drop(types);
    let Some(op) = op else {
        return Err(call.unsupported());
    };
    let kernel = VariantKernel {
        op,
        result: call.data_type.clone(),
    };
    Ok(call.null_intolerant(true, kernel))
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int32Array, ListBuilder, PrimitiveBuilder};

    use super::*;

    fn json(v: &OwnedVariant) -> String {
        v.as_variant().unwrap().to_json(&TimeZone::utc()).unwrap()
    }

    /// Mã kiểu do VariantSerde.shape sinh ra, tên trường kèm độ dài tính bằng byte.
    #[test]
    fn doc_ma_kieu() {
        let expected = Shape::Struct(vec![
            ("a;".to_string(), Shape::List(Box::new(Shape::Text))),
            ("é".to_string(), Shape::Map(Box::new(Shape::Variant))),
        ]);
        assert_eq!(Shape::parse("S2;2:a;Ls2:éMv"), Some(expected));
        assert_eq!(Shape::parse("pp"), None);
        assert_eq!(Shape::parse("S1;9:a"), None);
    }

    /// Ví dụ trong ExpressionDescription của ToVariantObject và VariantFromArrays.
    #[test]
    fn dung_array_va_object() {
        let mut builder = ListBuilder::new(PrimitiveBuilder::<Int32Type>::new());
        builder.append_value([Some(1), Some(2), Some(3)]);
        let list = builder.finish();
        let shape = Shape::List(Box::new(Shape::Plain));
        assert_eq!(json(&to_variant(&shape, &list, 0).unwrap()), "[1,2,3]");

        let keys = BinaryArray::from_vec(vec![b"a", b"b"]);
        let values = Int32Array::from(vec![1, 2]);
        let built = object(0, &Shape::Plain, &keys, 0, &values, 0, 2);
        assert_eq!(json(&built.unwrap()), r#"{"a":1,"b":2}"#);
    }

    /// Theo ví dụ của is_valid_variant và các kiểm tra trong VariantUtil.isValidVariant.
    #[test]
    fn kiem_tra_hop_le() {
        let parsed = parse_json(br#"[{"b":true,"a":0}]"#, false).unwrap();
        assert_eq!(is_valid_variant(&parsed.value, &parsed.metadata), Ok(true));
        let cut = &parsed.value[..parsed.value.len() - 1];
        assert_eq!(is_valid_variant(cut, &parsed.metadata), Ok(false));
        assert_eq!(is_valid_variant(&[], &parsed.metadata), Ok(false));
        assert_eq!(is_valid_variant(&parsed.value, &[2, 0, 0]), Ok(false));
    }
}
