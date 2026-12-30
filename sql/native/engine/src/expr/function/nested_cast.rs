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

//! CAST kiểu lồng nhau và sang STRING, theo `Cast.scala`, `ToStringBase.scala`.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, BooleanArray, ListArray, MapArray,
    RecordBatch, StructArray, UInt32Array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::{nullif, take};
use arrow::datatypes::{DataType, Field, Schema};

use super::string::{too_long, MAX_BYTES};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::cast::cast_child;
use crate::expr::{ExprRef, SparkExpr, TimeZone};
use crate::proto::EvalMode;

/// Cột duy nhất của batch chứa các phần tử cần đổi.
#[derive(Debug)]
struct Elements(DataType);

impl SparkExpr for Elements {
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

/// Thông tin chung để dựng CAST của phần tử.
struct Leaves {
    id: u32,
    mode: EvalMode,
    zone: Option<Arc<TimeZone>>,
}

impl Leaves {
    fn cast(&self, from: &DataType, to: &DataType) -> Result<ExprRef> {
        let input = Arc::new(Elements(from.clone()));
        cast_child(self.id, to.clone(), self.mode, input, self.zone.clone())
    }
}

/// Tính CAST phần tử trên một mảng.
fn apply(cast: &ExprRef, array: &ArrayRef) -> Result<ArrayRef> {
    let field = Field::new("c0", array.data_type().clone(), true);
    let schema = Arc::new(Schema::new(vec![field]));
    let batch = RecordBatch::try_new(schema, vec![Arc::clone(array)])?;
    cast.evaluate(&batch)
}

/// Phần tử của các dòng khác null nối liền nhau, kèm offset mới bắt đầu từ 0.
fn compact(
    offsets: &[i32],
    nulls: Option<&NullBuffer>,
    values: &[&ArrayRef],
) -> Result<(Vec<ArrayRef>, Vec<i32>)> {
    let valid = |row: usize| nulls.is_none_or(|nulls| nulls.is_valid(row));
    let rows = offsets.len().saturating_sub(1);
    let mut compacted = Vec::with_capacity(offsets.len());
    compacted.push(0_i32);
    let mut total = 0_i32;
    let mut contiguous = true;
    for row in 0..rows {
        let length = offsets[row + 1] - offsets[row];
        if valid(row) {
            total += length;
        } else {
            contiguous &= length == 0;
        }
        compacted.push(total);
    }
    let start = offsets.first().copied().unwrap_or(0);
    let parts = if contiguous {
        values
            .iter()
            .map(|array| array.slice(start as usize, total as usize))
            .collect()
    } else {
        let indices: UInt32Array = (0..rows)
            .filter(|&row| valid(row))
            .flat_map(|row| offsets[row]..offsets[row + 1])
            .map(|i| i as u32)
            .collect::<Vec<_>>()
            .into();
        values
            .iter()
            .map(|array| take(array.as_ref(), &indices, None))
            .collect::<std::result::Result<_, _>>()?
    };
    Ok((parts, compacted))
}

/// Trường của STRUCT, null ở các dòng mà STRUCT null để không báo lỗi ở đó.
fn struct_column(source: &StructArray, index: usize) -> Result<ArrayRef> {
    let column = source.column(index);
    match source.nulls() {
        Some(nulls) if nulls.null_count() > 0 => {
            let hidden = BooleanArray::new(!nulls.inner(), None);
            Ok(nullif(column.as_ref(), &hidden)?)
        }
        _ => Ok(Arc::clone(column)),
    }
}

/// Cách đổi một kiểu lồng nhau sang kiểu lồng nhau cùng dạng.
#[derive(Debug)]
enum Plan {
    Same,
    Leaf(ExprRef),
    List(Box<Plan>),
    Map(Box<Plan>, Box<Plan>),
    Struct(Vec<Plan>),
}

/// Dòng lỗi tính theo mảng đầu vào của tầng đang xét.
enum Failure {
    Row(usize),
    Engine(EngineError),
}

impl From<EngineError> for Failure {
    fn from(error: EngineError) -> Self {
        match error {
            EngineError::Row(error) => Self::Row(error.row),
            other => Self::Engine(other),
        }
    }
}

impl From<arrow::error::ArrowError> for Failure {
    fn from(error: arrow::error::ArrowError) -> Self {
        Self::Engine(error.into())
    }
}

/// Đổi vị trí phần tử về dòng chứa nó.
fn parent_row(offsets: &[i32], failure: Failure) -> Failure {
    match failure {
        Failure::Row(element) => {
            let after = offsets.partition_point(|&offset| offset as usize <= element);
            Failure::Row(after.saturating_sub(1))
        }
        other => other,
    }
}

fn mismatch(from: &DataType, to: &DataType) -> EngineError {
    EngineError::internal(format!("không hỗ trợ CAST {from} sang {to}"))
}

fn plan(from: &DataType, to: &DataType, leaves: &Leaves) -> Result<Plan> {
    use DataType::{List, Map, Struct};

    if from == to {
        return Ok(Plan::Same);
    }
    Ok(match (from, to) {
        (List(a), List(b)) => Plan::List(Box::new(plan(a.data_type(), b.data_type(), leaves)?)),
        (Map(a, _), Map(b, _)) => match (a.data_type(), b.data_type()) {
            (Struct(a), Struct(b)) if a.len() == 2 && b.len() == 2 => Plan::Map(
                Box::new(plan(a[0].data_type(), b[0].data_type(), leaves)?),
                Box::new(plan(a[1].data_type(), b[1].data_type(), leaves)?),
            ),
            _ => return Err(mismatch(from, to)),
        },
        (Struct(a), Struct(b)) if a.len() == b.len() => Plan::Struct(
            a.iter()
                .zip(b)
                .map(|(a, b)| plan(a.data_type(), b.data_type(), leaves))
                .collect::<Result<_>>()?,
        ),
        (List(_) | Map(..) | Struct(_), _) | (_, List(_) | Map(..) | Struct(_)) => {
            return Err(mismatch(from, to))
        }
        _ => Plan::Leaf(leaves.cast(from, to)?),
    })
}

impl Plan {
    fn can_raise(&self) -> bool {
        match self {
            Self::Same => false,
            Self::Leaf(cast) => cast.can_raise(),
            Self::List(element) => element.can_raise(),
            Self::Map(key, value) => key.can_raise() || value.can_raise(),
            Self::Struct(fields) => fields.iter().any(Self::can_raise),
        }
    }

    fn run(&self, to: &DataType, array: &ArrayRef) -> std::result::Result<ArrayRef, Failure> {
        match (self, to) {
            (Self::Same, _) => Ok(Arc::clone(array)),
            (Self::Leaf(cast), _) => Ok(apply(cast, array)?),
            (Self::List(element), DataType::List(field)) => {
                let source = array.as_list::<i32>();
                let (parts, offsets) =
                    compact(source.value_offsets(), source.nulls(), &[source.values()])?;
                let values = element
                    .run(field.data_type(), &parts[0])
                    .map_err(|failure| parent_row(&offsets, failure))?;
                let list = ListArray::try_new(
                    Arc::clone(field),
                    OffsetBuffer::new(offsets.into()),
                    values,
                    source.nulls().cloned(),
                )?;
                Ok(Arc::new(list))
            }
            (Self::Map(key, value), DataType::Map(entries, ordered)) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return Err(Failure::Engine(mismatch(array.data_type(), to)));
                };
                let source = array.as_map();
                let (parts, offsets) = compact(
                    source.value_offsets(),
                    source.nulls(),
                    &[source.keys(), source.values()],
                )?;
                let keys = key
                    .run(fields[0].data_type(), &parts[0])
                    .map_err(|failure| parent_row(&offsets, failure))?;
                let values = value
                    .run(fields[1].data_type(), &parts[1])
                    .map_err(|failure| parent_row(&offsets, failure))?;
                let pairs = StructArray::try_new(fields.clone(), vec![keys, values], None)?;
                let map = MapArray::try_new(
                    Arc::clone(entries),
                    OffsetBuffer::new(offsets.into()),
                    pairs,
                    source.nulls().cloned(),
                    *ordered,
                )?;
                Ok(Arc::new(map))
            }
            (Self::Struct(plans), DataType::Struct(fields)) => {
                let source = array.as_struct();
                let nulls = source.nulls().cloned();
                if plans.is_empty() {
                    let empty = StructArray::new_empty_fields(source.len(), nulls);
                    return Ok(Arc::new(empty));
                }
                let columns = plans
                    .iter()
                    .zip(fields)
                    .enumerate()
                    .map(|(i, (plan, field))| {
                        plan.run(field.data_type(), &struct_column(source, i)?)
                    })
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                let result = StructArray::try_new(fields.clone(), columns, nulls)?;
                Ok(Arc::new(result))
            }
            _ => Err(Failure::Engine(mismatch(array.data_type(), to))),
        }
    }
}

#[derive(Debug)]
struct NestedCast {
    id: u32,
    data_type: DataType,
    plan: Plan,
    child: ExprRef,
}

/// CAST mà cả hai phía là ARRAY, MAP hoặc STRUCT cùng dạng.
pub(crate) fn cast(
    id: u32,
    data_type: DataType,
    mode: EvalMode,
    child: ExprRef,
    zone: Option<Arc<TimeZone>>,
) -> Result<ExprRef> {
    if child.data_type() == &data_type {
        return Ok(child);
    }
    if !matches!(mode, EvalMode::Legacy | EvalMode::Ansi) {
        return Err(mismatch(child.data_type(), &data_type));
    }
    let leaves = Leaves { id, mode, zone };
    let plan = plan(child.data_type(), &data_type, &leaves)?;
    Ok(Arc::new(NestedCast {
        id,
        data_type,
        plan,
        child,
    }))
}

impl SparkExpr for NestedCast {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.plan.can_raise() || self.child.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let child = self.child.evaluate(batch)?;
        self.plan
            .run(&self.data_type, &child)
            .map_err(|failure| match failure {
                Failure::Row(row) => EngineError::at_row(self.id, row, &[&child]),
                Failure::Engine(error) => error,
            })
    }
}

/// Cách viết một giá trị thành chuỗi. `Leaf(None)` là STRING hoặc BINARY giữ nguyên byte.
#[derive(Debug)]
enum Text {
    Leaf(Option<ExprRef>),
    List(Box<Text>),
    Map(Box<Text>, Box<Text>),
    Struct(Vec<Text>),
}

fn text(from: &DataType, leaves: &Leaves) -> Result<Text> {
    Ok(match from {
        DataType::Binary => Text::Leaf(None),
        DataType::List(field) => Text::List(Box::new(text(field.data_type(), leaves)?)),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => Text::Map(
                Box::new(text(fields[0].data_type(), leaves)?),
                Box::new(text(fields[1].data_type(), leaves)?),
            ),
            _ => return Err(mismatch(from, &DataType::Binary)),
        },
        DataType::Struct(fields) => Text::Struct(
            fields
                .iter()
                .map(|field| text(field.data_type(), leaves))
                .collect::<Result<_>>()?,
        ),
        other => Text::Leaf(Some(leaves.cast(other, &DataType::Binary)?)),
    })
}

/// Ngoặc và chữ thay cho null, đổi theo cấu hình cũ của Spark.
#[derive(Debug, Clone, Copy)]
struct Style {
    left: u8,
    right: u8,
    null: &'static [u8],
}

impl Style {
    fn new(legacy: bool) -> Self {
        if legacy {
            Self {
                left: b'[',
                right: b']',
                null: b"",
            }
        } else {
            Self {
                left: b'{',
                right: b'}',
                null: b"null",
            }
        }
    }

    /// Một phần tử, khoảng trắng đứng trước trừ phần tử đầu.
    fn item(self, values: &BinaryArray, row: usize, first: bool, out: &mut Vec<u8>) {
        let value = if values.is_null(row) {
            self.null
        } else {
            values.value(row)
        };
        if !first && !(values.is_null(row) && self.null.is_empty()) {
            out.push(b' ');
        }
        out.extend_from_slice(value);
    }
}

/// Dựng mảng chuỗi, dòng null của nguồn vẫn là null.
fn rows(
    source: &dyn Array,
    mut write: impl FnMut(usize, &mut Vec<u8>) -> std::result::Result<(), KernelError>,
) -> std::result::Result<BinaryArray, KernelError> {
    let mut builder = BinaryBuilder::with_capacity(source.len(), 0);
    let mut value = Vec::new();
    for row in 0..source.len() {
        if source.is_null(row) {
            builder.append_null();
            continue;
        }
        value.clear();
        write(row, &mut value)?;
        // Builder của Arrow panic khi offset tràn nên phải kiểm tra trước
        if (builder.values_slice().len() + value.len()) as u64 > MAX_BYTES {
            return Err(too_long());
        }
        builder.append_value(&value);
    }
    Ok(builder.finish())
}

/// Mảng quá lớn thì dừng sớm thay vì gom thêm vào một dòng.
fn check_length(out: &[u8]) -> std::result::Result<(), KernelError> {
    if out.len() as u64 > MAX_BYTES {
        return Err(too_long());
    }
    Ok(())
}

impl Text {
    fn render(
        &self,
        array: &ArrayRef,
        style: Style,
    ) -> std::result::Result<BinaryArray, KernelError> {
        match self {
            Self::Leaf(cast) => {
                let strings = match cast {
                    Some(cast) => apply(cast, array)?,
                    None => Arc::clone(array),
                };
                strings
                    .as_binary_opt::<i32>()
                    .cloned()
                    .ok_or_else(|| mismatch(array.data_type(), &DataType::Binary).into())
            }
            Self::List(element) => {
                let source = array.as_list::<i32>();
                let (parts, offsets) =
                    compact(source.value_offsets(), source.nulls(), &[source.values()])?;
                let values = element.render(&parts[0], style)?;
                rows(source, |row, out| {
                    let range = offsets[row] as usize..offsets[row + 1] as usize;
                    out.push(b'[');
                    for (n, i) in range.enumerate() {
                        if n > 0 {
                            out.push(b',');
                        }
                        style.item(&values, i, n == 0, out);
                        check_length(out)?;
                    }
                    out.push(b']');
                    Ok(())
                })
            }
            Self::Map(key, value) => {
                let source = array.as_map();
                let (parts, offsets) = compact(
                    source.value_offsets(),
                    source.nulls(),
                    &[source.keys(), source.values()],
                )?;
                let keys = key.render(&parts[0], style)?;
                let values = value.render(&parts[1], style)?;
                rows(source, |row, out| {
                    let range = offsets[row] as usize..offsets[row + 1] as usize;
                    out.push(style.left);
                    for (n, i) in range.enumerate() {
                        if n > 0 {
                            out.extend_from_slice(b", ");
                        }
                        out.extend_from_slice(keys.value(i));
                        out.extend_from_slice(b" ->");
                        style.item(&values, i, false, out);
                        check_length(out)?;
                    }
                    out.push(style.right);
                    Ok(())
                })
            }
            Self::Struct(fields) => {
                let source = array.as_struct();
                let columns = fields
                    .iter()
                    .enumerate()
                    .map(|(i, field)| field.render(&struct_column(source, i)?, style))
                    .collect::<std::result::Result<Vec<_>, KernelError>>()?;
                rows(source, |row, out| {
                    out.push(style.left);
                    for (n, column) in columns.iter().enumerate() {
                        if n > 0 {
                            out.push(b',');
                        }
                        style.item(column, row, n == 0, out);
                        check_length(out)?;
                    }
                    out.push(style.right);
                    Ok(())
                })
            }
        }
    }
}

#[derive(Debug)]
struct TextKernel {
    text: Text,
    style: Style,
}

impl Kernel for TextKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        _nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("CAST sang chuỗi thiếu đối số"))?;
        Ok(Arc::new(self.text.render(input, self.style)?))
    }
}

/// CAST từ ARRAY, MAP, STRUCT sang STRING. `count` bằng 1 là kiểu ngoặc cũ.
pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, List, Map, Struct};

    let shape = matches!(
        (call.arg_types().as_slice(), &call.data_type),
        ([List(_) | Map(..) | Struct(_)], Binary)
    );
    if !shape || !matches!(call.mode, EvalMode::Legacy | EvalMode::Ansi) {
        return Err(call.unsupported());
    }
    let leaves = Leaves {
        id: call.id,
        mode: call.mode,
        zone: call.zone.clone(),
    };
    let kernel = TextKernel {
        text: text(call.args[0].data_type(), &leaves)?,
        style: Style::new(call.count == 1),
    };
    Ok(call.null_intolerant(false, kernel))
}

#[cfg(test)]
mod tests {
    use arrow::array::Int32Array;
    use arrow::datatypes::Int32Type;

    use super::*;

    fn list(values: Vec<Option<Vec<Option<i32>>>>) -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(values))
    }

    fn render(array: &ArrayRef, legacy: bool) -> Vec<Option<String>> {
        let leaves = Leaves {
            id: 1,
            mode: EvalMode::Legacy,
            zone: None,
        };
        let text = text(array.data_type(), &leaves).unwrap();
        let result = text.render(array, Style::new(legacy)).unwrap();
        result
            .iter()
            .map(|v| v.map(|v| String::from_utf8(v.to_vec()).unwrap()))
            .collect()
    }

    // Định dạng theo nhánh ArrayType của ToStringBase.scala
    #[test]
    fn mang_sang_chuoi() {
        let input = list(vec![
            Some(vec![Some(1), None, Some(3)]),
            None,
            Some(vec![]),
            Some(vec![None, Some(2)]),
        ]);
        let some = |v: &str| Some(v.to_string());
        assert_eq!(
            render(&input, false),
            vec![some("[1, null, 3]"), None, some("[]"), some("[null, 2]")]
        );
        assert_eq!(
            render(&input, true),
            vec![some("[1,, 3]"), None, some("[]"), some("[, 2]")]
        );
    }

    #[test]
    fn dong_loi_duoc_doi_ve_dong_chua_phan_tu() {
        let row = |failure| match failure {
            Failure::Row(row) => Some(row),
            Failure::Engine(_) => None,
        };
        assert_eq!(row(parent_row(&[0, 0, 2, 5], Failure::Row(0))), Some(1));
        assert_eq!(row(parent_row(&[0, 0, 2, 5], Failure::Row(4))), Some(2));
    }

    #[test]
    fn bo_phan_tu_cua_dong_null() {
        let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let nulls = NullBuffer::from(vec![true, false, true]);
        let (parts, offsets) = compact(&[0, 1, 2, 3], Some(&nulls), &[&values]).unwrap();
        assert_eq!(offsets, vec![0, 1, 1, 2]);
        assert_eq!(
            parts[0].as_primitive::<Int32Type>(),
            &Int32Array::from(vec![1, 3])
        );
    }
}
