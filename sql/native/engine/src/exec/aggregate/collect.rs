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

//! Vùng đệm của `collect_list`, `collect_set` và biểu thức tính kết quả từ vùng đệm BINARY.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashSet;
use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, Float64Array, ListArray, RecordBatch,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, FieldRef};

use super::accumulator::{unsupported, Accumulator, Built};
use super::collation_extreme;
use super::hash_set;
use super::ordered_list;
use super::percentile::{
    counted, is_flat, mode, order, percentiles, scalar, PercentileSpec, Scalar,
};
use super::unsafe_format::{
    decode, encode_value, read_array, read_byte_array, read_row, write_array, write_byte_array,
    Items,
};
use super::AggregateCall;
use crate::error::{EngineError, Result, RowError};
use crate::expr::keys::normalize_floats;
use crate::expr::{Collation, ExprRef, SparkExpr};
use crate::proto;
use crate::proto::aggregate_call::Function;
use crate::proto::buffer_result::Form as ProtoForm;
use crate::types::{list_type, to_arrow_type};

/// Ước lượng phần quản lý của một mục trong tập, ngoài byte của giá trị.
const ENTRY_BYTES: usize = 32;
/// Null bitset và ô offset của `UnsafeRow` một trường.
const ROW_HEADER: usize = 16;

fn corrupt() -> EngineError {
    EngineError::internal("vùng đệm danh sách không đúng định dạng")
}

/// Vùng đệm của các hàm giữ giá trị trong một cột BINARY.
pub(super) fn buffered(call: &AggregateCall) -> Result<Built> {
    match call.function {
        Function::CollectList | Function::CollectSet => collect(call),
        _ => counted(call),
    }
}

/// Kiểu phần tử của `collect_set` trên BINARY là mảng byte như Spark.
fn byte_list() -> DataType {
    list_type(DataType::Int8)
}

fn collect(call: &AggregateCall) -> Result<Built> {
    let (Some(value_type), [arg]) = (&call.value_type, call.args.as_slice()) else {
        return Err(EngineError::internal(
            "hàm gom danh sách cần một đối số và kiểu phần tử",
        ));
    };
    let unique = call.function == Function::CollectSet;
    let wrap = unique && !call.merge && arg.data_type() == &DataType::Binary;
    let wrap = wrap && value_type == &byte_list();
    let fits = if call.merge {
        arg.data_type() == &DataType::Binary
    } else {
        wrap || arg.data_type() == value_type
    };
    if !fits {
        return Err(unsupported(arg.data_type()));
    }
    let buffer = Collect {
        value_type: value_type.clone(),
        groups: Vec::new(),
        heap: 0,
        unique,
        keep_nulls: !call.ignore_nulls,
        merge: call.merge,
        wrap,
        bulk_merge: call.bulk_merge,
        collation: collation_extreme::set_collation(call)?,
    };
    Ok((Box::new(buffer), vec![DataType::Binary]))
}

#[derive(Default)]
struct Group {
    items: Items,
    /// Giá trị đã có, chỉ dùng cho tập.
    seen: HashSet<Box<[u8]>>,
    has_null: bool,
    /// Số ô của HashSet Spark ứng với tập này.
    table: usize,
}

impl Group {
    /// `HashSet.add` của Scala xét nới bảng trước khi biết giá trị có trùng không.
    fn grow(&mut self) {
        let size = self.seen.len() + usize::from(self.has_null);
        self.table = hash_set::grown(self.table, size);
    }
}

struct Collect {
    value_type: DataType,
    groups: Vec<Group>,
    heap: usize,
    unique: bool,
    keep_nulls: bool,
    merge: bool,
    wrap: bool,
    /// Gộp cả tập một lần, bảng chỉ nới theo cỡ của tập được gộp.
    bulk_merge: bool,
    /// Collation của collect_set, khi đó tập bỏ trùng theo khoá.
    collation: Option<Collation>,
}

/// Thêm một giá trị, tập thì bỏ giá trị đã có, chuỗi có collation thì xét theo khoá.
fn add(
    group: &mut Group,
    heap: &mut usize,
    unique: bool,
    collation: Option<Collation>,
    value: Option<&[u8]>,
) -> Result<()> {
    if unique {
        match value {
            Some(value) => {
                let key = collation.map_or(Cow::Borrowed(value), |collation| collation.key(value));
                if group.seen.contains(key.as_ref()) {
                    return Ok(());
                }
                *heap += key.len() + ENTRY_BYTES;
                group.seen.insert(key.as_ref().into());
            }
            None if group.has_null => return Ok(()),
            None => group.has_null = true,
        }
    }
    let before = group.items.size();
    group.items.push(value)?;
    *heap += group.items.size() - before;
    Ok(())
}

/// Các phần tử trong một vùng đệm do `Collect.serialize` ghi.
fn elements<'a>(buffer: &'a [u8], value_type: &DataType) -> Result<Vec<Option<&'a [u8]>>> {
    let list = list_type(value_type.clone());
    let fields = read_row(buffer, &[&list])?;
    let &[Some(array)] = fields.as_slice() else {
        return Err(corrupt());
    };
    read_array(array, value_type)
}

impl Accumulator for Collect {
    fn resize(&mut self, groups: usize) {
        self.groups.resize_with(groups, Group::default);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let arg = args
            .first()
            .ok_or_else(|| EngineError::internal("hàm gộp thiếu đối số"))?;
        // Spark so NaN và số 0 âm của tập theo giá trị đã chuẩn hoá.
        let arg = if self.unique && !self.merge {
            normalize_floats(arg)?
        } else {
            Arc::clone(arg)
        };
        let mut value = Vec::new();
        for row in 0..rows {
            let group = &mut self.groups[ids.map_or(0, |ids| ids[row])];
            if arg.is_null(row) {
                if !self.merge && self.keep_nulls {
                    group.grow();
                    add(group, &mut self.heap, self.unique, self.collation, None)?;
                }
                continue;
            }
            if self.merge {
                let buffer = arg
                    .as_binary_opt::<i32>()
                    .ok_or_else(|| unsupported(arg.data_type()))?;
                let mut items = elements(buffer.value(row), &self.value_type)?;
                if self.unique {
                    // Spark dựng lại tập rồi gộp theo thứ tự duyệt của tập đó
                    let table = hash_set::table_for(items.len());
                    collation_extreme::sort_set(
                        self.collation,
                        &self.value_type,
                        table,
                        &mut items,
                    )?;
                    if self.bulk_merge {
                        group.table = group.table.max(table);
                    }
                }
                for item in items {
                    if !self.bulk_merge {
                        group.grow();
                    }
                    add(group, &mut self.heap, self.unique, self.collation, item)?;
                }
                continue;
            }
            value.clear();
            if self.wrap {
                write_byte_array(arg.as_binary::<i32>().value(row), &mut value)?;
            } else {
                encode_value(arg.as_ref(), row, &mut value)?;
            }
            group.grow();
            add(
                group,
                &mut self.heap,
                self.unique,
                self.collation,
                Some(&value),
            )?;
        }
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let groups = take(&mut self.groups);
        self.heap = 0;
        let mut builder = BinaryBuilder::new();
        let mut buffer = Vec::new();
        let mut total = 0_usize;
        for group in groups {
            buffer.clear();
            buffer.resize(ROW_HEADER, 0);
            let mut items: Vec<_> = group.items.iter().collect();
            if self.unique {
                collation_extreme::sort_set(
                    self.collation,
                    &self.value_type,
                    group.table,
                    &mut items,
                )?;
            }
            write_array(&self.value_type, items.into_iter(), &mut buffer)?;
            let size = (buffer.len() - ROW_HEADER) as u64;
            let slot = ((ROW_HEADER as u64) << 32) | size;
            buffer[8..ROW_HEADER].copy_from_slice(&slot.to_le_bytes());
            total = total.saturating_add(buffer.len());
            if total > i32::MAX as usize {
                return Err(EngineError::BatchTooLarge);
            }
            builder.append_value(&buffer);
        }
        Ok(vec![Arc::new(builder.finish())])
    }

    fn size(&self) -> usize {
        self.groups.capacity() * size_of::<Group>() + self.heap
    }
}

/// Thứ tự của `WITHIN GROUP (ORDER BY child)`.
#[derive(Debug, Clone, Copy)]
struct SortOrder {
    descending: bool,
    nulls_first: bool,
}

#[derive(Debug)]
enum Form {
    Collect,
    ListAgg { delimiter: Vec<u8> },
    Percentile(PercentileSpec),
    Mode { largest: bool },
    FirstMode,
}

/// `eval` của hàm gộp có vùng đệm là một cột BINARY.
#[derive(Debug)]
struct BufferResult {
    data_type: DataType,
    buffer: ExprRef,
    /// Kiểu của giá trị nằm trong vùng đệm.
    value_type: DataType,
    form: Form,
    sort: Option<SortOrder>,
    /// Kiểu phần tử trả ra, khác value_type khi phần tử kèm khoá sắp xếp.
    element: DataType,
    /// (giảm dần, null đứng đầu) của từng khoá.
    ordered: Vec<(bool, bool)>,
}

/// Dựng biểu thức kết quả, `buffer` là cột vùng đệm đã gộp.
pub fn buffer_result(
    data_type: DataType,
    node: &proto::BufferResult,
    buffer: ExprRef,
    time_zone: &str,
) -> Result<ExprRef> {
    let value_type = to_arrow_type(node.value_type.as_ref(), time_zone)?;
    let ordered: Vec<(bool, bool)> = node
        .order_keys
        .iter()
        .map(|k| (k.descending, k.nulls_first))
        .collect();
    let element = ordered_list::element_type(&value_type, ordered.len())?;
    let sort = node.sorted.then_some(SortOrder {
        descending: node.descending,
        nulls_first: node.nulls_first,
    });
    let (form, fits) = match node.form() {
        ProtoForm::Collect => {
            let fits = matches!(&data_type, DataType::List(field)
                if field.data_type() == &element
                    || (element == byte_list() && field.data_type() == &DataType::Binary));
            (
                Form::Collect,
                fits && (sort.is_none() || is_flat(&value_type)),
            )
        }
        ProtoForm::ListAgg => {
            let delimiter = node.delimiter.clone();
            let fits = data_type == DataType::Binary && element == DataType::Binary;
            (Form::ListAgg { delimiter }, fits)
        }
        ProtoForm::Percentile => {
            let spec = PercentileSpec {
                percentages: node.percentages.clone(),
                reverse: node.descending,
                discrete: node.discrete,
                legacy: node.legacy,
            };
            let element = match &data_type {
                DataType::List(field) => field.data_type(),
                other => other,
            };
            // INTERVAL và TIME trả đúng kiểu đối số, còn lại là DOUBLE
            let whole = matches!(element, DataType::Int32 | DataType::Int64);
            let fits = element == &DataType::Float64 || (whole && element == &value_type);
            (Form::Percentile(spec), fits && is_flat(&value_type))
        }
        ProtoForm::Mode => {
            let fits = data_type == value_type && is_flat(&value_type);
            let largest = node.descending;
            let form = if node.discrete {
                Form::FirstMode
            } else {
                Form::Mode { largest }
            };
            (form, fits)
        }
        ProtoForm::Unspecified => {
            return Err(EngineError::internal("kế hoạch thiếu loại kết quả gộp"));
        }
    };
    if !fits || buffer.data_type() != &DataType::Binary {
        return Err(EngineError::internal(format!(
            "kết quả gộp kiểu {data_type} không khớp giá trị kiểu {value_type}"
        )));
    }
    Ok(Arc::new(BufferResult {
        data_type,
        buffer,
        value_type,
        form,
        sort,
        element,
        ordered,
    }))
}

/// Cắt về số nguyên như `toInt`, `toLong` của Java khi kết quả là INTERVAL hay TIME.
fn truncated(values: Float64Array, data_type: &DataType) -> Result<ArrayRef> {
    use arrow::datatypes::{Int32Type, Int64Type};
    Ok(match data_type {
        DataType::Int32 => Arc::new(values.unary::<_, Int32Type>(|v| v as i32)),
        DataType::Int64 => Arc::new(values.unary::<_, Int64Type>(|v| v as i64)),
        _ => Arc::new(values),
    })
}

fn offset(length: usize) -> Result<i32> {
    i32::try_from(length).map_err(|_| EngineError::BatchTooLarge)
}

fn list_array(
    field: &FieldRef,
    offsets: Vec<i32>,
    values: ArrayRef,
    valid: Vec<bool>,
) -> Result<ArrayRef> {
    Ok(Arc::new(ListArray::try_new(
        Arc::clone(field),
        OffsetBuffer::new(offsets.into()),
        values,
        Some(NullBuffer::from(valid)),
    )?))
}

impl BufferResult {
    /// Sắp ổn định theo giá trị như `sortedValues` của Spark.
    fn sort_items(&self, items: &mut [Option<&[u8]>]) -> Result<()> {
        let Some(sort) = self.sort else {
            return Ok(());
        };
        let mut keyed = items
            .iter()
            .map(|&item| {
                let key: Option<Scalar> = item
                    .map(|bytes| scalar(&self.value_type, bytes))
                    .transpose()?;
                Ok((key, item))
            })
            .collect::<Result<Vec<_>>>()?;
        let null_side = if sort.nulls_first {
            Ordering::Less
        } else {
            Ordering::Greater
        };
        keyed.sort_by(|a, b| match (&a.0, &b.0) {
            (Some(a), Some(b)) if sort.descending => order(b, a),
            (Some(a), Some(b)) => order(a, b),
            (None, None) => Ordering::Equal,
            (None, Some(_)) => null_side,
            (Some(_), None) => null_side.reverse(),
        });
        for (slot, (_, item)) in items.iter_mut().zip(keyed) {
            *slot = item;
        }
        Ok(())
    }

    fn collected(&self, buffers: &BinaryArray) -> Result<ArrayRef> {
        let DataType::List(field) = &self.data_type else {
            return Err(corrupt());
        };
        let mut all = Vec::new();
        let mut offsets = vec![0];
        for row in 0..buffers.len() {
            if buffers.is_valid(row) {
                let start = all.len();
                all.extend(elements(buffers.value(row), &self.value_type)?);
                self.sort_items(&mut all[start..])?;
                if !self.ordered.is_empty() {
                    let items = &mut all[start..];
                    ordered_list::sort_values(items, &self.value_type, &self.ordered)?;
                }
            }
            offsets.push(offset(all.len())?);
        }
        if field.data_type() != &self.element {
            // Phần tử là mảng byte của Spark, lấy lại nội dung BINARY.
            for item in all.iter_mut() {
                *item = item.map(read_byte_array).transpose()?;
            }
        }
        let values = decode(field.data_type(), &all)?;
        let valid = (0..buffers.len())
            .map(|row| buffers.is_valid(row))
            .collect();
        list_array(field, offsets, values, valid)
    }

    fn joined(&self, buffers: &BinaryArray, delimiter: &[u8]) -> Result<ArrayRef> {
        let mut builder = BinaryBuilder::new();
        let mut joined = Vec::new();
        let mut total = 0_usize;
        for row in 0..buffers.len() {
            let mut items = if buffers.is_valid(row) {
                elements(buffers.value(row), &self.value_type)?
            } else {
                Vec::new()
            };
            if items.is_empty() {
                builder.append_null();
                continue;
            }
            self.sort_items(&mut items)?;
            if !self.ordered.is_empty() {
                ordered_list::sort_values(&mut items, &self.value_type, &self.ordered)?;
            }
            joined.clear();
            for (index, item) in items.into_iter().flatten().enumerate() {
                let separator: &[u8] = if index == 0 { &[] } else { delimiter };
                let length = joined.len().saturating_add(separator.len() + item.len());
                if total.saturating_add(length) > i32::MAX as usize {
                    return Err(EngineError::BatchTooLarge);
                }
                joined.extend_from_slice(separator);
                joined.extend_from_slice(item);
            }
            total += joined.len();
            builder.append_value(&joined);
        }
        Ok(Arc::new(builder.finish()))
    }

    fn percentile(&self, buffers: &BinaryArray, spec: &PercentileSpec) -> Result<ArrayRef> {
        let results = (0..buffers.len())
            .map(|row| {
                if buffers.is_valid(row) {
                    percentiles(buffers.value(row), &self.value_type, spec)
                } else {
                    Ok(Vec::new())
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let DataType::List(field) = &self.data_type else {
            let values: Float64Array = results.iter().map(|r| r.first().copied()).collect();
            return truncated(values, &self.data_type);
        };
        let mut offsets = vec![0];
        let mut values = Vec::new();
        let mut valid = Vec::with_capacity(results.len());
        for result in results {
            valid.push(!result.is_empty());
            values.extend(result);
            offsets.push(offset(values.len())?);
        }
        let values = truncated(Float64Array::from(values), field.data_type())?;
        list_array(field, offsets, values, valid)
    }

    fn mode(&self, buffers: &BinaryArray, largest: bool) -> Result<ArrayRef> {
        let items = (0..buffers.len())
            .map(|row| {
                if buffers.is_valid(row) {
                    mode(buffers.value(row), &self.value_type, largest)
                } else {
                    Ok(None)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        decode(&self.data_type, &items)
    }
}

impl SparkExpr for BufferResult {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.buffer.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let input = self.buffer.evaluate(batch)?;
        let buffers = input
            .as_binary_opt::<i32>()
            .ok_or_else(|| unsupported(input.data_type()))?;
        match &self.form {
            Form::Collect => self.collected(buffers),
            Form::ListAgg { delimiter } => self.joined(buffers, delimiter),
            Form::Percentile(spec) => self.percentile(buffers, spec),
            Form::Mode { largest } => self.mode(buffers, *largest),
            Form::FirstMode => super::mode::first_mode(buffers, &self.value_type, &self.data_type),
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::Int32Array;
    use arrow::datatypes::Int32Type;

    use super::super::StateColumn;
    use super::*;

    fn call(function: Function, value_type: DataType, merge: bool) -> AggregateCall {
        let data_type = if merge {
            DataType::Binary
        } else {
            value_type.clone()
        };
        AggregateCall {
            function,
            mode: proto::EvalMode::Legacy,
            args: vec![Arc::new(StateColumn {
                index: 0,
                data_type,
            })],
            expression_id: 0,
            filter: None,
            ignore_nulls: true,
            late_overflow: false,
            merge,
            hll_precision: 0,
            interval: false,
            bulk_merge: false,
            value_type: Some(value_type),
        }
    }

    fn run(call: &AggregateCall, input: ArrayRef) -> ArrayRef {
        let (mut buffer, _) = buffered(call).unwrap();
        buffer.resize(1);
        buffer
            .update(std::slice::from_ref(&input), None, input.len())
            .unwrap();
        buffer.finish().unwrap().remove(0)
    }

    // Định dạng theo Collect.serialize trong collect.scala và UnsafeRowWriter.
    #[test]
    fn vung_dem_giong_spark() {
        let input: ArrayRef = Arc::new(Int32Array::from(vec![Some(7), None, Some(7)]));
        let list = run(&call(Function::CollectList, DataType::Int32, false), input);
        let mut expected = vec![0; 8];
        expected.extend(((16_u64 << 32) | 24).to_le_bytes());
        expected.extend(2_u64.to_le_bytes());
        expected.extend([0; 8]);
        expected.extend([7, 0, 0, 0, 7, 0, 0, 0]);
        assert_eq!(list.as_binary::<i32>().value(0), expected.as_slice());
    }

    #[test]
    fn gop_tap_bo_trung_theo_thu_tu_cua_spark() {
        let partial = call(Function::CollectSet, DataType::Int32, false);
        let input = |values: Vec<i32>| Arc::new(Int32Array::from(values)) as ArrayRef;
        let first = run(&partial, input(vec![3, 1, 3]));
        let second = run(&partial, input(vec![1, 2]));
        let parts = [first.as_binary::<i32>(), second.as_binary::<i32>()];
        let joined = BinaryArray::from_iter_values(parts.iter().map(|p| p.value(0)));
        let merging = call(Function::CollectSet, DataType::Int32, true);
        let merged = run(&merging, Arc::new(joined));
        let items = elements(merged.as_binary::<i32>().value(0), &DataType::Int32).unwrap();
        let decoded = decode(&DataType::Int32, &items).unwrap();
        assert_eq!(decoded.as_primitive::<Int32Type>().values(), &vec![1, 2, 3]);
    }

    // `++=` chỉ nới bảng theo cỡ tập kia, còn `add` nới dần, nên 16 đứng khác chỗ.
    #[test]
    fn gop_ca_tap_chi_noi_bang_mot_lan() {
        let partial = call(Function::CollectSet, DataType::Int32, false);
        let part = |values: std::ops::Range<i32>| {
            let input: ArrayRef = Arc::new(Int32Array::from_iter_values(values));
            run(&partial, input)
        };
        let parts = [part(1..9), part(9..17)];
        let values = parts.iter().map(|p| p.as_binary::<i32>().value(0));
        let joined: ArrayRef = Arc::new(BinaryArray::from_iter_values(values));
        let first = |bulk_merge: bool| {
            let merging = AggregateCall {
                bulk_merge,
                ..call(Function::CollectSet, DataType::Int32, true)
            };
            let merged = run(&merging, Arc::clone(&joined));
            let items = elements(merged.as_binary::<i32>().value(0), &DataType::Int32).unwrap();
            let decoded = decode(&DataType::Int32, &items).unwrap();
            decoded.as_primitive::<Int32Type>().value(0)
        };
        assert_eq!((first(true), first(false)), (16, 1));
    }

    // Đầu vào rỗng không GROUP BY vẫn ra một mảng rỗng 24 byte.
    #[test]
    fn nhom_rong() {
        let input: ArrayRef = Arc::new(Int32Array::from(Vec::<i32>::new()));
        let empty = run(&call(Function::CollectList, DataType::Int32, false), input);
        assert_eq!(empty.as_binary::<i32>().value(0).len(), 24);
    }

    #[test]
    fn kieu_doi_so_sai_bi_tu_choi() {
        let mut wrong = call(Function::CollectList, DataType::Int32, false);
        wrong.value_type = Some(DataType::Int64);
        assert!(buffered(&wrong).is_err());
    }
}
