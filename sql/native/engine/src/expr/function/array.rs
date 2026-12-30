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

//! Hàm trên ARRAY theo `collectionOperations.scala`, và khung dùng chung với `array_set`.

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BinaryArray, BooleanArray, ListArray, MapArray,
    RecordBatch, StructArray, UInt32Array,
};
use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer};
use arrow::compute::{interleave, nullif, take};
use arrow::datatypes::{DataType, Float32Type, Float64Type, Int32Type, Int64Type};
use arrow::row::Rows;

use super::{evaluate_where, Call, ExprRef, KernelError, SparkExpr};
use crate::error::{EngineError, Result, RowError};
use crate::expr::keys::KeyEncoder;
use crate::proto::scalar_function::Function;
use crate::types::{literal_at, range_bytes, MAX_RESULT_BYTES};

/// Giới hạn số phần tử một mảng của Spark, `ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH`.
const MAX_ARRAY_LENGTH: i64 = i32::MAX as i64 - 15;

/// Phần tính của một hàm. Dòng không hợp lệ trong `Input` không được gây lỗi.
pub(super) type Run = fn(&Input) -> std::result::Result<ArrayRef, KernelError>;

/// Một đối số đã tính. Hằng lồng nhau giữ nguyên một dòng, không lặp theo batch.
pub(super) struct Operand {
    pub array: ArrayRef,
    constant: bool,
}

impl Operand {
    /// Vị trí trong `array` ứng với dòng của batch.
    pub fn at(&self, row: usize) -> usize {
        if self.constant {
            0
        } else {
            row
        }
    }

    fn nulls(&self, rows: usize) -> Option<NullBuffer> {
        if !self.constant {
            return self.array.nulls().cloned();
        }
        self.array.is_null(0).then(|| NullBuffer::new_null(rows))
    }

    fn int(&self, row: usize) -> i64 {
        i64::from(self.array.as_primitive::<Int32Type>().value(self.at(row)))
    }

    fn bytes(&self, row: usize) -> &[u8] {
        self.array.as_binary::<i32>().value(self.at(row))
    }
}

pub(super) struct Input<'a> {
    pub args: Vec<Operand>,
    pub rows: usize,
    nulls: Option<NullBuffer>,
    data_type: &'a DataType,
    count: i32,
    index: i32,
}

impl Input<'_> {
    /// Dòng không có đối số chặn nào null.
    pub fn valid(&self, row: usize) -> bool {
        self.nulls.as_ref().is_none_or(|n| n.is_valid(row))
    }

    pub fn list(&self, arg: usize) -> Result<Lists<'_>> {
        let operand = &self.args[arg];
        let list = operand.array.as_list_opt::<i32>();
        let list = list.ok_or_else(|| EngineError::internal("đối số không phải ARRAY"))?;
        Ok(Lists { operand, list })
    }
}

/// Đối số ARRAY, truy cập theo dòng của batch.
pub(super) struct Lists<'a> {
    operand: &'a Operand,
    list: &'a ListArray,
}

impl<'a> Lists<'a> {
    pub fn values(&self) -> &'a ArrayRef {
        self.list.values()
    }

    /// Khoảng phần tử của một dòng trong `values`.
    pub fn range(&self, row: usize) -> Range<usize> {
        let at = self.operand.at(row);
        let offsets = self.list.value_offsets();
        offsets[at] as usize..offsets[at + 1] as usize
    }

    /// Khoảng phần tử mà mảng này thật sự dùng, đúng cả khi mảng đã bị slice.
    fn used(&self) -> Range<usize> {
        let offsets = self.list.value_offsets();
        offsets[0] as usize..offsets[self.list.len()] as usize
    }

    /// Khoá so sánh của các phần tử đang dùng, lấy từ `values` có cùng bố cục.
    pub fn keys(&self, encoder: &KeyEncoder, values: &ArrayRef) -> Result<Keys> {
        let used = self.used();
        let rows = encoder.encode(&values.slice(used.start, used.len()))?;
        Ok(Keys {
            rows,
            base: used.start,
        })
    }
}

/// Khoá so sánh, đánh số theo vị trí trong mảng phần tử gốc.
pub(super) struct Keys {
    rows: Rows,
    base: usize,
}

impl Keys {
    pub fn of(&self, index: usize) -> &[u8] {
        self.rows.row(index - self.base).data()
    }
}

/// Dựng ARRAY kết quả bằng cách chọn phần tử từ các mảng nguồn, chặn kết quả quá lớn.
pub(super) struct Picker {
    sources: Vec<ArrayRef>,
    picks: Vec<(usize, usize)>,
    offsets: Vec<i32>,
    valid: Vec<bool>,
    bytes: u64,
}

impl Picker {
    /// Nguồn đánh số từ 0 theo thứ tự truyền vào, nguồn cuối là một phần tử null.
    pub fn new(mut sources: Vec<ArrayRef>, element: &DataType) -> Self {
        sources.push(new_null_array(element, 1));
        Self {
            sources,
            picks: Vec::new(),
            offsets: vec![0],
            valid: Vec::new(),
            bytes: 0,
        }
    }

    /// Thêm `count` lần cùng một phần tử, kiểm tra kích thước trước khi cấp phát.
    fn repeat(&mut self, source: usize, index: usize, count: u64) -> Result<()> {
        let array = self.sources[source].as_ref();
        let size = match array.data_type().primitive_width() {
            Some(width) => width,
            None => range_bytes(array, index, 1),
        };
        let total = (size.max(4) as u64)
            .checked_mul(count)
            .and_then(|bytes| bytes.checked_add(self.bytes))
            .filter(|total| *total <= MAX_RESULT_BYTES as u64)
            .ok_or(EngineError::BatchTooLarge)?;
        self.bytes = total;
        let picks = std::iter::repeat_n((source, index), count as usize);
        self.picks.extend(picks);
        Ok(())
    }

    pub fn push(&mut self, source: usize, index: usize) -> Result<()> {
        self.repeat(source, index, 1)
    }

    fn extend(&mut self, source: usize, range: Range<usize>) -> Result<()> {
        range.into_iter().try_for_each(|i| self.push(source, i))
    }

    fn nulls(&mut self, count: u64) -> Result<()> {
        self.repeat(self.sources.len() - 1, 0, count)
    }

    pub fn end_row(&mut self, valid: bool) {
        // Số phần tử bị chặn bởi giới hạn byte nên luôn vừa i32.
        self.offsets.push(self.picks.len() as i32);
        self.valid.push(valid);
    }

    fn values(&self) -> Result<ArrayRef> {
        let sources: Vec<&dyn Array> = self.sources.iter().map(|s| s.as_ref()).collect();
        Ok(interleave(&sources, &self.picks)?)
    }

    pub fn finish(self, data_type: &DataType) -> Result<ArrayRef> {
        let values = self.values()?;
        list_of(data_type, self.offsets, values, self.valid)
    }
}

fn list_of(
    data_type: &DataType,
    offsets: Vec<i32>,
    values: ArrayRef,
    valid: Vec<bool>,
) -> Result<ArrayRef> {
    let DataType::List(field) = data_type else {
        return Err(EngineError::internal("kiểu kết quả không phải ARRAY"));
    };
    let offsets = OffsetBuffer::new(offsets.into());
    let nulls = Some(NullBuffer::from(valid));
    let list = ListArray::try_new(Arc::clone(field), offsets, values, nulls)?;
    Ok(Arc::new(list))
}

pub(super) fn element(data_type: &DataType) -> Option<&DataType> {
    match data_type {
        DataType::List(field) => Some(field.data_type()),
        _ => None,
    }
}

/// Biểu thức hàm mảng: `gates` đối số đầu tiên null thì kết quả null và không tính đối số sau.
#[derive(Debug)]
struct ArrayExpr {
    id: u32,
    data_type: DataType,
    args: Vec<ExprRef>,
    gates: usize,
    can_raise: bool,
    count: i32,
    index: i32,
    run: Run,
}

/// Dựng biểu thức từ phần tính. `raises` là bản thân hàm có thể báo lỗi.
pub(super) fn build(call: Call, gates: usize, raises: bool, run: Run) -> ExprRef {
    Arc::new(ArrayExpr {
        can_raise: raises || call.args.iter().any(|arg| arg.can_raise()),
        id: call.id,
        data_type: call.data_type,
        args: call.args,
        gates,
        count: call.count,
        index: call.index,
        run,
    })
}

impl SparkExpr for ArrayExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let rows = batch.num_rows();
        let mut nulls: Option<NullBuffer> = None;
        let mut args = Vec::with_capacity(self.args.len());
        for (position, arg) in self.args.iter().enumerate() {
            let operand = match arg.constant() {
                Some(value) => Operand {
                    array: Arc::clone(value),
                    constant: true,
                },
                None => Operand {
                    array: evaluate_where(arg.as_ref(), batch, || match &nulls {
                        Some(nulls) => nulls.inner().clone(),
                        None => BooleanBuffer::new_set(rows),
                    })?,
                    constant: false,
                },
            };
            if position < self.gates {
                nulls = NullBuffer::union(nulls.as_ref(), operand.nulls(rows).as_ref());
            }
            args.push(operand);
        }
        if rows > 0 && nulls.as_ref().is_some_and(|n| n.null_count() == rows) {
            return Ok(new_null_array(&self.data_type, rows));
        }
        let input = Input {
            args,
            rows,
            nulls,
            data_type: &self.data_type,
            count: self.count,
            index: self.index,
        };
        let result = match (self.run)(&input) {
            Ok(result) => result,
            Err(KernelError::Row(row)) => {
                let operands = input.args.iter();
                let operands = operands
                    .map(|a| literal_at(&a.array, a.at(row)))
                    .collect::<Result<Vec<_>>>()?;
                return Err(EngineError::Row(RowError {
                    row,
                    expression_id: self.id,
                    operands,
                }));
            }
            Err(error) => return Err(error.unexpected("hàm ARRAY")),
        };
        if result.len() != rows || result.data_type() != &self.data_type {
            return Err(EngineError::internal(format!(
                "hàm mảng trả {} dòng kiểu {} thay vì {rows} dòng kiểu {}",
                result.len(),
                result.data_type(),
                self.data_type
            )));
        }
        match &input.nulls {
            Some(nulls) if nulls.null_count() > 0 => {
                Ok(nullif(&result, &BooleanArray::new(!nulls.inner(), None))?)
            }
            _ => Ok(result),
        }
    }
}

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let types: Vec<DataType> = call.args.iter().map(|a| a.data_type().clone()).collect();
    let result = &call.data_type;
    let int = DataType::Int32;
    let binary = DataType::Binary;
    let same = |list: &DataType| list == result && element(list).is_some();
    let holds = |list: &DataType, value: &DataType| element(list) == Some(value);
    let (gates, raises, run): (usize, bool, Run) = match (call.function, types.as_slice()) {
        (Function::ArrayContains, [a, v]) if holds(a, v) && *result == DataType::Boolean => {
            (2, false, contains)
        }
        (Function::ArrayPosition, [a, v]) if holds(a, v) && *result == DataType::Int64 => {
            (2, false, position)
        }
        (Function::ArrayMin, [a]) if holds(a, result) => (1, false, min),
        (Function::ArrayMax, [a]) if holds(a, result) => (1, false, max),
        (Function::SortArray, [a]) if same(a) => (1, false, sort),
        (Function::ArrayJoin, parts)
            if parts.len() == 2 + usize::from(call.count != 0) && *result == binary =>
        {
            let array = parts.len() - 2;
            let strings = parts.iter().enumerate().all(|(i, t)| {
                if i == array {
                    holds(t, &binary)
                } else {
                    *t == binary
                }
            });
            if !strings {
                return Err(call.unsupported());
            }
            (parts.len(), false, join)
        }
        (Function::ArraySlice, [a, s, l]) if same(a) && *s == int && *l == int => (3, true, slice),
        (Function::ArrayReverse, [a]) if same(a) => (1, false, reverse),
        (Function::ArrayConcat, parts) if !parts.is_empty() && parts.iter().all(same) => {
            (parts.len(), false, concat)
        }
        (Function::ArrayFlatten, [a])
            if element(a) == Some(result) && element(result).is_some() =>
        {
            (1, false, flatten)
        }
        (Function::ArrayRepeat, [v, n]) if holds(result, v) && *n == int => (0, true, repeat),
        (Function::ArrayRemove, [a, v]) if same(a) && holds(a, v) => (2, false, remove),
        (Function::ArrayInsert, [a, p, v]) if same(a) && holds(a, v) && *p == int => {
            (2, true, insert)
        }
        (Function::ArrayCompact, [a]) if same(a) => (1, false, compact),
        (Function::ArraysZip, parts) if zips(result, parts) => (parts.len(), false, zip),
        (Function::MapSort, [m @ DataType::Map(_, _)]) if m == result => (1, false, map_sort),
        _ => return Err(call.unsupported()),
    };
    Ok(build(call, gates, raises, run))
}

/// Kết quả phải là ARRAY của STRUCT có đúng các trường là kiểu phần tử của từng đối số.
fn zips(result: &DataType, parts: &[DataType]) -> bool {
    let Some(DataType::Struct(fields)) = element(result) else {
        return false;
    };
    !parts.is_empty()
        && fields.len() == parts.len()
        && fields
            .iter()
            .zip(parts)
            .all(|(field, part)| element(part) == Some(field.data_type()))
}

/// Ba trạng thái: true nếu tìm thấy, null nếu không thấy mà mảng có null, còn lại false.
fn contains(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let list = input.list(0)?;
    let value = &input.args[1];
    let encoder = KeyEncoder::new(list.values().data_type())?;
    let keys = list.keys(&encoder, list.values())?;
    let wanted = encoder.encode(&value.array)?;
    let result: BooleanArray = (0..input.rows)
        .map(|row| {
            if !input.valid(row) {
                return None;
            }
            let wanted = wanted.row(value.at(row));
            let mut has_null = false;
            for i in list.range(row) {
                if list.values().is_null(i) {
                    has_null = true;
                } else if keys.of(i) == wanted.data() {
                    return Some(true);
                }
            }
            (!has_null).then_some(false)
        })
        .collect();
    Ok(Arc::new(result))
}

/// Vị trí đầu tiên tính từ 1, 0 nếu không có.
fn position(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let list = input.list(0)?;
    let value = &input.args[1];
    let encoder = KeyEncoder::new(list.values().data_type())?;
    let keys = list.keys(&encoder, list.values())?;
    let wanted = encoder.encode(&value.array)?;
    let result = (0..input.rows).map(|row| {
        if !input.valid(row) {
            return 0;
        }
        let wanted = wanted.row(value.at(row));
        let range = list.range(row);
        let start = range.start;
        range
            .into_iter()
            .find(|&i| list.values().is_valid(i) && keys.of(i) == wanted.data())
            .map_or(0, |i| (i - start) as i64 + 1)
    });
    let result = arrow::array::PrimitiveArray::<Int64Type>::from_iter_values(result);
    Ok(Arc::new(result))
}

/// Bỏ qua null. Các giá trị bằng nhau thì giữ giá trị gặp trước, như Spark.
fn extreme(input: &Input, better: Ordering) -> std::result::Result<ArrayRef, KernelError> {
    let list = input.list(0)?;
    let values = list.values();
    let encoder = KeyEncoder::new(values.data_type())?;
    let keys = list.keys(&encoder, values)?;
    let mut bytes = 0usize;
    let mut picks: Vec<Option<u32>> = Vec::with_capacity(input.rows);
    for row in 0..input.rows {
        let mut best: Option<usize> = None;
        if input.valid(row) {
            for i in list.range(row) {
                if values.is_valid(i) && best.is_none_or(|b| keys.of(i).cmp(keys.of(b)) == better) {
                    best = Some(i);
                }
            }
        }
        if let Some(best) = best {
            bytes = bytes.saturating_add(range_bytes(values.as_ref(), best, 1));
        }
        if bytes > MAX_RESULT_BYTES {
            return Err(EngineError::BatchTooLarge.into());
        }
        picks.push(best.map(|i| i as u32));
    }
    Ok(take(values.as_ref(), &UInt32Array::from(picks), None)?)
}

fn min(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    extreme(input, Ordering::Less)
}

fn max(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    extreme(input, Ordering::Greater)
}

/// Thứ tự của `java.util.Arrays.sort`: -0.0 đứng trước 0.0, mọi NaN đứng cuối.
fn java_order(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.total_cmp(&b),
    }
}

/// Codegen sắp tăng mảng số thực không chứa null bằng phép sắp kiểu nguyên thuỷ của Java.
fn sort(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let list = input.list(0)?;
    let values = list.values();
    let ascending = input.count != 0;
    let primitive = ascending && input.index == 0;
    let floats = match values.data_type() {
        DataType::Float32 if primitive => {
            let wide = values.as_primitive::<Float32Type>();
            Some(wide.unary::<_, Float64Type>(f64::from))
        }
        DataType::Float64 if primitive => Some(values.as_primitive::<Float64Type>().clone()),
        _ => None,
    };
    let encoder = KeyEncoder::new(values.data_type())?;
    let keys = list.keys(&encoder, values)?;
    let mut picker = Picker::new(vec![Arc::clone(values)], values.data_type());
    for row in 0..input.rows {
        if input.valid(row) {
            let mut order: Vec<usize> = list.range(row).collect();
            // Phép sắp ổn định, phần tử bằng nhau giữ thứ tự gốc như Java.
            match &floats {
                Some(f) => order.sort_by(|&a, &b| java_order(f.value(a), f.value(b))),
                None if ascending => order.sort_by(|&a, &b| keys.of(a).cmp(keys.of(b))),
                None => order.sort_by(|&a, &b| keys.of(b).cmp(keys.of(a))),
            }
            order.into_iter().try_for_each(|i| picker.push(0, i))?;
        }
        picker.end_row(input.valid(row));
    }
    Ok(picker.finish(input.data_type)?)
}

/// Đối số theo thứ tự codegen tính: chuỗi thay null nếu có, mảng, dấu ngăn.
fn join(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let first = usize::from(input.count != 0);
    let replacement = (first == 1).then(|| &input.args[0]);
    let list = input.list(first)?;
    let delimiter = &input.args[first + 1];
    let strings = list.values().as_binary::<i32>();
    let mut data: Vec<u8> = Vec::new();
    let mut offsets = vec![0i32];
    for row in 0..input.rows {
        if input.valid(row) {
            let mut first_item = true;
            for i in list.range(row) {
                let item = if strings.is_valid(i) {
                    strings.value(i)
                } else if let Some(replacement) = replacement {
                    replacement.bytes(row)
                } else {
                    continue;
                };
                let separator = if first_item {
                    &[][..]
                } else {
                    delimiter.bytes(row)
                };
                let size = data.len().saturating_add(separator.len());
                if size.saturating_add(item.len()) > MAX_RESULT_BYTES {
                    return Err(EngineError::BatchTooLarge.into());
                }
                data.extend_from_slice(separator);
                data.extend_from_slice(item);
                first_item = false;
            }
        }
        offsets.push(data.len() as i32);
    }
    let offsets = OffsetBuffer::new(offsets.into());
    Ok(Arc::new(BinaryArray::try_new(offsets, data.into(), None)?))
}

/// Chạy `pick` cho từng dòng hợp lệ trên một nguồn là phần tử của đối số đầu.
fn select(
    input: &Input,
    mut pick: impl FnMut(&mut Picker, &Lists, usize) -> std::result::Result<(), KernelError>,
) -> std::result::Result<ArrayRef, KernelError> {
    let list = input.list(0)?;
    let values = list.values();
    let mut picker = Picker::new(vec![Arc::clone(values)], values.data_type());
    for row in 0..input.rows {
        if input.valid(row) {
            pick(&mut picker, &list, row)?;
        }
        picker.end_row(input.valid(row));
    }
    Ok(picker.finish(input.data_type)?)
}

/// Vị trí bắt đầu 0 hoặc độ dài âm là lỗi, ngoài phạm vi thì mảng rỗng.
fn slice(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let (start, length) = (&input.args[1], &input.args[2]);
    select(input, |picker, list, row| {
        let range = list.range(row);
        let count = range.len() as i64;
        let (start, length) = (start.int(row), length.int(row));
        if start == 0 || length < 0 {
            return Err(KernelError::Row(row));
        }
        let from = if start < 0 { start + count } else { start - 1 };
        if from >= 0 && from < count {
            let from_index = range.start + from as usize;
            let taken = length.min(count - from) as usize;
            picker.extend(0, from_index..from_index + taken)?;
        }
        Ok(())
    })
}

fn reverse(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    select(input, |picker, list, row| {
        list.range(row).rev().try_for_each(|i| picker.push(0, i))?;
        Ok(())
    })
}

fn compact(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    select(input, |picker, list, row| {
        for i in list.range(row) {
            if list.values().is_valid(i) {
                picker.push(0, i)?;
            }
        }
        Ok(())
    })
}

/// Bỏ phần tử bằng giá trị, giữ nguyên các phần tử null.
fn remove(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let list = input.list(0)?;
    let value = &input.args[1];
    let encoder = KeyEncoder::new(list.values().data_type())?;
    let keys = list.keys(&encoder, list.values())?;
    let wanted = encoder.encode(&value.array)?;
    select(input, |picker, list, row| {
        let wanted = wanted.row(value.at(row));
        for i in list.range(row) {
            if list.values().is_null(i) || keys.of(i) != wanted.data() {
                picker.push(0, i)?;
            }
        }
        Ok(())
    })
}

fn concat(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let lists = (0..input.args.len())
        .map(|arg| input.list(arg))
        .collect::<Result<Vec<_>>>()?;
    let sources = lists.iter().map(|l| Arc::clone(l.values())).collect();
    let mut picker = Picker::new(sources, lists[0].values().data_type());
    for row in 0..input.rows {
        if input.valid(row) {
            for (source, list) in lists.iter().enumerate() {
                picker.extend(source, list.range(row))?;
            }
        }
        picker.end_row(input.valid(row));
    }
    Ok(picker.finish(input.data_type)?)
}

/// Một mảng con null thì cả kết quả null.
fn flatten(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let outer = input.list(0)?;
    let inner = outer.values().as_list::<i32>();
    let offsets = inner.value_offsets();
    let values = inner.values();
    let mut picker = Picker::new(vec![Arc::clone(values)], values.data_type());
    for row in 0..input.rows {
        let valid = input.valid(row) && outer.range(row).all(|i| inner.is_valid(i));
        if valid {
            for i in outer.range(row) {
                picker.extend(0, offsets[i] as usize..offsets[i + 1] as usize)?;
            }
        }
        picker.end_row(valid);
    }
    Ok(picker.finish(input.data_type)?)
}

/// Số lần null thì kết quả null, số âm thì mảng rỗng, phần tử null vẫn được lặp.
fn repeat(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let (value, times) = (&input.args[0], &input.args[1]);
    let mut picker = Picker::new(vec![Arc::clone(&value.array)], value.array.data_type());
    for row in 0..input.rows {
        let valid = times.array.is_valid(times.at(row));
        if valid {
            let count = times.int(row);
            if count > MAX_ARRAY_LENGTH {
                return Err(KernelError::Row(row));
            }
            picker.repeat(0, value.at(row), count.max(0) as u64)?;
        }
        picker.end_row(valid);
    }
    Ok(picker.finish(input.data_type)?)
}

/// Theo `ArrayInsert.doGenCode`. `count` khác 0 là cách hiểu chỉ số âm kiểu cũ.
fn insert(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let list = input.list(0)?;
    let (positions, item) = (&input.args[1], &input.args[2]);
    let legacy = i64::from(input.count != 0);
    let values = list.values();
    let sources = vec![Arc::clone(values), Arc::clone(&item.array)];
    let mut picker = Picker::new(sources, values.data_type());
    for row in 0..input.rows {
        if input.valid(row) {
            let range = list.range(row);
            let count = range.len() as i64;
            let position = positions.int(row);
            if position == 0 {
                return Err(KernelError::Row(row));
            }
            if position < 0 && -position > count {
                let length = -position + legacy;
                if length > MAX_ARRAY_LENGTH {
                    return Err(KernelError::Row(row));
                }
                picker.push(1, item.at(row))?;
                picker.nulls((length - 1 - count) as u64)?;
                picker.extend(0, range)?;
            } else {
                let target = if position < 0 {
                    position + count + 1 - legacy
                } else {
                    position - 1
                };
                if (count + 1).max(target + 1) > MAX_ARRAY_LENGTH {
                    return Err(KernelError::Row(row));
                }
                let split = range.start + target.min(count) as usize;
                picker.extend(0, range.start..split)?;
                picker.nulls((target - count).max(0) as u64)?;
                picker.push(1, item.at(row))?;
                picker.extend(0, split..range.end)?;
            }
        }
        picker.end_row(input.valid(row));
    }
    Ok(picker.finish(input.data_type)?)
}

/// Dài bằng mảng dài nhất, mảng ngắn được bù null. Phần tử STRUCT không bao giờ null.
fn zip(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let lists = (0..input.args.len())
        .map(|arg| input.list(arg))
        .collect::<Result<Vec<_>>>()?;
    let Some(DataType::Struct(fields)) = element(input.data_type) else {
        return Err(EngineError::internal("arrays_zip phải trả ARRAY của STRUCT").into());
    };
    let mut columns: Vec<Picker> = lists
        .iter()
        .map(|l| Picker::new(vec![Arc::clone(l.values())], l.values().data_type()))
        .collect();
    let mut offsets = vec![0i32];
    let mut valid = Vec::with_capacity(input.rows);
    let mut total = 0usize;
    for row in 0..input.rows {
        if input.valid(row) {
            let longest = lists.iter().map(|l| l.range(row).len()).max().unwrap_or(0);
            for (column, list) in columns.iter_mut().zip(&lists) {
                let range = list.range(row);
                let missing = longest - range.len();
                column.extend(0, range)?;
                column.nulls(missing as u64)?;
            }
            total += longest;
        }
        // Mỗi cột đã bị chặn theo byte nên tổng số phần tử vừa i32.
        offsets.push(total as i32);
        valid.push(input.valid(row));
    }
    let arrays = columns
        .iter()
        .map(Picker::values)
        .collect::<Result<Vec<_>>>()?;
    let entries = StructArray::try_new(fields.clone(), arrays, None)?;
    Ok(list_of(input.data_type, offsets, Arc::new(entries), valid)?)
}

/// Sắp các cặp theo khoá, khoá so như ARRAY.
fn map_sort(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let operand = &input.args[0];
    let map = operand.array.as_map_opt();
    let map = map.ok_or_else(|| EngineError::internal("đối số không phải MAP"))?;
    let DataType::Map(field, sorted) = input.data_type else {
        return Err(EngineError::internal("kiểu kết quả không phải MAP").into());
    };
    let encoder = KeyEncoder::new(map.keys().data_type())?;
    let keys = encoder.encode(map.keys())?;
    let offsets = map.value_offsets();
    let mut picks: Vec<u32> = Vec::new();
    let mut ends = vec![0i32];
    let mut bytes = 0usize;
    for row in 0..input.rows {
        if input.valid(row) {
            let at = operand.at(row);
            let (start, end) = (offsets[at] as usize, offsets[at + 1] as usize);
            bytes = bytes.saturating_add(range_bytes(map.entries(), start, end - start));
            if bytes > MAX_RESULT_BYTES {
                return Err(EngineError::BatchTooLarge.into());
            }
            let first = picks.len();
            picks.extend(start as u32..end as u32);
            picks[first..].sort_by(|&a, &b| keys.row(a as usize).cmp(&keys.row(b as usize)));
        }
        ends.push(picks.len() as i32);
    }
    let entries = take(map.entries(), &UInt32Array::from(picks), None)?;
    let offsets = OffsetBuffer::new(ends.into());
    let mut entries = entries.as_struct().clone();
    // count bằng 1 là null kiểu nguyên thuỷ đọc thành 0 như mã Spark sinh ra
    if input.count != 0 {
        entries = super::map_key::zero_values(&entries)?;
    }
    let result = MapArray::try_new(Arc::clone(field), offsets, entries, None, *sorted)?;
    Ok(Arc::new(result))
}

/// Công cụ chung cho test của hàm mảng.
#[cfg(test)]
pub(super) mod testing {
    use arrow::array::{Float64Array, Int32Array, ListArray};
    use arrow::datatypes::{Field, Schema};

    use super::*;
    use crate::expr::{column, CompileContext};
    use crate::proto::EvalMode;
    use crate::types::list_type;

    pub fn call(
        function: Function,
        data_type: DataType,
        args: Vec<ExprRef>,
        count: i32,
        index: i32,
    ) -> Call {
        Call {
            id: 1,
            data_type,
            function,
            mode: EvalMode::Legacy,
            constants: vec![None; args.len()],
            args,
            escape: String::new(),
            zone: None,
            unit: String::new(),
            seed: 0,
            count,
            pattern: String::new(),
            index,
        }
    }

    pub fn inputs(arrays: &[ArrayRef]) -> (RecordBatch, Vec<ExprRef>) {
        let fields: Vec<Field> = arrays
            .iter()
            .enumerate()
            .map(|(i, a)| Field::new(format!("a{i}"), a.data_type().clone(), true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let context = CompileContext {
            input: &schema,
            time_zone: "UTC",
            zone: None,
        };
        let columns = arrays
            .iter()
            .enumerate()
            .map(|(i, a)| column(i as u32, a.data_type().clone(), &context).unwrap())
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays.to_vec()).unwrap();
        (batch, columns)
    }

    pub fn run(
        function: Function,
        data_type: DataType,
        arrays: &[ArrayRef],
        count: i32,
        index: i32,
    ) -> Result<ArrayRef> {
        let (batch, args) = inputs(arrays);
        let call = call(function, data_type, args, count, index);
        let expr = match function {
            Function::ArrayDistinct
            | Function::ArrayUnion
            | Function::ArrayIntersect
            | Function::ArrayExcept
            | Function::ArraysOverlap => super::super::array_set::compile(call)?,
            _ => compile(call)?,
        };
        expr.evaluate(&batch)
    }

    pub fn list(values: ArrayRef, lengths: &[Option<usize>]) -> ArrayRef {
        let offsets = OffsetBuffer::from_lengths(lengths.iter().map(|l| l.unwrap_or(0)));
        let nulls = NullBuffer::from(lengths.iter().map(Option::is_some).collect::<Vec<_>>());
        let data_type = list_type(values.data_type().clone());
        let DataType::List(field) = data_type else {
            unreachable!()
        };
        Arc::new(ListArray::try_new(field, offsets, values, Some(nulls)).unwrap())
    }

    pub fn ints(rows: &[Option<&[Option<i32>]>]) -> ArrayRef {
        let values: Int32Array = rows
            .iter()
            .flatten()
            .flat_map(|r| r.iter().copied())
            .collect();
        let lengths: Vec<_> = rows.iter().map(|r| r.map(<[_]>::len)).collect();
        list(Arc::new(values), &lengths)
    }

    pub fn doubles(rows: &[Option<&[Option<f64>]>]) -> ArrayRef {
        let values: Float64Array = rows
            .iter()
            .flatten()
            .flat_map(|r| r.iter().copied())
            .collect();
        let lengths: Vec<_> = rows.iter().map(|r| r.map(<[_]>::len)).collect();
        list(Arc::new(values), &lengths)
    }

    pub fn int(values: &[Option<i32>]) -> ArrayRef {
        Arc::new(Int32Array::from(values.to_vec()))
    }

    pub fn double(values: &[Option<f64>]) -> ArrayRef {
        Arc::new(Float64Array::from(values.to_vec()))
    }

    /// Bit của các phần tử khác null, để phân biệt -0.0 với 0.0.
    pub fn bits(list: &ArrayRef, row: usize) -> Vec<u64> {
        let values = list.as_list::<i32>().value(row);
        let values = values.as_primitive::<Float64Type>();
        values.iter().flatten().map(f64::to_bits).collect()
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int32Array, Int32Builder, Int64Array, MapBuilder};

    use super::testing::*;
    use super::*;
    use crate::proto::Literal;
    use crate::types::{list_type, struct_type};

    const NAN: f64 = f64::NAN;

    fn int_list() -> DataType {
        list_type(DataType::Int32)
    }

    fn double_list() -> DataType {
        list_type(DataType::Float64)
    }

    /// Dòng đầu bị cắt đi để kiểm tra mảng đã slice.
    fn sample() -> ArrayRef {
        let rows: [Option<&[Option<i32>]>; 5] = [
            Some(&[Some(99)]),
            Some(&[Some(3), None, Some(1), Some(3)]),
            Some(&[]),
            None,
            Some(&[Some(2)]),
        ];
        ints(&rows).slice(1, 4)
    }

    #[test]
    fn contains_va_position() {
        let value = int(&[Some(1), Some(1), Some(1), None]);
        let args = [sample(), value];
        let found = run(Function::ArrayContains, DataType::Boolean, &args, 0, 0).unwrap();
        let expected = BooleanArray::from(vec![Some(true), Some(false), None, None]);
        assert_eq!(found.as_boolean(), &expected);
        let at = run(Function::ArrayPosition, DataType::Int64, &args, 0, 0).unwrap();
        let expected = Int64Array::from(vec![Some(3), Some(0), None, None]);
        assert_eq!(at.as_primitive::<Int64Type>(), &expected);

        let missing = [sample(), int(&[Some(7); 4])];
        let found = run(Function::ArrayContains, DataType::Boolean, &missing, 0, 0).unwrap();
        let expected = BooleanArray::from(vec![None, Some(false), None, Some(false)]);
        assert_eq!(found.as_boolean(), &expected);
    }

    #[test]
    fn contains_coi_nan_bang_nan_va_hai_so_khong_bang_nhau() {
        let rows = doubles(&[Some(&[Some(-0.0)]), Some(&[Some(NAN)])]);
        let args = [rows, double(&[Some(0.0), Some(-NAN)])];
        let found = run(Function::ArrayContains, DataType::Boolean, &args, 0, 0).unwrap();
        assert_eq!(found.as_boolean(), &BooleanArray::from(vec![true, true]));
    }

    #[test]
    fn hang_mang_khong_bi_lap_theo_batch() {
        let (batch, mut args) = inputs(&[int(&[Some(2), Some(5), None])]);
        let row = ints(&[Some(&[Some(1), Some(2)])]);
        args.insert(0, Arc::new(crate::expr::NestedLiteralExpr { row }));
        let call = call(Function::ArrayContains, DataType::Boolean, args, 0, 0);
        let result = compile(call).unwrap().evaluate(&batch).unwrap();
        let expected = BooleanArray::from(vec![Some(true), Some(false), None]);
        assert_eq!(result.as_boolean(), &expected);
    }

    #[test]
    fn min_va_max() {
        let low = run(Function::ArrayMin, DataType::Int32, &[sample()], 0, 0).unwrap();
        let expected = Int32Array::from(vec![Some(1), None, None, Some(2)]);
        assert_eq!(low.as_primitive::<Int32Type>(), &expected);

        let rows = doubles(&[
            Some(&[Some(0.0), Some(-0.0), None]),
            Some(&[Some(1.0), Some(NAN), Some(f64::INFINITY)]),
        ]);
        let one = std::slice::from_ref(&rows);
        let low = run(Function::ArrayMin, DataType::Float64, one, 0, 0).unwrap();
        // Hai số không bằng nhau nên giữ số gặp trước.
        let first = low.as_primitive::<Float64Type>().value(0);
        assert_eq!(first.to_bits(), 0.0f64.to_bits());
        let high = run(Function::ArrayMax, DataType::Float64, &[rows], 0, 0).unwrap();
        assert!(high.as_primitive::<Float64Type>().value(1).is_nan());
    }

    #[test]
    fn sort_array_tang_va_giam() {
        let up = run(Function::SortArray, int_list(), &[sample()], 1, 1).unwrap();
        let expected = ints(&[
            Some(&[None, Some(1), Some(3), Some(3)]),
            Some(&[]),
            None,
            Some(&[Some(2)]),
        ]);
        assert_eq!(up.as_ref(), expected.as_ref());
        let down = run(Function::SortArray, int_list(), &[sample()], 0, 1).unwrap();
        let expected = ints(&[
            Some(&[Some(3), Some(3), Some(1), None]),
            Some(&[]),
            None,
            Some(&[Some(2)]),
        ]);
        assert_eq!(down.as_ref(), expected.as_ref());
    }

    #[test]
    fn sort_array_so_thuc_theo_dung_duong_cua_codegen() {
        let rows = doubles(&[Some(&[Some(NAN), Some(0.0), Some(-0.0), Some(-1.0)])]);
        // Không chứa null: sắp kiểu nguyên thuỷ nên -0.0 đứng trước
        let one = std::slice::from_ref(&rows);
        let fast = run(Function::SortArray, double_list(), one, 1, 0).unwrap();
        let fast = bits(&fast, 0);
        assert_eq!(fast[1..3], [(-0.0f64).to_bits(), 0.0f64.to_bits()]);
        // Có thể chứa null: hai số không bằng nhau và giữ thứ tự gốc
        let slow = run(Function::SortArray, double_list(), &[rows], 1, 1).unwrap();
        let slow = bits(&slow, 0);
        assert_eq!(slow[1..3], [0.0f64.to_bits(), (-0.0f64).to_bits()]);
        assert!(f64::from_bits(slow[3]).is_nan());
    }

    #[test]
    fn array_join_bo_hoac_thay_null() {
        let strings: ArrayRef = Arc::new(BinaryArray::from(vec![
            Some(&b"x"[..]),
            None,
            Some(b"a"),
            None,
            Some(b"b"),
            None,
        ]));
        let rows = list(strings, &[Some(1), Some(4), Some(1), Some(0), None]).slice(1, 4);
        let text = |v: &[u8]| -> ArrayRef { Arc::new(BinaryArray::from(vec![v; 4])) };
        let args = [rows.clone(), text(b",")];
        let out = run(Function::ArrayJoin, DataType::Binary, &args, 0, 0).unwrap();
        let expected = BinaryArray::from(vec![Some(&b"a,b"[..]), Some(b""), Some(b""), None]);
        assert_eq!(out.as_binary::<i32>(), &expected);
        let args = [text(b"N"), rows, text(b",")];
        let out = run(Function::ArrayJoin, DataType::Binary, &args, 1, 0).unwrap();
        let expected = BinaryArray::from(vec![Some(&b"N,a,N,b"[..]), Some(b"N"), Some(b""), None]);
        assert_eq!(out.as_binary::<i32>(), &expected);
    }

    #[test]
    fn slice_theo_vi_tri_am_duong_va_bao_loi() {
        let start = int(&[Some(-3), Some(1), Some(1), Some(5)]);
        let length = int(&[Some(2), Some(1), Some(1), Some(i32::MAX)]);
        let args = [sample(), start, length];
        let out = run(Function::ArraySlice, int_list(), &args, 0, 0).unwrap();
        let expected = ints(&[Some(&[None, Some(1)]), Some(&[]), None, Some(&[])]);
        assert_eq!(out.as_ref(), expected.as_ref());

        let args = [sample(), int(&[Some(i32::MIN); 4]), int(&[Some(1); 4])];
        let out = run(Function::ArraySlice, int_list(), &args, 0, 0).unwrap();
        assert_eq!(out.as_list::<i32>().value_length(0), 0);

        for (start, length) in [(0, 1), (1, -1)] {
            let args = [sample(), int(&[Some(start); 4]), int(&[Some(length); 4])];
            let error = run(Function::ArraySlice, int_list(), &args, 0, 0).unwrap_err();
            assert!(matches!(error, EngineError::Row(RowError { row: 0, .. })));
        }
    }

    #[test]
    fn reverse_compact_va_remove() {
        let out = run(Function::ArrayReverse, int_list(), &[sample()], 0, 0).unwrap();
        let expected = ints(&[
            Some(&[Some(3), Some(1), None, Some(3)]),
            Some(&[]),
            None,
            Some(&[Some(2)]),
        ]);
        assert_eq!(out.as_ref(), expected.as_ref());
        let out = run(Function::ArrayCompact, int_list(), &[sample()], 0, 0).unwrap();
        let expected = ints(&[
            Some(&[Some(3), Some(1), Some(3)]),
            Some(&[]),
            None,
            Some(&[Some(2)]),
        ]);
        assert_eq!(out.as_ref(), expected.as_ref());
        let args = [sample(), int(&[Some(3), Some(3), Some(3), None])];
        let out = run(Function::ArrayRemove, int_list(), &args, 0, 0).unwrap();
        let expected = ints(&[Some(&[None, Some(1)]), Some(&[]), None, None]);
        assert_eq!(out.as_ref(), expected.as_ref());

        let rows = doubles(&[Some(&[Some(-0.0), Some(NAN), Some(1.0)])]);
        let args = [rows, double(&[Some(0.0)])];
        let out = run(Function::ArrayRemove, double_list(), &args, 0, 0).unwrap();
        assert_eq!(out.as_list::<i32>().value_length(0), 2);
    }

    #[test]
    fn concat_va_flatten() {
        let args = [sample(), sample()];
        let out = run(Function::ArrayConcat, int_list(), &args, 0, 0).unwrap();
        let lengths: Vec<i32> = (0..4)
            .map(|i| out.as_list::<i32>().value_length(i))
            .collect();
        assert_eq!(lengths, [8, 0, 0, 2]);
        assert!(out.is_null(2));

        let inner = ints(&[Some(&[Some(1)]), Some(&[None, Some(2)]), Some(&[]), None]);
        let outer = list(inner, &[Some(3), Some(1), Some(0), None]);
        let one = std::slice::from_ref(&outer);
        let out = run(Function::ArrayFlatten, int_list(), one, 0, 0).unwrap();
        let expected = ints(&[Some(&[Some(1), None, Some(2)]), None, Some(&[]), None]);
        assert_eq!(out.as_ref(), expected.as_ref());
        let out = run(
            Function::ArrayFlatten,
            int_list(),
            &[outer.slice(2, 2)],
            0,
            0,
        )
        .unwrap();
        assert_eq!(out.as_ref(), expected.slice(2, 2).as_ref());
    }

    #[test]
    fn array_repeat() {
        let value = double(&[Some(-0.0), None, Some(NAN), Some(1.0)]);
        let args = [value, int(&[Some(2), Some(2), Some(-1), None])];
        let out = run(Function::ArrayRepeat, double_list(), &args, 0, 0).unwrap();
        assert_eq!(bits(&out, 0), [(-0.0f64).to_bits(); 2]);
        assert_eq!(out.as_list::<i32>().value(1).null_count(), 2);
        assert_eq!(out.as_list::<i32>().value_length(2), 0);
        assert!(out.is_null(3));

        let args = [int(&[Some(1)]), int(&[Some(i32::MAX)])];
        let error = run(Function::ArrayRepeat, int_list(), &args, 0, 0).unwrap_err();
        assert!(matches!(error, EngineError::Row(_)));
        let args = [int(&[Some(1)]), int(&[Some(100_000_000)])];
        let error = run(Function::ArrayRepeat, int_list(), &args, 0, 0).unwrap_err();
        assert_eq!(error, EngineError::BatchTooLarge);
    }

    fn insert_one(position: i32, legacy: i32) -> Result<ArrayRef> {
        let rows = ints(&[Some(&[Some(1), Some(2), Some(3)])]);
        let args = [rows, int(&[Some(position)]), int(&[Some(9)])];
        run(Function::ArrayInsert, int_list(), &args, legacy, 0)
    }

    #[test]
    fn array_insert_moi_vi_tri() {
        let n = None;
        let (a, b, c, x) = (Some(1), Some(2), Some(3), Some(9));
        let cases: [(i32, i32, Vec<Option<i32>>); 9] = [
            (1, 0, vec![x, a, b, c]),
            (4, 0, vec![a, b, c, x]),
            (6, 0, vec![a, b, c, n, n, x]),
            (-1, 0, vec![a, b, c, x]),
            (-4, 0, vec![x, a, b, c]),
            (-6, 0, vec![x, n, n, a, b, c]),
            (-1, 1, vec![a, b, x, c]),
            (-3, 1, vec![x, a, b, c]),
            (-4, 1, vec![x, n, a, b, c]),
        ];
        for (position, legacy, expected) in cases {
            let out = insert_one(position, legacy).unwrap();
            let expected = ints(&[Some(&expected)]);
            assert_eq!(
                out.as_ref(),
                expected.as_ref(),
                "vị trí {position} kiểu {legacy}"
            );
        }
        assert!(matches!(insert_one(0, 0), Err(EngineError::Row(_))));
        assert!(matches!(insert_one(i32::MIN, 0), Err(EngineError::Row(_))));
        assert!(matches!(insert_one(i32::MAX, 0), Err(EngineError::Row(_))));
    }

    #[test]
    fn array_insert_voi_dong_null_va_phan_tu_null() {
        let args = [
            sample(),
            int(&[Some(1), Some(1), Some(0), None]),
            int(&[None; 4]),
        ];
        let out = run(Function::ArrayInsert, int_list(), &args, 0, 0).unwrap();
        let expected = ints(&[
            Some(&[None, Some(3), None, Some(1), Some(3)]),
            Some(&[None]),
            None,
            None,
        ]);
        assert_eq!(out.as_ref(), expected.as_ref());
    }

    #[test]
    fn arrays_zip_bu_null() {
        let other = doubles(&[
            Some(&[Some(-0.0)]),
            Some(&[Some(NAN)]),
            Some(&[]),
            Some(&[]),
        ]);
        let data_type = list_type(struct_type(vec![DataType::Int32, DataType::Float64]));
        let out = run(Function::ArraysZip, data_type, &[sample(), other], 0, 0).unwrap();
        let list = out.as_list::<i32>();
        let first = list.value(0);
        let first = first.as_struct();
        assert_eq!((first.len(), first.null_count()), (4, 0));
        assert_eq!(first.column(1).null_count(), 3);
        assert_eq!(list.value_length(1), 1);
        assert!(list.value(1).as_struct().column(0).is_null(0));
        assert!(out.is_null(2));
        assert_eq!(list.value_length(3), 1);
    }

    #[test]
    fn map_sort_sap_theo_khoa() {
        let mut builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
        for (key, value) in [(3, 30), (1, 10)] {
            builder.keys().append_value(key);
            builder.values().append_value(value);
        }
        builder.append(true).unwrap();
        builder.append(false).unwrap();
        builder.append(true).unwrap();
        let data_type = crate::types::map_type(DataType::Int32, DataType::Int32);
        let map: ArrayRef = Arc::new(builder.finish());
        let map = crate::types::relabel_array(&map, &data_type).unwrap();
        let out = run(Function::MapSort, data_type, &[map], 0, 0).unwrap();
        let first = out.as_map().value(0);
        let keys = first.column(0).as_primitive::<Int32Type>();
        assert_eq!(keys, &Int32Array::from(vec![1, 3]));
        assert!(out.is_null(1));
        assert_eq!(out.as_map().value_length(2), 0);
    }

    #[test]
    fn sai_kieu_bi_tu_choi_khi_dung() {
        let (_, args) = inputs(&[sample(), double(&[None; 4])]);
        let call = call(Function::ArrayContains, DataType::Boolean, args, 0, 0);
        assert!(compile(call).is_err());
        assert_eq!(literal_at(&sample(), 2).unwrap(), Literal { value: None });
    }
}
