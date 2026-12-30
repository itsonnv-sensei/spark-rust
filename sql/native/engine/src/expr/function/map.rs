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

//! Dựng MAP và tách MAP, giữ luật khoá của `ArrayBasedMapBuilder`.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, ListArray, MapArray, RecordBatch, StructArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::interleave;
use arrow::datatypes::{DataType, FieldRef, Fields};

use super::access::{check_result, evaluate_once, row_error};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::keys::{normalize_floats, KeyEncoder};
use crate::expr::{ExprRef, SparkExpr};
use crate::proto::literal::Value;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;
use crate::types::range_bytes;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    if call.mode != EvalMode::Legacy {
        return Err(call.unsupported());
    }
    match call.function {
        Function::MapKeys | Function::MapValues | Function::MapEntries => parts(call),
        Function::CreateMap => create_map(call),
        Function::MapFromArrays
        | Function::MapFromEntries
        | Function::MapConcat
        | Function::StringToMap => builder(call),
        _ => Err(call.unsupported()),
    }
}

/// Kiểu khoá và giá trị của một kiểu MAP.
fn key_value(data_type: &DataType) -> Option<(&DataType, &DataType)> {
    match data_type {
        DataType::Map(entries, _) => pair(entries.data_type()),
        _ => None,
    }
}

/// Kiểu hai trường của một STRUCT hai trường.
fn pair(data_type: &DataType) -> Option<(&DataType, &DataType)> {
    match data_type {
        DataType::Struct(fields) if fields.len() == 2 => {
            Some((fields[0].data_type(), fields[1].data_type()))
        }
        _ => None,
    }
}

fn element(data_type: &DataType) -> Option<&DataType> {
    match data_type {
        DataType::List(field) => Some(field.data_type()),
        _ => None,
    }
}

// map_keys, map_values, map_entries

#[derive(Debug)]
struct PartKernel {
    function: Function,
    field: FieldRef,
}

fn parts(call: Call) -> Result<ExprRef> {
    let field = match &call.data_type {
        DataType::List(field) => Arc::clone(field),
        _ => return Err(call.unsupported()),
    };
    let valid = match call.arg_types().as_slice() {
        [input] => key_value(input).is_some_and(|(key, value)| match call.function {
            Function::MapKeys => field.data_type() == key,
            Function::MapValues => field.data_type() == value,
            _ => pair(field.data_type()) == Some((key, value)),
        }),
        _ => false,
    };
    if !valid {
        return Err(call.unsupported());
    }
    let function = call.function;
    Ok(call.null_intolerant(false, PartKernel { function, field }))
}

impl Kernel for PartKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        _nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let [input] = args else {
            return Err(EngineError::internal("hàm trên MAP cần một đối số").into());
        };
        let map = input.as_map();
        let values: ArrayRef = match (self.function, self.field.data_type()) {
            (Function::MapKeys, _) => Arc::clone(map.keys()),
            (Function::MapValues, _) => Arc::clone(map.values()),
            (_, DataType::Struct(fields)) => Arc::new(StructArray::try_new(
                fields.clone(),
                map.entries().columns().to_vec(),
                None,
            )?),
            _ => return Err(EngineError::internal("map_entries thiếu kiểu struct").into()),
        };
        // Dùng lại offset và mặt nạ null của MAP, không chép phần tử
        let list = ListArray::try_new(
            Arc::clone(&self.field),
            map.offsets().clone(),
            values,
            map.nulls().cloned(),
        )?;
        Ok(Arc::new(list))
    }
}

// Dựng MAP

/// Kiểu MAP kết quả và cách xử lý khoá trùng.
#[derive(Debug, Clone)]
struct Shape {
    entries: FieldRef,
    fields: Fields,
    sorted: bool,
    last_win: bool,
}

fn shape(call: &Call) -> Result<Shape> {
    // unit mang giá trị của spark.sql.mapKeyDedupPolicy
    let last_win = match call.unit.as_str() {
        "EXCEPTION" => false,
        "LAST_WIN" => true,
        _ => return Err(call.unsupported()),
    };
    match &call.data_type {
        DataType::Map(entries, sorted) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => Ok(Shape {
                entries: Arc::clone(entries),
                fields: fields.clone(),
                sorted: *sorted,
                last_win,
            }),
            _ => Err(call.unsupported()),
        },
        _ => Err(call.unsupported()),
    }
}

/// Một phần tử trong các mảng nguồn: số thứ tự mảng và vị trí trong mảng.
type Pick = (usize, usize);

/// Dựng cột MAP từ các cặp do `fill` đưa ra. `keep_raw` theo cách `from` của Spark giữ khoá.
fn assemble(
    shape: &Shape,
    mut keys: Vec<ArrayRef>,
    values: Vec<ArrayRef>,
    rows: usize,
    nulls: Option<&NullBuffer>,
    keep_raw: bool,
    mut fill: impl FnMut(usize, &mut Vec<(Pick, Pick)>) -> std::result::Result<bool, KernelError>,
) -> std::result::Result<ArrayRef, KernelError> {
    let key_type = shape.fields[0].data_type();
    let encoder = KeyEncoder::new(key_type)?;
    let encoded = keys
        .iter()
        .map(|array| encoder.encode(array))
        .collect::<Result<Vec<_>>>()?;
    let sources = keys.len();
    // Chỉ khoá FLOAT, DOUBLE ở tầng ngoài cùng được chuẩn hoá -0.0 và NaN
    let floating = matches!(key_type, DataType::Float32 | DataType::Float64);
    if floating {
        // Các mảng đã chuẩn hoá đứng sau các mảng gốc
        for i in 0..sources {
            let normalized = normalize_floats(&keys[i])?;
            keys.push(normalized);
        }
    }

    let mut key_picks: Vec<Pick> = Vec::new();
    let mut value_picks: Vec<Pick> = Vec::new();
    let mut lengths = Vec::with_capacity(rows);
    let mut valid = Vec::with_capacity(rows);
    let mut pairs = Vec::new();
    let mut seen: HashMap<&[u8], usize> = HashMap::new();
    let mut bytes = 0u64;
    for row in 0..rows {
        pairs.clear();
        // Trả false nghĩa là dòng kết quả null
        let present = nulls.is_none_or(|n| n.is_valid(row)) && fill(row, &mut pairs)?;
        valid.push(present);
        let start = key_picks.len();
        let mut duplicated = false;
        // Xoá bảng băm lớn tốn theo sức chứa, nên bỏ hẳn khi dòng kế nhỏ hơn nhiều
        if seen.capacity() / 8 > pairs.len().max(8) {
            seen = HashMap::new();
        } else {
            seen.clear();
        }
        for &(key, value) in pairs.iter().filter(|_| present) {
            if keys[key.0].is_null(key.1) {
                return Err(KernelError::Row(row));
            }
            match seen.entry(encoded[key.0].row(key.1).data()) {
                Entry::Vacant(slot) => {
                    slot.insert(key_picks.len());
                    key_picks.push(key);
                    value_picks.push(value);
                }
                // LAST_WIN giữ vị trí của khoá đầu và giá trị cuối
                Entry::Occupied(slot) if shape.last_win => {
                    value_picks[*slot.get()] = value;
                    duplicated = true;
                }
                Entry::Occupied(_) => return Err(KernelError::Row(row)),
            }
        }
        if floating && (duplicated || !keep_raw) {
            for pick in &mut key_picks[start..] {
                pick.0 += sources;
            }
        }
        for (key, value) in key_picks[start..].iter().zip(&value_picks[start..]) {
            let size = range_bytes(keys[key.0].as_ref(), key.1, 1).saturating_add(range_bytes(
                values[value.0].as_ref(),
                value.1,
                1,
            ));
            bytes = bytes.saturating_add(size as u64);
        }
        check_result(key_picks.len() as u64, bytes)?;
        lengths.push(key_picks.len() - start);
    }

    let keys: Vec<&dyn Array> = keys.iter().map(|a| a.as_ref()).collect();
    let values: Vec<&dyn Array> = values.iter().map(|a| a.as_ref()).collect();
    let columns = vec![
        interleave(&keys, &key_picks)?,
        interleave(&values, &value_picks)?,
    ];
    let entries = StructArray::try_new(shape.fields.clone(), columns, None)?;
    let map = MapArray::try_new(
        Arc::clone(&shape.entries),
        OffsetBuffer::from_lengths(lengths),
        entries,
        Some(NullBuffer::from(valid)),
        shape.sorted,
    )?;
    Ok(Arc::new(map))
}

// map(k1, v1, ...)

fn create_map(call: Call) -> Result<ExprRef> {
    let shape = shape(&call)?;
    let types = call.arg_types();
    let valid = !types.is_empty()
        && types.len().is_multiple_of(2)
        && types
            .chunks(2)
            .all(|kv| kv[0] == shape.fields[0].data_type() && kv[1] == shape.fields[1].data_type());
    if !valid {
        return Err(call.unsupported());
    }
    Ok(Arc::new(CreateMapExpr {
        id: call.id,
        data_type: call.data_type,
        shape,
        args: call.args,
        keep_raw: call.count == 0,
    }))
}

#[derive(Debug)]
struct CreateMapExpr {
    id: u32,
    data_type: DataType,
    shape: Shape,
    args: Vec<ExprRef>,
    /// Mã sinh giữ khoá gốc khi không có khoá trùng, bản thông dịch luôn trả khoá đã chuẩn hoá.
    keep_raw: bool,
}

impl SparkExpr for CreateMapExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        true
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        // Mã Spark sinh ra tính mọi khoá trước rồi mới tới mọi giá trị
        let evaluate = |first: usize| {
            let args = self.args.iter().skip(first).step_by(2);
            args.map(|arg| evaluate_once(arg, batch))
                .collect::<Result<Vec<_>>>()
        };
        let keys = evaluate(0)?;
        let values = evaluate(1)?;
        let at = |constant: bool, row: usize| if constant { 0 } else { row };
        let arrays = |parts: &[(ArrayRef, bool)]| {
            parts
                .iter()
                .map(|(array, _)| Arc::clone(array))
                .collect::<Vec<_>>()
        };
        let result = assemble(
            &self.shape,
            arrays(&keys),
            arrays(&values),
            batch.num_rows(),
            None,
            self.keep_raw,
            |row, pairs| {
                pairs.extend(
                    keys.iter()
                        .zip(&values)
                        .enumerate()
                        .map(|(i, (k, v))| ((i, at(k.1, row)), (i, at(v.1, row)))),
                );
                Ok(true)
            },
        );
        result.map_err(|error| match error {
            KernelError::Row(row) => {
                let operands: Vec<(&ArrayRef, usize)> = keys
                    .iter()
                    .zip(&values)
                    .flat_map(|(k, v)| [(&k.0, at(k.1, row)), (&v.0, at(v.1, row))])
                    .collect();
                row_error(self.id, row, &operands)
            }
            other => other.unexpected("hàm MAP"),
        })
    }
}

// map_from_arrays, map_from_entries, map_concat, str_to_map

#[derive(Debug)]
enum Source {
    Arrays,
    Entries,
    Concat,
    /// Hai chuỗi ngăn cách là chữ thường, không phải biểu thức chính quy.
    Text {
        pair: Vec<u8>,
        key_value: Vec<u8>,
    },
}

#[derive(Debug)]
struct MapKernel {
    shape: Shape,
    source: Source,
}

fn delimiter(call: &Call, index: usize) -> Result<Vec<u8>> {
    let constant = call.constants.get(index);
    match constant.and_then(|c| c.as_ref()?.value.as_ref()) {
        Some(Value::Bytes(bytes)) if !bytes.is_empty() => Ok(bytes.clone()),
        _ => Err(call.unsupported()),
    }
}

fn builder(call: Call) -> Result<ExprRef> {
    let shape = shape(&call)?;
    let key = shape.fields[0].data_type();
    let value = shape.fields[1].data_type();
    let types = call.arg_types();
    let source = match (call.function, types.as_slice()) {
        (Function::MapFromArrays, [keys, values])
            if element(keys) == Some(key) && element(values) == Some(value) =>
        {
            Source::Arrays
        }
        (Function::MapFromEntries, [entries])
            if element(entries).and_then(pair) == Some((key, value)) =>
        {
            Source::Entries
        }
        (Function::MapConcat, [_, ..]) if types.iter().all(|t| **t == call.data_type) => {
            Source::Concat
        }
        (Function::StringToMap, [DataType::Binary, DataType::Binary, DataType::Binary])
            if *key == DataType::Binary && *value == DataType::Binary =>
        {
            Source::Text {
                pair: delimiter(&call, 1)?,
                key_value: delimiter(&call, 2)?,
            }
        }
        _ => return Err(call.unsupported()),
    };
    Ok(call.null_intolerant(true, MapKernel { shape, source }))
}

/// Phần tử mà các dòng của mảng trỏ tới, cùng vị trí đầu của phần đó.
fn window(list: &ListArray) -> (ArrayRef, usize) {
    let offsets = list.value_offsets();
    let first = offsets[0] as usize;
    let last = offsets[list.len()] as usize;
    (list.values().slice(first, last - first), first)
}

/// Vị trí các phần tử của một dòng, tính trong phần đã cắt bắt đầu từ `first`.
fn span(offsets: &[i32], row: usize, first: usize) -> Range<usize> {
    offsets[row] as usize - first..offsets[row + 1] as usize - first
}

impl Kernel for MapKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        match (&self.source, args) {
            (Source::Arrays, [keys, values]) => self.pair_arrays(keys, values, nulls),
            (Source::Entries, [entries]) => self.read_entries(entries, nulls),
            (Source::Concat, maps) => self.concat(maps, nulls),
            (Source::Text { pair, key_value }, [text, _, _]) => {
                self.split_text(text, pair, key_value, nulls)
            }
            _ => Err(EngineError::internal("hàm dựng MAP sai số đối số").into()),
        }
    }
}

impl MapKernel {
    fn pair_arrays(
        &self,
        keys: &ArrayRef,
        values: &ArrayRef,
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let keys = keys.as_list::<i32>();
        let values = values.as_list::<i32>();
        let (key_elements, key_first) = window(keys);
        let (value_elements, value_first) = window(values);
        assemble(
            &self.shape,
            vec![key_elements],
            vec![value_elements],
            keys.len(),
            nulls,
            true,
            |row, pairs| {
                let k = span(keys.value_offsets(), row, key_first);
                let v = span(values.value_offsets(), row, value_first);
                if k.len() != v.len() {
                    return Err(KernelError::Row(row));
                }
                pairs.extend(k.zip(v).map(|(k, v)| ((0, k), (0, v))));
                Ok(true)
            },
        )
    }

    fn read_entries(
        &self,
        input: &ArrayRef,
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let list = input.as_list::<i32>();
        let (elements, first) = window(list);
        let entries = elements.as_struct();
        assemble(
            &self.shape,
            vec![Arc::clone(entries.column(0))],
            vec![Arc::clone(entries.column(1))],
            list.len(),
            nulls,
            false,
            |row, pairs| {
                let range = span(list.value_offsets(), row, first);
                // Một phần tử null làm cả MAP null, kể cả khi có khoá trùng đứng trước
                if range.clone().any(|i| entries.is_null(i)) {
                    return Ok(false);
                }
                pairs.extend(range.map(|i| ((0, i), (0, i))));
                Ok(true)
            },
        )
    }

    fn concat(
        &self,
        inputs: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let maps: Vec<&MapArray> = inputs.iter().map(|a| a.as_map()).collect();
        let mut keys = Vec::with_capacity(maps.len());
        let mut values = Vec::with_capacity(maps.len());
        let mut firsts = Vec::with_capacity(maps.len());
        for map in &maps {
            let offsets = map.value_offsets();
            let first = offsets[0] as usize;
            let length = offsets[map.len()] as usize - first;
            keys.push(map.keys().slice(first, length));
            values.push(map.values().slice(first, length));
            firsts.push(first);
        }
        let rows = maps.first().map_or(0, |m| m.len());
        assemble(
            &self.shape,
            keys,
            values,
            rows,
            nulls,
            false,
            |row, pairs| {
                for (source, (map, &first)) in maps.iter().zip(&firsts).enumerate() {
                    let range = span(map.value_offsets(), row, first);
                    pairs.extend(range.map(|i| ((source, i), (source, i))));
                }
                Ok(true)
            },
        )
    }

    fn split_text(
        &self,
        text: &ArrayRef,
        pair: &[u8],
        key_value: &[u8],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let text = text.as_binary::<i32>();
        let rows = text.len();
        let present = |row: usize| nulls.is_none_or(|n| n.is_valid(row));
        // Đếm số cặp trước khi cấp phát
        let mut count = 0u64;
        let mut bytes = 0u64;
        for row in (0..rows).filter(|&row| present(row)) {
            count += split(text.value(row), pair).count() as u64;
            bytes += text.value(row).len() as u64;
            check_result(count, bytes.saturating_add(count.saturating_mul(8)))?;
        }
        let mut keys = BinaryBuilder::new();
        let mut values = BinaryBuilder::new();
        let mut ranges = Vec::with_capacity(rows);
        let mut end = 0;
        for row in 0..rows {
            let start = end;
            if present(row) {
                for piece in split(text.value(row), pair) {
                    match find(piece, key_value) {
                        Some(at) => {
                            keys.append_value(&piece[..at]);
                            values.append_value(&piece[at + key_value.len()..]);
                        }
                        None => {
                            keys.append_value(piece);
                            values.append_null();
                        }
                    }
                    end += 1;
                }
            }
            ranges.push(start..end);
        }
        assemble(
            &self.shape,
            vec![Arc::new(keys.finish())],
            vec![Arc::new(values.finish())],
            rows,
            nulls,
            false,
            |row, pairs| {
                pairs.extend(ranges[row].clone().map(|i| ((0, i), (0, i))));
                Ok(true)
            },
        )
    }
}

/// Vị trí khớp đầu tiên của `needle` khác rỗng.
fn find(text: &[u8], needle: &[u8]) -> Option<usize> {
    text.windows(needle.len()).position(|w| w == needle)
}

/// Như `String.split` với giới hạn -1 và chuỗi ngăn cách chữ thường, giữ cả phần rỗng cuối.
fn split<'a>(text: &'a [u8], delimiter: &'a [u8]) -> impl Iterator<Item = &'a [u8]> {
    let mut rest = Some(text);
    std::iter::from_fn(move || {
        let current = rest?;
        match find(current, delimiter) {
            Some(at) => {
                rest = Some(&current[at + delimiter.len()..]);
                Some(&current[..at])
            }
            None => {
                rest = None;
                Some(current)
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, Float64Array, Int32Array};
    use arrow::datatypes::{Float64Type, Int32Type};

    use super::super::access::testing::*;
    use super::*;
    use crate::expr::logic::testing::{batch, col, ints};
    use crate::proto;
    use crate::types::{list_type, map_type, struct_type};

    fn run(
        function: Function,
        to: DataType,
        policy: &str,
        columns: Vec<ArrayRef>,
    ) -> Result<ArrayRef> {
        let args = columns
            .iter()
            .enumerate()
            .map(|(i, c)| col(i, c.data_type().clone()))
            .collect();
        let mut node = call(function, to, args);
        node.unit = policy.to_string();
        compile(node)?.evaluate(&batch(columns))
    }

    fn int_map() -> DataType {
        map_type(DataType::Int32, DataType::Int32)
    }

    fn error_row(result: Result<ArrayRef>) -> usize {
        match result {
            Err(EngineError::Row(e)) => e.row,
            other => panic!("cần lỗi theo dòng, nhận {other:?}"),
        }
    }

    fn assert_maps(actual: &ArrayRef, expected: &[Pairs]) {
        assert_eq!(actual.as_ref(), int_maps(expected).as_ref());
    }

    fn some(values: &[i32]) -> Ints {
        Some(values.iter().map(|&v| Some(v)).collect())
    }

    #[test]
    fn tach_khoa_gia_tri_va_cap() {
        let maps = int_maps(&[
            Some(vec![(0, None)]),
            Some(vec![(1, Some(10)), (2, None)]),
            None,
            Some(vec![]),
        ]);
        let input = batch(vec![maps.clone()]).slice(1, 3);
        let part = |function, to: DataType| {
            let args = vec![col(0, maps.data_type().clone())];
            compile(call(function, to, args)).unwrap()
        };
        let to = list_type(DataType::Int32);
        let keys = part(Function::MapKeys, to.clone())
            .evaluate(&input)
            .unwrap();
        let expected = int_lists(&[some(&[1, 2]), None, some(&[])]);
        assert_eq!(keys.as_ref(), expected.as_ref());
        let values = part(Function::MapValues, to).evaluate(&input).unwrap();
        let expected = int_lists(&[Some(vec![Some(10), None]), None, some(&[])]);
        assert_eq!(values.as_ref(), expected.as_ref());

        let entry = struct_type(vec![DataType::Int32, DataType::Int32]);
        let entries = part(Function::MapEntries, list_type(entry));
        let result = entries.evaluate(&input).unwrap();
        let first = result.as_list::<i32>().value(0);
        let keys = first.as_struct().column(0).as_primitive::<Int32Type>();
        assert_eq!(keys.value(1), 2);
        assert!(result.is_null(1));
        assert_eq!(entries.evaluate(&input.slice(0, 0)).unwrap().len(), 0);
    }

    #[test]
    fn tao_map_tu_cac_cap_va_khoa_trung() {
        let columns = vec![
            ints(&[Some(1), Some(2)]),
            ints(&[Some(10), None]),
            ints(&[Some(3), Some(2)]),
            ints(&[Some(30), Some(40)]),
        ];
        let run_policy = |policy| run(Function::CreateMap, int_map(), policy, columns.clone());
        assert_eq!(error_row(run_policy("EXCEPTION")), 1);
        let expected = [
            Some(vec![(1, Some(10)), (3, Some(30))]),
            Some(vec![(2, Some(40))]),
        ];
        assert_maps(&run_policy("LAST_WIN").unwrap(), &expected);
    }

    #[test]
    fn khoa_null_la_loi() {
        let columns = vec![ints(&[Some(1), None]), ints(&[None, Some(2)])];
        let result = run(Function::CreateMap, int_map(), "LAST_WIN", columns);
        assert_eq!(error_row(result), 1);
    }

    #[test]
    fn khoa_so_thuc_chi_chuan_hoa_khi_co_trung() {
        let to = map_type(DataType::Float64, DataType::Int32);
        let doubles = |v: &[f64]| -> ArrayRef { Arc::new(Float64Array::from(v.to_vec())) };
        let columns = vec![
            doubles(&[-0.0, -0.0]),
            ints(&[Some(1), Some(1)]),
            doubles(&[1.0, 0.0]),
            ints(&[Some(2), Some(2)]),
        ];
        let result = run(Function::CreateMap, to, "LAST_WIN", columns).unwrap();
        let map = result.as_map();
        let keys = map.keys().as_primitive::<Float64Type>();
        assert_eq!(map.value_offsets(), &[0, 2, 3]);
        assert_eq!(keys.value(0).to_bits(), (-0.0f64).to_bits());
        assert_eq!(keys.value(2).to_bits(), 0.0f64.to_bits());
    }

    #[test]
    fn ban_thong_dich_luon_chuan_hoa_khoa_so_thuc() {
        let keys: ArrayRef = Arc::new(Float64Array::from(vec![-0.0, 1.5]));
        let args = vec![col(0, DataType::Float64), col(1, DataType::Int32)];
        for (count, expected) in [(0, -0.0_f64), (1, 0.0)] {
            let to = map_type(DataType::Float64, DataType::Int32);
            let mut node = call(Function::CreateMap, to, args.clone());
            node.unit = "EXCEPTION".to_string();
            node.count = count;
            let input = batch(vec![Arc::clone(&keys), ints(&[Some(1), Some(2)])]);
            let result = compile(node).unwrap().evaluate(&input).unwrap();
            let keys = result.as_map().keys().as_primitive::<Float64Type>().clone();
            assert_eq!(keys.value(0).to_bits(), expected.to_bits());
            assert_eq!(keys.value(1), 1.5);
        }
    }

    #[test]
    fn map_tu_hai_mang() {
        let keys = int_lists(&[some(&[9]), some(&[1, 2]), None, some(&[])]);
        let values = int_lists(&[some(&[9]), some(&[3, 4]), some(&[1]), some(&[])]);
        let columns = vec![keys.slice(1, 3), values.slice(1, 3)];
        let result = run(Function::MapFromArrays, int_map(), "EXCEPTION", columns).unwrap();
        let expected = [Some(vec![(1, Some(3)), (2, Some(4))]), None, Some(vec![])];
        assert_maps(&result, &expected);

        for (keys, values) in [
            (some(&[1, 2]), some(&[1])),
            (some(&[1, 1]), some(&[1, 2])),
            (Some(vec![None]), some(&[1])),
        ] {
            let columns = vec![int_lists(&[keys]), int_lists(&[values])];
            let result = run(Function::MapFromArrays, int_map(), "EXCEPTION", columns);
            assert_eq!(error_row(result), 0);
        }
    }

    #[test]
    fn map_tu_cac_phan_tu_struct() {
        let entry = struct_type(vec![DataType::Int32, DataType::Int32]);
        let DataType::Struct(fields) = &entry else {
            unreachable!()
        };
        let elements = StructArray::try_new(
            fields.clone(),
            vec![
                ints(&[Some(1), Some(1), None, Some(2)]),
                ints(&[Some(5), Some(6), None, None]),
            ],
            Some(NullBuffer::from(vec![true, true, false, true])),
        );
        let DataType::List(field) = list_type(entry.clone()) else {
            unreachable!()
        };
        let list = ListArray::try_new(
            field,
            OffsetBuffer::from_lengths([3, 1, 0]),
            Arc::new(elements.unwrap()),
            None,
        );
        let list: ArrayRef = Arc::new(list.unwrap());
        // Dòng đầu có khoá trùng nhưng cũng có phần tử null nên kết quả là null
        let result = run(Function::MapFromEntries, int_map(), "EXCEPTION", vec![list]);
        let expected = [None, Some(vec![(2, None)]), Some(vec![])];
        assert_maps(&result.unwrap(), &expected);
    }

    #[test]
    fn noi_nhieu_map() {
        let first = int_maps(&[Some(vec![(1, Some(1))]), None, Some(vec![])]);
        let second = int_maps(&[
            Some(vec![(2, Some(2)), (1, Some(3))]),
            Some(vec![]),
            Some(vec![]),
        ]);
        let columns = vec![first, second];
        let run_policy = |policy| run(Function::MapConcat, int_map(), policy, columns.clone());
        assert_eq!(error_row(run_policy("EXCEPTION")), 0);
        let expected = [Some(vec![(1, Some(3)), (2, Some(2))]), None, Some(vec![])];
        assert_maps(&run_policy("LAST_WIN").unwrap(), &expected);
    }

    fn text_map(text: &[Option<&[u8]>], policy: &str) -> Result<ArrayRef> {
        let text: ArrayRef = Arc::new(BinaryArray::from(text.to_vec()));
        let rows = text.len();
        let constant = |value: &[u8]| -> ArrayRef {
            Arc::new(BinaryArray::from_iter_values(vec![value; rows]))
        };
        let columns = vec![text, constant(b","), constant(b"::")];
        let args = (0..3).map(|i| col(i, DataType::Binary)).collect();
        let to = map_type(DataType::Binary, DataType::Binary);
        let mut node = call(Function::StringToMap, to, args);
        node.unit = policy.to_string();
        let literal = |value: &[u8]| {
            Some(proto::Literal {
                value: Some(Value::Bytes(value.to_vec())),
            })
        };
        node.constants = vec![None, literal(b","), literal(b"::")];
        compile(node)?.evaluate(&batch(columns))
    }

    #[test]
    fn tach_chuoi_thanh_map() {
        let input: [Option<&[u8]>; 3] = [Some(b"a::1::2,\xff"), None, Some(b"")];
        let result = text_map(&input, "EXCEPTION").unwrap();
        let map = result.as_map();
        assert_eq!(map.value_offsets(), &[0, 2, 2, 3]);
        assert!(map.is_null(1));
        let keys = BinaryArray::from(vec![&b"a"[..], b"\xff", b""]);
        assert_eq!(map.keys().as_binary::<i32>(), &keys);
        let values = BinaryArray::from(vec![Some(&b"1::2"[..]), None, None]);
        assert_eq!(map.values().as_binary::<i32>(), &values);
        // Hai phần rỗng ở cuối là hai khoá trùng nhau
        assert_eq!(error_row(text_map(&[Some(b"a,,")], "EXCEPTION")), 0);
    }

    #[test]
    fn chinh_sach_la_hoac_kieu_sai_bi_tu_choi() {
        let columns = vec![ints(&[Some(1)]), ints(&[Some(1)])];
        assert!(run(Function::CreateMap, int_map(), "", columns.clone()).is_err());
        assert!(run(Function::MapFromArrays, int_map(), "LAST_WIN", columns).is_err());
        let empty: ArrayRef = Arc::new(Int32Array::from(Vec::<i32>::new()));
        let columns = vec![empty.clone(), empty];
        let result = run(Function::CreateMap, int_map(), "LAST_WIN", columns).unwrap();
        assert_eq!(result.len(), 0);
    }
}
