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

//! Dựng ARRAY và STRUCT, lấy phần tử ra khỏi ARRAY, MAP, STRUCT và đếm phần tử.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int32Array, ListArray, RecordBatch, StructArray,
    UInt32Array,
};
use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer};
use arrow::compute::{interleave, nullif, take};
use arrow::datatypes::{DataType, FieldRef, Fields, Int16Type, Int32Type, Int64Type, Int8Type};

use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result, RowError};
use crate::expr::keys::KeyEncoder;
use crate::expr::{evaluate_where, ExprRef, SparkExpr};
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;
use crate::types::{literal_at, range_bytes, MAX_RESULT_BYTES};

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let ansi = match call.mode {
        EvalMode::Ansi => true,
        EvalMode::Legacy => false,
        _ => return Err(call.unsupported()),
    };
    match call.function {
        Function::CreateArray => create_array(call),
        Function::CreateNamedStruct => create_struct(call),
        Function::GetStructField => struct_field(call),
        Function::GetArrayStructFields => array_struct_fields(call),
        Function::GetArrayItem | Function::ElementAt | Function::GetMapValue => lookup(call, ansi),
        Function::Size => size(call),
        _ => Err(call.unsupported()),
    }
}

/// Kết quả quá nhiều phần tử hoặc byte thì batch phải cắt nhỏ, kiểm tra trước khi cấp phát.
pub(super) fn check_result(entries: u64, bytes: u64) -> Result<()> {
    if entries > i32::MAX as u64 || bytes > MAX_RESULT_BYTES as u64 {
        return Err(EngineError::BatchTooLarge);
    }
    Ok(())
}

/// Lỗi tại `row` khi mỗi toán hạng đọc ở một vị trí riêng, vì mảng hằng chỉ có một dòng.
pub(super) fn row_error(id: u32, row: usize, operands: &[(&ArrayRef, usize)]) -> EngineError {
    let operands = operands
        .iter()
        .map(|(array, at)| literal_at(array, *at))
        .collect::<Result<Vec<_>>>();
    match operands {
        Ok(operands) => EngineError::Row(RowError {
            row,
            expression_id: id,
            operands,
        }),
        Err(e) => e,
    }
}

/// Lấy các phần tử theo vị trí, vị trí trống cho null.
fn take_checked(values: &ArrayRef, picks: Vec<Option<u32>>) -> Result<ArrayRef> {
    let bytes = picks.iter().flatten().fold(0u64, |sum, &i| {
        sum.saturating_add(range_bytes(values.as_ref(), i as usize, 1) as u64)
    });
    check_result(picks.len() as u64, bytes)?;
    Ok(take(values.as_ref(), &UInt32Array::from(picks), None)?)
}

/// Mảng một dòng nếu là hằng lồng nhau, ngược lại là cả cột. Giá trị sau cho biết có phải hằng.
pub(super) fn evaluate_once(expr: &ExprRef, batch: &RecordBatch) -> Result<(ArrayRef, bool)> {
    match expr.constant() {
        Some(row) => Ok((Arc::clone(row), true)),
        None => Ok((expr.evaluate(batch)?, false)),
    }
}

// Dựng ARRAY và STRUCT

fn create_array(call: Call) -> Result<ExprRef> {
    let field = match &call.data_type {
        DataType::List(field)
            if !call.args.is_empty()
                && call.args.iter().all(|a| a.data_type() == field.data_type()) =>
        {
            Arc::clone(field)
        }
        _ => return Err(call.unsupported()),
    };
    Ok(Arc::new(CreateArrayExpr {
        data_type: call.data_type,
        field,
        args: call.args,
    }))
}

#[derive(Debug)]
struct CreateArrayExpr {
    data_type: DataType,
    field: FieldRef,
    args: Vec<ExprRef>,
}

impl SparkExpr for CreateArrayExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.args.iter().any(|arg| arg.can_raise())
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let rows = batch.num_rows();
        // Spark tính mọi phần tử ở mọi dòng
        let parts = self
            .args
            .iter()
            .map(|arg| evaluate_once(arg, batch))
            .collect::<Result<Vec<_>>>()?;
        let bytes = parts.iter().fold(0u64, |sum, (array, constant)| {
            let bytes = if *constant {
                (range_bytes(array.as_ref(), 0, 1) as u64).saturating_mul(rows as u64)
            } else {
                range_bytes(array.as_ref(), 0, rows) as u64
            };
            sum.saturating_add(bytes)
        });
        check_result((rows as u64).saturating_mul(parts.len() as u64), bytes)?;
        let picks: Vec<(usize, usize)> = (0..rows)
            .flat_map(|row| {
                let parts = parts.iter().enumerate();
                parts.map(move |(i, (_, constant))| (i, if *constant { 0 } else { row }))
            })
            .collect();
        let sources: Vec<&dyn Array> = parts.iter().map(|(array, _)| array.as_ref()).collect();
        let values = interleave(&sources, &picks)?;
        let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(parts.len(), rows));
        let list = ListArray::try_new(Arc::clone(&self.field), offsets, values, None)?;
        Ok(Arc::new(list))
    }
}

fn create_struct(call: Call) -> Result<ExprRef> {
    let fields = match &call.data_type {
        DataType::Struct(fields)
            if !call.args.is_empty()
                && fields.len() == call.args.len()
                && fields
                    .iter()
                    .zip(&call.args)
                    .all(|(f, a)| f.data_type() == a.data_type()) =>
        {
            fields.clone()
        }
        _ => return Err(call.unsupported()),
    };
    Ok(Arc::new(CreateStructExpr {
        data_type: call.data_type,
        fields,
        args: call.args,
    }))
}

#[derive(Debug)]
struct CreateStructExpr {
    data_type: DataType,
    fields: Fields,
    args: Vec<ExprRef>,
}

impl SparkExpr for CreateStructExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.args.iter().any(|arg| arg.can_raise())
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let columns = self
            .args
            .iter()
            .map(|arg| arg.evaluate(batch))
            .collect::<Result<Vec<_>>>()?;
        let array = StructArray::try_new(self.fields.clone(), columns, None)?;
        Ok(Arc::new(array))
    }
}

// Lấy trường

fn struct_field(call: Call) -> Result<ExprRef> {
    let ordinal = usize::try_from(call.index).map_err(EngineError::internal)?;
    let matches = match call.arg_types().as_slice() {
        [DataType::Struct(fields)] => fields
            .get(ordinal)
            .is_some_and(|f| f.data_type() == &call.data_type),
        _ => false,
    };
    if !matches {
        return Err(call.unsupported());
    }
    Ok(call.null_intolerant(false, FieldKernel { ordinal }))
}

#[derive(Debug)]
struct FieldKernel {
    ordinal: usize,
}

impl Kernel for FieldKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        _nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        // Mặt nạ null của cha được hàm bao ngoài áp lên cột con
        let [input] = args else {
            return Err(EngineError::internal("lấy trường cần một đối số").into());
        };
        Ok(Arc::clone(input.as_struct().column(self.ordinal)))
    }
}

fn array_struct_fields(call: Call) -> Result<ExprRef> {
    let ordinal = usize::try_from(call.index).map_err(EngineError::internal)?;
    let field = match (call.arg_types().as_slice(), &call.data_type) {
        ([DataType::List(element)], DataType::List(result)) => match element.data_type() {
            DataType::Struct(fields)
                if fields
                    .get(ordinal)
                    .is_some_and(|f| f.data_type() == result.data_type()) =>
            {
                Arc::clone(result)
            }
            _ => return Err(call.unsupported()),
        },
        _ => return Err(call.unsupported()),
    };
    Ok(call.null_intolerant(false, ArrayFieldKernel { ordinal, field }))
}

#[derive(Debug)]
struct ArrayFieldKernel {
    ordinal: usize,
    field: FieldRef,
}

impl Kernel for ArrayFieldKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        _nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let [input] = args else {
            return Err(EngineError::internal("lấy trường cần một đối số").into());
        };
        let list = input.as_list::<i32>();
        let offsets = list.value_offsets();
        let first = offsets[0] as usize;
        let last = offsets[list.len()] as usize;
        let elements = list.values().slice(first, last - first);
        let elements = elements.as_struct();
        let mut column = Arc::clone(elements.column(self.ordinal));
        // Phần tử struct null thì trường cũng null
        if let Some(nulls) = elements.nulls().filter(|n| n.null_count() > 0) {
            column = nullif(&column, &BooleanArray::new(!nulls.inner(), None))?;
        }
        let lengths = offsets.windows(2).map(|w| (w[1] - w[0]) as usize);
        let result = ListArray::try_new(
            Arc::clone(&self.field),
            OffsetBuffer::from_lengths(lengths),
            column,
            list.nulls().cloned(),
        )?;
        Ok(Arc::new(result))
    }
}

// Lấy phần tử

#[derive(Debug, Clone, Copy)]
enum Lookup {
    /// `array[i]`, đếm từ 0.
    Item { ansi: bool },
    /// `element_at(array, i)`, đếm từ 1, số âm đếm từ cuối.
    ElementAt { ansi: bool },
    /// `map[key]` và `element_at(map, key)`, không bao giờ báo lỗi.
    MapValue,
}

fn lookup(call: Call, ansi: bool) -> Result<ExprRef> {
    let types = call.arg_types();
    let kind = match (call.function, types.as_slice()) {
        (Function::GetArrayItem, [DataType::List(element), index])
            if element.data_type() == &call.data_type
                && matches!(
                    index,
                    DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                ) =>
        {
            Lookup::Item { ansi }
        }
        (Function::ElementAt, [DataType::List(element), DataType::Int32])
            if element.data_type() == &call.data_type =>
        {
            Lookup::ElementAt { ansi }
        }
        (Function::GetMapValue, [DataType::Map(entries, _), key]) => match entries.data_type() {
            DataType::Struct(fields)
                if fields.len() == 2
                    && fields[0].data_type() == *key
                    && fields[1].data_type() == &call.data_type =>
            {
                Lookup::MapValue
            }
            _ => return Err(call.unsupported()),
        },
        _ => return Err(call.unsupported()),
    };
    let [left, right]: [ExprRef; 2] = call
        .args
        .try_into()
        .map_err(|_| EngineError::internal("lấy phần tử cần hai đối số"))?;
    let mut encoder = None;
    let mut constant_keys = None;
    if matches!(kind, Lookup::MapValue) {
        let keys = KeyEncoder::new(right.data_type())?;
        // Map hằng thì lập chỉ mục một lần, khoá trùng giữ vị trí đầu
        if let Some(map) = left.constant().filter(|row| row.is_valid(0)) {
            let map = map.as_map();
            let start = map.value_offsets()[0] as usize;
            let length = map.value_length(0) as usize;
            let encoded = keys.encode(&map.keys().slice(start, length))?;
            let mut index = HashMap::with_capacity(length);
            for i in 0..length {
                let key: Box<[u8]> = encoded.row(i).data().into();
                index.entry(key).or_insert(start + i);
            }
            constant_keys = Some(index);
        }
        encoder = Some(keys);
    }
    Ok(Arc::new(LookupExpr {
        id: call.id,
        kind,
        data_type: call.data_type,
        left,
        right,
        encoder,
        constant_keys,
    }))
}

#[derive(Debug)]
struct LookupExpr {
    id: u32,
    kind: Lookup,
    data_type: DataType,
    left: ExprRef,
    right: ExprRef,
    encoder: Option<KeyEncoder>,
    constant_keys: Option<HashMap<Box<[u8]>, usize>>,
}

fn integer_at(array: &ArrayRef, row: usize) -> i64 {
    match array.data_type() {
        DataType::Int8 => array.as_primitive::<Int8Type>().value(row).into(),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(row).into(),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(row).into(),
        _ => array.as_primitive::<Int64Type>().value(row),
    }
}

/// Vị trí đếm từ 0 trong mảng dài `length`. `Err` là dòng phải báo lỗi.
fn position(kind: Lookup, ordinal: i64, length: i64) -> std::result::Result<Option<i64>, ()> {
    match kind {
        Lookup::Item { ansi } => {
            // LEGACY cắt chỉ số về INT như Java trước khi xét phạm vi
            let index = if ansi {
                ordinal
            } else {
                i64::from(ordinal as i32)
            };
            match (0..length).contains(&index) {
                true => Ok(Some(index)),
                false if ansi => Err(()),
                false => Ok(None),
            }
        }
        Lookup::ElementAt { ansi } => {
            if (length as u64) < ordinal.unsigned_abs() {
                return if ansi { Err(()) } else { Ok(None) };
            }
            match ordinal {
                // Số 0 luôn là lỗi, kể cả khi tắt ANSI
                0 => Err(()),
                1.. => Ok(Some(ordinal - 1)),
                _ => Ok(Some(length + ordinal)),
            }
        }
        Lookup::MapValue => Ok(None),
    }
}

impl SparkExpr for LookupExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        let own = matches!(
            self.kind,
            Lookup::Item { ansi: true } | Lookup::ElementAt { .. }
        );
        own || self.left.can_raise() || self.right.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let rows = batch.num_rows();
        let (left, constant) = evaluate_once(&self.left, batch)?;
        let at = |row: usize| if constant { 0 } else { row };
        // Vế phải chỉ tính ở dòng có vế trái khác null
        let right = evaluate_where(self.right.as_ref(), batch, || {
            BooleanBuffer::collect_bool(rows, |row| left.is_valid(at(row)))
        })?;
        let usable = |row: usize| left.is_valid(at(row)) && right.is_valid(row);
        let mut picks: Vec<Option<u32>> = Vec::with_capacity(rows);

        if let Some(encoder) = &self.encoder {
            let map = left.as_map();
            let needles = encoder.encode(&right)?;
            if let Some(index) = &self.constant_keys {
                picks.extend((0..rows).map(|row| {
                    let found = usable(row).then(|| index.get(needles.row(row).data()));
                    found.flatten().map(|&i| i as u32)
                }));
            } else {
                let offsets = map.value_offsets();
                let first = offsets[0] as usize;
                let last = offsets[map.len()] as usize;
                let keys = encoder.encode(&map.keys().slice(first, last - first))?;
                picks.extend((0..rows).map(|row| {
                    if !usable(row) {
                        return None;
                    }
                    let needle = needles.row(row);
                    let mut range = offsets[at(row)] as usize..offsets[at(row) + 1] as usize;
                    range
                        .find(|&i| keys.row(i - first).data() == needle.data())
                        .map(|i| i as u32)
                }));
            }
            return take_checked(map.values(), picks);
        }

        let list = left.as_list::<i32>();
        for row in 0..rows {
            if !usable(row) {
                picks.push(None);
                continue;
            }
            let start = i64::from(list.value_offsets()[at(row)]);
            let length = i64::from(list.value_length(at(row)));
            match position(self.kind, integer_at(&right, row), length) {
                Ok(found) => picks.push(found.map(|p| (start + p) as u32)),
                Err(()) => {
                    let operands = [(&left, at(row)), (&right, row)];
                    return Err(row_error(self.id, row, &operands));
                }
            }
        }
        take_checked(list.values(), picks)
    }
}

// Đếm phần tử

fn size(call: Call) -> Result<ExprRef> {
    let valid = matches!(
        call.arg_types().as_slice(),
        [DataType::List(_) | DataType::Map(_, _)]
    );
    if !valid || call.data_type != DataType::Int32 {
        return Err(call.unsupported());
    }
    let [input]: [ExprRef; 1] = call
        .args
        .try_into()
        .map_err(|_| EngineError::internal("size cần một đối số"))?;
    Ok(Arc::new(SizeExpr {
        // count bằng 1 là spark.sql.legacy.sizeOfNull
        legacy: call.count == 1,
        data_type: call.data_type,
        input,
    }))
}

#[derive(Debug)]
struct SizeExpr {
    legacy: bool,
    data_type: DataType,
    input: ExprRef,
}

impl SparkExpr for SizeExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.input.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let (input, constant) = evaluate_once(&self.input, batch)?;
        let result: Int32Array = (0..batch.num_rows())
            .map(|row| {
                let at = if constant { 0 } else { row };
                if input.is_null(at) {
                    return self.legacy.then_some(-1);
                }
                Some(match input.data_type() {
                    DataType::Map(_, _) => input.as_map().value_length(at),
                    _ => input.as_list::<i32>().value_length(at),
                })
            })
            .collect();
        Ok(Arc::new(result))
    }
}

/// Dùng chung cho test của file này và `map.rs`.
#[cfg(test)]
pub(super) mod testing {
    use arrow::array::{Int32Array, MapArray};
    use arrow::datatypes::Field;

    use super::*;
    use crate::proto;
    use crate::types::{list_type, map_type, repeat};

    /// Hằng lồng nhau như biểu thức hằng thật.
    #[derive(Debug)]
    pub struct Constant(pub ArrayRef);

    impl SparkExpr for Constant {
        fn data_type(&self) -> &DataType {
            self.0.data_type()
        }

        fn can_raise(&self) -> bool {
            false
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            repeat(&self.0, batch.num_rows())
        }

        fn constant(&self) -> Option<&ArrayRef> {
            Some(&self.0)
        }
    }

    pub(in crate::expr::function) fn call(
        function: Function,
        data_type: DataType,
        args: Vec<ExprRef>,
    ) -> Call {
        Call {
            id: 1,
            data_type,
            function,
            mode: EvalMode::Legacy,
            constants: vec![None::<proto::Literal>; args.len()],
            args,
            escape: String::new(),
            zone: None,
            unit: String::new(),
            seed: 0,
            count: 0,
            pattern: String::new(),
            index: 0,
        }
    }

    pub type Ints = Option<Vec<Option<i32>>>;

    pub fn int_lists(rows: &[Ints]) -> ArrayRef {
        let values: Vec<Option<i32>> = rows.iter().flatten().flatten().copied().collect();
        let lengths = rows.iter().map(|r| r.as_ref().map_or(0, Vec::len));
        let nulls = NullBuffer::from(rows.iter().map(Option::is_some).collect::<Vec<_>>());
        let DataType::List(field) = list_type(DataType::Int32) else {
            unreachable!()
        };
        let list = ListArray::try_new(
            field,
            OffsetBuffer::from_lengths(lengths),
            Arc::new(Int32Array::from(values)),
            Some(nulls),
        );
        Arc::new(list.unwrap())
    }

    pub type Pairs = Option<Vec<(i32, Option<i32>)>>;

    pub fn int_maps(rows: &[Pairs]) -> ArrayRef {
        let pairs: Vec<(i32, Option<i32>)> = rows.iter().flatten().flatten().copied().collect();
        let lengths = rows.iter().map(|r| r.as_ref().map_or(0, Vec::len));
        let nulls = NullBuffer::from(rows.iter().map(Option::is_some).collect::<Vec<_>>());
        let DataType::Map(field, _) = map_type(DataType::Int32, DataType::Int32) else {
            unreachable!()
        };
        let DataType::Struct(fields) = field.data_type().clone() else {
            unreachable!()
        };
        let keys: ArrayRef = Arc::new(Int32Array::from_iter_values(pairs.iter().map(|p| p.0)));
        let values: ArrayRef = Arc::new(pairs.iter().map(|p| p.1).collect::<Int32Array>());
        let entries = StructArray::try_new(fields, vec![keys, values], None).unwrap();
        let offsets = OffsetBuffer::from_lengths(lengths);
        let map = MapArray::try_new(Arc::clone(&field), offsets, entries, Some(nulls), false);
        Arc::new(map.unwrap())
    }

    pub fn field_of(name: &str, data_type: DataType) -> Field {
        Field::new(name, data_type, true)
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, Float64Array};

    use super::testing::*;
    use super::*;
    use crate::expr::logic::testing::{batch, col, guarded, ints};
    use crate::types::{list_type, map_type, struct_type};

    fn int_values(array: &ArrayRef) -> Vec<Option<i32>> {
        array.as_primitive::<Int32Type>().iter().collect()
    }

    fn element(function: Function, mode: EvalMode, list: ArrayRef, index: ArrayRef) -> ExprRef {
        let args = vec![
            col(0, list.data_type().clone()),
            col(1, index.data_type().clone()),
        ];
        let mut node = call(function, DataType::Int32, args);
        node.mode = mode;
        compile(node).unwrap()
    }

    fn error_row(result: Result<ArrayRef>) -> usize {
        match result {
            Err(EngineError::Row(e)) => {
                assert_eq!(e.operands.len(), 2);
                e.row
            }
            other => panic!("cần lỗi theo dòng, nhận {other:?}"),
        }
    }

    #[test]
    fn dung_array_tu_cot_va_hang() {
        let constant = int_lists(&[Some(vec![Some(7)])]);
        let data_type = list_type(constant.data_type().clone());
        let args: Vec<ExprRef> = vec![
            col(0, list_type(DataType::Int32)),
            Arc::new(Constant(constant)),
        ];
        let expr = compile(call(Function::CreateArray, data_type, args)).unwrap();
        let column = int_lists(&[Some(vec![Some(1)]), None, Some(vec![])]);
        let input = batch(vec![column]).slice(1, 2);
        let result = expr.evaluate(&input).unwrap();
        let list = result.as_list::<i32>();
        assert_eq!((list.len(), list.null_count()), (2, 0));
        let first = list.value(0);
        assert!(first.as_list::<i32>().is_null(0));
        assert_eq!(first.as_list::<i32>().value_length(1), 1);
        assert_eq!(expr.evaluate(&input.slice(0, 0)).unwrap().len(), 0);
    }

    #[test]
    fn dung_struct_va_lay_truong_theo_null_cua_cha() {
        let data_type = struct_type(vec![DataType::Int32]);
        let args = vec![col(0, DataType::Int32)];
        let create = compile(call(Function::CreateNamedStruct, data_type.clone(), args)).unwrap();
        let input = batch(vec![ints(&[Some(1), None, Some(3)])]);
        let structs = create.evaluate(&input).unwrap();
        assert_eq!(structs.null_count(), 0);

        let masked = StructArray::try_new(
            structs.as_struct().fields().clone(),
            structs.as_struct().columns().to_vec(),
            Some(NullBuffer::from(vec![false, true, true])),
        );
        let args = vec![col(0, data_type)];
        let get = compile(call(Function::GetStructField, DataType::Int32, args)).unwrap();
        let input = batch(vec![Arc::new(masked.unwrap())]);
        let result = get.evaluate(&input).unwrap();
        assert_eq!(int_values(&result), vec![None, None, Some(3)]);
        let sliced = get.evaluate(&input.slice(2, 1)).unwrap();
        assert_eq!(int_values(&sliced), vec![Some(3)]);
    }

    #[test]
    fn lay_truong_cua_moi_phan_tu_struct() {
        let data_type = struct_type(vec![DataType::Int32]);
        let DataType::Struct(fields) = &data_type else {
            unreachable!()
        };
        let elements = StructArray::try_new(
            fields.clone(),
            vec![ints(&[Some(9), Some(1), Some(2), Some(3)])],
            Some(NullBuffer::from(vec![true, true, false, true])),
        );
        let DataType::List(field) = list_type(data_type.clone()) else {
            unreachable!()
        };
        let list = ListArray::try_new(
            field,
            OffsetBuffer::from_lengths([1, 2, 0, 1]),
            Arc::new(elements.unwrap()),
            Some(NullBuffer::from(vec![true, true, false, true])),
        );
        let list: ArrayRef = Arc::new(list.unwrap());
        let args = vec![col(0, list_type(data_type))];
        let to = list_type(DataType::Int32);
        let expr = compile(call(Function::GetArrayStructFields, to, args)).unwrap();
        let result = expr.evaluate(&batch(vec![list]).slice(1, 3)).unwrap();
        let expected = int_lists(&[Some(vec![Some(1), None]), None, Some(vec![Some(3)])]);
        assert_eq!(result.as_ref(), expected.as_ref());
    }

    #[test]
    fn lay_theo_chi_so_dem_tu_khong() {
        let lists = int_lists(&[
            Some(vec![Some(1), Some(2)]),
            Some(vec![None]),
            None,
            Some(vec![]),
        ]);
        let index: ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![
            Some((1i64 << 32) + 1),
            Some(0),
            Some(0),
            None,
        ]));
        let function = Function::GetArrayItem;
        let legacy = element(function, EvalMode::Legacy, lists.clone(), index.clone());
        let input = batch(vec![lists.clone(), index.clone()]);
        // LEGACY cắt 2^32 + 1 thành 1 như Java
        let result = legacy.evaluate(&input).unwrap();
        assert_eq!(int_values(&result), vec![Some(2), None, None, None]);
        assert_eq!(legacy.evaluate(&input.slice(0, 0)).unwrap().len(), 0);

        let ansi = element(function, EvalMode::Ansi, lists, index);
        assert_eq!(error_row(ansi.evaluate(&input)), 0);
        let rest = ansi.evaluate(&input.slice(1, 3)).unwrap();
        assert_eq!(int_values(&rest), vec![None, None, None]);
    }

    #[test]
    fn element_at_dem_tu_mot_va_tu_cuoi() {
        let lists = int_lists(&[
            Some(vec![Some(1), Some(2)]),
            Some(vec![Some(3), Some(4)]),
            Some(vec![Some(5)]),
            None,
        ]);
        let index = ints(&[Some(1), Some(-1), Some(i32::MIN), Some(0)]);
        let function = Function::ElementAt;
        let input = batch(vec![lists.clone(), index.clone()]);
        let legacy = element(function, EvalMode::Legacy, lists.clone(), index.clone());
        let result = legacy.evaluate(&input).unwrap();
        assert_eq!(int_values(&result), vec![Some(1), Some(4), None, None]);
        let ansi = element(function, EvalMode::Ansi, lists.clone(), index);
        assert_eq!(error_row(ansi.evaluate(&input)), 2);

        // Số 0 là lỗi kể cả khi mảng rỗng và tắt ANSI
        let empty = int_lists(&[Some(vec![])]);
        let zero = ints(&[Some(0)]);
        let expr = element(function, EvalMode::Legacy, empty.clone(), zero.clone());
        assert_eq!(error_row(expr.evaluate(&batch(vec![empty, zero]))), 0);
    }

    #[test]
    fn chi_so_khong_tinh_o_dong_mang_null() {
        let lists = int_lists(&[None, Some(vec![Some(8)])]);
        let index = ints(&[Some(0), Some(0)]);
        let guard = ints(&[Some(-1), Some(1)]);
        let args = vec![
            col(0, lists.data_type().clone()),
            guarded(1, 2, DataType::Int32),
        ];
        let expr = compile(call(Function::GetArrayItem, DataType::Int32, args)).unwrap();
        let result = expr.evaluate(&batch(vec![lists, index, guard])).unwrap();
        assert_eq!(int_values(&result), vec![None, Some(8)]);
    }

    #[test]
    fn tra_map_theo_khoa_dau_tien() {
        let maps = int_maps(&[
            Some(vec![(9, Some(0))]),
            Some(vec![(1, Some(10)), (1, Some(11)), (2, None)]),
            Some(vec![(1, Some(10))]),
            None,
            Some(vec![]),
        ]);
        let keys = ints(&[Some(9), Some(1), None, Some(1), Some(1)]);
        let args = vec![col(0, maps.data_type().clone()), col(1, DataType::Int32)];
        let expr = compile(call(Function::GetMapValue, DataType::Int32, args)).unwrap();
        let input = batch(vec![maps, keys]);
        let result = expr.evaluate(&input.slice(1, 4)).unwrap();
        assert_eq!(int_values(&result), vec![Some(10), None, None, None]);
        assert_eq!(expr.evaluate(&input.slice(0, 0)).unwrap().len(), 0);
    }

    #[test]
    fn tra_map_hang_va_khoa_so_thuc() {
        let DataType::Map(field, _) = map_type(DataType::Float64, DataType::Binary) else {
            unreachable!()
        };
        let DataType::Struct(fields) = field.data_type().clone() else {
            unreachable!()
        };
        let keys: ArrayRef = Arc::new(Float64Array::from(vec![-0.0, f64::NAN]));
        let values: ArrayRef = Arc::new(BinaryArray::from(vec![&b"zero"[..], b"nan"]));
        let entries = StructArray::try_new(fields, vec![keys, values], None).unwrap();
        let offsets = OffsetBuffer::from_lengths([2]);
        let map = arrow::array::MapArray::try_new(field, offsets, entries, None, false);
        let map: ArrayRef = Arc::new(map.unwrap());
        let args: Vec<ExprRef> = vec![Arc::new(Constant(map)), col(0, DataType::Float64)];
        let expr = compile(call(Function::GetMapValue, DataType::Binary, args)).unwrap();
        let needles: ArrayRef = Arc::new(Float64Array::from(vec![0.0, -f64::NAN, 1.0]));
        let result = expr.evaluate(&batch(vec![needles])).unwrap();
        let expected = BinaryArray::from(vec![Some(&b"zero"[..]), Some(b"nan"), None]);
        assert_eq!(result.as_binary::<i32>(), &expected);
    }

    #[test]
    fn size_theo_hai_cach_xu_ly_null() {
        let lists = int_lists(&[Some(vec![None, None]), None, Some(vec![])]);
        let maps = int_maps(&[Some(vec![(1, None)]), None, Some(vec![])]);
        for (input, first) in [(lists, 2), (maps, 1)] {
            for legacy in [false, true] {
                let args = vec![col(0, input.data_type().clone())];
                let mut node = call(Function::Size, DataType::Int32, args);
                node.count = i32::from(legacy);
                let expr = compile(node).unwrap();
                let result = expr.evaluate(&batch(vec![input.clone()])).unwrap();
                let missing = legacy.then_some(-1);
                assert_eq!(int_values(&result), vec![Some(first), missing, Some(0)]);
            }
        }
    }

    #[test]
    fn ket_qua_qua_lon_thi_doi_cat_batch() {
        assert_eq!(check_result(1 << 31, 0), Err(EngineError::BatchTooLarge));
        assert_eq!(
            check_result(0, MAX_RESULT_BYTES as u64 + 1),
            Err(EngineError::BatchTooLarge)
        );
        assert!(check_result(i32::MAX as u64, MAX_RESULT_BYTES as u64).is_ok());
    }

    #[test]
    fn kieu_sai_bi_tu_choi_khi_dung() {
        let args = vec![col(0, DataType::Int32), col(1, DataType::Int32)];
        assert!(compile(call(Function::GetArrayItem, DataType::Int32, args)).is_err());
        let args = vec![col(0, list_type(DataType::Int32))];
        assert!(compile(call(Function::Size, DataType::Int64, args)).is_err());
        let field = field_of("c0", DataType::Int32);
        let args = vec![col(0, DataType::Struct(vec![field].into()))];
        let mut node = call(Function::GetStructField, DataType::Int32, args);
        node.index = 3;
        assert!(compile(node).is_err());
    }
}
