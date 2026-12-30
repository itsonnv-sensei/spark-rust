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

//! Hàm bậc cao: mỗi phần tử của ARRAY hoặc MAP thành một dòng rồi thân lambda tính theo cột.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{
    new_empty_array, new_null_array, Array, ArrayRef, AsArray, BooleanArray, Int32Array, ListArray,
    MapArray, RecordBatch, RecordBatchOptions, StructArray, UInt32Array,
};
use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer};
use arrow::compute::{concat, take};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};

use super::keys::{normalize_floats, KeyEncoder};
use super::{evaluate_prefix, evaluate_where, CompileContext, ExprRef, Prefix, SparkExpr};
use crate::error::{EngineError, Result, RowError};
use crate::proto::{self, higher_order::Function};
use crate::types::{dynamic_bytes, list_type, range_bytes, MAX_RESULT_BYTES};

/// Số phần tử tối đa của một đoạn đem tính.
const CHUNK_ROWS: usize = 64 * 1024;
/// Số byte tối đa của các cột ngoài bị nhân bản trong một đoạn.
const CHUNK_BYTES: usize = 64 << 20;
/// Ước lượng phần cố định của một giá trị ở cột ngoài.
const FIXED_BYTES: usize = 8;

/// Thân lambda và schema mà thân được dựng trên đó.
#[derive(Debug)]
struct Lambda {
    body: ExprRef,
    schema: SchemaRef,
}

#[derive(Debug)]
struct HigherOrderExpr {
    function: Function,
    data_type: DataType,
    args: Vec<ExprRef>,
    lambdas: Vec<Lambda>,
    /// Vị trí trong batch ngoài của các cột mà thân dùng.
    outer: Vec<usize>,
    with_index: bool,
    three_valued: bool,
    error_id: u32,
    last_win: bool,
    descending: bool,
    nulls_first: bool,
    can_raise: bool,
}

/// Các phần tử của mọi dòng khác null, xếp liền nhau theo thứ tự dòng.
struct Items {
    /// Dòng ngoài của từng phần tử.
    rows: Vec<u32>,
    /// Vị trí của từng phần tử trong mảng con.
    positions: UInt32Array,
    /// Vị trí phần tử đầu của từng dòng, thêm một mốc cuối.
    starts: Vec<usize>,
}

impl Items {
    fn new(offsets: &[i32], nulls: Option<&NullBuffer>) -> Self {
        let mut rows = Vec::new();
        let mut positions = Vec::new();
        let mut starts = Vec::with_capacity(offsets.len());
        starts.push(0);
        for (row, pair) in offsets.windows(2).enumerate() {
            if nulls.is_none_or(|n| n.is_valid(row)) {
                for position in pair[0]..pair[1] {
                    rows.push(row as u32);
                    positions.push(position as u32);
                }
            }
            starts.push(rows.len());
        }
        Self {
            rows,
            positions: UInt32Array::from(positions),
            starts,
        }
    }

    fn range(&self, row: usize) -> Range<usize> {
        self.starts[row]..self.starts[row + 1]
    }

    fn lengths(&self) -> Vec<usize> {
        self.starts.windows(2).map(|w| w[1] - w[0]).collect()
    }

    /// Chỉ số của từng phần tử bên trong dòng của nó.
    fn indexes(&self) -> ArrayRef {
        let rows = self.rows.iter().enumerate();
        let indexes = rows.map(|(i, &row)| (i - self.starts[row as usize]) as i32);
        Arc::new(Int32Array::from_iter_values(indexes))
    }

    /// Các phần tử được giữ lại theo `keep`, kèm độ dài mới của từng dòng.
    fn kept(&self, keep: &BooleanArray) -> (UInt32Array, Vec<usize>) {
        let mut kept = Vec::new();
        let mut lengths = Vec::with_capacity(self.starts.len());
        for window in self.starts.windows(2) {
            let before = kept.len();
            let selected = (window[0]..window[1]).filter(|&i| keep.is_valid(i) && keep.value(i));
            kept.extend(selected.map(|i| i as u32));
            lengths.push(kept.len() - before);
        }
        (UInt32Array::from(kept), lengths)
    }
}

pub(super) fn compile(
    data_type: DataType,
    node: &proto::HigherOrder,
    context: &CompileContext,
) -> Result<ExprRef> {
    let function = Function::try_from(node.function).map_err(EngineError::internal)?;
    let args = node
        .args
        .iter()
        .map(|arg| super::compile(arg, context))
        .collect::<Result<Vec<_>>>()?;
    let mut outer = Vec::with_capacity(node.outer_columns.len());
    let mut outer_types = Vec::with_capacity(node.outer_columns.len());
    for &index in &node.outer_columns {
        let field = context.input.fields().get(index as usize).ok_or_else(|| {
            EngineError::internal(format!("lambda dùng cột {index} không có trong đầu vào"))
        })?;
        outer.push(index as usize);
        outer_types.push(field.data_type().clone());
    }
    let variables = variable_types(function, node.with_index, &args)?;
    if node.lambdas.len() != variables.len() {
        return Err(EngineError::internal(format!(
            "hàm {function:?} cần {} lambda",
            variables.len()
        )));
    }
    let mut lambdas = Vec::with_capacity(variables.len());
    for (body, variables) in node.lambdas.iter().zip(variables) {
        let types = outer_types.iter().cloned().chain(variables);
        let fields = types.enumerate();
        let fields: Vec<Field> = fields
            .map(|(i, data_type)| Field::new(format!("c{i}"), data_type, true))
            .collect();
        let schema: SchemaRef = Arc::new(Schema::new(fields));
        let inner = CompileContext {
            input: &schema,
            time_zone: context.time_zone,
            zone: context.zone,
        };
        let body = super::compile(body, &inner)?;
        lambdas.push(Lambda { body, schema });
    }
    let predicate = matches!(
        function,
        Function::ArrayFilter | Function::ArrayExists | Function::ArrayForAll | Function::MapFilter
    );
    if predicate
        && lambdas
            .iter()
            .any(|l| l.body.data_type() != &DataType::Boolean)
    {
        return Err(EngineError::internal(
            "điều kiện của lambda phải là BOOLEAN",
        ));
    }
    // TransformKeys tự báo lỗi khoá null và khoá trùng
    let can_raise = function == Function::TransformKeys
        || args.iter().any(|a| a.can_raise())
        || lambdas.iter().any(|l| l.body.can_raise());
    Ok(Arc::new(HigherOrderExpr {
        function,
        data_type,
        args,
        lambdas,
        outer,
        with_index: node.with_index,
        three_valued: node.three_valued,
        error_id: node.error_id,
        last_win: node.last_win,
        descending: node.descending,
        nulls_first: node.nulls_first,
        can_raise,
    }))
}

/// Kiểu các biến của từng lambda, suy từ kiểu đối số.
fn variable_types(
    function: Function,
    with_index: bool,
    args: &[ExprRef],
) -> Result<Vec<Vec<DataType>>> {
    let bad = || EngineError::internal(format!("đối số của hàm {function:?} không hợp lệ"));
    let arg = |i: usize| args.get(i).map(|a| a.data_type()).ok_or_else(bad);
    let element = |i: usize| match arg(i)? {
        DataType::List(field) => Ok(field.data_type().clone()),
        _ => Err(bad()),
    };
    let entry = |i: usize| match arg(i)? {
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => {
                Ok((fields[0].data_type().clone(), fields[1].data_type().clone()))
            }
            _ => Err(bad()),
        },
        _ => Err(bad()),
    };
    let arity = match function {
        Function::ArrayAggregate | Function::ZipWith | Function::MapZipWith => 2,
        _ => 1,
    };
    if args.len() != arity {
        return Err(bad());
    }
    Ok(match function {
        Function::ArrayTransform | Function::ArrayFilter => {
            let mut variables = vec![element(0)?];
            variables.extend(with_index.then_some(DataType::Int32));
            vec![variables]
        }
        Function::ArrayExists | Function::ArrayForAll => vec![vec![element(0)?]],
        Function::ArrayAggregate => {
            let state = arg(1)?.clone();
            vec![vec![state.clone(), element(0)?], vec![state]]
        }
        Function::ZipWith => vec![vec![element(0)?, element(1)?]],
        Function::MapFilter | Function::TransformKeys | Function::TransformValues => {
            let (key, value) = entry(0)?;
            vec![vec![key, value]]
        }
        Function::MapZipWith => {
            let (key, left) = entry(0)?;
            let (other, right) = entry(1)?;
            if key != other {
                return Err(bad());
            }
            vec![vec![key, left, right]]
        }
        Function::ArraySort => {
            element(0)?;
            vec![]
        }
        Function::Unspecified => return Err(bad()),
    })
}

impl SparkExpr for HigherOrderExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let outer: Vec<ArrayRef> = self
            .outer
            .iter()
            .map(|&i| Arc::clone(batch.column(i)))
            .collect();
        match self.function {
            Function::ArrayTransform => self.transform(batch, &outer),
            Function::ArrayFilter => self.filter(batch, &outer),
            Function::ArrayExists => self.quantify(batch, &outer, true),
            Function::ArrayForAll => self.quantify(batch, &outer, false),
            Function::ArrayAggregate => self.aggregate(batch, &outer),
            Function::ZipWith => self.zip_with(batch, &outer),
            Function::MapFilter => self.map_filter(batch, &outer),
            Function::TransformKeys => self.transform_keys(batch, &outer),
            Function::TransformValues => self.transform_values(batch, &outer),
            Function::MapZipWith => self.map_zip_with(batch, &outer),
            Function::ArraySort => self.sort(batch),
            Function::Unspecified => Err(EngineError::internal("thiếu tên hàm bậc cao")),
        }
    }
}

impl HigherOrderExpr {
    fn arg(&self, index: usize) -> Result<&ExprRef> {
        let arg = self.args.get(index);
        arg.ok_or_else(|| EngineError::internal("hàm bậc cao thiếu đối số"))
    }

    fn lambda(&self, index: usize) -> Result<&Lambda> {
        let lambda = self.lambdas.get(index);
        lambda.ok_or_else(|| EngineError::internal("hàm bậc cao thiếu lambda"))
    }

    /// Đối số thứ hai chỉ được tính ở dòng mà đối số đầu khác null.
    fn two_args(&self, batch: &RecordBatch) -> Result<(ArrayRef, ArrayRef)> {
        let left = self.arg(0)?.evaluate(batch)?;
        let right = evaluate_where(self.arg(1)?.as_ref(), batch, || validity(left.as_ref()))?;
        Ok((left, right))
    }

    /// Tính thân theo từng đoạn. Gặp lỗi thì trả phần trước phần tử lỗi đầu tiên kèm lỗi đó.
    fn run(
        &self,
        lambda: &Lambda,
        outer: &[ArrayRef],
        rows: &[u32],
        variables: &[ArrayRef],
        range: Range<usize>,
    ) -> Result<Prefix<Vec<ArrayRef>>> {
        let mut parts = Vec::new();
        let mut bytes = 0usize;
        let mut start = range.start;
        while start < range.end {
            let mut end = chunk_end(outer, rows, start, range.end);
            let (values, error) = loop {
                let indices = UInt32Array::from(rows[start..end].to_vec());
                let mut columns = Vec::with_capacity(outer.len() + variables.len());
                for column in outer {
                    columns.push(take(column.as_ref(), &indices, None)?);
                }
                columns.extend(variables.iter().map(|v| v.slice(start, end - start)));
                let options = RecordBatchOptions::new().with_row_count(Some(end - start));
                let schema = Arc::clone(&lambda.schema);
                let batch = RecordBatch::try_new_with_options(schema, columns, &options)?;
                match lambda.body.evaluate(&batch) {
                    Ok(values) => break (values, None),
                    Err(EngineError::BatchTooLarge) if end - start > 1 => {
                        end = start + (end - start) / 2;
                    }
                    Err(EngineError::Row(_)) => {
                        // Lỗi phải là của phần tử đứng trước, không phải của biểu thức tính trước
                        let prefix = evaluate_prefix(&batch, |b| lambda.body.evaluate(b))?;
                        let failed = start + prefix.value.len();
                        let error = match prefix.error {
                            Some(EngineError::Row(e)) => {
                                let row = rows.get(failed).copied().ok_or_else(|| {
                                    EngineError::internal("phần tử lỗi nằm ngoài đoạn")
                                })?;
                                let row = row as usize;
                                Some(EngineError::Row(RowError { row, ..e }))
                            }
                            other => other,
                        };
                        break (prefix.value, error);
                    }
                    Err(other) => return Err(other),
                }
            };
            bytes = bytes.saturating_add(range_bytes(values.as_ref(), 0, values.len()));
            if bytes > MAX_RESULT_BYTES {
                return Err(EngineError::BatchTooLarge);
            }
            parts.push(values);
            if error.is_some() {
                return Ok(Prefix {
                    value: parts,
                    error,
                });
            }
            start = end;
        }
        Ok(Prefix {
            value: parts,
            error: None,
        })
    }

    /// Kết quả của thân trên mọi phần tử, có lỗi thì trả lỗi đầu tiên.
    fn map_elements(
        &self,
        lambda: &Lambda,
        outer: &[ArrayRef],
        rows: &[u32],
        variables: &[ArrayRef],
    ) -> Result<ArrayRef> {
        let result = self.run(lambda, outer, rows, variables, 0..rows.len())?;
        match result.error {
            Some(error) => Err(error),
            None => join(&result.value, lambda.body.data_type()),
        }
    }

    /// Biến phần tử và chỉ số của transform và filter.
    fn array_variables(&self, list: &ListArray, items: &Items) -> Result<Vec<ArrayRef>> {
        let mut variables = vec![take(list.values().as_ref(), &items.positions, None)?];
        if self.with_index {
            variables.push(items.indexes());
        }
        Ok(variables)
    }

    fn transform(&self, batch: &RecordBatch, outer: &[ArrayRef]) -> Result<ArrayRef> {
        let input = self.arg(0)?.evaluate(batch)?;
        let list = as_list(&input)?;
        let items = Items::new(list.value_offsets(), list.nulls());
        let variables = self.array_variables(list, &items)?;
        let values = self.map_elements(self.lambda(0)?, outer, &items.rows, &variables)?;
        list_result(
            &self.data_type,
            &items.lengths(),
            values,
            list.nulls().cloned(),
        )
    }

    fn filter(&self, batch: &RecordBatch, outer: &[ArrayRef]) -> Result<ArrayRef> {
        let input = self.arg(0)?.evaluate(batch)?;
        let list = as_list(&input)?;
        let items = Items::new(list.value_offsets(), list.nulls());
        let variables = self.array_variables(list, &items)?;
        let flags = self.map_elements(self.lambda(0)?, outer, &items.rows, &variables)?;
        let (kept, lengths) = items.kept(as_boolean(&flags)?);
        let element = variables
            .first()
            .ok_or_else(|| EngineError::internal("filter thiếu biến phần tử"))?;
        let values = take(element.as_ref(), &kept, None)?;
        list_result(&self.data_type, &lengths, values, list.nulls().cloned())
    }

    /// `target` true là exists, false là forall. Phần tử sau điểm dừng không được gây lỗi.
    fn quantify(&self, batch: &RecordBatch, outer: &[ArrayRef], target: bool) -> Result<ArrayRef> {
        let input = self.arg(0)?.evaluate(batch)?;
        let list = as_list(&input)?;
        let items = Items::new(list.value_offsets(), list.nulls());
        let variables = [take(list.values().as_ref(), &items.positions, None)?];
        let lambda = self.lambda(0)?;
        let all = self.run(lambda, outer, &items.rows, &variables, 0..items.rows.len())?;
        let flags = match all.error {
            None => Some(join(&all.value, &DataType::Boolean)?),
            Some(_) => None,
        };
        // forall luôn theo logic ba trạng thái, exists thì theo cấu hình
        let keeps_null = !target || self.three_valued;
        let decide = |flags: &BooleanArray, range: Range<usize>| {
            let mut found_null = false;
            for i in range {
                if flags.is_null(i) {
                    found_null = true;
                } else if flags.value(i) == target {
                    return (true, Some(target));
                }
            }
            (false, (!(found_null && keeps_null)).then_some(!target))
        };
        let mut results = Vec::with_capacity(list.len());
        for row in 0..list.len() {
            if list.is_null(row) {
                results.push(None);
                continue;
            }
            let value = match &flags {
                Some(flags) => decide(as_boolean(flags)?, items.range(row)).1,
                // Có lỗi thì tính riêng từng dòng để biết lỗi đứng trước hay sau điểm dừng
                None => {
                    let range = items.range(row);
                    let part = self.run(lambda, outer, &items.rows, &variables, range)?;
                    let flags = join(&part.value, &DataType::Boolean)?;
                    let (stopped, value) = decide(as_boolean(&flags)?, 0..flags.len());
                    match part.error {
                        Some(error) if !stopped => return Err(error),
                        _ => value,
                    }
                }
            };
            results.push(value);
        }
        Ok(Arc::new(BooleanArray::from(results)))
    }

    /// Bước k tính một lượt cho mọi dòng còn phần tử thứ k, dòng dài được xếp lên đầu.
    fn aggregate(&self, batch: &RecordBatch, outer: &[ArrayRef]) -> Result<ArrayRef> {
        let input = self.arg(0)?.evaluate(batch)?;
        let list = as_list(&input)?;
        let valid = validity(input.as_ref());
        let zero = evaluate_where(self.arg(1)?.as_ref(), batch, || valid.clone())?;
        let mut order: Vec<u32> = valid.set_indices().map(|row| row as u32).collect();
        if order.is_empty() {
            return Ok(new_null_array(&self.data_type, batch.num_rows()));
        }
        let length = |row: u32| list.value_length(row as usize) as usize;
        order.sort_by_key(|&row| std::cmp::Reverse(length(row)));

        let merge = self.lambda(0)?;
        let mut state = take(zero.as_ref(), &UInt32Array::from(order.clone()), None)?;
        let mut finished: Vec<ArrayRef> = Vec::new();
        let mut finished_bytes = 0usize;
        let mut step = 0;
        loop {
            let active = order.partition_point(|&row| length(row) > step);
            if active < state.len() {
                // Chép phần đã xong để không giữ cả bộ đệm của bước này
                let done = UInt32Array::from_iter_values(active as u32..state.len() as u32);
                let done = take(state.as_ref(), &done, None)?;
                finished_bytes =
                    finished_bytes.saturating_add(range_bytes(done.as_ref(), 0, done.len()));
                finished.push(done);
                state = state.slice(0, active);
            }
            if active == 0 {
                break;
            }
            let offsets = list.value_offsets();
            let positions = order[..active]
                .iter()
                .map(|&row| (offsets[row as usize] as usize + step) as u32);
            let positions = UInt32Array::from_iter_values(positions);
            let element = take(list.values().as_ref(), &positions, None)?;
            let variables = [state, element];
            state = self.map_elements(merge, outer, &order[..active], &variables)?;
            let bytes = range_bytes(state.as_ref(), 0, state.len());
            if bytes.saturating_add(finished_bytes) > MAX_RESULT_BYTES {
                return Err(EngineError::BatchTooLarge);
            }
            step += 1;
        }
        finished.reverse();
        let states = join(&finished, self.arg(1)?.data_type())?;
        let results = self.map_elements(self.lambda(1)?, outer, &order, &[states])?;

        // Đưa kết quả về đúng thứ tự dòng, dòng mảng null nhận null
        let mut slots: Vec<Option<u32>> = vec![None; batch.num_rows()];
        for (position, &row) in order.iter().enumerate() {
            slots[row as usize] = Some(position as u32);
        }
        Ok(take(results.as_ref(), &UInt32Array::from(slots), None)?)
    }

    fn zip_with(&self, batch: &RecordBatch, outer: &[ArrayRef]) -> Result<ArrayRef> {
        let (left_array, right_array) = self.two_args(batch)?;
        let (left, right) = (as_list(&left_array)?, as_list(&right_array)?);
        let nulls = NullBuffer::union(left.nulls(), right.nulls());
        let valid = |row: usize| nulls.as_ref().is_none_or(|n| n.is_valid(row));
        let lengths: Vec<usize> = (0..batch.num_rows())
            .map(|row| match valid(row) {
                true => left.value_length(row).max(right.value_length(row)) as usize,
                false => 0,
            })
            .collect();
        let total = checked_total(&lengths)?;

        let mut rows = Vec::with_capacity(total);
        let mut picks = [Vec::with_capacity(total), Vec::with_capacity(total)];
        for (row, &length) in lengths.iter().enumerate() {
            rows.extend(std::iter::repeat_n(row as u32, length));
            for (pick, list) in picks.iter_mut().zip([left, right]) {
                let (start, end) = (list.value_offsets()[row], list.value_offsets()[row + 1]);
                // Mảng ngắn hơn được bù null
                pick.extend(
                    (0..length as i32).map(|i| (i < end - start).then(|| (start + i) as u32)),
                );
            }
        }
        let [left_picks, right_picks] = picks;
        let variables = [
            take(left.values().as_ref(), &UInt32Array::from(left_picks), None)?,
            take(
                right.values().as_ref(),
                &UInt32Array::from(right_picks),
                None,
            )?,
        ];
        let values = self.map_elements(self.lambda(0)?, outer, &rows, &variables)?;
        list_result(&self.data_type, &lengths, values, nulls)
    }

    fn map_filter(&self, batch: &RecordBatch, outer: &[ArrayRef]) -> Result<ArrayRef> {
        let input = self.arg(0)?.evaluate(batch)?;
        let map = as_map(&input)?;
        let items = Items::new(map.value_offsets(), map.nulls());
        let variables = entries_of(map, &items)?;
        let flags = self.map_elements(self.lambda(0)?, outer, &items.rows, &variables)?;
        let (kept, lengths) = items.kept(as_boolean(&flags)?);
        let keys = take(variables[0].as_ref(), &kept, None)?;
        let values = take(variables[1].as_ref(), &kept, None)?;
        map_result(
            &self.data_type,
            &lengths,
            keys,
            values,
            map.nulls().cloned(),
        )
    }

    fn transform_values(&self, batch: &RecordBatch, outer: &[ArrayRef]) -> Result<ArrayRef> {
        let input = self.arg(0)?.evaluate(batch)?;
        let map = as_map(&input)?;
        let items = Items::new(map.value_offsets(), map.nulls());
        let variables = entries_of(map, &items)?;
        let values = self.map_elements(self.lambda(0)?, outer, &items.rows, &variables)?;
        let [keys, _] = variables;
        map_result(
            &self.data_type,
            &items.lengths(),
            keys,
            values,
            map.nulls().cloned(),
        )
    }

    /// Như ArrayBasedMapBuilder: khoá null là lỗi, khoá trùng thì lỗi hoặc lấy giá trị cuối.
    fn transform_keys(&self, batch: &RecordBatch, outer: &[ArrayRef]) -> Result<ArrayRef> {
        let input = self.arg(0)?.evaluate(batch)?;
        let map = as_map(&input)?;
        let items = Items::new(map.value_offsets(), map.nulls());
        let variables = entries_of(map, &items)?;
        let keys = self.map_elements(self.lambda(0)?, outer, &items.rows, &variables)?;
        let [_, values] = variables;
        let key_type = keys.data_type().clone();
        let encoded = KeyEncoder::new(&key_type)?.encode(&keys)?;

        // Lỗi gửi cả danh sách khoá mới và giá trị của dòng, JVM dựng lại map để ném lỗi
        let error = |row: usize| -> Result<EngineError> {
            let lengths = items.lengths();
            let list = |values: &ArrayRef| {
                let data_type = list_type(values.data_type().clone());
                list_result(&data_type, &lengths, Arc::clone(values), None)
            };
            let (keys, values) = (list(&keys)?, list(&values)?);
            Ok(EngineError::at_row(self.error_id, row, &[&keys, &values]))
        };

        let float_key = matches!(key_type, DataType::Float32 | DataType::Float64);
        let mut key_picks: Vec<u32> = Vec::with_capacity(keys.len());
        let mut value_picks: Vec<u32> = Vec::with_capacity(keys.len());
        let mut lengths = Vec::with_capacity(map.len());
        let mut seen: HashMap<&[u8], usize> = HashMap::new();
        let mut normalized = false;
        for row in 0..map.len() {
            seen.clear();
            let first = key_picks.len();
            let mut duplicated = false;
            for i in items.range(row) {
                if keys.is_null(i) {
                    return Err(error(row)?);
                }
                match seen.entry(encoded.row(i).data()) {
                    Entry::Vacant(slot) => {
                        slot.insert(key_picks.len());
                        key_picks.push(i as u32);
                        value_picks.push(i as u32);
                    }
                    Entry::Occupied(slot) if self.last_win => {
                        duplicated = true;
                        value_picks[*slot.get()] = i as u32;
                    }
                    Entry::Occupied(_) => return Err(error(row)?),
                }
            }
            // Có khoá trùng thì Spark trả các khoá đã chuẩn hoá, không thì giữ nguyên khoá
            if duplicated && float_key {
                normalized = true;
                for pick in &mut key_picks[first..] {
                    *pick += keys.len() as u32;
                }
            }
            lengths.push(key_picks.len() - first);
        }
        let source = if normalized {
            let other = normalize_floats(&keys)?;
            concat(&[keys.as_ref(), other.as_ref()])?
        } else {
            Arc::clone(&keys)
        };
        let out_keys = take(source.as_ref(), &UInt32Array::from(key_picks), None)?;
        let out_values = take(values.as_ref(), &UInt32Array::from(value_picks), None)?;
        map_result(
            &self.data_type,
            &lengths,
            out_keys,
            out_values,
            map.nulls().cloned(),
        )
    }

    /// Khoá của map trái đứng trước. Khoá trùng trong một map chỉ lấy cặp đầu tiên.
    fn map_zip_with(&self, batch: &RecordBatch, outer: &[ArrayRef]) -> Result<ArrayRef> {
        let (left_array, right_array) = self.two_args(batch)?;
        let (left, right) = (as_map(&left_array)?, as_map(&right_array)?);
        let nulls = NullBuffer::union(left.nulls(), right.nulls());
        let (left_keys, right_keys) = (left.keys(), right.keys());
        let key_bytes = range_bytes(left_keys.as_ref(), 0, left_keys.len())
            .saturating_add(range_bytes(right_keys.as_ref(), 0, right_keys.len()));
        if key_bytes > MAX_RESULT_BYTES {
            return Err(EngineError::BatchTooLarge);
        }
        let encoder = KeyEncoder::new(left_keys.data_type())?;
        let encoded = [encoder.encode(left_keys)?, encoder.encode(right_keys)?];
        // Vị trí khoá bên phải trong mảng khoá ghép
        let shift = left_keys.len() as u32;

        let mut rows = Vec::new();
        let mut key_picks = Vec::new();
        let mut picks: Vec<[Option<u32>; 2]> = Vec::new();
        let mut lengths = Vec::with_capacity(batch.num_rows());
        let mut seen: HashMap<&[u8], usize> = HashMap::new();
        for row in 0..batch.num_rows() {
            let first = picks.len();
            if nulls.as_ref().is_none_or(|n| n.is_valid(row)) {
                seen.clear();
                for (side, map) in [left, right].into_iter().enumerate() {
                    let offsets = map.value_offsets();
                    for i in offsets[row] as usize..offsets[row + 1] as usize {
                        let slot = *seen.entry(encoded[side].row(i).data()).or_insert_with(|| {
                            picks.push([None, None]);
                            key_picks.push(if side == 0 {
                                i as u32
                            } else {
                                shift + i as u32
                            });
                            rows.push(row as u32);
                            picks.len() - 1
                        });
                        picks[slot][side].get_or_insert(i as u32);
                    }
                }
            }
            lengths.push(picks.len() - first);
        }
        checked_total(&lengths)?;

        let source = concat(&[left_keys.as_ref(), right_keys.as_ref()])?;
        let mut keys = take(source.as_ref(), &UInt32Array::from(key_picks), None)?;
        // Spark chuẩn hoá khoá số thực, khoá lồng nhau thì giữ nguyên
        if matches!(keys.data_type(), DataType::Float32 | DataType::Float64) {
            keys = normalize_floats(&keys)?;
        }
        let side =
            |index: usize| UInt32Array::from(picks.iter().map(|p| p[index]).collect::<Vec<_>>());
        let variables = [
            keys,
            take(left.values().as_ref(), &side(0), None)?,
            take(right.values().as_ref(), &side(1), None)?,
        ];
        let values = self.map_elements(self.lambda(0)?, outer, &rows, &variables)?;
        let [keys, ..] = variables;
        map_result(&self.data_type, &lengths, keys, values, nulls)
    }

    /// Sắp ổn định như TimSort của Java với hàm so tăng hoặc giảm.
    fn sort(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let input = self.arg(0)?.evaluate(batch)?;
        let list = as_list(&input)?;
        let elements = list.values();
        let encoded = KeyEncoder::new(elements.data_type())?.encode(elements)?;
        let items = Items::new(list.value_offsets(), list.nulls());
        let positions = items.positions.values();
        let mut sorted: Vec<u32> = Vec::with_capacity(positions.len());
        for row in 0..list.len() {
            let range = items.range(row);
            let (nulls, mut values): (Vec<u32>, Vec<u32>) = positions[range]
                .iter()
                .copied()
                .partition(|&p| elements.is_null(p as usize));
            values.sort_by(|&a, &b| {
                let order = encoded.row(a as usize).cmp(&encoded.row(b as usize));
                match self.descending {
                    true => order.reverse(),
                    false => order,
                }
            });
            if self.nulls_first {
                sorted.extend(nulls);
                sorted.extend(values);
            } else {
                sorted.extend(values);
                sorted.extend(nulls);
            }
        }
        let values = take(elements.as_ref(), &UInt32Array::from(sorted), None)?;
        list_result(
            &self.data_type,
            &items.lengths(),
            values,
            list.nulls().cloned(),
        )
    }
}

/// Điểm cuối của đoạn bắt đầu ở `start`, giới hạn theo số phần tử và số byte cột ngoài.
fn chunk_end(outer: &[ArrayRef], rows: &[u32], start: usize, end: usize) -> usize {
    let end = end.min(start.saturating_add(CHUNK_ROWS));
    if outer.is_empty() {
        return end;
    }
    let mut bytes = 0usize;
    let mut last = None;
    let mut weight = 0usize;
    for (i, &row) in rows.iter().enumerate().take(end).skip(start) {
        if last != Some(row) {
            weight = outer
                .iter()
                .map(|c| dynamic_bytes(c.as_ref(), row as usize).saturating_add(FIXED_BYTES))
                .fold(0, usize::saturating_add);
            last = Some(row);
        }
        bytes = bytes.saturating_add(weight);
        if bytes > CHUNK_BYTES && i > start {
            return i;
        }
    }
    end
}

fn join(parts: &[ArrayRef], data_type: &DataType) -> Result<ArrayRef> {
    match parts {
        [] => Ok(new_empty_array(data_type)),
        [only] => Ok(Arc::clone(only)),
        _ => {
            let parts: Vec<&dyn Array> = parts.iter().map(|p| p.as_ref()).collect();
            Ok(concat(&parts)?)
        }
    }
}

fn validity(array: &dyn Array) -> BooleanBuffer {
    match array.nulls() {
        Some(nulls) => nulls.inner().clone(),
        None => BooleanBuffer::new_set(array.len()),
    }
}

fn as_list(array: &ArrayRef) -> Result<&ListArray> {
    let list = array.as_list_opt::<i32>();
    list.ok_or_else(|| EngineError::internal("đối số của lambda không phải ARRAY"))
}

fn as_map(array: &ArrayRef) -> Result<&MapArray> {
    let map = array.as_map_opt();
    map.ok_or_else(|| EngineError::internal("đối số của lambda không phải MAP"))
}

fn as_boolean(array: &ArrayRef) -> Result<&BooleanArray> {
    let flags = array.as_boolean_opt();
    flags.ok_or_else(|| EngineError::internal("điều kiện của lambda không phải BOOLEAN"))
}

/// Khoá và giá trị của các phần tử.
fn entries_of(map: &MapArray, items: &Items) -> Result<[ArrayRef; 2]> {
    Ok([
        take(map.keys().as_ref(), &items.positions, None)?,
        take(map.values().as_ref(), &items.positions, None)?,
    ])
}

/// Tổng số phần tử phải vừa offset i32.
fn checked_total(lengths: &[usize]) -> Result<usize> {
    let total: u64 = lengths.iter().map(|&n| n as u64).sum();
    if total > i32::MAX as u64 {
        return Err(EngineError::BatchTooLarge);
    }
    Ok(total as usize)
}

fn list_result(
    data_type: &DataType,
    lengths: &[usize],
    values: ArrayRef,
    nulls: Option<NullBuffer>,
) -> Result<ArrayRef> {
    let DataType::List(field) = data_type else {
        return Err(EngineError::internal(format!(
            "kết quả {data_type} không phải ARRAY"
        )));
    };
    checked_total(lengths)?;
    let offsets = OffsetBuffer::from_lengths(lengths.iter().copied());
    let field = Arc::clone(field);
    Ok(Arc::new(ListArray::try_new(field, offsets, values, nulls)?))
}

fn map_result(
    data_type: &DataType,
    lengths: &[usize],
    keys: ArrayRef,
    values: ArrayRef,
    nulls: Option<NullBuffer>,
) -> Result<ArrayRef> {
    let bad = || EngineError::internal(format!("kết quả {data_type} không phải MAP"));
    let DataType::Map(entries, sorted) = data_type else {
        return Err(bad());
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return Err(bad());
    };
    checked_total(lengths)?;
    let pairs = StructArray::try_new(fields.clone(), vec![keys, values], None)?;
    let offsets = OffsetBuffer::from_lengths(lengths.iter().copied());
    let entries = Arc::clone(entries);
    Ok(Arc::new(MapArray::try_new(
        entries, offsets, pairs, nulls, *sorted,
    )?))
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, Float64Array};
    use arrow::datatypes::{Float64Type, Int32Type};

    use super::*;
    use crate::proto::expression::Kind;
    use crate::proto::literal::Value;
    use crate::types::{map_type, relabel_array, to_arrow_type};

    const MAX: i32 = i32::MAX;

    fn primitive(p: proto::PrimitiveType) -> proto::DataType {
        let kind = proto::data_type::Kind::Primitive(p.into());
        proto::DataType { kind: Some(kind) }
    }

    fn int() -> proto::DataType {
        primitive(proto::PrimitiveType::Int)
    }

    fn boolean() -> proto::DataType {
        primitive(proto::PrimitiveType::Boolean)
    }

    fn list_of(element: proto::DataType) -> proto::DataType {
        let array = proto::ArrayType {
            element: Some(element.into()),
        };
        let kind = proto::data_type::Kind::Array(array.into());
        proto::DataType { kind: Some(kind) }
    }

    fn map_of(key: proto::DataType, value: proto::DataType) -> proto::DataType {
        let map = proto::MapType {
            key: Some(key.into()),
            value: Some(value.into()),
        };
        let kind = proto::data_type::Kind::Map(map.into());
        proto::DataType { kind: Some(kind) }
    }

    fn expr(id: u32, data_type: proto::DataType, kind: Kind) -> proto::Expression {
        proto::Expression {
            id,
            r#type: Some(data_type),
            kind: Some(kind),
        }
    }

    fn col(index: u32, data_type: proto::DataType) -> proto::Expression {
        expr(1, data_type, Kind::Column(index))
    }

    fn lit(value: i32) -> proto::Expression {
        let value = Some(Value::Integral(value.into()));
        expr(2, int(), Kind::Literal(proto::Literal { value }))
    }

    /// Cộng INT ở chế độ ANSI, mã biểu thức là 7.
    fn add(left: proto::Expression, right: proto::Expression) -> proto::Expression {
        let node = proto::BinaryArithmetic {
            op: proto::binary_arithmetic::Op::Add.into(),
            mode: proto::EvalMode::Ansi.into(),
            left: Some(left.into()),
            right: Some(right.into()),
        };
        expr(7, int(), Kind::BinaryArithmetic(node.into()))
    }

    fn greater(left: proto::Expression, right: proto::Expression) -> proto::Expression {
        let node = proto::Comparison {
            op: proto::comparison::Op::GreaterThan.into(),
            left: Some(left.into()),
            right: Some(right.into()),
        };
        expr(8, boolean(), Kind::Comparison(node.into()))
    }

    fn hof(
        function: Function,
        args: Vec<proto::Expression>,
        lambdas: Vec<proto::Expression>,
    ) -> proto::HigherOrder {
        proto::HigherOrder {
            function: function.into(),
            args,
            lambdas,
            ..Default::default()
        }
    }

    fn run(
        node: &proto::HigherOrder,
        data_type: proto::DataType,
        input: &RecordBatch,
    ) -> Result<ArrayRef> {
        let schema = input.schema();
        let context = CompileContext {
            input: &schema,
            time_zone: "UTC",
            zone: None,
        };
        let data_type = to_arrow_type(Some(&data_type), "UTC")?;
        compile(data_type, node, &context)?.evaluate(input)
    }

    fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
        let fields: Vec<Field> = columns
            .iter()
            .enumerate()
            .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true))
            .collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    }

    fn lists(rows: Vec<Option<Vec<Option<i32>>>>) -> ArrayRef {
        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(rows));
        relabel_array(&list, &list_type(DataType::Int32)).unwrap()
    }

    fn some(values: &[i32]) -> Option<Vec<Option<i32>>> {
        Some(values.iter().map(|&v| Some(v)).collect())
    }

    fn ints(values: Vec<Option<i32>>) -> ArrayRef {
        Arc::new(Int32Array::from(values))
    }

    fn int_map(lengths: &[usize], keys: &[i32], values: &[Option<i32>]) -> ArrayRef {
        map_result(
            &map_type(DataType::Int32, DataType::Int32),
            lengths,
            Arc::new(Int32Array::from(keys.to_vec())),
            ints(values.to_vec()),
            None,
        )
        .unwrap()
    }

    fn row_error(error: EngineError) -> RowError {
        match error {
            EngineError::Row(e) => e,
            other => panic!("lỗi không mong đợi {other}"),
        }
    }

    fn integral(values: &[i32]) -> Vec<proto::Literal> {
        values
            .iter()
            .map(|&v| proto::Literal {
                value: Some(Value::Integral(v.into())),
            })
            .collect()
    }

    #[test]
    fn transform_voi_chi_so_cot_ngoai_va_mang_bi_slice() {
        let arrays = lists(vec![some(&[9]), some(&[1, 2]), None, some(&[]), some(&[3])]);
        let base = ints(vec![Some(0), Some(100), Some(200), Some(300), None]);
        let input = batch(vec![arrays, base]).slice(1, 4);
        // Thân là tổng của phần tử, chỉ số và cột ngoài
        let body = add(add(col(1, int()), col(2, int())), col(0, int()));
        let mut node = hof(
            Function::ArrayTransform,
            vec![col(0, list_of(int()))],
            vec![body],
        );
        node.outer_columns = vec![1];
        node.with_index = true;
        let result = run(&node, list_of(int()), &input).unwrap();
        let expected = lists(vec![some(&[101, 103]), None, some(&[]), Some(vec![None])]);
        assert_eq!(result.as_ref(), expected.as_ref());
    }

    #[test]
    fn loi_trong_than_duoc_doi_ve_dong_ngoai_va_phan_tu_dau() {
        let input = batch(vec![lists(vec![
            some(&[1]),
            some(&[]),
            some(&[2, MAX, MAX]),
        ])]);
        let node = hof(
            Function::ArrayTransform,
            vec![col(0, list_of(int()))],
            vec![add(col(0, int()), lit(1))],
        );
        let error = row_error(run(&node, list_of(int()), &input).unwrap_err());
        assert_eq!((error.row, error.expression_id), (2, 7));
        assert_eq!(error.operands, integral(&[MAX, 1]));
    }

    #[test]
    fn phan_tu_cua_dong_null_khong_gay_loi() {
        let values = ints(vec![Some(MAX), Some(1)]);
        let offsets = OffsetBuffer::from_lengths([1, 1]);
        let nulls = Some(NullBuffer::from(vec![false, true]));
        let field = Arc::new(Field::new("element", DataType::Int32, true));
        let list = ListArray::try_new(field, offsets, values, nulls).unwrap();
        let input = batch(vec![Arc::new(list)]);
        let node = hof(
            Function::ArrayTransform,
            vec![col(0, list_of(int()))],
            vec![add(col(0, int()), lit(1))],
        );
        let result = run(&node, list_of(int()), &input).unwrap();
        assert_eq!(result.as_ref(), lists(vec![None, some(&[2])]).as_ref());
    }

    #[test]
    fn filter_giu_phan_tu_dung() {
        let input = batch(vec![lists(vec![
            Some(vec![Some(1), None, Some(5)]),
            None,
            some(&[]),
        ])]);
        let node = hof(
            Function::ArrayFilter,
            vec![col(0, list_of(int()))],
            vec![greater(col(0, int()), lit(2))],
        );
        let result = run(&node, list_of(int()), &input).unwrap();
        let expected = lists(vec![some(&[5]), None, some(&[])]);
        assert_eq!(result.as_ref(), expected.as_ref());
    }

    #[test]
    fn exists_va_forall_theo_ba_trang_thai() {
        let input = batch(vec![lists(vec![
            Some(vec![Some(1), None]),
            Some(vec![None, Some(9)]),
            some(&[]),
            None,
        ])]);
        let args = vec![col(0, list_of(int()))];
        let body = vec![greater(col(0, int()), lit(2))];
        let mut node = hof(Function::ArrayExists, args.clone(), body.clone());
        node.three_valued = true;
        let result = run(&node, boolean(), &input).unwrap();
        let expected = BooleanArray::from(vec![None, Some(true), Some(false), None]);
        assert_eq!(result.as_boolean(), &expected);

        node.three_valued = false;
        let result = run(&node, boolean(), &input).unwrap();
        let expected = BooleanArray::from(vec![Some(false), Some(true), Some(false), None]);
        assert_eq!(result.as_boolean(), &expected);

        let node = hof(Function::ArrayForAll, args, body);
        let result = run(&node, boolean(), &input).unwrap();
        let expected = BooleanArray::from(vec![Some(false), None, Some(true), None]);
        assert_eq!(result.as_boolean(), &expected);
    }

    #[test]
    fn exists_khong_bao_loi_sau_diem_dung() {
        let args = vec![col(0, list_of(int()))];
        let body = vec![greater(add(col(0, int()), lit(1)), lit(1))];
        let exists = hof(Function::ArrayExists, args.clone(), body.clone());
        let input = batch(vec![lists(vec![some(&[1, MAX]), some(&[0, 2, MAX])])]);
        let result = run(&exists, boolean(), &input).unwrap();
        assert_eq!(result.as_boolean(), &BooleanArray::from(vec![true, true]));

        let input = batch(vec![lists(vec![some(&[1, MAX]), some(&[0, MAX])])]);
        let error = row_error(run(&exists, boolean(), &input).unwrap_err());
        assert_eq!(error.row, 1);

        let forall = hof(Function::ArrayForAll, args, body);
        let input = batch(vec![lists(vec![some(&[0, MAX]), some(&[5, MAX])])]);
        let error = row_error(run(&forall, boolean(), &input).unwrap_err());
        assert_eq!(error.row, 1);
    }

    #[test]
    fn aggregate_chay_theo_vi_tri() {
        let arrays = lists(vec![
            some(&[1]),
            some(&[1, 2, 3]),
            None,
            some(&[]),
            some(&[4, 5]),
        ]);
        let base = ints(vec![Some(10); 5]);
        let input = batch(vec![arrays, base]);
        // Cả bước gộp và bước kết thúc đều cộng thêm cột ngoài
        let merge = add(add(col(1, int()), col(2, int())), col(0, int()));
        let finish = add(col(1, int()), col(0, int()));
        let mut node = hof(
            Function::ArrayAggregate,
            vec![col(0, list_of(int())), lit(0)],
            vec![merge, finish],
        );
        node.outer_columns = vec![1];
        let result = run(&node, int(), &input).unwrap();
        let expected = ints(vec![Some(21), Some(46), None, Some(10), Some(39)]);
        assert_eq!(result.as_ref(), expected.as_ref());

        let result = run(&node, int(), &input.slice(2, 1)).unwrap();
        assert_eq!(result.as_ref(), ints(vec![None]).as_ref());
    }

    #[test]
    fn aggregate_bao_loi_dung_dong() {
        let input = batch(vec![lists(vec![some(&[1, 2]), some(&[MAX, 1, 1])])]);
        let node = hof(
            Function::ArrayAggregate,
            vec![col(0, list_of(int())), lit(0)],
            vec![add(col(0, int()), col(1, int())), col(0, int())],
        );
        let error = row_error(run(&node, int(), &input).unwrap_err());
        assert_eq!(error.row, 1);
        assert_eq!(error.operands, integral(&[MAX, 1]));
    }

    #[test]
    fn zip_with_bu_null_cho_mang_ngan() {
        let left = lists(vec![some(&[1, 2]), some(&[1]), None, some(&[])]);
        let right = lists(vec![some(&[10]), some(&[10, 20]), some(&[1]), some(&[])]);
        let node = hof(
            Function::ZipWith,
            vec![col(0, list_of(int())), col(1, list_of(int()))],
            vec![add(col(0, int()), col(1, int()))],
        );
        let result = run(&node, list_of(int()), &batch(vec![left, right])).unwrap();
        let expected = lists(vec![
            Some(vec![Some(11), None]),
            Some(vec![Some(11), None]),
            None,
            some(&[]),
        ]);
        assert_eq!(result.as_ref(), expected.as_ref());
    }

    #[test]
    fn lambda_long_nhau_dung_cot_cua_lambda_ngoai() {
        let data_type = list_type(list_type(DataType::Int32));
        let inner = lists(vec![some(&[1, 2]), some(&[]), some(&[3])]);
        let outer = list_result(&data_type, &[2, 1], inner, None).unwrap();
        let input = batch(vec![outer, ints(vec![Some(100), Some(200)])]);
        // Lambda trong cộng cột ngoài cùng vào từng phần tử
        let mut nested = hof(
            Function::ArrayTransform,
            vec![col(1, list_of(int()))],
            vec![add(col(1, int()), col(0, int()))],
        );
        nested.outer_columns = vec![0];
        let body = expr(9, list_of(int()), Kind::HigherOrder(nested));
        let mut node = hof(
            Function::ArrayTransform,
            vec![col(0, list_of(list_of(int())))],
            vec![body],
        );
        node.outer_columns = vec![1];
        let result = run(&node, list_of(list_of(int())), &input).unwrap();
        let values = lists(vec![some(&[101, 102]), some(&[]), some(&[203])]);
        let expected = list_result(&data_type, &[2, 1], values, None).unwrap();
        assert_eq!(result.as_ref(), expected.as_ref());
    }

    #[test]
    fn map_filter_va_transform_values() {
        let map = int_map(&[2, 0, 1], &[1, 2, 3], &[Some(5), None, Some(1)]);
        let input = batch(vec![map]);
        let args = vec![col(0, map_of(int(), int()))];
        let node = hof(
            Function::MapFilter,
            args.clone(),
            vec![greater(col(1, int()), col(0, int()))],
        );
        let result = run(&node, map_of(int(), int()), &input).unwrap();
        assert_eq!(
            result.as_ref(),
            int_map(&[1, 0, 0], &[1], &[Some(5)]).as_ref()
        );

        let node = hof(
            Function::TransformValues,
            args,
            vec![add(col(0, int()), col(1, int()))],
        );
        let result = run(&node, map_of(int(), int()), &input).unwrap();
        let expected = int_map(&[2, 0, 1], &[1, 2, 3], &[Some(6), None, Some(4)]);
        assert_eq!(result.as_ref(), expected.as_ref());
    }

    #[test]
    fn transform_keys_khoa_trung_va_khoa_null() {
        let input = batch(vec![int_map(
            &[1, 2],
            &[0, 1, 2],
            &[Some(7), Some(8), Some(9)],
        )]);
        let args = vec![col(0, map_of(int(), int()))];
        let mut node = hof(Function::TransformKeys, args.clone(), vec![lit(4)]);
        node.error_id = 31;
        let error = row_error(run(&node, map_of(int(), int()), &input).unwrap_err());
        assert_eq!((error.row, error.expression_id), (1, 31));
        assert_eq!(error.operands.len(), 2);

        node.last_win = true;
        let result = run(&node, map_of(int(), int()), &input).unwrap();
        let expected = int_map(&[1, 1], &[4, 4], &[Some(7), Some(9)]);
        assert_eq!(result.as_ref(), expected.as_ref());

        // Khoá mới lấy từ giá trị, giá trị null thành khoá null
        let input = batch(vec![int_map(&[1], &[0], &[None])]);
        let node = hof(Function::TransformKeys, args, vec![col(1, int())]);
        let error = row_error(run(&node, map_of(int(), int()), &input).unwrap_err());
        assert_eq!(error.row, 0);
    }

    #[test]
    fn map_zip_with_ghep_khoa_theo_thu_tu() {
        let left = int_map(&[3, 0], &[2, 1, 2], &[Some(20), Some(10), Some(99)]);
        let right = int_map(&[2, 0], &[3, 2], &[Some(300), Some(200)]);
        let node = hof(
            Function::MapZipWith,
            vec![col(0, map_of(int(), int())), col(1, map_of(int(), int()))],
            vec![col(2, int())],
        );
        let result = run(&node, map_of(int(), int()), &batch(vec![left, right])).unwrap();
        let expected = int_map(&[3, 0], &[2, 1, 3], &[Some(200), None, Some(300)]);
        assert_eq!(result.as_ref(), expected.as_ref());
    }

    #[test]
    fn map_zip_with_chuan_hoa_khoa_so_thuc() {
        let data_type = map_type(DataType::Float64, DataType::Binary);
        let map = |key: f64| {
            let keys: ArrayRef = Arc::new(Float64Array::from(vec![key]));
            let values: ArrayRef = Arc::new(BinaryArray::from(vec![&b"a"[..]]));
            map_result(&data_type, &[1], keys, values, None).unwrap()
        };
        let double = primitive(proto::PrimitiveType::Double);
        let string = primitive(proto::PrimitiveType::String);
        let map_proto = map_of(double, string.clone());
        let node = hof(
            Function::MapZipWith,
            vec![col(0, map_proto.clone()), col(1, map_proto.clone())],
            vec![col(1, string)],
        );
        let input = batch(vec![map(-0.0), map(0.0)]);
        let result = run(&node, map_proto, &input).unwrap();
        let keys = result.as_map().keys().as_primitive::<Float64Type>();
        assert_eq!((keys.len(), keys.value(0).to_bits()), (1, 0));
    }

    #[test]
    fn array_sort_tang_giam_va_vi_tri_null() {
        let input = batch(vec![lists(vec![
            some(&[9]),
            Some(vec![Some(2), None, Some(3), Some(1)]),
            None,
            some(&[]),
        ])])
        .slice(1, 3);
        let mut node = hof(Function::ArraySort, vec![col(0, list_of(int()))], vec![]);
        let result = run(&node, list_of(int()), &input).unwrap();
        let expected = lists(vec![
            Some(vec![Some(1), Some(2), Some(3), None]),
            None,
            some(&[]),
        ]);
        assert_eq!(result.as_ref(), expected.as_ref());

        node.descending = true;
        node.nulls_first = true;
        let result = run(&node, list_of(int()), &input).unwrap();
        let expected = lists(vec![
            Some(vec![None, Some(3), Some(2), Some(1)]),
            None,
            some(&[]),
        ]);
        assert_eq!(result.as_ref(), expected.as_ref());
    }

    #[test]
    fn doan_duoc_cat_theo_so_phan_tu_va_so_byte() {
        let rows = vec![0; CHUNK_ROWS + 10];
        assert_eq!(chunk_end(&[], &rows, 0, rows.len()), CHUNK_ROWS);
        let big = vec![0u8; CHUNK_BYTES / 2];
        let outer: ArrayRef = Arc::new(BinaryArray::from(vec![&big[..]]));
        assert_eq!(chunk_end(&[outer], &rows, 3, 100), 4);
    }
}
