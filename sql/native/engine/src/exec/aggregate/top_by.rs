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

//! Vùng đệm của `max_by`, `min_by` k giá trị theo `MaxMinByK`: giá trị, khoá, heap.

use std::cmp::Ordering;
use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder, ListArray};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::DataType;

use super::accumulator::{unsupported, Accumulator, Built};
use super::unsafe_format::{decode, encode_value};
use super::AggregateCall;
use crate::error::{EngineError, Result, RowError};
use crate::expr::keys::KeyEncoder;
use crate::proto::aggregate_call::Function;
use crate::types::list_type;

/// `MaxMinByK.MAX_K` của Spark.
const MAX_K: u32 = 100_000;
/// Ước lượng số byte một ô chiếm khi xuất vùng đệm.
const SLOT_OUTPUT_BYTES: usize = 16;

fn corrupt() -> EngineError {
    EngineError::internal("vùng đệm của max_by, min_by không đúng định dạng")
}

struct Slot {
    value: Option<Box<[u8]>>,
    ordering: Box<[u8]>,
    /// Dãy byte so được của khoá thứ tự.
    key: Box<[u8]>,
}

impl Slot {
    fn bytes(&self) -> usize {
        self.value.as_ref().map_or(0, |v| v.len()) + self.ordering.len() + self.key.len()
    }
}

#[derive(Default)]
struct Group {
    slots: Vec<Slot>,
    /// Chỉ số ô theo thứ tự heap, dài bằng `slots`.
    heap: Vec<u32>,
}

/// `heapCompare` của Spark: `min_by` đảo chiều.
fn compare(reverse: bool, a: &[u8], b: &[u8]) -> Ordering {
    if reverse {
        b.cmp(a)
    } else {
        a.cmp(b)
    }
}

impl Group {
    fn key(&self, position: usize) -> &[u8] {
        &self.slots[self.heap[position] as usize].key
    }

    fn sift_up(&mut self, reverse: bool, position: usize) {
        let mut current = position;
        while current > 0 {
            let parent = (current - 1) / 2;
            if compare(reverse, self.key(current), self.key(parent)) != Ordering::Less {
                return;
            }
            self.heap.swap(current, parent);
            current = parent;
        }
    }

    fn sift_down(&mut self, reverse: bool) {
        let size = self.heap.len();
        let mut current = 0;
        while 2 * current + 1 < size {
            let left = 2 * current + 1;
            let right = left + 1;
            let smaller =
                right < size && compare(reverse, self.key(right), self.key(left)) == Ordering::Less;
            let preferred = if smaller { right } else { left };
            if compare(reverse, self.key(current), self.key(preferred)) != Ordering::Greater {
                return;
            }
            self.heap.swap(current, preferred);
            current = preferred;
        }
    }

    /// Ô sẽ nhận giá trị mới, None khi khoá không đủ tốt.
    fn target(&self, reverse: bool, k: usize, key: &[u8]) -> Option<usize> {
        if self.slots.len() < k {
            return Some(self.slots.len());
        }
        let better = compare(reverse, key, self.key(0)) == Ordering::Greater;
        better.then(|| self.heap[0] as usize)
    }

    /// Đặt ô vào vị trí do `target` trả về.
    fn put(&mut self, reverse: bool, index: usize, slot: Slot, held: &mut usize) {
        *held += slot.bytes();
        if index == self.slots.len() {
            self.slots.push(slot);
            self.heap.push(index as u32);
            self.sift_up(reverse, index);
        } else {
            *held -= self.slots[index].bytes();
            self.slots[index] = slot;
            self.sift_down(reverse);
        }
    }
}

struct TopBy {
    k: usize,
    reverse: bool,
    merge: bool,
    value_type: DataType,
    ordering_type: DataType,
    encoder: KeyEncoder,
    groups: Vec<Group>,
    held: usize,
}

/// Kiểu giá trị giữ được trong vùng đệm.
fn storable(data_type: &DataType) -> bool {
    use DataType::{
        Binary, Boolean, Date32, Decimal128, Float32, Float64, Int16, Int32, Int64, Int8, List,
        Struct, Timestamp,
    };
    match data_type {
        Boolean | Int8 | Int16 | Int32 | Int64 | Float32 | Float64 | Date32 | Binary => true,
        Timestamp(_, _) | Decimal128(_, _) => true,
        List(field) => storable(field.data_type()),
        Struct(fields) => !fields.is_empty() && fields.iter().all(|f| storable(f.data_type())),
        _ => false,
    }
}

fn element(data_type: &DataType) -> Result<&DataType> {
    match data_type {
        DataType::List(field) => Ok(field.data_type()),
        other => Err(unsupported(other)),
    }
}

/// `call.hll_precision` mang giá trị k.
pub(super) fn top_by(call: &AggregateCall) -> Result<Built> {
    let types: Vec<&DataType> = call.args.iter().map(|arg| arg.data_type()).collect();
    let (value_type, ordering_type) = match (call.merge, types.as_slice()) {
        (false, [value, ordering]) => ((*value).clone(), (*ordering).clone()),
        (true, [values, orderings, DataType::Binary]) => {
            (element(values)?.clone(), element(orderings)?.clone())
        }
        _ => return Err(EngineError::internal("max_by, min_by nhận sai số đối số")),
    };
    if !(1..=MAX_K).contains(&call.hll_precision) {
        return Err(EngineError::internal("k của max_by, min_by ngoài khoảng"));
    }
    if !storable(&value_type) {
        return Err(unsupported(&value_type));
    }
    if !storable(&ordering_type) || ordering_type.is_nested() {
        return Err(unsupported(&ordering_type));
    }
    let outputs = vec![
        list_type(value_type.clone()),
        list_type(ordering_type.clone()),
        DataType::Binary,
    ];
    let buffer = TopBy {
        k: call.hll_precision as usize,
        reverse: call.function == Function::MinByK,
        merge: call.merge,
        encoder: KeyEncoder::new(&ordering_type)?,
        value_type,
        ordering_type,
        groups: Vec::new(),
        held: 0,
    };
    Ok((Box::new(buffer), outputs))
}

fn encoded(array: &dyn Array, row: usize) -> Result<Option<Box<[u8]>>> {
    if array.is_null(row) {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    encode_value(array, row, &mut bytes)?;
    Ok(Some(bytes.into_boxed_slice()))
}

/// Một dòng ứng viên: mảng và vị trí của giá trị cùng khoá.
struct Candidate<'a> {
    values: &'a dyn Array,
    value_row: usize,
    orderings: &'a dyn Array,
    ordering_row: usize,
}

impl TopBy {
    fn offer(&mut self, group: usize, key: &[u8], row: Candidate) -> Result<()> {
        let group = &mut self.groups[group];
        let Some(index) = group.target(self.reverse, self.k, key) else {
            return Ok(());
        };
        let slot = Slot {
            value: encoded(row.values, row.value_row)?,
            ordering: encoded(row.orderings, row.ordering_row)?.ok_or_else(corrupt)?,
            key: key.into(),
        };
        group.put(self.reverse, index, slot, &mut self.held);
        Ok(())
    }

    fn update_rows(&mut self, args: &[ArrayRef], ids: Option<&[usize]>, rows: usize) -> Result<()> {
        let [values, orderings] = args else {
            return Err(corrupt());
        };
        let keys = self.encoder.encode(orderings)?;
        for row in 0..rows {
            if orderings.is_null(row) {
                continue;
            }
            let group = ids.map_or(0, |ids| ids[row]);
            let candidate = Candidate {
                values: values.as_ref(),
                value_row: row,
                orderings: orderings.as_ref(),
                ordering_row: row,
            };
            self.offer(group, keys.row(row).as_ref(), candidate)?;
        }
        Ok(())
    }

    fn merge_rows(&mut self, args: &[ArrayRef], ids: Option<&[usize]>, rows: usize) -> Result<()> {
        let [values, orderings, heaps] = args else {
            return Err(corrupt());
        };
        let values = values.as_list_opt::<i32>().ok_or_else(corrupt)?;
        let orderings = orderings.as_list_opt::<i32>().ok_or_else(corrupt)?;
        let heaps = heaps.as_binary_opt::<i32>().ok_or_else(corrupt)?;
        let keys = self.encoder.encode(orderings.values())?;
        for row in 0..rows {
            if heaps.is_null(row) || values.is_null(row) || orderings.is_null(row) {
                continue;
            }
            let group = ids.map_or(0, |ids| ids[row]);
            let heap = heaps.value(row);
            let word = |position: usize| -> Result<usize> {
                let bytes = heap.get(position * 4..position * 4 + 4);
                let bytes = bytes.and_then(|b| <[u8; 4]>::try_from(b).ok());
                usize::try_from(i32::from_le_bytes(bytes.ok_or_else(corrupt)?))
                    .map_err(|_| corrupt())
            };
            let value_start = values.value_offsets()[row] as usize;
            let value_length = values.value_length(row) as usize;
            let ordering_start = orderings.value_offsets()[row] as usize;
            let ordering_length = orderings.value_length(row) as usize;
            for position in 0..word(0)? {
                let index = word(position + 1)?;
                if index >= value_length || index >= ordering_length {
                    return Err(corrupt());
                }
                let at = ordering_start + index;
                if orderings.values().is_null(at) {
                    continue;
                }
                let candidate = Candidate {
                    values: values.values().as_ref(),
                    value_row: value_start + index,
                    orderings: orderings.values().as_ref(),
                    ordering_row: at,
                };
                self.offer(group, keys.row(at).as_ref(), candidate)?;
            }
        }
        Ok(())
    }
}

/// Mảng k phần tử của mỗi nhóm, ô chưa dùng là null.
fn arrays(
    data_type: &DataType,
    items: &[Option<&[u8]>],
    k: usize,
    groups: usize,
) -> Result<ArrayRef> {
    let DataType::List(field) = list_type(data_type.clone()) else {
        return Err(corrupt());
    };
    let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(k, groups));
    let values = decode(data_type, items)?;
    Ok(Arc::new(ListArray::try_new(field, offsets, values, None)?))
}

impl Accumulator for TopBy {
    fn resize(&mut self, groups: usize) {
        self.groups.resize_with(groups, Group::default);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        if self.merge {
            self.merge_rows(args, ids, rows)?;
        } else {
            self.update_rows(args, ids, rows)?;
        }
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let groups = take(&mut self.groups);
        self.held = 0;
        // Heap của mỗi nhóm dài (k + 1) * 4 byte
        let total = groups
            .len()
            .checked_mul(self.k + 1)
            .filter(|&total| total <= i32::MAX as usize / 4)
            .ok_or(EngineError::BatchTooLarge)?;
        let mut values = Vec::with_capacity(total);
        let mut orderings = Vec::with_capacity(total);
        let mut heaps = BinaryBuilder::new();
        let mut heap = Vec::new();
        let mut bytes = 0_usize;
        for group in &groups {
            heap.clear();
            heap.resize((self.k + 1) * 4, 0);
            heap[..4].copy_from_slice(&(group.heap.len() as u32).to_le_bytes());
            let (slots, _) = heap[4..].as_chunks_mut::<4>();
            for (chunk, index) in slots.iter_mut().zip(&group.heap) {
                *chunk = index.to_le_bytes();
            }
            heaps.append_value(&heap);
            for slot in &group.slots {
                bytes = bytes.saturating_add(slot.bytes());
                values.push(slot.value.as_deref());
                orderings.push(Some(&*slot.ordering));
            }
            let empty = self.k - group.slots.len();
            values.extend(std::iter::repeat_n(None, empty));
            orderings.extend(std::iter::repeat_n(None, empty));
        }
        if bytes > i32::MAX as usize {
            return Err(EngineError::BatchTooLarge);
        }
        Ok(vec![
            arrays(&self.value_type, &values, self.k, groups.len())?,
            arrays(&self.ordering_type, &orderings, self.k, groups.len())?,
            Arc::new(heaps.finish()),
        ])
    }

    fn size(&self) -> usize {
        let output = self.k.saturating_mul(SLOT_OUTPUT_BYTES);
        let slot = size_of::<Slot>() + size_of::<u32>();
        self.groups
            .capacity()
            .saturating_mul(size_of::<Group>().saturating_add(output))
            .saturating_add(self.groups.iter().map(|g| g.slots.capacity() * slot).sum())
            .saturating_add(self.held)
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int32Array, StringArray};
    use arrow::compute::cast;
    use arrow::datatypes::Int32Type;

    use super::super::StateColumn;
    use super::*;
    use crate::proto;

    fn call(function: Function, k: u32, types: &[DataType], merge: bool) -> AggregateCall {
        AggregateCall {
            function,
            mode: proto::EvalMode::Legacy,
            args: types
                .iter()
                .enumerate()
                .map(|(index, data_type)| {
                    Arc::new(StateColumn {
                        index,
                        data_type: data_type.clone(),
                    }) as _
                })
                .collect(),
            expression_id: 0,
            filter: None,
            ignore_nulls: false,
            late_overflow: false,
            merge,
            hll_precision: k,
            interval: false,
            bulk_merge: false,
            value_type: None,
        }
    }

    fn input() -> Vec<ArrayRef> {
        let values = StringArray::from(vec!["a", "b", "c", "d"]);
        let values = cast(&values, &DataType::Binary).unwrap();
        let orderings = Int32Array::from(vec![Some(10), Some(50), Some(20), None]);
        vec![values, Arc::new(orderings)]
    }

    fn run(call: &AggregateCall, args: &[ArrayRef]) -> Vec<ArrayRef> {
        let (mut buffer, _) = top_by(call).unwrap();
        buffer.resize(1);
        buffer.update(args, None, args[0].len()).unwrap();
        buffer.finish().unwrap()
    }

    // Ví dụ trong MaxByBuilder, MinByBuilder của MaxMinByK.scala: giữ b, c hoặc a, c.
    #[test]
    fn giu_k_gia_tri_va_gop_lai() {
        let types = [DataType::Binary, DataType::Int32];
        for (function, root, kept) in [
            (Function::MaxByK, 20, [20, 50]),
            (Function::MinByK, 20, [10, 20]),
        ] {
            let partial = run(&call(function, 2, &types, false), &input());
            let lists: Vec<DataType> = partial.iter().map(|a| a.data_type().clone()).collect();
            let merged = run(&call(function, 2, &lists, true), &partial);
            for state in [&partial, &merged] {
                let heap = state[2].as_binary::<i32>().value(0);
                assert_eq!(heap.len(), 12);
                assert_eq!(heap[..4], 2_i32.to_le_bytes());
                let orderings = state[1].as_list::<i32>().value(0);
                let orderings = orderings.as_primitive::<Int32Type>();
                // Gốc heap là phần tử kém nhất đang giữ
                let at = i32::from_le_bytes(heap[4..8].try_into().unwrap()) as usize;
                assert_eq!(orderings.value(at), root);
                let mut sorted = orderings.values().to_vec();
                sorted.sort_unstable();
                assert_eq!(sorted, kept.to_vec());
            }
        }
    }

    // initialize của MaxMinByK: mảng k null và heap toàn số 0.
    #[test]
    fn nhom_rong() {
        let types = [DataType::Binary, DataType::Int32];
        let args: Vec<ArrayRef> = input().iter().map(|a| a.slice(3, 1)).collect();
        let state = run(&call(Function::MaxByK, 3, &types, false), &args);
        assert_eq!(state[0].as_list::<i32>().value(0).null_count(), 3);
        assert_eq!(state[2].as_binary::<i32>().value(0), [0_u8; 16].as_slice());
    }
}
