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

//! `mode` không yêu cầu tất định. Giá trị được chọn phụ thuộc thứ tự ô của `OpenHashMap`,
//! nên bảng băm của Spark được dựng lại đúng từng ô.

use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder};
use arrow::datatypes::{DataType, TimeUnit};

use super::accumulator::{unsupported, Accumulator, Built};
use super::hash_set::string_hash;
use super::unsafe_format::{decode, encode_value, fixed, read_row, write_row};
use super::AggregateCall;
use crate::error::{EngineError, Result, RowError};
use crate::expr::keys::normalize_floats;

/// Số ô ban đầu và hệ số tải của `OpenHashSet`.
const INITIAL: usize = 64;
const LOAD_FACTOR: f64 = 0.7;
/// Ước lượng phần quản lý của một khoá.
const ENTRY_BYTES: usize = 48;

fn corrupt() -> EngineError {
    EngineError::internal("vùng đệm của mode không đúng định dạng")
}

/// `Hashing.murmur3_32_fixed().hashInt` của Guava.
fn hash_int(input: u32) -> u32 {
    let k1 = input
        .wrapping_mul(0xcc9e_2d51)
        .rotate_left(15)
        .wrapping_mul(0x1b87_3593);
    let mut h1 = k1.rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64);
    h1 ^= 4;
    h1 ^= h1 >> 16;
    h1 = h1.wrapping_mul(0x85eb_ca6b);
    h1 ^= h1 >> 13;
    h1 = h1.wrapping_mul(0xc2b2_ae35);
    h1 ^ (h1 >> 16)
}

/// `hashCode` của khoá đã đóng hộp trong Java. BINARY ở đây luôn là STRING.
fn java_hash(data_type: &DataType, bytes: &[u8]) -> Result<i32> {
    let long = |value: i64| (value as u64 ^ (value as u64 >> 32)) as i32;
    Ok(match data_type {
        DataType::Boolean => {
            if fixed::<1>(bytes)?[0] != 0 {
                1231
            } else {
                1237
            }
        }
        DataType::Int8 => i32::from(i8::from_le_bytes(fixed(bytes)?)),
        DataType::Int16 => i32::from(i16::from_le_bytes(fixed(bytes)?)),
        DataType::Int32 | DataType::Date32 | DataType::Float32 => i32::from_le_bytes(fixed(bytes)?),
        DataType::Int64 | DataType::Float64 | DataType::Timestamp(TimeUnit::Microsecond, _) => {
            long(i64::from_le_bytes(fixed(bytes)?))
        }
        DataType::Binary => string_hash(bytes),
        other => return Err(unsupported(other)),
    })
}

/// Khoá, số lần gặp và hash của ô.
struct Entry {
    key: Box<[u8]>,
    count: i64,
    hash: u32,
}

/// `OpenHashMap[AnyRef, Long]` không có khoá null.
#[derive(Default)]
struct CountMap {
    entries: Vec<Entry>,
    /// 0 là ô trống, ngược lại là vị trí trong `entries` cộng một.
    slots: Vec<u32>,
}

/// Ô trống đầu tiên trên đường dò bậc hai bắt đầu từ `hash`.
fn free_slot(slots: &[u32], hash: u32) -> usize {
    let mask = slots.len() - 1;
    let (mut position, mut delta) = (hash as usize & mask, 1);
    while slots[position] != 0 {
        position = (position + delta) & mask;
        delta += 1;
    }
    position
}

impl CountMap {
    /// `changeValue`, trả số byte cấp thêm.
    fn add(&mut self, data_type: &DataType, key: &[u8], count: i64) -> Result<usize> {
        let hash = hash_int(java_hash(data_type, key)? as u32);
        if self.slots.is_empty() {
            self.slots = vec![0; INITIAL];
        }
        let mask = self.slots.len() - 1;
        let (mut position, mut delta) = (hash as usize & mask, 1);
        while self.slots[position] != 0 {
            let entry = &mut self.entries[self.slots[position] as usize - 1];
            if *entry.key == *key {
                entry.count = entry.count.wrapping_add(count);
                return Ok(0);
            }
            position = (position + delta) & mask;
            delta += 1;
        }
        let index =
            u32::try_from(self.entries.len() + 1).map_err(|_| EngineError::BatchTooLarge)?;
        self.entries.push(Entry {
            key: key.into(),
            count,
            hash,
        });
        self.slots[position] = index;
        if self.entries.len() > (LOAD_FACTOR * self.slots.len() as f64) as usize {
            self.rehash();
        }
        Ok(key.len() + ENTRY_BYTES)
    }

    /// Chèn lại theo thứ tự ô cũ.
    fn rehash(&mut self) {
        let mut slots = vec![0; self.slots.len() * 2];
        for &index in self.slots.iter().filter(|&&index| index != 0) {
            let position = free_slot(&slots, self.entries[index as usize - 1].hash);
            slots[position] = index;
        }
        self.slots = slots;
    }

    /// Các phần tử theo thứ tự ô, là thứ tự duyệt của Spark.
    fn iter(&self) -> impl Iterator<Item = &Entry> {
        let used = self.slots.iter().filter(|&&index| index != 0);
        used.map(|&index| &self.entries[index as usize - 1])
    }
}

/// Các cặp khoá và số lần trong một vùng đệm, theo thứ tự ghi.
fn pairs<'a>(mut buffer: &'a [u8], value_type: &DataType) -> Result<Vec<(&'a [u8], i64)>> {
    let types = [value_type, &DataType::Int64];
    let mut pairs = Vec::new();
    loop {
        let (size, rest) = buffer.split_first_chunk::<4>().ok_or_else(corrupt)?;
        let size = i32::from_be_bytes(*size);
        if size < 0 {
            return Ok(pairs);
        }
        let (row, rest) = rest.split_at_checked(size as usize).ok_or_else(corrupt)?;
        let fields = read_row(row, &types)?;
        let &[Some(key), Some(count)] = fields.as_slice() else {
            return Err(corrupt());
        };
        pairs.push((key, i64::from_le_bytes(fixed(count)?)));
        buffer = rest;
    }
}

struct ModeHash {
    value_type: DataType,
    groups: Vec<CountMap>,
    heap: usize,
    merge: bool,
}

/// Vùng đệm là một cột BINARY do `TypedAggregateWithHashMapAsBuffer.serialize` ghi.
pub(super) fn mode_hash(call: &AggregateCall) -> Result<Built> {
    let (Some(value_type), [arg]) = (&call.value_type, call.args.as_slice()) else {
        return Err(EngineError::internal("mode cần một đối số và kiểu giá trị"));
    };
    let expected = if call.merge {
        &DataType::Binary
    } else {
        value_type
    };
    if arg.data_type() != expected {
        return Err(unsupported(arg.data_type()));
    }
    let buffer = ModeHash {
        value_type: value_type.clone(),
        groups: Vec::new(),
        heap: 0,
        merge: call.merge,
    };
    Ok((Box::new(buffer), vec![DataType::Binary]))
}

impl Accumulator for ModeHash {
    fn resize(&mut self, groups: usize) {
        self.groups.resize_with(groups, CountMap::default);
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
        // NaN và số 0 âm được chuẩn hoá trước khi làm khoá
        let arg = if self.merge {
            Arc::clone(arg)
        } else {
            normalize_floats(arg)?
        };
        let mut value = Vec::new();
        for row in 0..rows {
            if arg.is_null(row) {
                continue;
            }
            let group = &mut self.groups[ids.map_or(0, |ids| ids[row])];
            if self.merge {
                let buffer = arg
                    .as_binary_opt::<i32>()
                    .ok_or_else(|| unsupported(arg.data_type()))?;
                // Spark dựng lại bảng rồi gộp theo thứ tự ô của bảng đó
                let mut other = CountMap::default();
                for (key, count) in pairs(buffer.value(row), &self.value_type)? {
                    other.add(&self.value_type, key, count)?;
                }
                for entry in other.iter() {
                    self.heap += group.add(&self.value_type, &entry.key, entry.count)?;
                }
                continue;
            }
            value.clear();
            encode_value(arg.as_ref(), row, &mut value)?;
            self.heap += group.add(&self.value_type, &value, 1)?;
        }
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let groups = take(&mut self.groups);
        self.heap = 0;
        let types = [&self.value_type, &DataType::Int64];
        let mut builder = BinaryBuilder::new();
        let (mut buffer, mut row) = (Vec::new(), Vec::new());
        let mut total = 0_usize;
        for group in groups {
            buffer.clear();
            for entry in group.iter() {
                row.clear();
                let count = entry.count.to_le_bytes();
                let items = [Some(&*entry.key), Some(&count[..])];
                write_row(&types, items.into_iter(), &mut row)?;
                let size = i32::try_from(row.len()).map_err(|_| EngineError::BatchTooLarge)?;
                buffer.extend_from_slice(&size.to_be_bytes());
                buffer.extend_from_slice(&row);
            }
            buffer.extend_from_slice(&(-1_i32).to_be_bytes());
            total = total.saturating_add(buffer.len());
            if total > i32::MAX as usize {
                return Err(EngineError::BatchTooLarge);
            }
            builder.append_value(&buffer);
        }
        Ok(vec![Arc::new(builder.finish())])
    }

    fn size(&self) -> usize {
        self.groups.capacity() * size_of::<CountMap>() + self.heap
    }
}

/// `eval`: giá trị đầu tiên theo thứ tự ô có số lần lớn nhất.
pub(super) fn first_mode(
    buffers: &BinaryArray,
    value_type: &DataType,
    data_type: &DataType,
) -> Result<ArrayRef> {
    let mut items = Vec::with_capacity(buffers.len());
    for row in 0..buffers.len() {
        let mut best: Option<(&[u8], i64)> = None;
        if buffers.is_valid(row) {
            for (key, count) in pairs(buffers.value(row), value_type)? {
                if best.is_none_or(|(_, most)| count > most) {
                    best = Some((key, count));
                }
            }
        }
        items.push(best.map(|(key, _)| key));
    }
    decode(data_type, &items)
}

#[cfg(test)]
mod tests {
    use arrow::array::Int32Array;
    use arrow::datatypes::Int32Type;

    use super::*;

    fn run(input: ArrayRef) -> ArrayRef {
        let mut buffer = ModeHash {
            value_type: DataType::Int32,
            groups: Vec::new(),
            heap: 0,
            merge: false,
        };
        buffer.resize(1);
        let rows = input.len();
        buffer.update(&[input], None, rows).unwrap();
        buffer.finish().unwrap().remove(0)
    }

    fn evaluate(buffer: &ArrayRef) -> Option<i32> {
        let buffers = buffer.as_binary::<i32>();
        let result = first_mode(buffers, &DataType::Int32, &DataType::Int32).unwrap();
        let result = result.as_primitive::<Int32Type>();
        result.is_valid(0).then(|| result.value(0))
    }

    // Murmur3 x86 32 bit của bốn byte 0 với mầm 0.
    #[test]
    fn hash_cua_guava() {
        assert_eq!(hash_int(0), 0x2362_f9de);
    }

    // Ví dụ trong ExpressionDescription của Mode.
    #[test]
    fn vi_du_cua_spark() {
        let ints = |values: Vec<i32>| -> ArrayRef { Arc::new(Int32Array::from(values)) };
        assert_eq!(evaluate(&run(ints(vec![0, 10, 10]))), Some(10));
        // mode(col, false) trên -10, 0, 10 ra 0 vì 0 đứng ở ô đầu tiên
        assert_eq!(evaluate(&run(ints(vec![-10, 0, 10]))), Some(0));
        assert_eq!(evaluate(&run(ints(vec![]))), None);
        assert_eq!(run(ints(vec![])).as_binary::<i32>().value(0), [0xff; 4]);
    }

    // Bảng nới khi quá 44 khoá ở 64 ô và không mất khoá nào.
    #[test]
    fn noi_bang() {
        let mut map = CountMap::default();
        for value in 0..100_i32 {
            map.add(&DataType::Int32, &value.to_le_bytes(), 1).unwrap();
        }
        assert_eq!(map.slots.len(), 256);
        assert_eq!(map.iter().count(), 100);
    }
}
