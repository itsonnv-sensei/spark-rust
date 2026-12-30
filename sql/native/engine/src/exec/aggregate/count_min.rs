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

//! Vùng đệm của `CountMinSketchAgg`: một cột BINARY theo định dạng `writeTo` phiên bản 1.

use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder};
use arrow::datatypes::{DataType, Int16Type, Int32Type, Int64Type, Int8Type};

use super::accumulator::{unsupported, Accumulator, Built};
use super::AggregateCall;
use crate::bloom::hash_bytes;
use crate::error::{EngineError, Result, RowError};

/// Số ô đếm lớn nhất của một bản phác, bản lớn hơn do JVM giữ.
const MAX_CELLS: usize = 1 << 20;
/// Số nguyên tố Mersenne mà `CountMinSketchImpl` dùng để băm số nguyên.
const PRIME_MODULUS: i64 = (1 << 31) - 1;

fn corrupt() -> EngineError {
    EngineError::internal("đầu vào của count_min_sketch không đúng định dạng")
}

/// `new Random(seed).nextInt(Integer.MAX_VALUE)` gọi lần lượt cho từng hàm băm.
fn hash_functions(seed: i32, depth: usize) -> Vec<i64> {
    const MASK: u64 = (1 << 48) - 1;
    const FACTOR: u64 = 0x5_DEEC_E66D;
    let mut state = (i64::from(seed) as u64 ^ FACTOR) & MASK;
    let mut next = move || {
        state = state.wrapping_mul(FACTOR).wrapping_add(0xB) & MASK;
        (state >> 17) as i32
    };
    (0..depth)
        .map(|_| loop {
            let value = next();
            // nextInt bỏ giá trị bằng đúng cận
            if value != i32::MAX {
                break i64::from(value);
            }
        })
        .collect()
}

/// Phần chung của mọi bản phác trong một hàm: kích thước và các hàm băm.
struct Shape {
    width: usize,
    depth: usize,
    hashes: Vec<i64>,
}

struct Sketch {
    total: i64,
    /// Các hàng nối tiếp nhau, mỗi hàng `width` ô.
    table: Vec<i64>,
}

impl Shape {
    /// Phiên bản, tổng, số hàng, số cột, rồi các hàm băm và các ô.
    fn len(&self) -> usize {
        20 + 8 * self.depth + 8 * self.depth * self.width
    }

    fn empty(&self) -> Sketch {
        Sketch {
            total: 0,
            table: vec![0; self.depth * self.width],
        }
    }

    fn add_long(&self, sketch: &mut Sketch, item: i64) {
        let rows = sketch.table.chunks_exact_mut(self.width);
        for (counts, &factor) in rows.zip(&self.hashes) {
            let mut hash = factor.wrapping_mul(item);
            hash = hash.wrapping_add(hash >> 32) & PRIME_MODULUS;
            let bucket = (hash as i32 % self.width as i32) as usize;
            counts[bucket] = counts[bucket].wrapping_add(1);
        }
        sketch.total = sketch.total.wrapping_add(1);
    }

    fn add_binary(&self, sketch: &mut Sketch, item: &[u8]) {
        let first = hash_bytes(item, 0);
        let second = hash_bytes(item, first);
        let width = self.width as i32;
        let rows = sketch.table.chunks_exact_mut(self.width);
        for (row, counts) in rows.enumerate() {
            let hash = first.wrapping_add((row as i32).wrapping_mul(second));
            let bucket = (hash % width).unsigned_abs() as usize;
            counts[bucket] = counts[bucket].wrapping_add(1);
        }
        sketch.total = sketch.total.wrapping_add(1);
    }

    /// Như `mergeInPlace` của một bản đã mã hoá, false khi khác hình dạng hoặc thiếu byte.
    fn merge(&self, sketch: &mut Sketch, bytes: &[u8]) -> bool {
        // readFrom bỏ qua byte thừa phía sau
        let Some(body) = bytes.get(..self.len()) else {
            return false;
        };
        let Some((version, rest)) = body.split_first_chunk::<4>() else {
            return false;
        };
        let Some((total, rest)) = rest.split_first_chunk::<8>() else {
            return false;
        };
        let Some((depth, rest)) = rest.split_first_chunk::<4>() else {
            return false;
        };
        let Some((width, rest)) = rest.split_first_chunk::<4>() else {
            return false;
        };
        if i32::from_be_bytes(*version) != 1
            || i32::from_be_bytes(*depth) != self.depth as i32
            || i32::from_be_bytes(*width) != self.width as i32
        {
            return false;
        }
        let (words, _) = rest.as_chunks::<8>();
        let (hashes, counts) = words.split_at(self.depth);
        let hashes = hashes.iter().map(|word| i64::from_be_bytes(*word));
        if !hashes.eq(self.hashes.iter().copied()) {
            return false;
        }
        for (cell, word) in sketch.table.iter_mut().zip(counts) {
            *cell = cell.wrapping_add(i64::from_be_bytes(*word));
        }
        sketch.total = sketch.total.wrapping_add(i64::from_be_bytes(*total));
        true
    }

    /// Như `writeTo`, mọi số ghi theo big endian.
    fn write(&self, sketch: &Sketch, out: &mut Vec<u8>) {
        out.extend_from_slice(&1i32.to_be_bytes());
        out.extend_from_slice(&sketch.total.to_be_bytes());
        out.extend_from_slice(&(self.depth as i32).to_be_bytes());
        out.extend_from_slice(&(self.width as i32).to_be_bytes());
        for value in self.hashes.iter().chain(&sketch.table) {
            out.extend_from_slice(&value.to_be_bytes());
        }
    }
}

struct Sketches {
    shape: Shape,
    merge: bool,
    /// None cho tới khi nhóm nhận giá trị đầu tiên.
    groups: Vec<Option<Sketch>>,
}

/// `hll_precision` là số hàng dịch trái 24 bit cộng số cột, `expression_id` là hạt giống.
pub(super) fn count_min(call: &AggregateCall) -> Result<Built> {
    let width = (call.hll_precision & 0x00ff_ffff) as usize;
    let depth = (call.hll_precision >> 24) as usize;
    if !(1..=MAX_CELLS).contains(&(width * depth)) {
        return Err(EngineError::internal(
            "tham số count_min_sketch không hợp lệ",
        ));
    }
    let [arg] = call.args.as_slice() else {
        return Err(EngineError::internal("count_min_sketch nhận một đối số"));
    };
    match (call.merge, arg.data_type()) {
        (true, DataType::Binary) => {}
        (
            false,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Binary,
        ) => {}
        (_, other) => return Err(unsupported(other)),
    }
    let buffer = Sketches {
        shape: Shape {
            width,
            depth,
            hashes: hash_functions(call.expression_id as i32, depth),
        },
        merge: call.merge,
        groups: Vec::new(),
    };
    Ok((Box::new(buffer), vec![DataType::Binary]))
}

impl Sketches {
    /// Bản phác của một nhóm, dựng khi cần.
    fn group(&mut self, index: usize) -> (&Shape, &mut Sketch) {
        let shape = &self.shape;
        let sketch = self.groups[index].get_or_insert_with(|| shape.empty());
        (shape, sketch)
    }

    fn consume(&mut self, arg: &ArrayRef, ids: Option<&[usize]>, rows: usize) -> Result<()> {
        macro_rules! longs {
            ($kind:ty) => {{
                let values = arg.as_primitive_opt::<$kind>().ok_or_else(corrupt)?;
                for row in (0..rows).filter(|&row| values.is_valid(row)) {
                    let (shape, sketch) = self.group(ids.map_or(0, |ids| ids[row]));
                    shape.add_long(sketch, i64::from(values.value(row)));
                }
            }};
        }
        match arg.data_type() {
            DataType::Int8 => longs!(Int8Type),
            DataType::Int16 => longs!(Int16Type),
            DataType::Int32 => longs!(Int32Type),
            DataType::Int64 => longs!(Int64Type),
            _ => {
                let values = arg.as_binary_opt::<i32>().ok_or_else(corrupt)?;
                let merge = self.merge;
                for row in (0..rows).filter(|&row| values.is_valid(row)) {
                    let (shape, sketch) = self.group(ids.map_or(0, |ids| ids[row]));
                    if !merge {
                        shape.add_binary(sketch, values.value(row));
                    } else if !shape.merge(sketch, values.value(row)) {
                        return Err(corrupt());
                    }
                }
            }
        }
        Ok(())
    }
}

impl Accumulator for Sketches {
    fn resize(&mut self, groups: usize) {
        self.groups.resize_with(groups, || None);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let arg = args.first().ok_or_else(corrupt)?;
        self.consume(arg, ids, rows)?;
        Ok(None)
    }

    /// Kết quả và vùng đệm cùng dạng, nhóm chưa nhận giá trị là bản phác rỗng.
    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let groups = take(&mut self.groups);
        let length = self.shape.len();
        let bytes = groups.len().checked_mul(length);
        let Some(bytes) = bytes.filter(|&bytes| bytes <= i32::MAX as usize) else {
            return Err(EngineError::BatchTooLarge);
        };
        let mut buffers = BinaryBuilder::with_capacity(groups.len(), bytes);
        let mut encoded = Vec::with_capacity(length);
        let empty = self.shape.empty();
        for group in groups {
            encoded.clear();
            self.shape
                .write(group.as_ref().unwrap_or(&empty), &mut encoded);
            buffers.append_value(&encoded);
        }
        Ok(vec![Arc::new(buffers.finish())])
    }

    /// Tính cả nhóm chưa có giá trị, vì lúc trả ra chúng cũng chiếm đủ số byte.
    fn size(&self) -> usize {
        let handles = self.groups.capacity() * size_of::<Option<Sketch>>();
        self.groups
            .len()
            .saturating_mul(self.shape.len())
            .saturating_add(handles)
    }

    fn group_bytes(&self) -> usize {
        self.shape.len()
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, Int32Array};

    use super::super::StateColumn;
    use super::*;
    use crate::proto;
    use crate::proto::aggregate_call::Function;

    fn call(data_type: DataType, merge: bool) -> AggregateCall {
        AggregateCall {
            function: Function::CountMinSketch,
            mode: proto::EvalMode::Legacy,
            args: vec![Arc::new(StateColumn {
                index: 0,
                data_type,
            }) as _],
            // eps 0.5 và confidence 0.5 cho một hàng bốn cột, hạt giống 1
            expression_id: 1,
            filter: None,
            ignore_nulls: false,
            late_overflow: false,
            merge,
            hll_precision: (1 << 24) | 4,
            interval: false,
            bulk_merge: false,
            value_type: None,
        }
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02X}")).collect()
    }

    // Ví dụ trong @ExpressionDescription của CountMinSketchAgg
    const EXAMPLE: &str = concat!(
        "000000010000000000000003",
        "0000000100000004",
        "000000005D8D6AB9",
        "0000000000000000",
        "0000000000000002",
        "0000000000000001",
        "0000000000000000"
    );

    #[test]
    fn vi_du_cua_spark() {
        let input: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), Some(2), None, Some(1)]));
        let (mut sketch, _) = count_min(&call(DataType::Int32, false)).unwrap();
        sketch.resize(2);
        sketch.update(&[input], None, 4).unwrap();
        let result = sketch.finish().unwrap();
        let result = result[0].as_binary::<i32>();
        assert_eq!(hex(result.value(0)), EXAMPLE);
        // Nhóm không nhận giá trị vẫn có đủ hàm băm và các ô bằng 0
        assert_eq!(result.null_count(), 0);
        assert_eq!(result.value(1).len(), 60);
        assert!(result.value(1)[28..].iter().all(|&byte| byte == 0));
    }

    #[test]
    fn gop_hai_vung_dem() {
        let mut parts = Vec::new();
        for values in [vec![1, 2], vec![1]] {
            let rows = values.len();
            let input: ArrayRef = Arc::new(Int32Array::from(values));
            let (mut partial, _) = count_min(&call(DataType::Int32, false)).unwrap();
            partial.resize(1);
            partial.update(&[input], None, rows).unwrap();
            parts.push(partial.finish().unwrap().remove(0));
        }
        let (mut last, _) = count_min(&call(DataType::Binary, true)).unwrap();
        last.resize(1);
        for part in parts {
            last.update(&[part], None, 1).unwrap();
        }
        let result = last.finish().unwrap();
        assert_eq!(hex(result[0].as_binary::<i32>().value(0)), EXAMPLE);
    }

    #[test]
    fn vung_dem_khac_hinh_dang() {
        let broken: ArrayRef = Arc::new(BinaryArray::from(vec![&b"abc"[..]]));
        let (mut last, _) = count_min(&call(DataType::Binary, true)).unwrap();
        last.resize(1);
        assert!(last.update(&[broken], None, 1).is_err());
    }
}
