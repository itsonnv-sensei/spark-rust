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

//! Vùng đệm của `BloomFilterAggregate`: một cột BINARY theo định dạng `writeTo` của bộ lọc.

use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder};
use arrow::datatypes::{DataType, Int16Type, Int32Type, Int64Type, Int8Type};

use super::accumulator::{unsupported, Accumulator, Built};
use super::AggregateCall;
use crate::bloom::{serialized_len, BloomFilter, BloomShape};
use crate::error::{EngineError, Result, RowError};

/// Số từ lớn nhất mà một bộ lọc dạng byte còn nằm trong offset i32.
const MAX_WORDS: usize = (i32::MAX as usize - 16) / 8;

fn corrupt() -> EngineError {
    EngineError::internal("đầu vào của bloom_filter_agg không đúng định dạng")
}

struct Blooms {
    shape: BloomShape,
    merge: bool,
    /// Bước cuối: bộ lọc không bit nào bật thành null.
    nullable_result: bool,
    /// None cho tới khi nhóm nhận giá trị đầu tiên.
    groups: Vec<Option<BloomFilter>>,
    held: usize,
}

/// `hll_precision` là số từ, `expression_id` là số hàm băm dịch trái 2 bit rồi cộng phiên bản.
pub(super) fn bloom(call: &AggregateCall) -> Result<Built> {
    let shape = BloomShape {
        version: call.expression_id & 3,
        hashes: (call.expression_id >> 2) as i32,
        words: call.hll_precision as usize,
    };
    if shape.version == 0 || shape.hashes < 1 || !(1..=MAX_WORDS).contains(&shape.words) {
        return Err(EngineError::internal("tham số bộ lọc bloom không hợp lệ"));
    }
    let [arg] = call.args.as_slice() else {
        return Err(EngineError::internal("bloom_filter_agg nhận một đối số"));
    };
    match (call.merge, arg.data_type()) {
        (true, DataType::Binary) => {}
        (
            false,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Binary,
        ) => {}
        (_, other) => return Err(unsupported(other)),
    }
    let buffer = Blooms {
        shape,
        merge: call.merge,
        nullable_result: call.value_type.is_some(),
        groups: Vec::new(),
        held: 0,
    };
    Ok((Box::new(buffer), vec![DataType::Binary]))
}

impl Blooms {
    /// Thêm giá trị của các dòng khác null vào bộ lọc của nhóm.
    fn each(
        &mut self,
        array: &dyn Array,
        ids: Option<&[usize]>,
        rows: usize,
        mut add: impl FnMut(&mut BloomFilter, usize) -> Result<()>,
    ) -> Result<()> {
        for row in 0..rows {
            if array.is_null(row) {
                continue;
            }
            let index = ids.map_or(0, |ids| ids[row]);
            let group = &mut self.groups[index];
            if group.is_none() {
                self.held += self.shape.words * size_of::<u64>();
            }
            let shape = self.shape;
            add(group.get_or_insert_with(|| BloomFilter::new(shape)), row)?;
        }
        Ok(())
    }

    fn consume(&mut self, arg: &ArrayRef, ids: Option<&[usize]>, rows: usize) -> Result<()> {
        macro_rules! longs {
            ($kind:ty) => {{
                let values = arg.as_primitive_opt::<$kind>().ok_or_else(corrupt)?;
                self.each(values, ids, rows, |filter, row| {
                    filter.put_long(i64::from(values.value(row)));
                    Ok(())
                })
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
                self.each(values, ids, rows, |filter, row| {
                    if !merge {
                        filter.put_binary(values.value(row));
                    } else if !filter.merge(values.value(row)) {
                        return Err(corrupt());
                    }
                    Ok(())
                })
            }
        }
    }
}

impl Accumulator for Blooms {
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

    /// Vùng đệm luôn khác null, nhóm chưa nhận giá trị là bộ lọc toàn bit 0.
    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        self.output(false)
    }

    fn finish_results(&mut self) -> Result<Vec<ArrayRef>> {
        self.output(self.nullable_result)
    }

    fn size(&self) -> usize {
        self.groups
            .capacity()
            .saturating_mul(size_of::<Option<BloomFilter>>())
            .saturating_add(self.held)
    }
}

impl Blooms {
    fn output(&mut self, nullable: bool) -> Result<Vec<ArrayRef>> {
        let groups = take(&mut self.groups);
        self.held = 0;
        let length = serialized_len(self.shape);
        let bytes = groups.len().checked_mul(length);
        let Some(bytes) = bytes.filter(|&bytes| bytes <= i32::MAX as usize) else {
            return Err(EngineError::BatchTooLarge);
        };
        let mut buffers = BinaryBuilder::with_capacity(groups.len(), bytes);
        let mut encoded = Vec::with_capacity(length);
        let empty = BloomFilter::new(self.shape);
        for group in &groups {
            let filter = group.as_ref().unwrap_or(&empty);
            if nullable && filter.is_empty() {
                buffers.append_null();
                continue;
            }
            encoded.clear();
            filter.write(&mut encoded);
            buffers.append_value(&encoded);
        }
        Ok(vec![Arc::new(buffers.finish())])
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::Int64Array;

    use super::super::StateColumn;
    use super::*;
    use crate::proto;
    use crate::proto::aggregate_call::Function;

    fn call(data_type: DataType, merge: bool, result: bool) -> AggregateCall {
        AggregateCall {
            function: Function::BloomFilter,
            mode: proto::EvalMode::Legacy,
            args: vec![Arc::new(StateColumn {
                index: 0,
                data_type,
            }) as _],
            expression_id: (3 << 2) | 3,
            filter: None,
            ignore_nulls: false,
            late_overflow: false,
            merge,
            hll_precision: 4,
            interval: false,
            bulk_merge: false,
            value_type: result.then_some(DataType::Binary),
        }
    }

    // BloomFilterAggregate.eval: không giá trị nào thì null, vùng đệm vẫn là bộ lọc rỗng
    #[test]
    fn nhom_rong_va_gop_vung_dem() {
        let input: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));
        let (mut partial, _) = bloom(&call(DataType::Int64, false, false)).unwrap();
        partial.resize(2);
        partial.update(&[input], Some(&[0, 1]), 2).unwrap();
        let state = partial.finish().unwrap();
        assert_eq!(state[0].null_count(), 0);
        let (mut last, _) = bloom(&call(DataType::Binary, true, true)).unwrap();
        last.resize(2);
        last.update(&state, Some(&[0, 1]), 2).unwrap();
        let result = last.finish_results().unwrap();
        assert!(result[0].is_valid(0) && result[0].is_null(1));
        assert_eq!(
            result[0].as_binary::<i32>().value(0),
            state[0].as_binary::<i32>().value(0)
        );
    }
}
