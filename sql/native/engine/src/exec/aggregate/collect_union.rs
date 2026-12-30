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

//! `collect_union`: tách phần tử của mảng rồi đưa vào đúng vùng đệm của `collect_set`.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::DataType;

use super::accumulator::{Accumulator, Built};
use super::collect::buffered;
use super::{AggregateCall, StateColumn};
use crate::error::{EngineError, Result, RowError};
use crate::proto::aggregate_call::Function;

struct CollectUnion {
    set: Box<dyn Accumulator>,
}

/// `call.value_type` là kiểu phần tử của mảng đầu vào.
pub(super) fn collect_union(call: &AggregateCall) -> Result<Built> {
    let (Some(element), [arg]) = (&call.value_type, call.args.as_slice()) else {
        return Err(EngineError::internal(
            "collect_union cần một đối số và kiểu phần tử",
        ));
    };
    let fits = match arg.data_type() {
        DataType::Binary => call.merge,
        DataType::List(field) => !call.merge && field.data_type() == element,
        _ => false,
    };
    if !fits {
        return Err(super::accumulator::unsupported(arg.data_type()));
    }
    let data_type = if call.merge {
        DataType::Binary
    } else {
        element.clone()
    };
    let inner = AggregateCall {
        function: Function::CollectSet,
        args: vec![Arc::new(StateColumn {
            index: 0,
            data_type,
        })],
        filter: None,
        // Spark luôn gộp cả tập bằng `++=`
        bulk_merge: true,
        ..call.clone()
    };
    let (set, types) = buffered(&inner)?;
    let union = CollectUnion { set };
    // Vùng đệm gộp đi thẳng vào tập, không cần tách
    Ok(if call.merge {
        (union.set, types)
    } else {
        (Box::new(union), types)
    })
}

impl Accumulator for CollectUnion {
    fn resize(&mut self, groups: usize) {
        self.set.resize(groups);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let lists = args
            .first()
            .and_then(|arg| arg.as_list_opt::<i32>())
            .ok_or_else(|| EngineError::internal("collect_union cần đối số ARRAY"))?;
        let offsets = lists.value_offsets();
        let mut indices = Vec::new();
        let mut groups = ids.map(|_| Vec::new());
        for row in 0..rows {
            if lists.is_null(row) {
                continue;
            }
            let (start, end) = (offsets[row] as u32, offsets[row + 1] as u32);
            indices.extend(start..end);
            if let (Some(groups), Some(ids)) = (&mut groups, ids) {
                groups.resize(indices.len(), ids[row]);
            }
        }
        let count = indices.len();
        let elements = take(lists.values().as_ref(), &UInt32Array::from(indices), None)?;
        self.set.update(&[elements], groups.as_deref(), count)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        self.set.finish()
    }

    fn size(&self) -> usize {
        self.set.size()
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::ListArray;
    use arrow::datatypes::Int32Type;

    use super::*;
    use crate::proto;
    use crate::types::list_type;

    fn call(args: DataType, merge: bool) -> AggregateCall {
        AggregateCall {
            function: Function::CollectUnion,
            mode: proto::EvalMode::Legacy,
            args: vec![Arc::new(StateColumn {
                index: 0,
                data_type: args,
            })],
            expression_id: 0,
            filter: None,
            ignore_nulls: true,
            late_overflow: false,
            merge,
            hll_precision: 0,
            interval: false,
            bulk_merge: false,
            value_type: Some(DataType::Int32),
        }
    }

    fn run(call: &AggregateCall, input: ArrayRef) -> ArrayRef {
        let (mut buffer, _) = collect_union(call).unwrap();
        buffer.resize(1);
        buffer
            .update(std::slice::from_ref(&input), None, input.len())
            .unwrap();
        buffer.finish().unwrap().remove(0)
    }

    fn lists(rows: Vec<Option<Vec<Option<i32>>>>) -> ArrayRef {
        let array = ListArray::from_iter_primitive::<Int32Type, _, _>(rows);
        let (_, offsets, values, nulls) = array.into_parts();
        let DataType::List(field) = list_type(DataType::Int32) else {
            unreachable!()
        };
        Arc::new(ListArray::new(field, offsets, values, nulls))
    }

    // Ví dụ của CollectUnion trong collect.scala: (1, 2), (2, 3), (1) ra ba phần tử.
    #[test]
    fn hop_cac_mang_bo_trung_va_null() {
        let input = lists(vec![
            Some(vec![Some(1), Some(2)]),
            Some(vec![Some(2), None, Some(3)]),
            None,
            Some(vec![Some(1)]),
        ]);
        let element = list_type(DataType::Int32);
        let state = run(&call(element, false), input);
        // Vùng đệm là một UnsafeRow chứa mảng, số phần tử nằm sau 16 byte đầu
        let bytes = state.as_binary::<i32>().value(0);
        assert_eq!(bytes[16..24], 3_u64.to_le_bytes());
        let merged = run(&call(DataType::Binary, true), Arc::clone(&state));
        assert_eq!(merged.as_binary::<i32>().value(0), bytes);
    }
}
