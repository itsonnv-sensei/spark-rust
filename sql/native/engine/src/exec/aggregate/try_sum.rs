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

//! `try_sum` trên số nguyên và INTERVAL, `try_avg` trên INTERVAL. Tràn thì tổng thành null.

use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::{DataType, Int64Type};

use super::accumulator::{for_each_valid, unsupported, Accumulator, Built};
use super::AggregateCall;
use crate::error::{EngineError, Result, RowError};
use crate::proto::aggregate_call::Function;

/// Vùng đệm (sum, isEmpty) của `Sum` chế độ TRY hoặc (sum, count) của `Average`.
struct TrySum {
    sums: Vec<i64>,
    /// Đã tràn thì tổng giữ null.
    overflowed: Vec<bool>,
    /// SUM chỉ cần biết khác 0, AVG cần số dòng.
    counts: Vec<i64>,
    average: bool,
    merge: bool,
    /// INTERVAL năm tháng nên tổng phải nằm trong i32.
    narrow: bool,
    sum_type: DataType,
}

pub(super) fn try_sum(call: &AggregateCall) -> Result<Built> {
    let average = call.function == Function::TryAvgInterval;
    let Some(arg) = call.args.first() else {
        return Err(EngineError::internal("hàm gộp thiếu đối số"));
    };
    let sum_type = match arg.data_type() {
        DataType::Int32 if call.interval => DataType::Int32,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => DataType::Int64,
        other => return Err(unsupported(other)),
    };
    let second = if average {
        DataType::Int64
    } else {
        DataType::Boolean
    };
    let types = vec![sum_type.clone(), second];
    let buffer = TrySum {
        sums: Vec::new(),
        overflowed: Vec::new(),
        counts: Vec::new(),
        average,
        merge: call.merge,
        narrow: sum_type == DataType::Int32,
        sum_type,
    };
    Ok((Box::new(buffer), types))
}

/// Tổng mới, None khi tràn kiểu kết quả.
fn add(sum: i64, value: i64, narrow: bool) -> Option<i64> {
    sum.checked_add(value)
        .filter(|&sum| !narrow || i32::try_from(sum).is_ok())
}

impl Accumulator for TrySum {
    fn resize(&mut self, groups: usize) {
        self.sums.resize(groups, 0);
        self.overflowed.resize(groups, false);
        self.counts.resize(groups, 0);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let first = args
            .first()
            .ok_or_else(|| EngineError::internal("hàm gộp thiếu đối số"))?;
        let values = cast(first, &DataType::Int64)?;
        let values = values.as_primitive::<Int64Type>();
        let (sums, overflowed) = (&mut self.sums, &mut self.overflowed);
        let (counts, narrow) = (&mut self.counts, self.narrow);
        let mut push = |group: usize, value: Option<i64>| match value
            .and_then(|value| add(sums[group], value, narrow))
        {
            Some(sum) if !overflowed[group] => sums[group] = sum,
            _ => overflowed[group] = true,
        };
        if !self.merge {
            for_each_valid(ids, values.nulls(), rows, |group, row| {
                push(group, Some(values.value(row)));
                counts[group] += 1;
            });
            return Ok(None);
        }
        let second = args
            .get(1)
            .ok_or_else(|| EngineError::internal("thiếu cột đệm thứ hai"))?;
        if self.average {
            let partial = second
                .as_primitive_opt::<Int64Type>()
                .ok_or_else(|| unsupported(second.data_type()))?;
            for_each_valid(ids, None, rows, |group, row| {
                push(group, values.is_valid(row).then(|| values.value(row)));
                counts[group] = counts[group].wrapping_add(partial.value(row));
            });
        } else {
            let empty = second
                .as_boolean_opt()
                .ok_or_else(|| unsupported(second.data_type()))?;
            for_each_valid(ids, None, rows, |group, row| {
                // Vùng đệm rỗng không đổi gì, tổng null của vùng đệm khác rỗng là đã tràn
                if !empty.value(row) {
                    push(group, values.is_valid(row).then(|| values.value(row)));
                    counts[group] += 1;
                }
            });
        }
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let valid: Vec<bool> = take(&mut self.overflowed).iter().map(|&o| !o).collect();
        let sums = Int64Array::new(take(&mut self.sums).into(), Some(NullBuffer::from(valid)));
        let sums: ArrayRef = if self.sum_type == DataType::Int64 {
            Arc::new(sums)
        } else {
            cast(&sums, &self.sum_type)?
        };
        let counts = take(&mut self.counts);
        let second: ArrayRef = if self.average {
            Arc::new(Int64Array::from(counts))
        } else {
            let empty: Vec<bool> = counts.iter().map(|&count| count == 0).collect();
            Arc::new(BooleanArray::from(empty))
        };
        Ok(vec![sums, second])
    }

    fn size(&self) -> usize {
        (self.sums.capacity() + self.counts.capacity()) * size_of::<i64>()
            + self.overflowed.capacity()
    }
}

#[cfg(test)]
mod tests {
    use super::super::accumulator::new_accumulator;
    use super::super::StateColumn;
    use super::*;
    use crate::proto;

    // Giá trị của ví dụ try_sum trong Sum.scala: tổng tràn BIGINT trả null
    #[test]
    fn tran_thanh_null_va_giu_null_khi_gop() {
        let call = AggregateCall {
            function: Function::TrySum,
            mode: proto::EvalMode::Legacy,
            args: vec![Arc::new(StateColumn {
                index: 0,
                data_type: DataType::Int64,
            })],
            expression_id: 0,
            filter: None,
            ignore_nulls: false,
            late_overflow: false,
            merge: false,
            hll_precision: 0,
            interval: false,
            bulk_merge: false,
            value_type: None,
        };
        let (mut buffer, _) = new_accumulator(&call).unwrap();
        buffer.resize(3);
        let input: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(i64::MAX),
            Some(1),
            Some(-5),
            None,
        ]));
        buffer.update(&[input], Some(&[0, 0, 0, 1]), 4).unwrap();
        let result = buffer.finish().unwrap();
        let sums = result[0].as_primitive::<Int64Type>();
        let empty = result[1].as_boolean();
        assert!(sums.is_null(0) && !empty.value(0));
        assert_eq!((sums.value(1), empty.value(1)), (0, true));
        assert_eq!((sums.value(2), empty.value(2)), (0, true));
    }
}
