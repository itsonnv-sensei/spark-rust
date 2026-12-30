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

//! Tìm chỗ đổi giá trị partition như DynamicPartitionDataSingleWriter so UnsafeRow.

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Int16Type, Int32Type, Int64Type, Int8Type, TimeUnit,
    TimestampMicrosecondType,
};

use crate::error::{EngineError, Result};

/// Số thực không được nhận vì UnsafeRow có thể chuẩn hoá NaN và số 0 âm.
pub(super) fn supported(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Timestamp(TimeUnit::Microsecond, _)
            | DataType::Decimal128(_, _)
            | DataType::Binary
    )
}

/// Chép giá trị partition của một dòng, không giữ lại cả batch.
pub(super) fn key(batch: &RecordBatch, columns: &[usize], row: u32) -> Result<Vec<ArrayRef>> {
    let index = UInt32Array::from(vec![row]);
    columns
        .iter()
        .map(|&column| Ok(take(batch.column(column).as_ref(), &index, None)?))
        .collect()
}

/// Số dòng đầu, tối đa limit, có cùng giá trị partition với key.
pub(super) fn prefix(
    batch: &RecordBatch,
    columns: &[usize],
    key: &[ArrayRef],
    limit: usize,
) -> Result<usize> {
    columns
        .iter()
        .zip(key)
        .try_fold(limit, |limit, (&column, key)| {
            column_prefix(batch.column(column).as_ref(), key.as_ref(), limit)
        })
}

fn column_prefix(array: &dyn Array, key: &dyn Array, limit: usize) -> Result<usize> {
    // Null chỉ bằng null, khác với chuỗi rỗng
    if key.is_null(0) {
        return Ok((0..limit).take_while(|&row| array.is_null(row)).count());
    }
    macro_rules! count {
        ($values:expr, $first:expr) => {{
            let (values, first) = ($values, $first);
            (0..limit)
                .take_while(|&row| array.is_valid(row) && values.value(row) == first)
                .count()
        }};
    }
    macro_rules! primitive {
        ($type:ty) => {
            count!(
                array.as_primitive::<$type>(),
                key.as_primitive::<$type>().value(0)
            )
        };
    }
    Ok(match array.data_type() {
        DataType::Boolean => count!(array.as_boolean(), key.as_boolean().value(0)),
        DataType::Int8 => primitive!(Int8Type),
        DataType::Int16 => primitive!(Int16Type),
        DataType::Int32 => primitive!(Int32Type),
        DataType::Int64 => primitive!(Int64Type),
        DataType::Date32 => primitive!(Date32Type),
        DataType::Timestamp(TimeUnit::Microsecond, _) => primitive!(TimestampMicrosecondType),
        DataType::Decimal128(_, _) => primitive!(Decimal128Type),
        DataType::Binary => count!(array.as_binary::<i32>(), key.as_binary::<i32>().value(0)),
        other => {
            return Err(EngineError::internal(format!(
                "ParquetWrite chưa chia partition theo kiểu {other}"
            )))
        }
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{BinaryArray, Int32Array};

    use super::*;

    #[test]
    fn null_khac_chuoi_rong_nhu_unsafe_row() {
        // UnsafeRow.equals so cả bit null nên null và chuỗi rỗng là hai nhóm
        let names: ArrayRef = Arc::new(BinaryArray::from_opt_vec(vec![
            Some(b"a".as_slice()),
            Some(b"a".as_slice()),
            None,
            None,
            Some(b"".as_slice()),
        ]));
        let ids: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 2, 2, 2]));
        let batch = RecordBatch::try_from_iter(vec![("p", names), ("q", ids)]).unwrap();
        let first = key(&batch, &[0], 0).unwrap();
        assert_eq!(prefix(&batch, &[0], &first, 5).unwrap(), 2);
        let rest = batch.slice(2, 3);
        let second = key(&rest, &[0], 0).unwrap();
        assert_eq!(prefix(&rest, &[0], &second, 3).unwrap(), 2);
        let both = key(&batch, &[0, 1], 0).unwrap();
        assert_eq!(prefix(&batch, &[0, 1], &both, 5).unwrap(), 1);
    }
}
