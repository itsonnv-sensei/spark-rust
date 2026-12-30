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

//! Thứ tự tất định trước khi chia xoay vòng: khoá là byte của cả dòng.

use std::sync::Arc;

use arrow::array::{Array, ArrayData, ArrayRef, AsArray, BinaryArray, RecordBatch};
use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::DataType;
use datafusion_physical_plan::ExecutionPlan;
use twox_hash::XxHash64;

use super::{SortExec, SortKey};
use crate::error::{EngineError, Result};
use crate::expr::SparkExpr;

/// Băm đứng đầu khoá để phần lớn phép so chỉ cần đọc tới đây.
const HASH_BYTES: usize = 8;

/// Sắp đầu vào theo byte của cả dòng, dùng lại phần đổ đĩa của `SortExec`.
pub fn sort_by_row_bytes(
    input: Arc<dyn ExecutionPlan>,
    batch_size: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    let key = SortKey {
        expr: Arc::new(RowBytes(DataType::Binary)),
        descending: false,
        nulls_first: true,
    };
    let sort = SortExec::new(input, vec![key], None, false, schema, batch_size)?;
    Ok(Arc::new(sort))
}

/// Tám byte băm của dòng rồi tới mã hoá byte của cả dòng.
#[derive(Debug)]
struct RowBytes(DataType);

impl SparkExpr for RowBytes {
    fn data_type(&self) -> &DataType {
        &self.0
    }

    fn can_raise(&self) -> bool {
        false
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let columns = batch
            .columns()
            .iter()
            .map(Column::new)
            .collect::<Result<Vec<_>>>()?;
        let mut values = Vec::new();
        let mut offsets = Vec::with_capacity(batch.num_rows() + 1);
        offsets.push(0_i32);
        for row in 0..batch.num_rows() {
            let start = values.len();
            values.extend_from_slice(&[0; HASH_BYTES]);
            for column in &columns {
                column.append(row, &mut values);
            }
            let hash = XxHash64::oneshot(0, &values[start + HASH_BYTES..]);
            values[start..start + HASH_BYTES].copy_from_slice(&hash.to_be_bytes());
            let end = i32::try_from(values.len()).map_err(|_| EngineError::BatchTooLarge)?;
            offsets.push(end);
        }
        let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
        let array = BinaryArray::try_new(offsets, Buffer::from_vec(values), None)?;
        Ok(Arc::new(array))
    }
}

/// Một cột đã chuẩn bị sẵn để đọc byte theo dòng.
struct Column {
    array: ArrayRef,
    /// Dữ liệu và số byte mỗi giá trị của kiểu có độ rộng cố định.
    fixed: Option<(ArrayData, usize)>,
    children: Vec<Column>,
}

impl Column {
    fn new(array: &ArrayRef) -> Result<Self> {
        let mut fixed = None;
        let children = match array.data_type() {
            DataType::Boolean | DataType::Binary | DataType::Null => vec![],
            DataType::List(_) => vec![Column::new(array.as_list::<i32>().values())?],
            DataType::Map(_, _) => {
                let columns = array.as_map().entries().columns().iter();
                columns.map(Column::new).collect::<Result<_>>()?
            }
            DataType::Struct(_) => {
                let columns = array.as_struct().columns().iter();
                columns.map(Column::new).collect::<Result<_>>()?
            }
            other => {
                let width = other.primitive_width().ok_or_else(|| {
                    EngineError::internal(format!("không mã hoá được dòng kiểu {other}"))
                })?;
                fixed = Some((array.to_data(), width));
                vec![]
            }
        };
        Ok(Self {
            array: Arc::clone(array),
            fixed,
            children,
        })
    }

    /// Cờ null rồi tới giá trị, phần độ dài thay đổi có số đếm đứng trước.
    fn append(&self, row: usize, out: &mut Vec<u8>) {
        // NullType không có giá trị nào để phân biệt
        if *self.array.data_type() == DataType::Null {
            return;
        }
        if self.array.is_null(row) {
            out.push(0);
            return;
        }
        out.push(1);
        if let Some((data, width)) = &self.fixed {
            let start = (data.offset() + row) * width;
            out.extend_from_slice(&data.buffers()[0].as_slice()[start..start + width]);
            return;
        }
        match self.array.data_type() {
            DataType::Boolean => out.push(u8::from(self.array.as_boolean().value(row))),
            DataType::Binary => {
                let value = self.array.as_binary::<i32>().value(row);
                out.extend_from_slice(&(value.len() as u32).to_le_bytes());
                out.extend_from_slice(value);
            }
            DataType::List(_) => {
                let offsets = self.array.as_list::<i32>().value_offsets();
                self.append_range(offsets[row] as usize, offsets[row + 1] as usize, out);
            }
            DataType::Map(_, _) => {
                let offsets = self.array.as_map().value_offsets();
                self.append_range(offsets[row] as usize, offsets[row + 1] as usize, out);
            }
            _ => self
                .children
                .iter()
                .for_each(|child| child.append(row, out)),
        }
    }

    /// Các phần tử của ARRAY hoặc các cặp của MAP, giữ đúng thứ tự.
    fn append_range(&self, start: usize, end: usize, out: &mut Vec<u8>) {
        out.extend_from_slice(&((end - start) as u32).to_le_bytes());
        for index in start..end {
            self.children
                .iter()
                .for_each(|child| child.append(index, out));
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Float64Array, Int32Array, ListArray};
    use arrow::datatypes::{Field, Int32Type, Schema};

    use super::*;

    fn encode(column: ArrayRef) -> Vec<Vec<u8>> {
        let field = Field::new("a", column.data_type().clone(), true);
        let schema = Arc::new(Schema::new(vec![field]));
        let batch = RecordBatch::try_new(schema, vec![column]).unwrap();
        let keys = RowBytes(DataType::Binary).evaluate(&batch).unwrap();
        let keys = keys.as_binary::<i32>();
        (0..keys.len())
            .map(|row| keys.value(row)[HASH_BYTES..].to_vec())
            .collect()
    }

    /// Spark so byte của UnsafeRow (ShuffleExchangeExec), nên -0.0 khác 0.0 và null khác 0.
    #[test]
    fn khac_byte_thi_khac_khoa() {
        let doubles = Float64Array::from(vec![Some(0.0), Some(-0.0), None, Some(f64::NAN)]);
        let keys = encode(Arc::new(doubles));
        for (i, a) in keys.iter().enumerate() {
            for b in &keys[i + 1..] {
                assert_ne!(a, b);
            }
        }
        let ints = encode(Arc::new(Int32Array::from(vec![Some(0), None, Some(0)])));
        assert_eq!(ints[0], ints[2]);
        assert_ne!(ints[0], ints[1]);
    }

    #[test]
    fn mang_cat_lat_van_doc_dung_phan_tu() {
        let list = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1)]),
            Some(vec![]),
            None,
            Some(vec![Some(1)]),
        ]);
        let keys = encode(Arc::new(list.slice(1, 3)));
        assert_eq!(keys[0], vec![1, 0, 0, 0, 0]);
        assert_eq!(keys[1], vec![0]);
        assert_eq!(keys[2], vec![1, 1, 0, 0, 0, 1, 1, 0, 0, 0]);
    }
}
