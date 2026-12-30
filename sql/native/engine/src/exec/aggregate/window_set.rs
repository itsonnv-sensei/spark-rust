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

//! Tập của `collect_set` trong window, giữ đúng thứ tự duyệt của `mutable.HashSet`.

use std::collections::{HashMap, HashSet};

use arrow::array::Array;
use arrow::datatypes::DataType;

use super::hash_set;
use super::unsafe_format::encode_value;
use crate::error::Result;

/// Tập giá trị của một khung.
#[derive(Default)]
pub(crate) struct ScalaSet {
    seen: HashSet<Box<[u8]>>,
    /// Nội dung các phần tử theo thứ tự thêm, None là null.
    keys: Vec<Option<Box<[u8]>>>,
    /// Số ô của HashSet Spark ứng với tập này.
    table: usize,
    has_null: bool,
}

impl ScalaSet {
    pub(crate) fn clear(&mut self) {
        self.seen.clear();
        self.keys.clear();
        self.table = 0;
        self.has_null = false;
    }

    /// Thêm giá trị ở dòng `row`, true khi tập chưa có giá trị đó.
    pub(crate) fn add(&mut self, array: &dyn Array, row: usize) -> Result<bool> {
        // HashSet của Scala xét nới bảng trước khi biết giá trị có trùng không
        let size = self.seen.len() + usize::from(self.has_null);
        self.table = hash_set::grown(self.table, size);
        if array.is_null(row) {
            if self.has_null {
                return Ok(false);
            }
            self.has_null = true;
            self.keys.push(None);
            return Ok(true);
        }
        let mut value = Vec::new();
        encode_value(array, row, &mut value)?;
        if self.seen.contains(value.as_slice()) {
            return Ok(false);
        }
        let value: Box<[u8]> = value.into();
        self.seen.insert(value.clone());
        self.keys.push(Some(value));
        Ok(true)
    }

    /// Vị trí theo thứ tự thêm của từng phần tử, xếp theo thứ tự duyệt của tập.
    pub(crate) fn order(&self, data_type: &DataType) -> Result<Vec<usize>> {
        let mut items: Vec<Option<&[u8]>> = self.keys.iter().map(|k| k.as_deref()).collect();
        let positions: HashMap<Option<&[u8]>, usize> = items.iter().copied().zip(0..).collect();
        hash_set::sort(data_type, self.table, &mut items)?;
        Ok(items.iter().map(|item| positions[item]).collect())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::Int32Array;

    use super::*;

    // Quy tắc của mutable.HashSet 2.13, cùng ví dụ với hash_set.rs: [3, 1, 2] duyệt ra [1, 2, 3].
    #[test]
    fn thu_tu_duyet_va_bo_trung() {
        let values = Int32Array::from(vec![3, 1, 3, 2]);
        let mut set = ScalaSet::default();
        let added: Vec<bool> = (0..4).map(|i| set.add(&values, i).unwrap()).collect();
        assert_eq!(added, [true, true, false, true]);
        assert_eq!(set.order(&DataType::Int32).unwrap(), [1, 2, 0]);
        set.clear();
        assert!(set.order(&DataType::Int32).unwrap().is_empty());
    }
}
