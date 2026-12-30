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

//! `first`, `last`, `max_by`, `min_by` trên ARRAY, MAP và STRUCT.

use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{new_empty_array, new_null_array, Array, ArrayRef};
use arrow::compute::interleave;
use arrow::datatypes::DataType;
use arrow::row::OwnedRow;

use super::accumulator::{for_each_valid, Accumulator, Slots};
use crate::error::{EngineError, Result, RowError};
use crate::expr::keys::KeyEncoder;

/// Nhóm chưa được chọn dòng nào trong batch hiện tại.
const NONE: usize = usize::MAX;
/// Số dòng thừa được giữ trước khi dồn lại.
const SLACK: usize = 1024;

/// Một giá trị lồng nhau của mỗi nhóm. Dòng được chọn được chép ra khỏi batch đầu vào.
pub(super) struct NestedSlots {
    data_type: DataType,
    /// Các mảng đã chép, nguồn s + 1 trong `picks` là `segments[s]`.
    segments: Vec<ArrayRef>,
    /// Vị trí giá trị của từng nhóm, nguồn 0 là null.
    picks: Vec<(usize, usize)>,
    input: Option<ArrayRef>,
    /// Dòng của batch hiện tại được chọn cho từng nhóm.
    rows: Vec<usize>,
    touched: Vec<usize>,
    held_rows: usize,
    held_bytes: usize,
}

impl NestedSlots {
    pub(super) fn new(data_type: &DataType) -> Self {
        Self {
            data_type: data_type.clone(),
            segments: Vec::new(),
            picks: Vec::new(),
            input: None,
            rows: Vec::new(),
            touched: Vec::new(),
            held_rows: 0,
            held_bytes: 0,
        }
    }

    /// Chép các dòng đã chọn của batch hiện tại rồi bỏ batch.
    fn commit(&mut self) -> Result<()> {
        let Some(input) = self.input.take() else {
            return Ok(());
        };
        if self.touched.is_empty() {
            return Ok(());
        }
        let indices: Vec<_> = self.touched.iter().map(|&g| (0, self.rows[g])).collect();
        let segment = interleave(&[input.as_ref()], &indices)?;
        self.held_rows += segment.len();
        self.held_bytes = self
            .held_bytes
            .saturating_add(segment.get_array_memory_size());
        self.segments.push(segment);
        let source = self.segments.len();
        for (position, group) in take(&mut self.touched).into_iter().enumerate() {
            self.picks[group] = (source, position);
            self.rows[group] = NONE;
        }
        // Giá trị bị thay thế vẫn nằm trong mảng cũ nên phải dồn lại định kỳ
        if self.held_rows > self.picks.len().saturating_mul(2).saturating_add(SLACK) {
            let merged = self.gather()?;
            self.held_rows = merged.len();
            self.held_bytes = merged.get_array_memory_size();
            self.segments = vec![merged];
            for (group, pick) in self.picks.iter_mut().enumerate() {
                *pick = (1, group);
            }
        }
        Ok(())
    }

    fn gather(&self) -> Result<ArrayRef> {
        if self.picks.is_empty() {
            return Ok(new_empty_array(&self.data_type));
        }
        let null = new_null_array(&self.data_type, 1);
        let mut sources: Vec<&dyn Array> = vec![null.as_ref()];
        sources.extend(self.segments.iter().map(|s| s.as_ref()));
        Ok(interleave(&sources, &self.picks)?)
    }
}

impl Slots for NestedSlots {
    fn resize(&mut self, groups: usize) {
        self.picks.resize(groups, (0, 0));
        self.rows.resize(groups, NONE);
    }

    fn load(&mut self, input: &ArrayRef) -> Result<()> {
        self.commit()?;
        self.input = Some(Arc::clone(input));
        Ok(())
    }

    fn store(&mut self, group: usize, row: usize) {
        if self.rows[group] == NONE {
            self.touched.push(group);
        }
        self.rows[group] = row;
    }

    fn finish(&mut self) -> Result<ArrayRef> {
        self.commit()?;
        let result = self.gather()?;
        self.segments.clear();
        self.picks.clear();
        self.rows.clear();
        self.held_rows = 0;
        self.held_bytes = 0;
        Ok(result)
    }

    fn size(&self) -> usize {
        self.held_bytes
            + self.picks.capacity() * size_of::<(usize, usize)>()
            + (self.rows.capacity() + self.touched.capacity()) * size_of::<usize>()
    }
}

/// MAX_BY và MIN_BY khi thứ tự là ARRAY hoặc STRUCT. Bằng nhau thì lấy giá trị của dòng sau.
pub(super) struct ByNested {
    values: Box<dyn Slots>,
    /// Giữ nguyên bit của khoá để ghi ra vùng đệm.
    orderings: NestedSlots,
    best: Vec<Option<OwnedRow>>,
    encoder: KeyEncoder,
    is_max: bool,
    key_bytes: usize,
}

impl ByNested {
    pub(super) fn new(values: Box<dyn Slots>, ordering: &DataType, is_max: bool) -> Result<Self> {
        Ok(Self {
            values,
            orderings: NestedSlots::new(ordering),
            best: Vec::new(),
            encoder: KeyEncoder::new(ordering)?,
            is_max,
            key_bytes: 0,
        })
    }
}

impl Accumulator for ByNested {
    fn resize(&mut self, groups: usize) {
        self.values.resize(groups);
        self.orderings.resize(groups);
        self.best.resize_with(groups, || None);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let [value, ordering] = args else {
            return Err(EngineError::internal("MAX_BY và MIN_BY cần hai đối số"));
        };
        self.values.load(value)?;
        self.orderings.load(ordering)?;
        let keys = self.encoder.encode(ordering)?;
        let nulls = ordering.logical_nulls();
        let (values, orderings, best) = (&mut self.values, &mut self.orderings, &mut self.best);
        let (is_max, key_bytes) = (self.is_max, &mut self.key_bytes);
        for_each_valid(ids, nulls.as_ref(), rows, |group, row| {
            let new = keys.row(row);
            let (old_wins, new_wins) = match &best[group] {
                Some(old) if is_max => (old.row() > new, new > old.row()),
                Some(old) => (old.row() < new, new < old.row()),
                None => (false, true),
            };
            if !old_wins {
                values.store(group, row);
            }
            if new_wins {
                orderings.store(group, row);
                let old = best[group].replace(new.owned());
                *key_bytes += new.data().len();
                *key_bytes = key_bytes.saturating_sub(old.map_or(0, |o| o.row().data().len()));
            }
        });
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        self.best.clear();
        self.key_bytes = 0;
        Ok(vec![self.values.finish()?, self.orderings.finish()?])
    }

    fn size(&self) -> usize {
        self.values.size()
            + self.orderings.size()
            + self.key_bytes
            + self.best.capacity() * size_of::<Option<OwnedRow>>()
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{AsArray, Int32Array, ListArray};
    use arrow::datatypes::Int32Type;

    use super::*;
    use crate::types::{list_type, relabel_array};

    fn lists(values: Vec<Option<Vec<i32>>>) -> ArrayRef {
        let values = values
            .into_iter()
            .map(|v| v.map(|v| v.into_iter().map(Some).collect::<Vec<_>>()));
        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(values));
        relabel_array(&list, &list_type(DataType::Int32)).unwrap()
    }

    #[test]
    fn giu_gia_tri_qua_nhieu_batch_va_don_lai() {
        let mut slots = NestedSlots::new(&list_type(DataType::Int32));
        slots.resize(3);
        for i in 0..2000 {
            slots.load(&lists(vec![Some(vec![i]), None])).unwrap();
            slots.store(0, 0);
            if i == 0 {
                slots.store(1, 1);
            }
        }
        let result = slots.finish().unwrap();
        assert_eq!(result.len(), 3);
        let first = result.as_list::<i32>().value(0);
        assert_eq!(first.as_primitive::<Int32Type>().value(0), 1999);
        assert!(result.is_null(1) && result.is_null(2));
    }

    // MaxMinBy.updateExpressions: thứ tự bằng nhau lấy giá trị của dòng sau, null bị bỏ
    #[test]
    fn max_by_theo_khoa_mang() {
        let data_type = list_type(DataType::Int32);
        let values = Box::new(NestedSlots::new(&data_type));
        let mut buffer = ByNested::new(values, &data_type, true).unwrap();
        buffer.resize(1);
        let value = lists(vec![Some(vec![10]), Some(vec![20]), Some(vec![30])]);
        let key = lists(vec![Some(vec![2]), Some(vec![2]), None]);
        buffer.update(&[value, key], None, 3).unwrap();
        let result = buffer.finish().unwrap();
        let chosen = result[0].as_list::<i32>().value(0);
        assert_eq!(
            chosen.as_primitive::<Int32Type>(),
            &Int32Array::from(vec![20])
        );
    }
}
