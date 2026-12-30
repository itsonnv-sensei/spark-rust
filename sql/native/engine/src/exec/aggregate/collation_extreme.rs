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

//! MIN, MAX, MIN_BY, MAX_BY, collect_set trên chuỗi có collation: so theo khoá, giữ chuỗi gốc.

use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder};
use arrow::datatypes::DataType;

use super::accumulator::{for_each_valid, slots, Accumulator, Built, Slots};
use super::hash_set;
use super::AggregateCall;
use crate::error::{EngineError, Result, RowError};
use crate::expr::Collation;
use crate::proto::aggregate_call::Function;

/// Mã collation mà JVM ghi vào `hll_precision`, 0 và mã lạ là None.
fn parsed(code: u32) -> Option<Collation> {
    let name = match code {
        1 => "LCASE",
        2 => "LCASE_RTRIM",
        3 => "BINARY_RTRIM",
        _ => return None,
    };
    Collation::parse(name)
}

/// Collation của collect_set, None là bỏ trùng theo byte.
pub(super) fn set_collation(call: &AggregateCall) -> Result<Option<Collation>> {
    if call.function != Function::CollectSet || call.hll_precision == 0 {
        return Ok(None);
    }
    match parsed(call.hll_precision) {
        Some(collation) if call.value_type == Some(DataType::Binary) => Ok(Some(collation)),
        _ => Err(invalid(call)),
    }
}

/// `Arrays.hashCode` của `UnsafeRow` chứa khoá, tức `CollationKeyedElement.hashCode`.
fn keyed_hash(key: &[u8]) -> i32 {
    // Null bitset, ô chứa offset 16 và độ dài, rồi khoá đệm 0 cho tròn 8 byte
    let slot = (16_u64 << 32) | key.len() as u64;
    let padding = key.len().next_multiple_of(8) - key.len();
    let row = [0_u8; 8]
        .into_iter()
        .chain(slot.to_le_bytes())
        .chain(key.iter().copied())
        .chain(std::iter::repeat_n(0, padding));
    row.fold(1_i32, |hash, byte| {
        hash.wrapping_mul(31).wrapping_add(i32::from(byte as i8))
    })
}

/// Xếp theo thứ tự duyệt của HashSet Spark, có collation thì theo hash của khoá.
pub(super) fn sort_set(
    collation: Option<Collation>,
    data_type: &DataType,
    table: usize,
    items: &mut [Option<&[u8]>],
) -> Result<()> {
    let Some(collation) = collation else {
        return hash_set::sort(data_type, table, items);
    };
    // Bảng của Spark có ít nhất 16 ô
    let mask = table.max(16) - 1;
    items.sort_by_cached_key(|item| {
        let original = item.map_or(0, |value| keyed_hash(&collation.key(value)));
        let hash = original ^ (original as u32 >> 16) as i32;
        (hash as u32 as usize & mask, hash)
    });
    Ok(())
}

/// `hll_precision` của bốn hàm này là mã collation.
pub(super) fn collated(call: &AggregateCall) -> Result<Built> {
    let collation = parsed(call.hll_precision).ok_or_else(|| invalid(call))?;
    let is_max = matches!(call.function, Function::Max | Function::MaxBy);
    let best = Texts::default();
    match (call.function, call.args.as_slice()) {
        (Function::Min | Function::Max, [arg]) if *arg.data_type() == DataType::Binary => {
            let buffer = Extreme {
                collation,
                best,
                is_max,
            };
            Ok((Box::new(buffer), vec![DataType::Binary]))
        }
        (Function::MinBy | Function::MaxBy, [value, ordering])
            if *ordering.data_type() == DataType::Binary =>
        {
            let buffer = By {
                collation,
                values: slots(value.data_type())?,
                orderings: best,
                is_max,
            };
            let types = vec![value.data_type().clone(), DataType::Binary];
            Ok((Box::new(buffer), types))
        }
        _ => Err(invalid(call)),
    }
}

fn invalid(call: &AggregateCall) -> EngineError {
    EngineError::internal(format!(
        "hàm gộp {:?} không nhận collation {}",
        call.function, call.hll_precision
    ))
}

fn strings(array: Option<&ArrayRef>) -> Result<&BinaryArray> {
    array
        .and_then(|array| array.as_binary_opt::<i32>())
        .ok_or_else(|| EngineError::internal("hàm gộp thiếu đối số chuỗi"))
}

/// Chuỗi của một nhóm: khoá để so và dạng gốc để trả ra.
struct Text {
    key: Box<[u8]>,
    value: Box<[u8]>,
}

/// Chuỗi đang chọn của mọi nhóm, None là chưa gặp dòng khác null.
#[derive(Default)]
struct Texts {
    values: Vec<Option<Text>>,
    /// Số byte của mọi chuỗi đang giữ.
    heap: usize,
}

impl Texts {
    fn resize(&mut self, groups: usize) {
        self.values.resize_with(groups, || None);
    }

    fn key(&self, group: usize) -> Option<&[u8]> {
        self.values[group].as_ref().map(|text| text.key.as_ref())
    }

    fn set(&mut self, group: usize, key: &[u8], value: &[u8]) {
        let slot = &mut self.values[group];
        let old = slot.as_ref().map_or(0, |t| t.key.len() + t.value.len());
        *slot = Some(Text {
            key: key.into(),
            value: value.into(),
        });
        self.heap = self.heap.saturating_sub(old) + key.len() + value.len();
    }

    fn finish(&mut self) -> Result<ArrayRef> {
        let values = take(&mut self.values);
        self.heap = 0;
        let total: usize = values.iter().flatten().map(|t| t.value.len()).sum();
        // Builder của Arrow panic khi offset tràn nên phải kiểm tra trước
        if total > i32::MAX as usize {
            return Err(EngineError::BatchTooLarge);
        }
        let mut builder = BinaryBuilder::with_capacity(values.len(), total);
        for text in values {
            builder.append_option(text.map(|t| t.value));
        }
        Ok(Arc::new(builder.finish()))
    }

    fn size(&self) -> usize {
        self.values.capacity() * size_of::<Option<Text>>() + self.heap
    }
}

/// MIN và MAX như `greatest`, `least`: chỉ thay khi hơn hẳn nên giữ chuỗi đến trước.
struct Extreme {
    collation: Collation,
    best: Texts,
    is_max: bool,
}

impl Accumulator for Extreme {
    fn resize(&mut self, groups: usize) {
        self.best.resize(groups);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let values = strings(args.first())?;
        let (collation, best, is_max) = (self.collation, &mut self.best, self.is_max);
        for_each_valid(ids, values.nulls(), rows, |group, row| {
            let value = values.value(row);
            let key = collation.key(value);
            let better = best.key(group).is_none_or(|old| {
                if is_max {
                    key.as_ref() > old
                } else {
                    key.as_ref() < old
                }
            });
            if better {
                best.set(group, &key, value);
            }
        });
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.best.finish()?])
    }

    fn size(&self) -> usize {
        self.best.size()
    }
}

/// MIN_BY, MAX_BY: thứ tự bằng nhau thì lấy giá trị dòng sau nhưng giữ chuỗi thứ tự dòng trước.
struct By {
    collation: Collation,
    values: Box<dyn Slots>,
    orderings: Texts,
    is_max: bool,
}

impl Accumulator for By {
    fn resize(&mut self, groups: usize) {
        self.values.resize(groups);
        self.orderings.resize(groups);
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
        let ordering = strings(Some(ordering))?;
        let (collation, is_max) = (self.collation, self.is_max);
        let (values, orderings) = (&mut self.values, &mut self.orderings);
        for_each_valid(ids, ordering.nulls(), rows, |group, row| {
            let new = ordering.value(row);
            let key = collation.key(new);
            let key = key.as_ref();
            let (old_wins, new_wins) = match orderings.key(group) {
                Some(old) if is_max => (old > key, key > old),
                Some(old) => (old < key, key < old),
                None => (false, true),
            };
            if !old_wins {
                values.store(group, row);
            }
            if new_wins {
                orderings.set(group, key, new);
            }
        });
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.values.finish()?, self.orderings.finish()?])
    }

    fn size(&self) -> usize {
        self.values.size() + self.orderings.size()
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::Int32Array;
    use arrow::datatypes::Int32Type;

    use super::*;

    fn text(values: &[Option<&str>]) -> ArrayRef {
        let values: Vec<_> = values.iter().map(|s| s.map(str::as_bytes)).collect();
        Arc::new(BinaryArray::from(values))
    }

    fn collation(name: &str) -> Collation {
        Collation::parse(name).unwrap()
    }

    // Max.updateExpressions là greatest, chỉ thay khi lớn hơn hẳn
    #[test]
    fn min_max_giu_chuoi_gap_truoc() {
        let input = text(&[Some("b"), Some("a"), None, Some("B"), Some("A ")]);
        let run = |name: &str, is_max: bool| {
            let mut buffer = Extreme {
                collation: collation(name),
                best: Texts::default(),
                is_max,
            };
            buffer.resize(1);
            let args = std::slice::from_ref(&input);
            buffer.update(args, None, input.len()).unwrap();
            buffer.finish().unwrap().remove(0)
        };
        assert_eq!(run("LCASE", true).as_ref(), text(&[Some("b")]).as_ref());
        assert_eq!(run("LCASE", false).as_ref(), text(&[Some("a")]).as_ref());
        assert_eq!(
            run("LCASE_RTRIM", false).as_ref(),
            text(&[Some("a")]).as_ref()
        );
        assert_eq!(
            run("BINARY_RTRIM", false).as_ref(),
            text(&[Some("A ")]).as_ref()
        );
    }

    // Arrays.hashCode của Java trên UnsafeRow rỗng và một byte, tính tay theo công thức 31
    #[test]
    fn hash_cua_khoa_theo_unsafe_row() {
        let java = |row: &[u8]| {
            row.iter().fold(1_i32, |h, &b| {
                h.wrapping_mul(31).wrapping_add(i32::from(b as i8))
            })
        };
        let mut row = vec![0_u8; 8];
        row.extend([0, 0, 0, 0, 16, 0, 0, 0]);
        assert_eq!(keyed_hash(b""), java(&row));
        row[8] = 1;
        row.extend([0xff, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(keyed_hash(&[0xff]), java(&row));
    }

    // CollationKeyedElement: hai chuỗi cùng khoá có cùng vị trí, thứ tự thêm giữ nguyên
    #[test]
    fn tap_xep_theo_khoa_collation() {
        let lcase = Some(collation("LCASE"));
        let sorted = |input: [&'static str; 2]| {
            let mut items = input.map(|s| Some(s.as_bytes()));
            sort_set(lcase, &DataType::Binary, 16, &mut items).unwrap();
            items
        };
        assert_eq!(sorted(["a", "A"]), [Some(&b"a"[..]), Some(&b"A"[..])]);
        assert_eq!(sorted(["A", "a"]), [Some(&b"A"[..]), Some(&b"a"[..])]);
    }

    // MaxMinBy: If(predicate) lấy giá trị mới khi bằng nhau, greatest giữ chuỗi thứ tự cũ
    #[test]
    fn max_by_bang_nhau_lay_gia_tri_dong_sau() {
        let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4]));
        let ordering = text(&[Some("x"), Some("X"), None, Some("a")]);
        let mut buffer = By {
            collation: collation("LCASE"),
            values: slots(&DataType::Int32).unwrap(),
            orderings: Texts::default(),
            is_max: true,
        };
        buffer.resize(2);
        buffer.update(&[values, ordering], None, 4).unwrap();
        let out = buffer.finish().unwrap();
        let chosen = out[0].as_primitive::<Int32Type>();
        assert_eq!(chosen.value(0), 2);
        assert!(chosen.is_null(1));
        assert_eq!(out[1].as_ref(), text(&[Some("x"), None]).as_ref());
    }
}
