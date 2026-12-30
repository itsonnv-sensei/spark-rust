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

//! Vùng đệm HyperLogLog++ của Spark. Đối số là `xxhash64` mầm 42, ước lượng do Spark tính.

use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array};
use arrow::datatypes::{DataType, Int64Type};

use super::accumulator::{for_each_valid, unsupported, Accumulator, Built};
use super::AggregateCall;
use crate::error::{EngineError, Result, RowError};

const REGISTER_SIZE: u32 = 6;
const REGISTER_MASK: u64 = (1 << REGISTER_SIZE) - 1;
const REGISTERS_PER_WORD: usize = 10;
/// JVM chỉ gửi độ chính xác trong khoảng này để số cột đệm không quá lớn.
const PRECISION: std::ops::RangeInclusive<u32> = 4..=14;

/// Kiểm tra đối số rồi tạo vùng đệm rỗng.
pub(super) fn hyperloglog(call: &AggregateCall) -> Result<Built> {
    let precision = call.hll_precision;
    if !PRECISION.contains(&precision) {
        return Err(EngineError::internal(format!(
            "HyperLogLog++ không nhận độ chính xác {precision}"
        )));
    }
    let words = (1_usize << precision) / REGISTERS_PER_WORD + 1;
    let expected = if call.merge { words } else { 1 };
    if call.args.len() != expected {
        return Err(EngineError::internal(format!(
            "HyperLogLog++ cần {expected} đối số nhưng có {}",
            call.args.len()
        )));
    }
    if let Some(arg) = call.args.iter().find(|a| a.data_type() != &DataType::Int64) {
        return Err(unsupported(arg.data_type()));
    }
    let buffer = HyperLogLog {
        registers: Vec::new(),
        precision,
        words,
        merge: call.merge,
    };
    Ok((Box::new(buffer), vec![DataType::Int64; words]))
}

/// Đưa một giá trị băm vào các thanh ghi của một nhóm.
fn insert(words: &mut [i64], hash: u64, precision: u32) {
    let index = (hash >> (64 - precision)) as usize;
    // Bit đệm giữ số bit 0 đứng đầu không vượt quá phần còn lại của giá trị băm.
    let rest = (hash << precision) | (1 << (precision - 1));
    let rank = u64::from(rest.leading_zeros()) + 1;
    let word = &mut words[index / REGISTERS_PER_WORD];
    let shift = REGISTER_SIZE * (index % REGISTERS_PER_WORD) as u32;
    let mask = REGISTER_MASK << shift;
    let current = *word as u64;
    if rank > (current & mask) >> shift {
        *word = ((current & !mask) | (rank << shift)) as i64;
    }
}

/// Lấy giá trị lớn hơn của từng thanh ghi trong hai từ.
fn merge_word(left: i64, right: i64) -> i64 {
    let (left, right) = (left as u64, right as u64);
    (0..REGISTERS_PER_WORD as u32)
        .map(|i| REGISTER_MASK << (REGISTER_SIZE * i))
        .fold(0, |word, mask| word | (left & mask).max(right & mask)) as i64
}

struct HyperLogLog {
    /// Các từ của mọi nhóm nối liền nhau.
    registers: Vec<i64>,
    precision: u32,
    words: usize,
    merge: bool,
}

impl Accumulator for HyperLogLog {
    fn resize(&mut self, groups: usize) {
        self.registers.resize(groups.saturating_mul(self.words), 0);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let columns = args
            .iter()
            .map(|arg| {
                arg.as_primitive_opt::<Int64Type>()
                    .ok_or_else(|| unsupported(arg.data_type()))
            })
            .collect::<Result<Vec<_>>>()?;
        let (registers, width, precision) = (&mut self.registers, self.words, self.precision);
        if self.merge {
            for_each_valid(ids, None, rows, |group, row| {
                let words = &mut registers[group * width..][..width];
                for (word, column) in words.iter_mut().zip(&columns) {
                    *word = merge_word(*word, column.value(row));
                }
            });
            return Ok(None);
        }
        let hashes = columns
            .first()
            .ok_or_else(|| EngineError::internal("HyperLogLog++ thiếu đối số"))?;
        for_each_valid(ids, hashes.nulls(), rows, |group, row| {
            let words = &mut registers[group * width..][..width];
            insert(words, hashes.value(row) as u64, precision);
        });
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let registers = take(&mut self.registers);
        Ok((0..self.words)
            .map(|word| {
                let values = registers.iter().skip(word).step_by(self.words).copied();
                Arc::new(Int64Array::from_iter_values(values)) as ArrayRef
            })
            .collect())
    }

    fn size(&self) -> usize {
        self.registers.capacity() * size_of::<i64>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thanh_ghi_giong_spark() {
        let mut words = vec![0_i64; 52];
        // Giá trị băm 0 rơi vào thanh ghi 0, hạng là 64 - p + 1.
        insert(&mut words, 0, 9);
        assert_eq!(words[0], 56);
        // Toàn bit 1 rơi vào thanh ghi cuối 511, hạng 1.
        insert(&mut words, u64::MAX, 9);
        assert_eq!(words[51], 1 << 6);
        // Hạng nhỏ hơn không ghi đè.
        insert(&mut words, 1 << 54, 9);
        assert_eq!(words[0], 56);
    }

    #[test]
    fn gop_lay_thanh_ghi_lon_hon() {
        let left = 5 | (1 << 6) | (7 << 54);
        let right = 3 | (9 << 6);
        assert_eq!(merge_word(left, right), 5 | (9 << 6) | (7 << 54));
    }
}
