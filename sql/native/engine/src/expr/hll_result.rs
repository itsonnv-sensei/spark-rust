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

//! Ước lượng của `approx_count_distinct` từ vùng đệm, theo `HyperLogLogPlusPlusHelper.query`.

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Int64Type};

use super::hll_tables::{BIAS_DATA, RAW_ESTIMATE_DATA, THRESHOLDS};
use super::{compile, CompileContext, ExprRef, SparkExpr};
use crate::error::{EngineError, Result};
use crate::proto;

const REGISTER_SIZE: u32 = 6;
const REGISTER_MASK: u64 = (1 << REGISTER_SIZE) - 1;
const REGISTERS_PER_WORD: u32 = 10;
/// Số điểm dùng để nội suy độ lệch.
const K: usize = 6;
/// Cùng khoảng độ chính xác với vùng đệm.
const PRECISION: std::ops::RangeInclusive<u32> = 4..=14;

#[derive(Debug)]
struct HllEstimate {
    words: Vec<ExprRef>,
    precision: u32,
}

/// Dựng biểu thức ước lượng, `words` là các cột BIGINT của vùng đệm đã gộp.
pub(super) fn hll_estimate(
    data_type: DataType,
    node: &proto::HllEstimate,
    context: &CompileContext,
) -> Result<ExprRef> {
    let words = node
        .words
        .iter()
        .map(|word| compile(word, context))
        .collect::<Result<Vec<_>>>()?;
    let precision = node.precision;
    let fits = PRECISION.contains(&precision)
        && words.len() == (1_usize << precision) / REGISTERS_PER_WORD as usize + 1
        && words.iter().all(|w| w.data_type() == &DataType::Int64)
        && data_type == DataType::Int64;
    if !fits {
        return Err(EngineError::internal(format!(
            "ước lượng HyperLogLog++ độ chính xác {precision} không khớp {} cột đệm",
            words.len()
        )));
    }
    Ok(Arc::new(HllEstimate { words, precision }))
}

/// Vị trí tìm nhị phân. Bảng có vài chỗ không tăng nên phải dò đúng thứ tự như Java.
fn search(values: &[f64], key: f64) -> usize {
    let (mut low, mut end) = (0, values.len());
    while low < end {
        let middle = low + (end - 1 - low) / 2;
        if values[middle] < key {
            low = middle + 1;
        } else if values[middle] > key {
            end = middle;
        } else {
            return middle;
        }
    }
    low
}

/// Độ lệch trung bình của các điểm gần giá trị ước lượng thô nhất.
fn bias(estimate: f64, estimates: &[f64], biases: &[f64]) -> f64 {
    let count = estimates.len();
    let distance = |index: usize| {
        let difference = estimate - estimates[index];
        difference * difference
    };
    let mut low = (search(estimates, estimate) + 1).saturating_sub(K);
    let mut high = (low + K).min(count);
    while high < count && distance(high) < distance(low) {
        low += 1;
        high += 1;
    }
    let sum = biases[low..high].iter().fold(0.0, |sum, bias| sum + bias);
    sum / (high - low) as f64
}

/// Như `Math.round` của Java với giá trị không âm, NaN thành 0.
fn java_round(value: f64) -> i64 {
    let floor = value.floor();
    let rounded = if value - floor >= 0.5 {
        floor + 1.0
    } else {
        floor
    };
    rounded as i64
}

/// Ước lượng của một nhóm, giữ đúng thứ tự phép tính số thực của Spark.
fn query(words: impl Iterator<Item = i64>, precision: u32) -> i64 {
    let registers = 1_usize << precision;
    let m = registers as f64;
    let alpha_m2 = match precision {
        4 => 0.673 * m * m,
        5 => 0.697 * m * m,
        6 => 0.709 * m * m,
        _ => (0.7213 / (1.0 + 1.079 / m)) * m * m,
    };
    let values = words.flat_map(|word| {
        (0..REGISTERS_PER_WORD).map(move |i| (word as u64 >> (REGISTER_SIZE * i)) & REGISTER_MASK)
    });
    let mut z_inverse = 0.0_f64;
    let mut zeros = 0.0_f64;
    for value in values.take(registers) {
        // Dịch 63 bit ra số âm, giống 1L << Midx của Java.
        z_inverse += 1.0 / ((1_i64 << value) as f64);
        if value == 0 {
            zeros += 1.0;
        }
    }
    let raw = alpha_m2 / z_inverse;
    let index = (precision - 4) as usize;
    let corrected = || {
        if raw < 5.0 * m {
            raw - bias(raw, RAW_ESTIMATE_DATA[index], BIAS_DATA[index])
        } else {
            raw
        }
    };
    let estimate = if zeros > 0.0 {
        let linear = m * (m / zeros).ln();
        if linear <= THRESHOLDS[index] || raw <= 2.5 * m {
            linear
        } else {
            corrected()
        }
    } else {
        corrected()
    };
    java_round(estimate)
}

impl SparkExpr for HllEstimate {
    fn data_type(&self) -> &DataType {
        &DataType::Int64
    }

    fn can_raise(&self) -> bool {
        self.words.iter().any(|word| word.can_raise())
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let arrays = self
            .words
            .iter()
            .map(|word| word.evaluate(batch))
            .collect::<Result<Vec<_>>>()?;
        let columns = arrays
            .iter()
            .map(|array| {
                array
                    .as_primitive_opt::<Int64Type>()
                    .ok_or_else(|| EngineError::internal("cột đệm HyperLogLog++ phải là BIGINT"))
            })
            .collect::<Result<Vec<_>>>()?;
        let results = (0..batch.num_rows())
            .map(|row| query(columns.iter().map(|c| c.value(row)), self.precision));
        Ok(Arc::new(Int64Array::from_iter_values(results)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // HyperLogLogPlusPlusHelper.query: không có giá trị nào thì H = m * log(1) = 0.
    #[test]
    fn vung_dem_rong_ra_khong() {
        for precision in PRECISION {
            let words = (1_usize << precision) / 10 + 1;
            assert_eq!(query(std::iter::repeat_n(0, words), precision), 0);
        }
    }

    // Đếm tuyến tính: 512 * log(512 / 511) xấp xỉ 1.001 nên làm tròn thành 1.
    #[test]
    fn mot_thanh_ghi_ra_mot() {
        let mut words = vec![0_i64; 52];
        words[3] = 5 << 12;
        assert_eq!(query(words.into_iter(), 9), 1);
    }

    // estimateBias: nhỏ hơn mọi điểm thì lấy 6 điểm đầu, lớn hơn mọi điểm thì chỉ còn 5 điểm cuối.
    #[test]
    fn do_lech_lay_sau_diem_gan_nhat() {
        let estimates = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
        let biases = [6.0, 6.0, 6.0, 6.0, 6.0, 6.0, 60.0, 60.0];
        assert_eq!(bias(0.0, &estimates, &biases), 6.0);
        assert_eq!(bias(100.0, &estimates, &biases), 27.6);
    }

    // Math.round làm tròn nửa lên trên.
    #[test]
    fn lam_tron_nhu_java() {
        for (value, expected) in [(0.5, 1), (2.5, 3), (0.499_999_999_999_999_94, 0), (7.0, 7)] {
            assert_eq!(java_round(value), expected);
        }
    }
}
