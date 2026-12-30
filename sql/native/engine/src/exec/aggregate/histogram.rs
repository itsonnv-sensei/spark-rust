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

//! `histogram_numeric`, theo `NumericHistogram.java` và `NumericHistogramSerializer`.

use std::cmp::Ordering;
use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder, Float64Array};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Float64Type};

use super::accumulator::{unsupported, Accumulator, Built};
use super::AggregateCall;
use crate::error::{EngineError, Result, RowError};

/// Mầm cố định của Spark cho bộ sinh số ngẫu nhiên.
const SEED: u64 = 31183;
const MASK: u64 = (1 << 48) - 1;

fn corrupt() -> EngineError {
    EngineError::internal("vùng đệm của histogram_numeric không đúng định dạng")
}

/// `java.util.Random`.
struct Random(u64);

impl Random {
    fn new(seed: u64) -> Self {
        Self((seed ^ 0x5_DEEC_E66D) & MASK)
    }

    fn next(&mut self, bits: u32) -> u64 {
        self.0 = self.0.wrapping_mul(0x5_DEEC_E66D).wrapping_add(0xB) & MASK;
        self.0 >> (48 - bits)
    }

    fn next_double(&mut self) -> f64 {
        let value = (self.next(26) << 27) + self.next(27);
        value as f64 / (1_u64 << 53) as f64
    }
}

/// Thứ tự của `Double.compare`: -0.0 nhỏ hơn 0.0, NaN lớn nhất.
fn compare(left: f64, right: f64) -> Ordering {
    let bits = |value: f64| {
        if value.is_nan() {
            0x7ff8_0000_0000_0000
        } else {
            value.to_bits() as i64
        }
    };
    match left.partial_cmp(&right) {
        Some(Ordering::Equal) | None => bits(left).cmp(&bits(right)),
        Some(ordering) => ordering,
    }
}

struct Histogram {
    limit: usize,
    /// Các cặp (x, y) theo x tăng dần.
    bins: Vec<(f64, f64)>,
    random: Random,
}

impl Histogram {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            bins: Vec::new(),
            random: Random::new(SEED),
        }
    }

    fn add(&mut self, value: f64) {
        let (mut low, mut high, mut bin) = (0, self.bins.len(), 0);
        while low < high {
            bin = (low + high) / 2;
            if self.bins[bin].0 > value {
                high = bin;
            } else if self.bins[bin].0 < value {
                bin += 1;
                low = bin;
            } else {
                break;
            }
        }
        match self.bins.get_mut(bin) {
            Some(found) if found.0 == value => found.1 += 1.0,
            _ => {
                self.bins.insert(bin, (value, 1.0));
                self.trim();
            }
        }
    }

    /// Gộp hai bin gần nhau nhất cho tới khi đủ số bin, hoà thì chọn ngẫu nhiên.
    fn trim(&mut self) {
        while self.bins.len() > self.limit && self.bins.len() >= 2 {
            let mut smallest = self.bins[1].0 - self.bins[0].0;
            let (mut at, mut count) = (0, 1_u32);
            for i in 1..self.bins.len() - 1 {
                let difference = self.bins[i + 1].0 - self.bins[i].0;
                if difference < smallest {
                    (smallest, at, count) = (difference, i, 1);
                } else if difference == smallest {
                    count += 1;
                    if self.random.next_double() <= 1.0 / f64::from(count) {
                        at = i;
                    }
                }
            }
            let (x, y) = self.bins.remove(at + 1);
            let total = self.bins[at].1 + y;
            self.bins[at].0 *= self.bins[at].1 / total;
            self.bins[at].0 += x / total * y;
            self.bins[at].1 = total;
        }
    }

    /// Gộp vùng đệm đã ghi của một phần khác.
    fn merge(&mut self, buffer: &[u8]) -> Result<()> {
        let (limit, bins) = read(buffer)?;
        if self.limit == 0 || self.bins.is_empty() {
            self.limit = limit;
            self.bins = bins;
        } else {
            self.bins.extend(bins);
            self.bins.sort_by(|a, b| compare(a.0, b.0));
            self.trim();
        }
        Ok(())
    }

    fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        let limit = i32::try_from(self.limit).map_err(EngineError::internal)?;
        let used = i32::try_from(self.bins.len()).map_err(|_| EngineError::BatchTooLarge)?;
        out.extend_from_slice(&limit.to_be_bytes());
        out.extend_from_slice(&used.to_be_bytes());
        for (x, y) in &self.bins {
            out.extend_from_slice(&x.to_be_bytes());
            out.extend_from_slice(&y.to_be_bytes());
        }
        Ok(())
    }
}

/// Số bin tối đa và các cặp (x, y) trong một vùng đệm.
pub(crate) fn read(buffer: &[u8]) -> Result<(usize, Vec<(f64, f64)>)> {
    let (limit, rest) = buffer.split_first_chunk::<4>().ok_or_else(corrupt)?;
    let (used, rest) = rest.split_first_chunk::<4>().ok_or_else(corrupt)?;
    let limit = usize::try_from(i32::from_be_bytes(*limit)).map_err(|_| corrupt())?;
    let used = usize::try_from(i32::from_be_bytes(*used)).map_err(|_| corrupt())?;
    let (pairs, extra) = rest.as_chunks::<16>();
    if pairs.len() != used || !extra.is_empty() {
        return Err(corrupt());
    }
    let number = |bytes: &[u8]| -> Result<f64> {
        Ok(f64::from_be_bytes(bytes.try_into().map_err(|_| corrupt())?))
    };
    let bins = pairs
        .iter()
        .map(|pair| Ok((number(&pair[..8])?, number(&pair[8..])?)))
        .collect::<Result<_>>()?;
    Ok((limit, bins))
}

/// Đổi giá trị sang DOUBLE như `doubleValue` của Java.
fn doubles(array: &ArrayRef) -> Result<Float64Array> {
    let converted: ArrayRef = match array.data_type() {
        DataType::Float64 => Arc::clone(array),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            cast(array, &DataType::Float64)?
        }
        DataType::Float32 => cast(array, &DataType::Float64)?,
        // DATE và TIMESTAMP lấy giá trị lưu trữ
        DataType::Date32 => cast(&cast(array, &DataType::Int32)?, &DataType::Float64)?,
        DataType::Timestamp(_, _) => cast(&cast(array, &DataType::Int64)?, &DataType::Float64)?,
        &DataType::Decimal128(_, scale) => {
            let values = array.as_primitive::<arrow::datatypes::Decimal128Type>();
            // Phân tích chuỗi làm tròn đúng như `BigDecimal.doubleValue`
            let parsed = values
                .iter()
                .map(|value| {
                    value
                        .map(|v| format!("{v}e{}", -i32::from(scale)).parse::<f64>())
                        .transpose()
                })
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(EngineError::internal)?;
            Arc::new(Float64Array::from(parsed))
        }
        other => return Err(unsupported(other)),
    };
    Ok(converted.as_primitive::<Float64Type>().clone())
}

struct Numeric {
    limit: usize,
    groups: Vec<Histogram>,
    merge: bool,
}

/// Số bin nằm ở `hll_precision`.
pub(super) fn histogram(call: &AggregateCall) -> Result<Built> {
    let [arg] = call.args.as_slice() else {
        return Err(EngineError::internal("histogram_numeric cần một đối số"));
    };
    let limit = usize::try_from(call.hll_precision).map_err(EngineError::internal)?;
    if limit < 2 || (call.merge && arg.data_type() != &DataType::Binary) {
        return Err(unsupported(arg.data_type()));
    }
    let buffer = Numeric {
        limit,
        groups: Vec::new(),
        merge: call.merge,
    };
    Ok((Box::new(buffer), vec![DataType::Binary]))
}

impl Accumulator for Numeric {
    fn resize(&mut self, groups: usize) {
        let limit = self.limit;
        self.groups.resize_with(groups, || Histogram::new(limit));
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let arg = args
            .first()
            .ok_or_else(|| EngineError::internal("hàm gộp thiếu đối số"))?;
        let group = |row: usize| ids.map_or(0, |ids| ids[row]);
        if self.merge {
            let buffers = arg
                .as_binary_opt::<i32>()
                .ok_or_else(|| unsupported(arg.data_type()))?;
            for row in (0..rows).filter(|&row| buffers.is_valid(row)) {
                self.groups[group(row)].merge(buffers.value(row))?;
            }
        } else {
            let values = doubles(arg)?;
            for row in (0..rows).filter(|&row| values.is_valid(row)) {
                self.groups[group(row)].add(values.value(row));
            }
        }
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let mut builder = BinaryBuilder::new();
        let mut buffer = Vec::new();
        let mut total = 0_usize;
        for group in take(&mut self.groups) {
            buffer.clear();
            group.write(&mut buffer)?;
            total = total.saturating_add(buffer.len());
            if total > i32::MAX as usize {
                return Err(EngineError::BatchTooLarge);
            }
            builder.append_value(&buffer);
        }
        Ok(vec![Arc::new(builder.finish())])
    }

    fn size(&self) -> usize {
        let bins: usize = self.groups.iter().map(|g| g.bins.capacity()).sum();
        self.groups.capacity() * size_of::<Histogram>() + bins * size_of::<(f64, f64)>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Giá trị đầu tiên của new java.util.Random(0).nextDouble().
    #[test]
    fn so_ngau_nhien_nhu_java() {
        assert_eq!(Random::new(0).next_double(), 0.730967787376657);
    }

    // Ví dụ trong ExpressionDescription của HistogramNumeric.
    #[test]
    fn vi_du_cua_spark() {
        let mut histogram = Histogram::new(5);
        [0.0, 1.0, 2.0, 10.0]
            .into_iter()
            .for_each(|v| histogram.add(v));
        assert_eq!(
            histogram.bins,
            [(0.0, 1.0), (1.0, 1.0), (2.0, 1.0), (10.0, 1.0)]
        );
    }

    // Định dạng của NumericHistogramSerializer và phép gộp của NumericHistogram.merge.
    #[test]
    fn ghi_doc_va_gop() {
        let mut part = Histogram::new(2);
        [0.0, 1.0, 10.0].into_iter().for_each(|v| part.add(v));
        assert_eq!(part.bins, [(0.5, 2.0), (10.0, 1.0)]);
        let mut buffer = Vec::new();
        part.write(&mut buffer).unwrap();
        assert_eq!(buffer.len(), 8 + 2 * 16);
        assert_eq!(&buffer[..8], [0, 0, 0, 2, 0, 0, 0, 2]);
        let mut merged = Histogram::new(2);
        merged.merge(&buffer).unwrap();
        assert_eq!(merged.bins, part.bins);
        assert!(merged.merge(&buffer[..7]).is_err());
    }
}
