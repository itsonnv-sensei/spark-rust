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

//! `percentile_approx`: chuyển từ `QuantileSummaries` và `PercentileDigestSerializer` của Spark.

use std::cmp::Ordering;
use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder};
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use super::accumulator::{unsupported, Accumulator, Built};
use super::AggregateCall;
use crate::error::{EngineError, Result, RowError};

/// `QuantileSummaries.defaultCompressThreshold`.
const COMPRESS_THRESHOLD: i32 = 10000;
/// `QuantileSummaries.defaultHeadSize`.
const HEAD_SIZE: usize = 50000;
/// Số byte phần đầu của vùng đệm và của một mẫu.
const HEADER: usize = 24;
const SAMPLE: usize = 24;

#[derive(Debug, Clone, Copy, PartialEq)]
struct Stats {
    value: f64,
    g: i64,
    delta: i64,
}

/// `java.lang.Double.compare`: -0.0 đứng trước 0.0, mọi NaN bằng nhau và lớn nhất.
fn java_compare(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (false, false) => a.total_cmp(&b),
        (a, b) => a.cmp(&b),
    }
}

/// `SQLOrderingUtil.compareDoubles`: -0.0 bằng 0.0.
fn sql_compare(a: f64, b: f64) -> Ordering {
    if a == b {
        Ordering::Equal
    } else {
        java_compare(a, b)
    }
}

/// `compressImmut` của Spark.
fn compress_samples(samples: &[Stats], threshold: f64) -> Vec<Stats> {
    let (Some(&first), Some(&last)) = (samples.first(), samples.last()) else {
        return Vec::new();
    };
    let mut result = Vec::new();
    let mut head = last;
    // Duyệt ngược, không nén phần tử đầu và cuối
    for index in (1..samples.len().saturating_sub(1)).rev() {
        let sample = samples[index];
        let total = sample.g.wrapping_add(head.g).wrapping_add(head.delta);
        if (total as f64) < threshold {
            head.g = head.g.wrapping_add(sample.g);
        } else {
            result.push(head);
            head = sample;
        }
    }
    result.push(head);
    if sql_compare(first.value, head.value) != Ordering::Greater && samples.len() > 1 {
        result.push(first);
    }
    result.reverse();
    result
}

/// `PercentileDigest` cùng `QuantileSummaries` bên trong.
struct Digest {
    threshold: i32,
    error: f64,
    sampled: Vec<Stats>,
    count: i64,
    compressed: bool,
    head: Vec<f64>,
}

impl Digest {
    fn new(error: f64) -> Self {
        Self {
            threshold: COMPRESS_THRESHOLD,
            error,
            sampled: Vec::new(),
            count: 0,
            compressed: true,
            head: Vec::new(),
        }
    }

    fn insert(&mut self, value: f64) {
        self.head.push(value);
        self.compressed = false;
        if self.head.len() >= HEAD_SIZE {
            self.flush();
            if self.sampled.len() >= usize::try_from(self.threshold).unwrap_or(0) {
                self.compress();
            }
        }
    }

    /// `withHeadBufferInserted`.
    fn flush(&mut self) {
        if self.head.is_empty() {
            return;
        }
        let mut sorted = take(&mut self.head);
        sorted.sort_by(|a, b| java_compare(*a, *b));
        let mut merged = Vec::with_capacity(self.sampled.len() + sorted.len());
        let mut next = 0;
        for (index, &value) in sorted.iter().enumerate() {
            while next < self.sampled.len()
                && sql_compare(self.sampled[next].value, value) != Ordering::Greater
            {
                merged.push(self.sampled[next]);
                next += 1;
            }
            self.count = self.count.wrapping_add(1);
            let edge =
                merged.is_empty() || (next == self.sampled.len() && index == sorted.len() - 1);
            let delta = if edge {
                0
            } else {
                (2.0 * self.error * self.count as f64).floor() as i64
            };
            merged.push(Stats { value, g: 1, delta });
        }
        merged.extend_from_slice(&self.sampled[next..]);
        self.sampled = merged;
        self.compressed = false;
    }

    fn compress(&mut self) {
        self.flush();
        let threshold = 2.0 * self.error * self.count as f64;
        self.sampled = compress_samples(&self.sampled, threshold);
        self.compressed = true;
    }

    /// `other` đọc từ vùng đệm nên đã nén.
    fn merge(&mut self, other: Digest) {
        if !self.compressed {
            self.compress();
        }
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = other;
            return;
        }
        let error = self.error.max(other.error);
        let count = self.count.wrapping_add(other.count);
        let extra_self = (2.0 * other.error * other.count as f64).floor() as i64;
        let extra_other = (2.0 * self.error * self.count as f64).floor() as i64;
        let (left, right) = (&self.sampled, &other.sampled);
        let mut merged = Vec::with_capacity(left.len() + right.len());
        let (mut i, mut j) = (0, 0);
        while i < left.len() && j < right.len() {
            let next = if sql_compare(left[i].value, right[j].value) == Ordering::Less {
                let mut sample = left[i];
                i += 1;
                if j > 0 {
                    sample.delta = sample.delta.wrapping_add(extra_self);
                }
                sample
            } else {
                let mut sample = right[j];
                j += 1;
                if i > 0 {
                    sample.delta = sample.delta.wrapping_add(extra_other);
                }
                sample
            };
            merged.push(next);
        }
        merged.extend_from_slice(&left[i..]);
        merged.extend_from_slice(&right[j..]);
        self.sampled = compress_samples(&merged, 2.0 * error * count as f64);
        self.threshold = other.threshold;
        self.error = error;
        self.count = count;
        self.compressed = true;
    }

    fn bytes(&self) -> usize {
        self.head.capacity() * size_of::<f64>() + self.sampled.capacity() * size_of::<Stats>()
    }

    fn serialize(&mut self, out: &mut Vec<u8>) -> Result<()> {
        if !self.compressed {
            self.compress();
        }
        let length = i32::try_from(self.sampled.len()).map_err(|_| EngineError::BatchTooLarge)?;
        out.extend_from_slice(&self.threshold.to_be_bytes());
        out.extend_from_slice(&self.error.to_bits().to_be_bytes());
        out.extend_from_slice(&self.count.to_be_bytes());
        out.extend_from_slice(&length.to_be_bytes());
        for sample in &self.sampled {
            out.extend_from_slice(&sample.value.to_bits().to_be_bytes());
            out.extend_from_slice(&sample.g.to_be_bytes());
            out.extend_from_slice(&sample.delta.to_be_bytes());
        }
        Ok(())
    }

    fn deserialize(bytes: &[u8]) -> Result<Self> {
        let corrupt = || EngineError::internal("vùng đệm percentile_approx không đúng định dạng");
        let (header, rest) = bytes.split_at_checked(HEADER).ok_or_else(corrupt)?;
        let word = |bytes: &[u8], at: usize| -> Result<[u8; 8]> {
            let slice = bytes.get(at..at + 8).ok_or_else(corrupt)?;
            slice.try_into().map_err(|_| corrupt())
        };
        let half = |at: usize| -> Result<i32> {
            let slice = header.get(at..at + 4).ok_or_else(corrupt)?;
            Ok(i32::from_be_bytes(slice.try_into().map_err(|_| corrupt())?))
        };
        let length = usize::try_from(half(20)?).map_err(|_| corrupt())?;
        if length.checked_mul(SAMPLE) != Some(rest.len()) {
            return Err(corrupt());
        }
        let sampled = rest
            .as_chunks::<SAMPLE>()
            .0
            .iter()
            .map(|chunk| {
                Ok(Stats {
                    value: f64::from_bits(u64::from_be_bytes(word(chunk, 0)?)),
                    g: i64::from_be_bytes(word(chunk, 8)?),
                    delta: i64::from_be_bytes(word(chunk, 16)?),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            threshold: half(0)?,
            error: f64::from_bits(u64::from_be_bytes(word(header, 4)?)),
            sampled,
            count: i64::from_be_bytes(word(header, 12)?),
            compressed: true,
            head: Vec::new(),
        })
    }

    /// `getPercentiles`, None khi chưa có giá trị hoặc không hỏi phần trăm nào.
    fn query(&self, percentages: &[f64]) -> Option<Vec<f64>> {
        let (first, last) = (self.sampled.first()?.value, self.sampled.last()?.value);
        if self.count == 0 || percentages.is_empty() {
            return None;
        }
        let widest = self
            .sampled
            .iter()
            .map(|s| s.delta.wrapping_add(s.g))
            .max()?;
        let target = (widest / 2) as f64;
        let mut order: Vec<usize> = (0..percentages.len()).collect();
        order.sort_by(|&a, &b| java_compare(percentages[a], percentages[b]));
        let mut result = vec![0.0; percentages.len()];
        let mut index = 0;
        let mut min_rank = self.sampled[0].g;
        let end = self.sampled.len() - 1;
        for position in order {
            let percentage = percentages[position];
            result[position] = if percentage <= self.error {
                first
            } else if percentage >= 1.0 - self.error {
                last
            } else {
                let rank = (percentage * self.count as f64).ceil() as i64;
                let (mut i, mut min) = (index, min_rank);
                let mut current = self.sampled[i];
                let mut found = false;
                while i < end {
                    let max = min.wrapping_add(current.delta);
                    if max as f64 - target <= rank as f64 && rank as f64 <= min as f64 + target {
                        found = true;
                        break;
                    }
                    i += 1;
                    current = self.sampled[i];
                    min = min.wrapping_add(current.g);
                }
                if found {
                    (index, min_rank) = (i, min);
                    current.value
                } else {
                    (index, min_rank) = (end, 0);
                    last
                }
            };
        }
        Some(result)
    }
}

/// Giá trị tại từng phần trăm của một vùng đệm, None khi Spark trả null.
pub(crate) fn query(buffer: &[u8], percentages: &[f64]) -> Result<Option<Vec<f64>>> {
    Ok(Digest::deserialize(buffer)?.query(percentages))
}

/// Đổi đối số sang DOUBLE như `ApproximatePercentile.update`.
fn doubles(array: &dyn Array) -> Result<Vec<Option<f64>>> {
    macro_rules! read {
        ($kind:ty, $convert:expr) => {
            array
                .as_primitive::<$kind>()
                .iter()
                .map(|value| value.map($convert))
                .collect()
        };
    }
    Ok(match array.data_type() {
        DataType::Int8 => read!(Int8Type, f64::from),
        DataType::Int16 => read!(Int16Type, f64::from),
        DataType::Int32 => read!(Int32Type, f64::from),
        DataType::Int64 => read!(Int64Type, |v| v as f64),
        DataType::Date32 => read!(Date32Type, f64::from),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            read!(TimestampMicrosecondType, |v| v as f64)
        }
        DataType::Float32 => read!(Float32Type, f64::from),
        DataType::Float64 => read!(Float64Type, |v| v),
        // Tới 15 chữ số thì số nguyên và luỹ thừa của 10 đều đúng tuyệt đối trong DOUBLE
        &DataType::Decimal128(precision, scale) if precision <= 15 && scale >= 0 => {
            let unit = 10_f64.powi(scale.into());
            read!(Decimal128Type, |v| v as f64 / unit)
        }
        other => return Err(unsupported(other)),
    })
}

struct Quantiles {
    error: f64,
    groups: Vec<Digest>,
    heap: usize,
    merge: bool,
}

/// `hll_precision` của lời gọi mang độ chính xác `accuracy`.
pub(super) fn quantiles(call: &AggregateCall) -> Result<Built> {
    let [arg] = call.args.as_slice() else {
        return Err(EngineError::internal("percentile_approx cần một đối số"));
    };
    if call.hll_precision == 0 {
        return Err(EngineError::internal(
            "percentile_approx thiếu độ chính xác",
        ));
    }
    if call.merge && arg.data_type() != &DataType::Binary {
        return Err(unsupported(arg.data_type()));
    }
    let buffer = Quantiles {
        error: 1.0 / f64::from(call.hll_precision),
        groups: Vec::new(),
        heap: 0,
        merge: call.merge,
    };
    Ok((Box::new(buffer), vec![DataType::Binary]))
}

impl Accumulator for Quantiles {
    fn resize(&mut self, groups: usize) {
        let error = self.error;
        self.groups.resize_with(groups, || Digest::new(error));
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
        if self.merge {
            let buffers = arg
                .as_binary_opt::<i32>()
                .ok_or_else(|| unsupported(arg.data_type()))?;
            for row in (0..rows).filter(|&row| buffers.is_valid(row)) {
                let other = Digest::deserialize(buffers.value(row))?;
                let digest = &mut self.groups[ids.map_or(0, |ids| ids[row])];
                let before = digest.bytes();
                digest.merge(other);
                self.heap = (self.heap + digest.bytes()).saturating_sub(before);
            }
        } else {
            let values = doubles(arg.as_ref())?;
            for (row, value) in values.into_iter().enumerate().take(rows) {
                let Some(value) = value else {
                    continue;
                };
                let digest = &mut self.groups[ids.map_or(0, |ids| ids[row])];
                let before = digest.bytes();
                digest.insert(value);
                self.heap = (self.heap + digest.bytes()).saturating_sub(before);
            }
        }
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let groups = take(&mut self.groups);
        self.heap = 0;
        let mut builder = BinaryBuilder::new();
        let mut buffer = Vec::new();
        let mut total = 0_usize;
        for mut digest in groups {
            buffer.clear();
            digest.serialize(&mut buffer)?;
            total = total.saturating_add(buffer.len());
            if total > i32::MAX as usize {
                return Err(EngineError::BatchTooLarge);
            }
            builder.append_value(&buffer);
        }
        Ok(vec![Arc::new(builder.finish())])
    }

    fn size(&self) -> usize {
        self.groups.capacity() * size_of::<Digest>() + self.heap
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(values: &[f64], accuracy: f64) -> Digest {
        let mut digest = Digest::new(1.0 / accuracy);
        for &value in values {
            digest.insert(value);
        }
        digest
    }

    fn bytes(digest: &mut Digest) -> Vec<u8> {
        let mut out = Vec::new();
        digest.serialize(&mut out).unwrap();
        out
    }

    // Ví dụ trong ExpressionDescription của ApproximatePercentile.
    #[test]
    fn vi_du_cua_spark() {
        let buffer = bytes(&mut digest(&[0.0, 1.0, 2.0, 10.0], 100.0));
        let found = query(&buffer, &[0.5, 0.4, 0.1]).unwrap();
        assert_eq!(found, Some(vec![1.0, 1.0, 0.0]));
        let buffer = bytes(&mut digest(&[0.0, 6.0, 7.0, 9.0, 10.0], 100.0));
        assert_eq!(query(&buffer, &[0.5]).unwrap(), Some(vec![7.0]));
    }

    // Định dạng theo PercentileDigestSerializer trong ApproximatePercentile.scala.
    #[test]
    fn luong_byte_giong_spark() {
        let mut expected = 10000_i32.to_be_bytes().to_vec();
        expected.extend(0.01_f64.to_be_bytes());
        expected.extend(1_i64.to_be_bytes());
        expected.extend(1_i32.to_be_bytes());
        expected.extend(5.0_f64.to_be_bytes());
        expected.extend(1_i64.to_be_bytes());
        expected.extend(0_i64.to_be_bytes());
        assert_eq!(bytes(&mut digest(&[5.0], 100.0)), expected);
        let empty = bytes(&mut digest(&[], 100.0));
        assert_eq!(empty.len(), HEADER);
        assert_eq!(query(&empty, &[0.5]).unwrap(), None);
    }

    #[test]
    fn gop_vung_dem_giu_du_so_dem() {
        let mut total = Digest::new(0.01);
        for part in [[1.0, 3.0], [2.0, 4.0]] {
            let buffer = bytes(&mut digest(&part, 100.0));
            total.merge(Digest::deserialize(&buffer).unwrap());
        }
        assert_eq!(total.count, 4);
        assert_eq!(total.query(&[0.0, 1.0]), Some(vec![1.0, 4.0]));
        assert!(Digest::deserialize(&[0; 10]).is_err());
    }
}
