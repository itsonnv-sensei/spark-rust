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

//! Vùng đệm đếm theo giá trị của `percentile` và `mode`, cùng cách tính kết quả.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder};
use arrow::datatypes::{DataType, TimeUnit};

use super::accumulator::{unsupported, Accumulator, Built};
use super::unsafe_format::{decimal_value, encode_value, fixed, read_row, write_row};
use super::AggregateCall;
use crate::error::{EngineError, Result, RowError};
use crate::expr::keys::normalize_floats;
use crate::proto::aggregate_call::Function;

/// Ước lượng phần quản lý của một mục trong cây, ngoài byte của khoá.
const ENTRY_BYTES: usize = 48;

type Counts = BTreeMap<Box<[u8]>, i64>;

fn corrupt() -> EngineError {
    EngineError::internal("vùng đệm đếm giá trị không đúng định dạng")
}

/// Kiểu không lồng nhau mà hàm này so được.
pub(super) fn is_flat(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Date32
            | DataType::Timestamp(TimeUnit::Microsecond, _)
            | DataType::Binary
    )
}

/// Giá trị đã đọc ra để so theo thứ tự của Spark.
#[derive(Debug, Clone, Copy)]
pub(super) enum Scalar<'a> {
    Integer(i128),
    Float(f64),
    Bytes(&'a [u8]),
}

pub(super) fn scalar<'a>(data_type: &DataType, bytes: &'a [u8]) -> Result<Scalar<'a>> {
    Ok(match data_type {
        DataType::Boolean | DataType::Int8 => {
            Scalar::Integer(i8::from_le_bytes(fixed(bytes)?).into())
        }
        DataType::Int16 => Scalar::Integer(i16::from_le_bytes(fixed(bytes)?).into()),
        DataType::Int32 | DataType::Date32 => {
            Scalar::Integer(i32::from_le_bytes(fixed(bytes)?).into())
        }
        DataType::Int64 | DataType::Timestamp(_, _) => {
            Scalar::Integer(i64::from_le_bytes(fixed(bytes)?).into())
        }
        DataType::Float32 => Scalar::Float(f32::from_le_bytes(fixed(bytes)?).into()),
        DataType::Float64 => Scalar::Float(f64::from_le_bytes(fixed(bytes)?)),
        &DataType::Decimal128(precision, _) => Scalar::Integer(decimal_value(precision, bytes)?),
        DataType::Binary => Scalar::Bytes(bytes),
        other => return Err(unsupported(other)),
    })
}

/// NaN lớn hơn mọi số, -0.0 bằng 0.0, chuỗi so theo byte không dấu.
pub(super) fn order(left: &Scalar, right: &Scalar) -> Ordering {
    match (left, right) {
        (Scalar::Integer(a), Scalar::Integer(b)) => a.cmp(b),
        (Scalar::Float(a), Scalar::Float(b)) => a
            .partial_cmp(b)
            .unwrap_or_else(|| a.is_nan().cmp(&b.is_nan())),
        (Scalar::Bytes(a), Scalar::Bytes(b)) => a.cmp(b),
        // Cùng một cột nên không có cặp khác loại.
        _ => Ordering::Equal,
    }
}

/// Định dạng của `TypedAggregateWithHashMapAsBuffer.serialize`: độ dài big-endian rồi `UnsafeRow`.
fn serialize(counts: &Counts, value_type: &DataType, out: &mut Vec<u8>) -> Result<()> {
    for (key, count) in counts {
        let count = count.to_le_bytes();
        let start = out.len();
        out.extend_from_slice(&[0; 4]);
        let items = [Some(key.as_ref()), Some(&count[..])];
        write_row(&[value_type, &DataType::Int64], items.into_iter(), out)?;
        let length =
            i32::try_from(out.len() - start - 4).map_err(|_| EngineError::BatchTooLarge)?;
        out[start..start + 4].copy_from_slice(&length.to_be_bytes());
    }
    out.extend_from_slice(&(-1_i32).to_be_bytes());
    Ok(())
}

/// Gọi `apply(khoá, số lần)` cho từng mục của một vùng đệm.
fn read_counts<'a>(
    mut bytes: &'a [u8],
    value_type: &DataType,
    mut apply: impl FnMut(&'a [u8], i64) -> Result<()>,
) -> Result<()> {
    loop {
        let (length, rest) = bytes.split_at_checked(4).ok_or_else(corrupt)?;
        let length = i32::from_be_bytes(fixed(length)?);
        let Ok(length) = usize::try_from(length) else {
            return Ok(());
        };
        let (row, rest) = rest.split_at_checked(length).ok_or_else(corrupt)?;
        let fields = read_row(row, &[value_type, &DataType::Int64])?;
        let &[Some(key), Some(count)] = fields.as_slice() else {
            return Err(corrupt());
        };
        apply(key, i64::from_le_bytes(fixed(count)?))?;
        bytes = rest;
    }
}

/// Đếm số lần xuất hiện của từng giá trị khác null trong mỗi nhóm.
struct Counted {
    value_type: DataType,
    groups: Vec<Counts>,
    heap: usize,
    /// `mode` chuẩn hoá NaN và số 0 âm, `percentile` giữ nguyên bit như Spark.
    normalize: bool,
    merge: bool,
}

fn add(counts: &mut Counts, heap: &mut usize, key: &[u8], count: i64) {
    match counts.get_mut(key) {
        Some(total) => *total = total.wrapping_add(count),
        None => {
            *heap += key.len() + ENTRY_BYTES;
            counts.insert(key.into(), count);
        }
    }
}

pub(super) fn counted(call: &AggregateCall) -> Result<Built> {
    let (Some(value_type), [arg]) = (&call.value_type, call.args.as_slice()) else {
        return Err(EngineError::internal(
            "hàm đếm giá trị cần một đối số và kiểu giá trị",
        ));
    };
    if !is_flat(value_type) {
        return Err(unsupported(value_type));
    }
    let expected = if call.merge {
        &DataType::Binary
    } else {
        value_type
    };
    if arg.data_type() != expected {
        return Err(unsupported(arg.data_type()));
    }
    let buffer = Counted {
        value_type: value_type.clone(),
        groups: Vec::new(),
        heap: 0,
        normalize: call.function == Function::ModeValues,
        merge: call.merge,
    };
    Ok((Box::new(buffer), vec![DataType::Binary]))
}

impl Accumulator for Counted {
    fn resize(&mut self, groups: usize) {
        self.groups.resize_with(groups, Counts::new);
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
        let arg = if self.normalize && !self.merge {
            normalize_floats(arg)?
        } else {
            Arc::clone(arg)
        };
        let mut key = Vec::new();
        for row in 0..rows {
            if arg.is_null(row) {
                continue;
            }
            let group = ids.map_or(0, |ids| ids[row]);
            let (counts, heap) = (&mut self.groups[group], &mut self.heap);
            if self.merge {
                let buffer = arg
                    .as_binary_opt::<i32>()
                    .ok_or_else(|| unsupported(arg.data_type()))?;
                read_counts(buffer.value(row), &self.value_type, |key, count| {
                    add(counts, heap, key, count);
                    Ok(())
                })?;
            } else {
                key.clear();
                encode_value(arg.as_ref(), row, &mut key)?;
                add(counts, heap, &key, 1);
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
        for counts in groups {
            buffer.clear();
            serialize(&counts, &self.value_type, &mut buffer)?;
            total = total.saturating_add(buffer.len());
            if total > i32::MAX as usize {
                return Err(EngineError::BatchTooLarge);
            }
            builder.append_value(&buffer);
        }
        Ok(vec![Arc::new(builder.finish())])
    }

    fn size(&self) -> usize {
        self.groups.capacity() * size_of::<Counts>() + self.heap
    }
}

/// Tham số của `percentile` và `percentile_disc`.
#[derive(Debug)]
pub(super) struct PercentileSpec {
    pub percentages: Vec<f64>,
    pub reverse: bool,
    pub discrete: bool,
    /// `spark.sql.legacy.percentileDiscCalculation`.
    pub legacy: bool,
}

fn double(value: &Scalar, data_type: &DataType) -> Result<f64> {
    Ok(match *value {
        Scalar::Float(value) => value,
        Scalar::Integer(value) => match data_type {
            // Phân tích chuỗi làm tròn đúng như `BigDecimal.doubleValue`.
            DataType::Decimal128(_, scale) => format!("{value}e{}", -i32::from(*scale))
                .parse()
                .map_err(EngineError::internal)?,
            _ => value as f64,
        },
        Scalar::Bytes(_) => return Err(unsupported(data_type)),
    })
}

/// Giá trị tại mỗi phần trăm, rỗng khi vùng đệm không có giá trị nào.
pub(super) fn percentiles(
    buffer: &[u8],
    value_type: &DataType,
    spec: &PercentileSpec,
) -> Result<Vec<f64>> {
    let mut entries: Vec<(Scalar, i64)> = Vec::new();
    read_counts(buffer, value_type, |key, count| {
        entries.push((scalar(value_type, key)?, count));
        Ok(())
    })?;
    if spec.reverse {
        entries.sort_by(|a, b| order(&b.0, &a.0));
    } else {
        entries.sort_by(|a, b| order(&a.0, &b.0));
    }
    let mut total = 0_i64;
    for entry in &mut entries {
        total = total.saturating_add(entry.1);
        entry.1 = total;
    }
    let Some(last) = entries.len().checked_sub(1) else {
        return Ok(Vec::new());
    };
    // Vị trí đầu tiên có số đếm cộng dồn không nhỏ hơn `wanted`.
    let find = |wanted: i64| entries[entries.partition_point(|e| e.1 < wanted).min(last)].0;
    spec.percentages
        .iter()
        .map(|&percentage| {
            if spec.discrete && !spec.legacy {
                let position = total as f64 * percentage;
                return double(&find(position.ceil() as i64), value_type);
            }
            let position = (total - 1) as f64 * percentage;
            let (lower, higher) = (position.floor() as i64, position.ceil() as i64);
            let low = find(lower.saturating_add(1));
            let high = find(higher.saturating_add(1));
            let low_value = double(&low, value_type)?;
            if lower == higher || spec.discrete || order(&low, &high) == Ordering::Equal {
                return Ok(low_value);
            }
            let fraction = position - lower as f64;
            Ok(low_value + fraction * (double(&high, value_type)? - low_value))
        })
        .collect()
}

/// Giá trị xuất hiện nhiều nhất, hoà thì lấy giá trị lớn nhất hoặc nhỏ nhất theo `largest`.
pub(super) fn mode<'a>(
    buffer: &'a [u8],
    value_type: &DataType,
    largest: bool,
) -> Result<Option<&'a [u8]>> {
    let wanted = if largest {
        Ordering::Greater
    } else {
        Ordering::Less
    };
    let mut best: Option<(i64, Scalar<'a>, &'a [u8])> = None;
    read_counts(buffer, value_type, |key, count| {
        let value = scalar(value_type, key)?;
        let better = best.as_ref().is_none_or(|(most, old, _)| {
            count > *most || (count == *most && order(&value, old) == wanted)
        });
        if better {
            best = Some((count, value, key));
        }
        Ok(())
    })?;
    Ok(best.map(|(_, _, key)| key))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn buffer(values: &[(i32, i64)]) -> Vec<u8> {
        let mut counts = Counts::new();
        let mut heap = 0;
        for &(value, count) in values {
            add(&mut counts, &mut heap, &value.to_le_bytes(), count);
        }
        let mut out = Vec::new();
        serialize(&counts, &DataType::Int32, &mut out).unwrap();
        out
    }

    fn spec(percentages: &[f64], discrete: bool) -> PercentileSpec {
        PercentileSpec {
            percentages: percentages.to_vec(),
            reverse: false,
            discrete,
            legacy: false,
        }
    }

    // Định dạng theo serialize của TypedAggregateWithHashMapAsBuffer trong interfaces.scala.
    #[test]
    fn luong_byte_giong_spark() {
        let mut expected = vec![0, 0, 0, 24];
        expected.extend([0; 8]);
        expected.extend([5, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend([2, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend([0xff; 4]);
        assert_eq!(buffer(&[(5, 2)]), expected);
        assert_eq!(buffer(&[]), vec![0xff; 4]);
    }

    // Ví dụ trong ExpressionDescription của Percentile.
    #[test]
    fn noi_suy_nhu_spark() {
        let input = buffer(&[(10, 1), (0, 1)]);
        let run = |wanted: PercentileSpec| percentiles(&input, &DataType::Int32, &wanted).unwrap();
        assert_eq!(run(spec(&[0.3], false)), vec![3.0]);
        assert_eq!(run(spec(&[0.25, 0.75], false)), vec![2.5, 7.5]);
        assert_eq!(run(spec(&[0.25], true)), vec![0.0]);
        let empty = percentiles(&buffer(&[]), &DataType::Int32, &spec(&[0.5], false));
        assert!(empty.unwrap().is_empty());
    }

    // Ví dụ trong ExpressionDescription của Mode.
    #[test]
    fn hoa_thi_chon_theo_chieu() {
        let input = buffer(&[(0, 1), (10, 2), (20, 2)]);
        for (largest, expected) in [(false, 10_i32), (true, 20)] {
            let found = mode(&input, &DataType::Int32, largest).unwrap();
            assert_eq!(found, Some(&expected.to_le_bytes()[..]));
        }
    }
}
