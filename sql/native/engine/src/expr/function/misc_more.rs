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

//! `time_bucket`, `from_base32`, `farm_fingerprint`, `format_number`, `make_timestamp`.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Int64Array, PrimitiveArray, TimestampMicrosecondArray,
};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Int64Type, TimeUnit, TimestampMicrosecondType,
};

use super::encoding::strings;
use super::timestamp::{civil_date, resolve, to_micros};
use super::{add_months, Call, Kernel, KernelError};
use crate::error::Result;
use crate::expr::time_zone::TimeZone;
use crate::expr::ExprRef;
use crate::proto;
use crate::proto::scalar_function::Function;

const MICROS_PER_SECOND: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;
const MICROS_PER_DAY: i64 = SECONDS_PER_DAY * MICROS_PER_SECOND;
const NANOS_PER_SECOND: i64 = 1_000_000_000;
/// Giờ địa phương vượt mức này thì kết quả chắc chắn không còn nằm trong i64 micro giây.
const MAX_LOCAL_SECONDS: u64 = (i64::MAX / MICROS_PER_SECOND + SECONDS_PER_DAY) as u64;
/// Số bước dò tối đa của khung dài từ một ngày trở lên.
const MAX_STEPS: u32 = 1_000;

#[derive(Debug)]
enum MiscKernel {
    /// Kết quả lấy kiểu của đối số thời gian.
    TimeBucket {
        zone: TimeZone,
    },
    FromBase32,
    Farm,
    FormatNumber(Pattern),
    FromDateTime {
        zone: TimeZone,
        result: DataType,
    },
}

/// `zones` rỗng nghĩa là tính theo UTC.
pub(super) fn compile(call: Call, zones: &[proto::TimeZoneRules]) -> Result<ExprRef> {
    use DataType::{Binary, Date32, Decimal128, Int16, Int32, Int64, Int8, Timestamp};
    const US: TimeUnit = TimeUnit::Microsecond;

    let zone = match zones.first() {
        Some(rules) => TimeZone::new(rules)?,
        None => TimeZone::utc(),
    };
    let result = call.data_type.clone();
    let (kernel, raises) = match (call.function, call.arg_types().as_slice(), &result) {
        (
            Function::TimeBucket,
            [Int32 | Int64, ts @ Timestamp(US, _), origin @ Timestamp(US, _)],
            Timestamp(US, _),
        ) if *ts == &result && *origin == &result => (MiscKernel::TimeBucket { zone }, true),
        (Function::FromBase32, [Binary], Binary) => (MiscKernel::FromBase32, true),
        (Function::FarmFingerprint, [Binary], Int64) => (MiscKernel::Farm, false),
        (
            Function::FormatNumberPattern,
            [Int8 | Int16 | Int32 | Int64 | Decimal128(_, 0..), Binary],
            Binary,
        ) => {
            let pattern = Pattern::parse(&call.pattern).ok_or_else(|| call.unsupported())?;
            (MiscKernel::FormatNumber(pattern), true)
        }
        (Function::MakeTimestampDateTimeZoned, [Date32, Int64, Binary], Timestamp(US, Some(_))) => {
            let kernel = MiscKernel::FromDateTime {
                zone,
                result: result.clone(),
            };
            (kernel, true)
        }
        _ => return Err(call.unsupported()),
    };
    Ok(call.null_intolerant(raises, kernel))
}

impl Kernel for MiscKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let rows = args[0].len();
        match self {
            Self::TimeBucket { zone } => {
                let buckets = cast(&args[0], &DataType::Int64)?;
                let buckets = buckets.as_primitive::<Int64Type>();
                let months = args[0].data_type() == &DataType::Int32;
                let times = args[1].as_primitive::<TimestampMicrosecondType>();
                let origins = args[2].as_primitive::<TimestampMicrosecondType>();
                let values: TimestampMicrosecondArray = rows_or_host(rows, nulls, |row| {
                    let bucket = buckets.value(row);
                    let (ts, origin) = (times.value(row), origins.value(row));
                    if months {
                        month_bucket(zone, bucket, ts, origin)
                    } else {
                        time_bucket(zone, bucket, ts, origin)
                    }
                })?;
                Ok(Arc::new(values.with_data_type(args[1].data_type().clone())))
            }
            Self::FromBase32 => {
                let texts = args[0].as_binary::<i32>();
                strings(rows, nulls, |row, out| {
                    if base32_decode(texts.value(row), out) {
                        Ok(true)
                    } else {
                        Err(KernelError::Host)
                    }
                })
            }
            Self::Farm => {
                let inputs = args[0].as_binary::<i32>();
                let values: Int64Array = rows_or_host(rows, nulls, |row| {
                    Some(fingerprint(inputs.value(row)) as i64)
                })?;
                Ok(Arc::new(values))
            }
            Self::FormatNumber(pattern) => {
                let (values, scale): (PrimitiveArray<Decimal128Type>, u32) =
                    match args[0].data_type() {
                        &DataType::Decimal128(_, scale) => (
                            args[0].as_primitive::<Decimal128Type>().clone(),
                            u32::try_from(scale).map_err(|_| KernelError::Host)?,
                        ),
                        _ => {
                            let longs = cast(&args[0], &DataType::Int64)?;
                            let longs = longs.as_primitive::<Int64Type>();
                            (longs.unary(i128::from), 0)
                        }
                    };
                strings(rows, nulls, |row, out| {
                    let text = pattern
                        .format(values.value(row), scale)
                        .ok_or(KernelError::Host)?;
                    out.extend_from_slice(text.as_bytes());
                    Ok(true)
                })
            }
            Self::FromDateTime { zone, result } => {
                let dates = args[0].as_primitive::<Date32Type>();
                let times = args[1].as_primitive::<Int64Type>();
                let values: TimestampMicrosecondArray = rows_or_host(rows, nulls, |row| {
                    let nanos = times.value(row);
                    let local = i64::from(dates.value(row)) * SECONDS_PER_DAY
                        + nanos.div_euclid(NANOS_PER_SECOND);
                    if local.unsigned_abs() > MAX_LOCAL_SECONDS {
                        return None;
                    }
                    let fraction = nanos.rem_euclid(NANOS_PER_SECOND) / 1_000;
                    to_micros(zone.local_to_utc(local), fraction)
                })?;
                Ok(Arc::new(values.with_data_type(result.clone())))
            }
        }
    }
}

/// Dòng nào không tính được thì JVM tính cả batch để ném đúng lỗi của Spark.
fn rows_or_host<T, A: FromIterator<Option<T>>>(
    rows: usize,
    nulls: Option<&NullBuffer>,
    op: impl Fn(usize) -> Option<T>,
) -> std::result::Result<A, KernelError> {
    (0..rows)
        .map(|row| {
            if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                return Ok(None);
            }
            op(row).map(Some).ok_or(KernelError::Host)
        })
        .collect()
}

/// Giờ địa phương tính bằng giây và chênh lệch đang dùng tại thời điểm đó.
fn local_seconds(zone: &TimeZone, micros: i64) -> (i64, i64) {
    let seconds = micros.div_euclid(MICROS_PER_SECOND);
    let offset = zone.offset_at(seconds);
    (seconds + offset, offset)
}

/// Đổi giờ địa phương mới về UTC như `ZonedDateTime.ofLocal`.
fn from_local(zone: &TimeZone, local: i64, offset: i64, fraction: i64) -> Option<i64> {
    if local.unsigned_abs() > MAX_LOCAL_SECONDS {
        return None;
    }
    to_micros(resolve(zone, local, offset), fraction)
}

/// Như `timestampAddDayTime`: cộng ngày theo lịch trước, phần còn lại cộng trên trục thời gian.
fn add_day_time(zone: &TimeZone, micros: i64, amount: i64) -> Option<i64> {
    let days = amount / MICROS_PER_DAY;
    let rest = amount - days * MICROS_PER_DAY;
    let moved = if days == 0 {
        micros
    } else {
        let (local, offset) = local_seconds(zone, micros);
        let local = local.checked_add(days.checked_mul(SECONDS_PER_DAY)?)?;
        from_local(zone, local, offset, micros.rem_euclid(MICROS_PER_SECOND))?
    };
    moved.checked_add(rest)
}

/// Như `timeBucketDTInterval`.
fn time_bucket(zone: &TimeZone, bucket: i64, ts: i64, origin: i64) -> Option<i64> {
    if bucket <= 0 {
        return None;
    }
    let mut index = ts.checked_sub(origin)?.div_euclid(bucket);
    let calendar = bucket >= MICROS_PER_DAY;
    let boundary = |index: i64| -> Option<i64> {
        let offset = index.checked_mul(bucket)?;
        if calendar {
            add_day_time(zone, origin, offset)
        } else {
            origin.checked_add(offset)
        }
    };
    let mut start = boundary(index)?;
    if !calendar {
        return Some(start);
    }
    // Đổi giờ làm mốc lệch khỏi lưới đều nên phải dò lại.
    let mut steps = 0;
    while start > ts {
        index = index.checked_sub(1)?;
        start = boundary(index)?;
        steps += 1;
        if steps > MAX_STEPS {
            return None;
        }
    }
    let mut next = boundary(index.checked_add(1)?)?;
    while next <= ts {
        index = index.checked_add(1)?;
        start = next;
        next = boundary(index.checked_add(1)?)?;
        steps += 1;
        if steps > MAX_STEPS {
            return None;
        }
    }
    Some(start)
}

/// Như `timeBucketYMInterval`.
fn month_bucket(zone: &TimeZone, bucket: i64, ts: i64, origin: i64) -> Option<i64> {
    if bucket <= 0 {
        return None;
    }
    let (origin_local, offset) = local_seconds(zone, origin);
    let origin_day = origin_local.div_euclid(SECONDS_PER_DAY);
    let month_number = |day: i64| {
        let (year, month, _) = civil_date(day);
        year * 12 + month
    };
    let ts_day = local_seconds(zone, ts).0.div_euclid(SECONDS_PER_DAY);
    let index = (month_number(ts_day) - month_number(origin_day)).div_euclid(bucket);
    let candidate = |index: i64| -> Option<i64> {
        let months = index.checked_mul(bucket)?;
        if months == 0 {
            return Some(origin);
        }
        let moved = add_months(origin_day, months);
        let local = origin_local.checked_add((moved - origin_day).checked_mul(SECONDS_PER_DAY)?)?;
        from_local(zone, local, offset, origin.rem_euclid(MICROS_PER_SECOND))
    };
    let start = candidate(index)?;
    if start > ts {
        candidate(index - 1)
    } else {
        Some(start)
    }
}

/// Chỉ nhận chuỗi chuẩn: chữ hoa A-Z, số 2-7 và dấu `=` ở cuối.
fn base32_decode(text: &[u8], out: &mut Vec<u8>) -> bool {
    let length = text.iter().rposition(|&b| b != b'=').map_or(0, |i| i + 1);
    let data = &text[..length];
    // Dư đúng một ký tự thì không đủ một byte, để Spark quyết định.
    if data.len() % 8 == 1 {
        return false;
    }
    let (mut buffer, mut bits) = (0_u32, 0);
    for &byte in data {
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'2'..=b'7' => byte - b'2' + 26,
            _ => return false,
        };
        buffer = (buffer << 5) | u32::from(value);
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            out.push((buffer >> bits) as u8);
            buffer &= (1 << bits) - 1;
        }
    }
    true
}

// FarmHash Fingerprint64, Copyright (c) 2014 Google, Inc. Giấy phép MIT.

const K0: u64 = 0xc3a5_c85c_97cb_3127;
const K1: u64 = 0xb492_b66f_be98_f273;
const K2: u64 = 0x9ae1_6a3b_2f90_404f;

/// Tám byte đọc kiểu little endian từ `at`, người gọi bảo đảm đủ độ dài.
fn load64(bytes: &[u8], at: usize) -> u64 {
    let mut word = [0; 8];
    word.copy_from_slice(&bytes[at..at + 8]);
    u64::from_le_bytes(word)
}

fn load32(bytes: &[u8], at: usize) -> u64 {
    let mut word = [0; 4];
    word.copy_from_slice(&bytes[at..at + 4]);
    u64::from(u32::from_le_bytes(word))
}

fn shift_mix(value: u64) -> u64 {
    value ^ (value >> 47)
}

fn hash16(u: u64, v: u64, mul: u64) -> u64 {
    let a = shift_mix((u ^ v).wrapping_mul(mul));
    shift_mix((v ^ a).wrapping_mul(mul)).wrapping_mul(mul)
}

fn add3(a: u64, b: u64, c: u64) -> u64 {
    a.wrapping_add(b).wrapping_add(c)
}

fn short_hash(s: &[u8]) -> u64 {
    let len = s.len();
    let mul = K2.wrapping_add(len as u64 * 2);
    if len >= 8 {
        let a = load64(s, 0).wrapping_add(K2);
        let b = load64(s, len - 8);
        let c = b.rotate_right(37).wrapping_mul(mul).wrapping_add(a);
        let d = a.rotate_right(25).wrapping_add(b).wrapping_mul(mul);
        hash16(c, d, mul)
    } else if len >= 4 {
        let a = load32(s, 0);
        hash16((len as u64).wrapping_add(a << 3), load32(s, len - 4), mul)
    } else if len > 0 {
        let y = u64::from(s[0]) + (u64::from(s[len >> 1]) << 8);
        let z = len as u64 + (u64::from(s[len - 1]) << 2);
        shift_mix(y.wrapping_mul(K2) ^ z.wrapping_mul(K0)).wrapping_mul(K2)
    } else {
        K2
    }
}

fn medium_hash(s: &[u8]) -> u64 {
    let len = s.len();
    let mul = K2.wrapping_add(len as u64 * 2);
    let a = load64(s, 0).wrapping_mul(K1);
    let b = load64(s, 8);
    let c = load64(s, len - 8).wrapping_mul(mul);
    let d = load64(s, len - 16).wrapping_mul(K2);
    hash16(
        add3(a.wrapping_add(b).rotate_right(43), c.rotate_right(30), d),
        add3(a, b.wrapping_add(K2).rotate_right(18), c),
        mul,
    )
}

fn long_hash(s: &[u8]) -> u64 {
    let len = s.len();
    let mul = K2.wrapping_add(len as u64 * 2);
    let a = load64(s, 0).wrapping_mul(K2);
    let b = load64(s, 8);
    let c = load64(s, len - 8).wrapping_mul(mul);
    let d = load64(s, len - 16).wrapping_mul(K2);
    let y = add3(a.wrapping_add(b).rotate_right(43), c.rotate_right(30), d);
    let z = hash16(y, add3(a, b.wrapping_add(K2).rotate_right(18), c), mul);
    let e = load64(s, 16).wrapping_mul(mul);
    let f = load64(s, 24);
    let g = y.wrapping_add(load64(s, len - 32)).wrapping_mul(mul);
    let h = z.wrapping_add(load64(s, len - 24)).wrapping_mul(mul);
    hash16(
        add3(e.wrapping_add(f).rotate_right(43), g.rotate_right(30), h),
        add3(e, f.wrapping_add(a).rotate_right(18), g),
        mul,
    )
}

/// Trộn 32 byte bắt đầu từ `at` với hai hạt giống.
fn weak_hash32(s: &[u8], at: usize, a: u64, b: u64) -> (u64, u64) {
    let (w, x) = (load64(s, at), load64(s, at + 8));
    let (y, z) = (load64(s, at + 16), load64(s, at + 24));
    let mut a = a.wrapping_add(w);
    let mut b = add3(b, a, z).rotate_right(21);
    let c = a;
    a = add3(a, x, y);
    b = b.wrapping_add(a.rotate_right(44));
    (a.wrapping_add(z), b.wrapping_add(c))
}

struct State {
    x: u64,
    y: u64,
    z: u64,
    v: (u64, u64),
    w: (u64, u64),
}

impl State {
    /// Một vòng trên 64 byte từ `at`.
    fn round(&mut self, s: &[u8], at: usize, mul: u64, factor: u64) {
        self.x = add3(self.x, self.y, self.v.0)
            .wrapping_add(load64(s, at + 8))
            .rotate_right(37)
            .wrapping_mul(mul);
        self.y = add3(self.y, self.v.1, load64(s, at + 48))
            .rotate_right(42)
            .wrapping_mul(mul);
        self.x ^= self.w.1.wrapping_mul(factor);
        self.y = self
            .y
            .wrapping_add(self.v.0.wrapping_mul(factor))
            .wrapping_add(load64(s, at + 40));
        self.z = self
            .z
            .wrapping_add(self.w.0)
            .rotate_right(33)
            .wrapping_mul(mul);
        self.v = weak_hash32(
            s,
            at,
            self.v.1.wrapping_mul(mul),
            self.x.wrapping_add(self.w.0),
        );
        self.w = weak_hash32(
            s,
            at + 32,
            self.z.wrapping_add(self.w.1),
            self.y.wrapping_add(load64(s, at + 16)),
        );
        std::mem::swap(&mut self.z, &mut self.x);
    }
}

fn fingerprint(s: &[u8]) -> u64 {
    const SEED: u64 = 81;
    let len = s.len();
    match len {
        0..=16 => return short_hash(s),
        17..=32 => return medium_hash(s),
        33..=64 => return long_hash(s),
        _ => {}
    }
    let y = SEED.wrapping_mul(K1).wrapping_add(113);
    let mut state = State {
        x: SEED.wrapping_mul(K2).wrapping_add(load64(s, 0)),
        y,
        z: shift_mix(y.wrapping_mul(K2).wrapping_add(113)).wrapping_mul(K2),
        v: (0, 0),
        w: (0, 0),
    };
    let end = (len - 1) / 64 * 64;
    for at in (0..end).step_by(64) {
        state.round(s, at, K1, 1);
    }
    let mul = K1.wrapping_add((state.z & 0xff) << 1);
    state.w.0 = state.w.0.wrapping_add((len as u64 - 1) & 63);
    state.v.0 = state.v.0.wrapping_add(state.w.0);
    state.w.0 = state.w.0.wrapping_add(state.v.0);
    state.round(s, len - 64, mul, 9);
    // Vòng cuối đã đổi chỗ x và z.
    let State { x, y, z, v, w } = state;
    hash16(
        add3(hash16(v.0, w.0, mul), shift_mix(y).wrapping_mul(K0), z),
        hash16(v.1, w.1, mul).wrapping_add(x),
        mul,
    )
}

/// Phần của `DecimalFormat` mà engine làm được, JVM đọc từ chính đối tượng Java.
#[derive(Debug)]
struct Pattern {
    min_integer: usize,
    min_fraction: usize,
    max_fraction: u32,
    /// 0 là không nhóm.
    group: usize,
}

impl Pattern {
    /// Bốn số cách nhau bằng dấu phẩy theo thứ tự các trường.
    fn parse(text: &str) -> Option<Self> {
        let mut numbers = text.split(',').map(|n| n.parse::<u32>().ok());
        let mut next = || numbers.next().flatten();
        Some(Self {
            min_integer: next()? as usize,
            min_fraction: next()? as usize,
            max_fraction: next()?,
            group: next()? as usize,
        })
    }

    /// `None` khi số âm làm tròn thành 0 vì dấu của Java ở đó chưa kiểm chứng.
    fn format(&self, unscaled: i128, scale: u32) -> Option<String> {
        let mut magnitude = unscaled.unsigned_abs();
        let mut scale = scale;
        if scale > self.max_fraction {
            let divisor = 10_u128.checked_pow(scale - self.max_fraction)?;
            let (quotient, rest) = (magnitude / divisor, magnitude % divisor);
            // HALF_EVEN
            let up = rest > divisor - rest || (rest == divisor - rest && quotient % 2 == 1);
            magnitude = quotient + u128::from(up);
            scale = self.max_fraction;
        }
        if unscaled < 0 && magnitude == 0 {
            return None;
        }
        let scale = scale as usize;
        let digits = format!("{magnitude:0>width$}", width = scale + 1);
        let (integer, fraction) = digits.split_at(digits.len() - scale);
        let mut fraction = fraction.trim_end_matches('0').to_owned();
        while fraction.len() < self.min_fraction {
            fraction.push('0');
        }
        let mut integer = integer.trim_start_matches('0').to_owned();
        while integer.len() < self.min_integer {
            integer.insert(0, '0');
        }
        if integer.is_empty() && fraction.is_empty() {
            integer.push('0');
        }
        let mut text = String::new();
        if unscaled < 0 {
            text.push('-');
        }
        for (i, digit) in integer.chars().enumerate() {
            if i > 0 && self.group > 0 && (integer.len() - i) % self.group == 0 {
                text.push(',');
            }
            text.push(digit);
        }
        if !fraction.is_empty() {
            text.push('.');
            text.push_str(&fraction);
        }
        Some(text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: i64 = 60 * MICROS_PER_SECOND;

    // Theo ví dụ của TimeBucketExpressionBuilder, múi giờ UTC.
    #[test]
    fn vi_du_time_bucket() {
        let utc = TimeZone::utc();
        // 2024-01-01 00:00:00
        let day = 19_723 * MICROS_PER_DAY;
        let ts = day + 687 * MINUTE;
        assert_eq!(
            time_bucket(&utc, 15 * MINUTE, ts, 0),
            Some(day + 675 * MINUTE)
        );
        assert_eq!(
            time_bucket(&utc, 60 * MINUTE, ts, 0),
            Some(day + 660 * MINUTE)
        );
        // 2024-07-20 14:30 theo gốc 2024-06-15 09:00 ra 2024-07-15 09:00
        let ts = day + 201 * MICROS_PER_DAY + 870 * MINUTE;
        let origin = day + 166 * MICROS_PER_DAY + 540 * MINUTE;
        let expected = day + 196 * MICROS_PER_DAY + 540 * MINUTE;
        assert_eq!(month_bucket(&utc, 1, ts, origin), Some(expected));
    }

    // Theo ví dụ của UnBase32 trong stringExpressions.scala.
    #[test]
    fn giai_ma_base32() {
        let mut out = Vec::new();
        assert!(base32_decode(b"MZXW6YTBOI======", &mut out));
        assert_eq!(out, b"foobar");
        assert!(!base32_decode(b"mzxw6===", &mut out));
        assert!(!base32_decode(b"MZ XW", &mut out));
    }

    #[test]
    fn fingerprint_chuoi_rong() {
        assert_eq!(fingerprint(b""), K2);
    }

    // Theo ví dụ của FormatNumber và luật HALF_EVEN của DecimalFormat.
    #[test]
    fn dinh_dang_theo_mau() {
        let plain = Pattern::parse("1,0,3,0").unwrap();
        assert_eq!(
            plain.format(12_332_123_456, 6).as_deref(),
            Some("12332.123")
        );
        let money = Pattern::parse("0,2,2,3").unwrap();
        assert_eq!(
            money.format(1_234_567_125, 3).as_deref(),
            Some("1,234,567.12")
        );
        assert_eq!(money.format(5, 1).as_deref(), Some(".50"));
        assert_eq!(money.format(-1, 3), None);
        let whole = Pattern::parse("0,0,0,0").unwrap();
        assert_eq!(whole.format(0, 0).as_deref(), Some("0"));
        assert_eq!(whole.format(25, 1).as_deref(), Some("2"));
    }
}
