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

//! Các bộ mã hoá run length của đặc tả ORC v1. Mỗi lần gọi kết thúc trọn run.

/// Số giá trị tối đa của một run Integer RLE bản 2.
const MAX_RUN: usize = 512;
/// Run lặp dài nhất và dãy literal dài nhất của Byte RLE.
const MAX_BYTE_REPEAT: usize = 130;
const MAX_BYTE_LITERAL: usize = 128;

pub(super) fn byte_rle(values: &[u8], out: &mut Vec<u8>) {
    let mut start = 0;
    while start < values.len() {
        let first = values[start];
        let run = values[start..]
            .iter()
            .take(MAX_BYTE_REPEAT)
            .take_while(|&&value| value == first)
            .count();
        if run >= 3 {
            out.extend_from_slice(&[(run - 3) as u8, first]);
            start += run;
            continue;
        }
        let mut end = start + 1;
        while end < values.len()
            && end - start < MAX_BYTE_LITERAL
            && !matches!(values[end..], [a, b, c, ..] if a == b && b == c)
        {
            end += 1;
        }
        out.push((256 - (end - start)) as u8);
        out.extend_from_slice(&values[start..end]);
        start = end;
    }
}

pub(super) fn varint(mut value: u128, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

/// Varint zigzag không giới hạn của DECIMAL.
pub(super) fn signed_varint(value: i128, out: &mut Vec<u8>) {
    varint(((value << 1) ^ (value >> 127)) as u128, out);
}

fn zigzag(value: i64) -> u64 {
    ((value << 1) ^ (value >> 63)) as u64
}

fn encoded(value: i64, signed: bool) -> u64 {
    if signed {
        zigzag(value)
    } else {
        value as u64
    }
}

fn bits(value: u64) -> u32 {
    u64::BITS - value.leading_zeros()
}

/// Độ rộng gần nhất mà bảng mã 5 bit biểu diễn được.
fn closest_width(width: u32) -> u32 {
    match width {
        0 => 1,
        1..=24 => width,
        25..=26 => 26,
        27..=28 => 28,
        29..=30 => 30,
        31..=32 => 32,
        33..=40 => 40,
        41..=48 => 48,
        49..=56 => 56,
        _ => 64,
    }
}

fn width_code(width: u32) -> u8 {
    match width {
        0..=24 => width.saturating_sub(1) as u8,
        26 => 24,
        28 => 25,
        30 => 26,
        32 => 27,
        40 => 28,
        48 => 29,
        56 => 30,
        _ => 31,
    }
}

fn mask(width: u32) -> u64 {
    if width >= 64 {
        u64::MAX
    } else {
        (1 << width) - 1
    }
}

/// Ghép các số width bit theo big endian, byte cuối được đệm số 0.
fn pack(values: impl Iterator<Item = u64>, width: u32, out: &mut Vec<u8>) {
    let mut buffer = 0_u128;
    let mut filled = 0_u32;
    for value in values {
        buffer = (buffer << width) | u128::from(value & mask(width));
        filled += width;
        while filled >= 8 {
            filled -= 8;
            out.push((buffer >> filled) as u8);
        }
    }
    if filled > 0 {
        out.push((buffer << (8 - filled)) as u8);
    }
}

/// Hai byte đầu gồm loại run, mã độ rộng và 9 bit độ dài.
fn header(kind: u8, code: u8, length: usize, out: &mut Vec<u8>) {
    let field = length - 1;
    out.push(kind << 6 | code << 1 | (field >> 8) as u8);
    out.push(field as u8);
}

fn short_repeat(value: i64, length: usize, signed: bool, out: &mut Vec<u8>) {
    let value = encoded(value, signed);
    let width = bits(value).div_ceil(8).max(1) as usize;
    out.push(((width - 1) << 3 | (length - 3)) as u8);
    out.extend_from_slice(&value.to_be_bytes()[8 - width..]);
}

/// Run DELTA. width bằng 0 là bước không đổi nên không ghi các bước sau.
fn delta(values: &[i64], width: u32, signed: bool, out: &mut Vec<u8>) {
    header(3, width_code(width), values.len(), out);
    varint(u128::from(encoded(values[0], signed)), out);
    let first = values[1].wrapping_sub(values[0]);
    varint(u128::from(zigzag(first)), out);
    if width != 0 {
        let steps = values[1..]
            .windows(2)
            .map(|pair| pair[1].wrapping_sub(pair[0]).unsigned_abs());
        pack(steps, width, out);
    }
}

/// DELTA với bước thay đổi, chỉ cho dãy đơn điệu có bước đầu khác 0.
fn monotonic(values: &[i64], signed: bool) -> Option<Vec<u8>> {
    if values.len() < 3 {
        return None;
    }
    let first = values[1].checked_sub(values[0]).filter(|&step| step != 0)?;
    let mut largest = 0;
    for pair in values[1..].windows(2) {
        let step = pair[1].checked_sub(pair[0])?;
        if (first > 0 && step < 0) || (first < 0 && step > 0) {
            return None;
        }
        largest = largest.max(step.unsigned_abs());
    }
    // Mã 0 dành cho bước không đổi nên độ rộng ít nhất là 2
    let width = closest_width(bits(largest)).max(2);
    let mut out = Vec::new();
    delta(values, width, signed, &mut out);
    Some(out)
}

fn direct(values: &[i64], signed: bool) -> Vec<u8> {
    let largest = values
        .iter()
        .fold(0, |all, &value| all | encoded(value, signed));
    let width = closest_width(bits(largest));
    let mut out = Vec::new();
    header(1, width_code(width), values.len(), &mut out);
    pack(values.iter().map(|&v| encoded(v, signed)), width, &mut out);
    out
}

/// PATCHED_BASE khi một số ít giá trị lớn hơn hẳn phần còn lại.
fn patched(values: &[i64]) -> Option<Vec<u8>> {
    let base = *values.iter().min()?;
    let magnitude = base.unsigned_abs();
    if bits(magnitude) >= 63 {
        return None;
    }
    let reduced = values
        .iter()
        .map(|&value| value.checked_sub(base).map(|v| v as u64))
        .collect::<Option<Vec<_>>>()?;
    let mut widths: Vec<u32> = reduced.iter().map(|&value| bits(value)).collect();
    widths.sort_unstable();
    let largest = *widths.last()?;
    let width = closest_width(widths[widths.len() - 1 - widths.len() / 20]);
    if closest_width(largest) <= width + 1 || width >= largest {
        return None;
    }
    let patch_width = closest_width(largest - width);
    let mut patches = Vec::new();
    let mut last = 0;
    for (index, &value) in reduced.iter().enumerate() {
        if value >> width == 0 {
            continue;
        }
        let mut gap = index - last;
        // Khoảng cách dài hơn 255 được nối bằng mục có patch bằng 0
        while gap > 255 {
            patches.push((255_u64, 0_u64));
            gap -= 255;
        }
        patches.push((gap as u64, value >> width));
        last = index;
    }
    let gap_width = patches.iter().map(|&(gap, _)| bits(gap)).max()?.max(1);
    if patches.len() > 31 || patch_width + gap_width > 64 {
        return None;
    }
    let base_bytes = (bits(magnitude) + 1).div_ceil(8) as usize;
    let sign = if base < 0 {
        1_u64 << (base_bytes * 8 - 1)
    } else {
        0
    };
    let mut out = Vec::new();
    header(2, width_code(width), values.len(), &mut out);
    out.push(((base_bytes - 1) << 5) as u8 | width_code(patch_width));
    out.push(((gap_width - 1) << 5) as u8 | patches.len() as u8);
    out.extend_from_slice(&(magnitude | sign).to_be_bytes()[8 - base_bytes..]);
    pack(reduced.into_iter(), width, &mut out);
    let entries = patches.iter().map(|&(gap, p)| gap << patch_width | p);
    pack(entries, closest_width(patch_width + gap_width), &mut out);
    Some(out)
}

/// Số giá trị đầu bằng nhau, tối đa một run.
fn repeat_length(values: &[i64]) -> usize {
    values
        .iter()
        .take(MAX_RUN)
        .take_while(|&&value| value == values[0])
        .count()
}

/// Số giá trị đầu cách đều nhau, 0 khi không tính được.
fn step_length(values: &[i64]) -> usize {
    let [first, second, ..] = values else {
        return 0;
    };
    let Some(step) = second.checked_sub(*first) else {
        return 0;
    };
    2 + values
        .windows(2)
        .take(MAX_RUN - 1)
        .skip(1)
        .take_while(|pair| pair[1].checked_sub(pair[0]) == Some(step))
        .count()
}

/// Tại đây có đoạn đáng tách thành run riêng.
fn starts_run(values: &[i64]) -> bool {
    matches!(values, [a, b, c, ..] if a == b && b == c)
        || values.len() >= 8 && step_length(&values[..8]) == 8
}

pub(super) fn int_rle(values: &[i64], signed: bool, out: &mut Vec<u8>) {
    let mut start = 0;
    while start < values.len() {
        let rest = &values[start..];
        let repeated = repeat_length(rest);
        start += if (3..=10).contains(&repeated) {
            short_repeat(rest[0], repeated, signed, out);
            repeated
        } else if repeated > 10 {
            delta(&rest[..repeated], 0, signed, out);
            repeated
        } else {
            let steps = step_length(rest);
            if steps >= 4 {
                delta(&rest[..steps], 0, signed, out);
                steps
            } else {
                let mut length = 1;
                while length < rest.len().min(MAX_RUN) && !starts_run(&rest[length..]) {
                    length += 1;
                }
                let run = &rest[..length];
                let mut best = direct(run, signed);
                for other in [monotonic(run, signed), patched(run)].into_iter().flatten() {
                    if other.len() < best.len() {
                        best = other;
                    }
                }
                out.append(&mut best);
                length
            }
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn integers(values: &[i64], signed: bool) -> Vec<u8> {
        let mut out = Vec::new();
        int_rle(values, signed, &mut out);
        out
    }

    #[test]
    fn dung_vi_du_cua_dac_ta() {
        // Đặc tả ORC v1, mục Run Length Encoding
        assert_eq!(integers(&[10000; 5], false), [0x0a, 0x27, 0x10]);
        let primes = [2, 3, 5, 7, 11, 13, 17, 19, 23, 29];
        // Đặc tả đóng các bước bằng 4 bit, ở đây chọn độ rộng nhỏ nhất là 3 bit
        assert_eq!(
            integers(&primes, false),
            [0xc4, 0x09, 0x02, 0x02, 0x4a, 0x28, 0xa6]
        );
        let mut out = Vec::new();
        byte_rle(&[0; 100], &mut out);
        byte_rle(&[0x44, 0x45], &mut out);
        assert_eq!(out, [0x61, 0x00, 0xfe, 0x44, 0x45]);
    }

    #[test]
    fn patched_base_theo_dac_ta() {
        let mut values = vec![
            2030, 2000, 2020, 1_000_000, 2040, 2050, 2060, 2070, 2080, 2090,
        ];
        values.extend((0..10).map(|i| 2000 + i * 7 % 10));
        let out = patched(&values).unwrap();
        assert_eq!(out[0] >> 6, 2);
    }

    #[test]
    fn varint_decimal_zigzag() {
        // Cùng giá trị với test read_big_varint của bộ đọc
        let mut out = Vec::new();
        signed_varint(-1, &mut out);
        signed_varint(64, &mut out);
        assert_eq!(out, [0x01, 0x80, 0x01]);
    }
}
