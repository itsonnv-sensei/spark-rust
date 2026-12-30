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

//! `xxh3_64` và `xxh3_128` chuyển từ `XXH3.java` của Spark, chỉ hạt giống 0.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array};
use arrow::buffer::NullBuffer;
use arrow::datatypes::DataType;

use super::encoding::strings;
use super::{Call, Kernel, KernelError};
use crate::error::Result;
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;

const PRIME32_1: u64 = 0x9E37_79B1;
const PRIME32_2: u64 = 0x85EB_CA77;
const PRIME32_3: u64 = 0xC2B2_AE3D;
const PRIME64_1: u64 = 0x9E37_79B1_85EB_CA87;
const PRIME64_2: u64 = 0xC2B2_AE3D_27D4_EB4F;
const PRIME64_3: u64 = 0x1656_67B1_9E37_79F9;
const PRIME64_4: u64 = 0x85EB_CA77_C2B2_AE63;
const PRIME64_5: u64 = 0x27D4_EB2F_1656_67C5;
const PRIME_MX1: u64 = 0x1656_6791_9E37_79F9;
const PRIME_MX2: u64 = 0x9FB2_1C65_1E98_DF25;

const STRIPE: usize = 64;
const STRIPES_PER_BLOCK: usize = 16;
const BLOCK: usize = STRIPE * STRIPES_PER_BLOCK;

/// Khoá bí mật mặc định 192 byte của thư viện tham chiếu.
const SECRET: [u8; 192] = [
    0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
    0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
    0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
    0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
    0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
    0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
    0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
    0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
    0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
    0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
    0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
    0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
];

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let wide = match (call.function, call.arg_types().as_slice(), &call.data_type) {
        (Function::Xxh3Hash64, [DataType::Binary], DataType::Int64) => false,
        (Function::Xxh3Hash128, [DataType::Binary], DataType::Binary) => true,
        _ => return Err(call.unsupported()),
    };
    Ok(call.null_intolerant(false, Xxh3Kernel { wide }))
}

fn le64(data: &[u8], at: usize) -> u64 {
    let mut bytes = [0; 8];
    bytes.copy_from_slice(&data[at..at + 8]);
    u64::from_le_bytes(bytes)
}

fn le32(data: &[u8], at: usize) -> u64 {
    let mut bytes = [0; 4];
    bytes.copy_from_slice(&data[at..at + 4]);
    u64::from(u32::from_le_bytes(bytes))
}

fn secret(at: usize) -> u64 {
    le64(&SECRET, at)
}

fn avalanche64(mut h: u64) -> u64 {
    h ^= h >> 33;
    h = h.wrapping_mul(PRIME64_2);
    h ^= h >> 29;
    h = h.wrapping_mul(PRIME64_3);
    h ^ (h >> 32)
}

fn avalanche3(mut h: u64) -> u64 {
    h ^= h >> 37;
    h = h.wrapping_mul(PRIME_MX1);
    h ^ (h >> 32)
}

/// Nửa thấp và nửa cao của tích 128 bit.
fn multiply(a: u64, b: u64) -> (u64, u64) {
    let product = u128::from(a) * u128::from(b);
    (product as u64, (product >> 64) as u64)
}

fn fold(a: u64, b: u64) -> u64 {
    let (low, high) = multiply(a, b);
    low ^ high
}

fn mix16(input: &[u8], at: usize, key: usize) -> u64 {
    fold(
        le64(input, at) ^ secret(key),
        le64(input, at + 8) ^ secret(key + 8),
    )
}

/// Đầu vào dài hơn 240 byte: tích luỹ theo từng dải 64 byte.
fn accumulate(acc: &mut [u64; 8], input: &[u8], at: usize, key: usize) {
    for i in 0..8 {
        let data = le64(input, at + 8 * i);
        let mixed = data ^ secret(key + 8 * i);
        acc[i ^ 1] = acc[i ^ 1].wrapping_add(data);
        acc[i] = acc[i].wrapping_add((mixed & 0xFFFF_FFFF).wrapping_mul(mixed >> 32));
    }
}

fn long_accumulators(input: &[u8]) -> [u64; 8] {
    let len = input.len();
    let mut acc = [
        PRIME32_3, PRIME64_1, PRIME64_2, PRIME64_3, PRIME64_4, PRIME32_2, PRIME64_5, PRIME32_1,
    ];
    let blocks = (len - 1) / BLOCK;
    for block in 0..blocks {
        for stripe in 0..STRIPES_PER_BLOCK {
            accumulate(&mut acc, input, block * BLOCK + stripe * STRIPE, stripe * 8);
        }
        for (i, lane) in acc.iter_mut().enumerate() {
            *lane ^= *lane >> 47;
            *lane ^= secret(SECRET.len() - STRIPE + 8 * i);
            *lane = lane.wrapping_mul(PRIME32_1);
        }
    }
    for stripe in 0..((len - 1) - BLOCK * blocks) / STRIPE {
        accumulate(
            &mut acc,
            input,
            blocks * BLOCK + stripe * STRIPE,
            stripe * 8,
        );
    }
    accumulate(&mut acc, input, len - STRIPE, SECRET.len() - STRIPE - 7);
    acc
}

fn merge(acc: &[u64; 8], key: usize, start: u64) -> u64 {
    let mut result = start;
    for i in 0..4 {
        let low = acc[2 * i] ^ secret(key + 16 * i);
        let high = acc[2 * i + 1] ^ secret(key + 16 * i + 8);
        result = result.wrapping_add(fold(low, high));
    }
    avalanche3(result)
}

/// `XXH3.hash64` với hạt giống 0.
fn hash64(input: &[u8]) -> u64 {
    let len = input.len();
    let length = len as u64;
    match len {
        0 => avalanche64(secret(56) ^ secret(64)),
        1..=3 => {
            let combined = (u64::from(input[0]) << 16)
                | (u64::from(input[len >> 1]) << 24)
                | u64::from(input[len - 1])
                | (length << 8);
            avalanche64(combined ^ (le32(&SECRET, 0) ^ le32(&SECRET, 4)))
        }
        4..=8 => {
            let combined = le32(input, len - 4) | (le32(input, 0) << 32);
            let mut x = combined ^ (secret(8) ^ secret(16));
            x ^= x.rotate_left(49) ^ x.rotate_left(24);
            x = x.wrapping_mul(PRIME_MX2);
            x ^= (x >> 35).wrapping_add(length);
            x = x.wrapping_mul(PRIME_MX2);
            x ^ (x >> 28)
        }
        9..=16 => {
            let first = le64(input, 0) ^ (secret(24) ^ secret(32));
            let last = le64(input, len - 8) ^ (secret(40) ^ secret(48));
            let acc = length
                .wrapping_add(first.swap_bytes())
                .wrapping_add(last)
                .wrapping_add(fold(first, last));
            avalanche3(acc)
        }
        17..=128 => {
            let mut acc = length.wrapping_mul(PRIME64_1);
            for i in (0..=(len - 1) >> 5).rev() {
                acc = acc.wrapping_add(mix16(input, 16 * i, 32 * i));
                acc = acc.wrapping_add(mix16(input, len - 16 * (i + 1), 32 * i + 16));
            }
            avalanche3(acc)
        }
        129..=240 => {
            let mut acc = length.wrapping_mul(PRIME64_1);
            for i in 0..8 {
                acc = acc.wrapping_add(mix16(input, 16 * i, 16 * i));
            }
            acc = avalanche3(acc);
            for i in 8..len / 16 {
                acc = acc.wrapping_add(mix16(input, 16 * i, 16 * (i - 8) + 3));
            }
            acc = acc.wrapping_add(mix16(input, len - 16, 136 - 17));
            avalanche3(acc)
        }
        _ => merge(
            &long_accumulators(input),
            11,
            length.wrapping_mul(PRIME64_1),
        ),
    }
}

/// `mix32B` trên hai nửa của bộ tích luỹ.
fn mix32(acc: &mut (u64, u64), input: &[u8], first: usize, second: usize, key: usize) {
    acc.0 = acc.0.wrapping_add(mix16(input, first, key));
    acc.0 ^= le64(input, second).wrapping_add(le64(input, second + 8));
    acc.1 = acc.1.wrapping_add(mix16(input, second, key + 16));
    acc.1 ^= le64(input, first).wrapping_add(le64(input, first + 8));
}

fn finalize(acc: (u64, u64), length: u64) -> (u64, u64) {
    let low = avalanche3(acc.0.wrapping_add(acc.1));
    let high = acc
        .0
        .wrapping_mul(PRIME64_1)
        .wrapping_add(acc.1.wrapping_mul(PRIME64_4))
        .wrapping_add(length.wrapping_mul(PRIME64_2));
    (low, avalanche3(high).wrapping_neg())
}

/// `XXH3.hash128` với hạt giống 0, trả về nửa thấp rồi nửa cao.
fn hash128(input: &[u8]) -> (u64, u64) {
    let len = input.len();
    let length = len as u64;
    match len {
        0 => (
            avalanche64(secret(64) ^ secret(72)),
            avalanche64(secret(80) ^ secret(88)),
        ),
        1..=3 => {
            let low = (u32::from(input[0]) << 16)
                | (u32::from(input[len >> 1]) << 24)
                | u32::from(input[len - 1])
                | ((len as u32) << 8);
            let high = low.swap_bytes().rotate_left(13);
            (
                avalanche64(u64::from(low) ^ (le32(&SECRET, 0) ^ le32(&SECRET, 4))),
                avalanche64(u64::from(high) ^ (le32(&SECRET, 8) ^ le32(&SECRET, 12))),
            )
        }
        4..=8 => {
            let value = le32(input, 0) | (le32(input, len - 4) << 32);
            let keyed = value ^ (secret(16) ^ secret(24));
            let (mut low, mut high) = multiply(keyed, PRIME64_1.wrapping_add(length << 2));
            high = high.wrapping_add(low << 1);
            low ^= high >> 3;
            low ^= low >> 35;
            low = low.wrapping_mul(PRIME_MX2);
            low ^= low >> 28;
            (low, avalanche3(high))
        }
        9..=16 => {
            let flip_low = secret(32) ^ secret(40);
            let flip_high = secret(48) ^ secret(56);
            let first = le64(input, 0);
            let mut last = le64(input, len - 8);
            let (mut low, mut high) = multiply(first ^ last ^ flip_low, PRIME64_1);
            low = low.wrapping_add((length - 1) << 54);
            last ^= flip_high;
            let extra = (last & 0xFFFF_FFFF).wrapping_mul(PRIME32_2 - 1);
            high = high.wrapping_add(last.wrapping_add(extra));
            low ^= high.swap_bytes();
            let (second_low, carry) = multiply(low, PRIME64_2);
            let second_high = carry.wrapping_add(high.wrapping_mul(PRIME64_2));
            (avalanche3(second_low), avalanche3(second_high))
        }
        17..=128 => {
            let mut acc = (length.wrapping_mul(PRIME64_1), 0);
            for i in (0..=(len - 1) / 32).rev() {
                mix32(&mut acc, input, 16 * i, len - 16 * (i + 1), 32 * i);
            }
            finalize(acc, length)
        }
        129..=240 => {
            let mut acc = (length.wrapping_mul(PRIME64_1), 0);
            for i in 0..4 {
                mix32(&mut acc, input, 32 * i, 32 * i + 16, 32 * i);
            }
            acc = (avalanche3(acc.0), avalanche3(acc.1));
            for i in 4..len >> 5 {
                mix32(&mut acc, input, 32 * i, 32 * i + 16, (i - 4) * 32 + 3);
            }
            mix32(&mut acc, input, len - 16, len - 32, 103);
            finalize(acc, length)
        }
        _ => {
            let acc = long_accumulators(input);
            let low = merge(&acc, 11, length.wrapping_mul(PRIME64_1));
            let key = SECRET.len() - STRIPE - 11;
            (low, merge(&acc, key, !length.wrapping_mul(PRIME64_2)))
        }
    }
}

#[derive(Debug)]
struct Xxh3Kernel {
    wide: bool,
}

impl Kernel for Xxh3Kernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args[0].as_binary::<i32>();
        if !self.wide {
            let values = (0..input.len()).map(|row| hash64(input.value(row)) as i64);
            return Ok(Arc::new(Int64Array::from_iter_values(values)));
        }
        strings(input.len(), nulls, |row, out| {
            let (low, high) = hash128(input.value(row));
            out.extend_from_slice(format!("{high:016x}{low:016x}").as_bytes());
            Ok(true)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Ví dụ của Xxh364, Xxh3128 và giá trị chuỗi rỗng của thư viện xxHash
    #[test]
    fn khop_gia_tri_tham_chieu() {
        assert_eq!(hash64(b"Spark") as i64, 80_997_306_238_743_657);
        assert_eq!(hash64(b""), 0x2D06_8005_38D3_94C2);
        assert_eq!(hash128(b""), (0x6001_C324_468D_497F, 0x99AA_06D3_0147_98D8));
        let (low, high) = hash128(b"Spark");
        assert_eq!(
            format!("{high:016x}{low:016x}"),
            "7d57dd84c60c86ca1f4e82ab91a12b5e"
        );
    }

    #[test]
    fn moi_do_dai_deu_tinh_duoc() {
        let data: Vec<u8> = (0..3000u32).map(|i| (i % 251) as u8).collect();
        for len in 0..data.len() {
            hash64(&data[..len]);
            hash128(&data[..len]);
        }
    }
}
