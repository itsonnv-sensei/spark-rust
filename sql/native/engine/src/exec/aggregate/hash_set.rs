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

//! Thứ tự duyệt của `mutable.HashSet` Scala 2.13: theo ô, theo hash có dấu, rồi theo lúc thêm.

use arrow::datatypes::{DataType, TimeUnit};

use super::unsafe_format::fixed;
use crate::error::Result;

/// Số ô của tập mới tạo.
const INITIAL: usize = 16;

/// Số ô sau một lần `add` khi tập đang có `size` phần tử. Spark xét nới trước khi biết có trùng.
pub(super) fn grown(table: usize, size: usize) -> usize {
    let table = table.max(INITIAL);
    if size + 1 >= table / 4 * 3 {
        table.saturating_mul(2)
    } else {
        table
    }
}

/// Số ô của tập dựng bằng cách thêm `count` phần tử khác nhau, như `Collect.deserialize`.
pub(super) fn table_for(count: usize) -> usize {
    let mut table = INITIAL;
    while count >= table / 4 * 3 {
        table = table.saturating_mul(2);
    }
    table
}

/// Kiểu mà `##` của Scala tính lại được từ nội dung. Kiểu khác giữ thứ tự gặp.
fn hashable(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::Timestamp(TimeUnit::Microsecond, _)
            | DataType::Binary
    )
}

/// `##` của Long: vừa INT thì là chính nó, không thì `Long.hashCode`.
fn long_hash(value: i64) -> i32 {
    if i64::from(value as i32) == value {
        value as i32
    } else {
        (value as u64 ^ (value as u64 >> 32)) as i32
    }
}

fn mix_k1(k1: u32) -> u32 {
    k1.wrapping_mul(0xcc9e_2d51)
        .rotate_left(15)
        .wrapping_mul(0x1b87_3593)
}

fn mix_h1(h1: u32, k1: u32) -> u32 {
    (h1 ^ k1)
        .rotate_left(13)
        .wrapping_mul(5)
        .wrapping_add(0xe654_6b64)
}

/// `UTF8String.hashCode`, là `Murmur3_x86_32.hashUnsafeBytes` với mầm 42.
pub(super) fn string_hash(bytes: &[u8]) -> i32 {
    let (words, rest) = bytes.as_chunks::<4>();
    let mut h1 = 42_u32;
    for word in words {
        h1 = mix_h1(h1, mix_k1(u32::from_le_bytes(*word)));
    }
    // Byte lẻ được mở rộng dấu và trộn từng byte một.
    for &byte in rest {
        h1 = mix_h1(h1, mix_k1(byte as i8 as u32));
    }
    h1 ^= bytes.len() as u32;
    h1 ^= h1 >> 16;
    h1 = h1.wrapping_mul(0x85eb_ca6b);
    h1 ^= h1 >> 13;
    h1 = h1.wrapping_mul(0xc2b2_ae35);
    (h1 ^ (h1 >> 16)) as i32
}

/// `hash` mà tập lưu cho một phần tử. FLOAT và DOUBLE được Spark giữ dưới dạng bit INT và LONG.
fn element_hash(data_type: &DataType, item: Option<&[u8]>) -> Result<i32> {
    let original = match item {
        None => 0,
        Some(bytes) => match data_type {
            DataType::Boolean => {
                if fixed::<1>(bytes)?[0] != 0 {
                    1231
                } else {
                    1237
                }
            }
            DataType::Int8 => i32::from(i8::from_le_bytes(fixed(bytes)?)),
            DataType::Int16 => i32::from(i16::from_le_bytes(fixed(bytes)?)),
            DataType::Int32 | DataType::Date32 | DataType::Float32 => {
                i32::from_le_bytes(fixed(bytes)?)
            }
            DataType::Int64 | DataType::Float64 | DataType::Timestamp(_, _) => {
                long_hash(i64::from_le_bytes(fixed(bytes)?))
            }
            _ => string_hash(bytes),
        },
    };
    Ok(original ^ (original as u32 >> 16) as i32)
}

/// Xếp `items`, đang theo thứ tự thêm, thành thứ tự duyệt của tập có `table` ô.
pub(super) fn sort(data_type: &DataType, table: usize, items: &mut [Option<&[u8]>]) -> Result<()> {
    if !hashable(data_type) || items.len() < 2 {
        return Ok(());
    }
    let mask = table.max(INITIAL) - 1;
    let mut keyed = items
        .iter()
        .map(|&item| {
            let hash = element_hash(data_type, item)?;
            Ok(((hash as u32 as usize & mask, hash), item))
        })
        .collect::<Result<Vec<_>>>()?;
    // Sắp ổn định nên phần tử cùng hash giữ thứ tự thêm.
    keyed.sort_by_key(|entry| entry.0);
    for (slot, (_, item)) in items.iter_mut().zip(keyed) {
        *slot = item;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ints(table: usize, values: &[i32]) -> Vec<i32> {
        let bytes: Vec<[u8; 4]> = values.iter().map(|v| v.to_le_bytes()).collect();
        let mut items: Vec<Option<&[u8]>> = bytes.iter().map(|b| Some(&b[..])).collect();
        sort(&DataType::Int32, table, &mut items).unwrap();
        items
            .into_iter()
            .flatten()
            .map(|b| i32::from_le_bytes(fixed(b).unwrap()))
            .collect()
    }

    // Quy tắc của mutable.HashSet 2.13: theo ô, trong ô theo hash tăng dần.
    #[test]
    fn thu_tu_theo_o_roi_theo_hash() {
        assert_eq!(ints(16, &[3, 1, 2]), [1, 2, 3]);
        assert_eq!(ints(16, &[17, 2, 33, 1]), [1, 17, 33, 2]);
        assert_eq!(ints(16, &[2, 16, 1]), [16, 1, 2]);
        assert_eq!(ints(32, &[2, 16, 1]), [1, 2, 16]);
    }

    // growTable khi contentSize + 1 >= (len * 0.75).toInt.
    #[test]
    fn nguong_noi_bang() {
        assert_eq!(grown(0, 0), 16);
        assert_eq!((grown(16, 10), grown(16, 11)), (16, 32));
        assert_eq!((table_for(11), table_for(12), table_for(24)), (16, 32, 64));
    }

    // Null và 0 cùng hash nên giữ thứ tự thêm.
    #[test]
    fn cung_hash_giu_thu_tu_them() {
        let zero = 0_i32.to_le_bytes();
        for mut items in [[Some(&zero[..]), None], [None, Some(&zero[..])]] {
            let expected = items;
            sort(&DataType::Int32, 16, &mut items).unwrap();
            assert_eq!(items, expected);
        }
    }

    // Long.hashCode của Java, và hash('') với mầm 42 của Spark.
    #[test]
    fn hash_cua_long_va_chuoi() {
        assert_eq!(long_hash(-1), -1);
        assert_eq!(long_hash(1 << 32), 1);
        assert_eq!(long_hash(i64::MIN), i32::MIN);
        assert_eq!(string_hash(b""), 142_593_372);
    }
}
