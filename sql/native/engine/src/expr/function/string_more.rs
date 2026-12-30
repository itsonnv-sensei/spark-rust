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

//! Hàm chuỗi còn lại và hàm băm của Spark, chỉ collation `UTF8_BINARY`.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder, Int32Array, Int64Array, RecordBatch};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use md5::Md5;
use sha1::Sha1;
use sha2::{Digest, Sha224, Sha256, Sha384, Sha512};
use twox_hash::XxHash64;

use super::string::{
    data_len, find, integers, malformed_len, num_chars, substring_sql, too_long, width, MAX_BYTES,
};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::{ExprRef, SparkExpr};
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;
use crate::types::is_nested;

const UPPER_HEX: &[u8; 16] = b"0123456789ABCDEF";
const LOWER_HEX: &[u8; 16] = b"0123456789abcdef";

/// Số ký tự mỗi dòng của bộ mã hoá MIME trong Java.
const MIME_LINE: usize = 76;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Boolean, Int32, Int64};

    let types = call.arg_types();
    let valid = match (call.function, types.as_slice(), &call.data_type) {
        (Function::SubstringIndex, [Binary, Binary, Int32], Binary) => true,
        (Function::Translate, [Binary, Binary, Binary], Binary) => true,
        (Function::BitLength, [Binary], Int32) => true,
        (Function::Hex, [Int64 | Binary], Binary) => true,
        (Function::Unhex | Function::Unbase64, [Binary], Binary) => true,
        (Function::Base64, [Binary, Boolean], Binary) => true,
        (Function::Md5 | Function::Sha1, [Binary], Binary) => true,
        (Function::Sha2, [Binary, Int32], Binary) => true,
        (Function::Crc32, [Binary], Int64) => true,
        (Function::Levenshtein, [Binary, Binary], Int32) => true,
        (Function::Levenshtein, [Binary, Binary, Int32], Int32) => true,
        (Function::Chr, [Int64], Binary) => true,
        // JVM chỉ gửi OVERLAY của STRING vì BINARY đếm theo byte.
        (Function::Overlay, [Binary, Binary, Int32, Int32], Binary) => true,
        (Function::Soundex, [Binary], Binary) => true,
        (Function::FindInSet, [Binary, Binary], Int32) => true,
        (Function::StringSpace, [Int32], Binary) => true,
        (Function::Murmur3Hash, [_, ..], Int32) => types.iter().all(|t| hashable(t)),
        (Function::Xxhash64, [_, ..], Int64) => types.iter().all(|t| hashable(t)),
        _ => false,
    };
    // TRY chỉ có ở try_to_binary.
    let mode_valid = match call.mode {
        EvalMode::Legacy | EvalMode::Ansi => true,
        EvalMode::Try => call.function == Function::Unbase64,
        _ => false,
    };
    if !valid || !mode_valid {
        return Err(call.unsupported());
    }

    let (function, mode) = (call.function, call.mode);
    match function {
        Function::Murmur3Hash | Function::Xxhash64 => Ok(Arc::new(HashExpr {
            can_raise: call.args.iter().any(|arg| arg.can_raise()),
            data_type: call.data_type,
            // Murmur3 chỉ dùng 32 bit thấp của hạt giống.
            seed: call.seed as u64,
            args: call.args,
        })),
        _ => {
            let raises = match function {
                Function::Unhex => mode == EvalMode::Ansi,
                // Bộ giải mã của Java ném lỗi ở mọi chế độ trừ TRY.
                Function::Unbase64 => mode != EvalMode::Try,
                _ => false,
            };
            Ok(call.null_intolerant(raises, MoreKernel { function, mode }))
        }
    }
}

/// Các hàm trả null khi có đối số null. Số và kiểu đối số đã được `compile` kiểm tra.
#[derive(Debug)]
struct MoreKernel {
    function: Function,
    mode: EvalMode,
}

impl Kernel for MoreKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let rows = args.first().map_or(0, |array| array.len());
        Ok(match self.function {
            Function::SubstringIndex => {
                let input = args[0].as_binary::<i32>();
                let delim = args[1].as_binary::<i32>();
                let count = args[2].as_primitive::<Int32Type>();
                build(rows, nulls, data_len(input), |row, out| {
                    let part =
                        substring_index(input.value(row), delim.value(row), count.value(row));
                    out.extend_from_slice(part);
                    Ok(true)
                })?
            }
            Function::Translate => {
                let input = args[0].as_binary::<i32>();
                let matching = args[1].as_binary::<i32>();
                let replace = args[2].as_binary::<i32>();
                // Đối số thường là hằng nên chỉ dựng lại bảng khi giá trị đổi.
                let mut source: Option<(&[u8], &[u8])> = None;
                let mut dict = HashMap::new();
                build(rows, nulls, data_len(input), |row, out| {
                    let key = (matching.value(row), replace.value(row));
                    if source != Some(key) {
                        dict = translate_dict(key.0, key.1);
                        source = Some(key);
                    }
                    translate_into(input.value(row), &dict, out);
                    Ok(true)
                })?
            }
            Function::BitLength => {
                let input = args[0].as_binary::<i32>();
                integers(rows, |row| input.value_length(row).wrapping_mul(8))
            }
            Function::Hex => match args[0].data_type() {
                DataType::Int64 => {
                    let input = args[0].as_primitive::<Int64Type>();
                    build(rows, nulls, rows.saturating_mul(8), |row, out| {
                        hex_long(input.value(row), out);
                        Ok(true)
                    })?
                }
                _ => {
                    let input = args[0].as_binary::<i32>();
                    build(
                        rows,
                        nulls,
                        data_len(input).saturating_mul(2),
                        |row, out| {
                            hex_into(input.value(row), UPPER_HEX, out);
                            Ok(true)
                        },
                    )?
                }
            },
            Function::Unhex => {
                let input = args[0].as_binary::<i32>();
                let ansi = self.mode == EvalMode::Ansi;
                build(rows, nulls, data_len(input) / 2, |row, out| {
                    let valid = unhex_into(input.value(row), out);
                    if !valid && ansi {
                        return Err(KernelError::Row(row));
                    }
                    Ok(valid)
                })?
            }
            Function::Base64 => {
                let input = args[0].as_binary::<i32>();
                let chunk = args[1].as_boolean();
                let mut text = String::new();
                let capacity = data_len(input).saturating_mul(4) / 3;
                build(rows, nulls, capacity, |row, out| {
                    text.clear();
                    STANDARD.encode_string(input.value(row), &mut text);
                    if chunk.value(row) {
                        for (index, line) in text.as_bytes().chunks(MIME_LINE).enumerate() {
                            if index > 0 {
                                out.extend_from_slice(b"\r\n");
                            }
                            out.extend_from_slice(line);
                        }
                    } else {
                        out.extend_from_slice(text.as_bytes());
                    }
                    Ok(true)
                })?
            }
            Function::Unbase64 => {
                let input = args[0].as_binary::<i32>();
                let mode = self.mode;
                build(rows, nulls, data_len(input) / 4 * 3, |row, out| {
                    let value = input.value(row);
                    if mode != EvalMode::Legacy && !is_valid_base64(value) {
                        return match mode {
                            EvalMode::Try => Ok(false),
                            _ => Err(KernelError::Row(row)),
                        };
                    }
                    if decode_mime(value, out) {
                        Ok(true)
                    } else {
                        Err(KernelError::Row(row))
                    }
                })?
            }
            Function::Md5 => digests::<Md5>(args, nulls)?,
            Function::Sha1 => digests::<Sha1>(args, nulls)?,
            Function::Sha2 => {
                let input = args[0].as_binary::<i32>();
                let bits = args[1].as_primitive::<Int32Type>();
                build(rows, nulls, rows.saturating_mul(64), |row, out| {
                    let value = input.value(row);
                    match bits.value(row) {
                        224 => digest_into::<Sha224>(value, out),
                        0 | 256 => digest_into::<Sha256>(value, out),
                        384 => digest_into::<Sha384>(value, out),
                        512 => digest_into::<Sha512>(value, out),
                        _ => return Ok(false),
                    }
                    Ok(true)
                })?
            }
            Function::Crc32 => {
                let input = args[0].as_binary::<i32>();
                Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|row| i64::from(crc32fast::hash(input.value(row)))),
                ))
            }
            Function::Levenshtein => {
                let left = args[0].as_binary::<i32>();
                let right = args[1].as_binary::<i32>();
                let threshold = args.get(2).map(|array| array.as_primitive::<Int32Type>());
                let (mut s, mut t) = (Vec::new(), Vec::new());
                let mut distance = Levenshtein::default();
                Arc::new(Int32Array::from_iter_values((0..rows).map(|row| {
                    if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                        return 0;
                    }
                    split_chars(left.value(row), &mut s);
                    split_chars(right.value(row), &mut t);
                    match threshold {
                        Some(threshold) => distance.within(&s, &t, threshold.value(row)),
                        None => distance.full(&s, &t),
                    }
                })))
            }
            Function::Chr => {
                let input = args[0].as_primitive::<Int64Type>();
                build(rows, nulls, rows, |row, out| {
                    chr_into(input.value(row), out);
                    Ok(true)
                })?
            }
            Function::Overlay => {
                let input = args[0].as_binary::<i32>();
                let replace = args[1].as_binary::<i32>();
                let pos = args[2].as_primitive::<Int32Type>();
                let len = args[3].as_primitive::<Int32Type>();
                build(rows, nulls, data_len(input), |row, out| {
                    overlay_into(
                        input.value(row),
                        replace.value(row),
                        pos.value(row),
                        len.value(row),
                        out,
                    );
                    Ok(true)
                })?
            }
            Function::Soundex => {
                let input = args[0].as_binary::<i32>();
                build(rows, nulls, rows.saturating_mul(4), |row, out| {
                    soundex_into(input.value(row), out);
                    Ok(true)
                })?
            }
            Function::FindInSet => {
                let word = args[0].as_binary::<i32>();
                let set = args[1].as_binary::<i32>();
                integers(rows, |row| find_in_set(word.value(row), set.value(row)))
            }
            Function::StringSpace => {
                let input = args[0].as_primitive::<Int32Type>();
                build(rows, nulls, 0, |row, out| {
                    out.resize(usize::try_from(input.value(row)).unwrap_or(0), b' ');
                    Ok(true)
                })?
            }
            other => {
                return Err(
                    EngineError::internal(format!("{other:?} không có kernel chuỗi")).into(),
                )
            }
        })
    }
}

/// Dựng mảng chuỗi. `write` ghi giá trị của một dòng và trả false nếu dòng đó là null.
fn build(
    rows: usize,
    nulls: Option<&NullBuffer>,
    capacity: usize,
    mut write: impl FnMut(usize, &mut Vec<u8>) -> std::result::Result<bool, KernelError>,
) -> std::result::Result<ArrayRef, KernelError> {
    let mut builder = BinaryBuilder::with_capacity(rows, capacity.min(MAX_BYTES as usize));
    let mut value = Vec::new();
    for row in 0..rows {
        value.clear();
        if nulls.is_some_and(|nulls| nulls.is_null(row)) || !write(row, &mut value)? {
            builder.append_null();
            continue;
        }
        // Builder của Arrow panic khi offset tràn nên phải kiểm tra trước.
        if (builder.values_slice().len() + value.len()) as u64 > MAX_BYTES {
            return Err(too_long());
        }
        builder.append_value(&value);
    }
    Ok(Arc::new(builder.finish()))
}

fn hex_into(bytes: &[u8], digits: &[u8; 16], out: &mut Vec<u8>) {
    out.reserve(bytes.len().saturating_mul(2));
    for &b in bytes {
        out.push(digits[usize::from(b >> 4)]);
        out.push(digits[usize::from(b & 0x0F)]);
    }
}

/// `Hex.hex(long)`: số âm viết theo bù hai, không có số 0 ở đầu.
fn hex_long(value: i64, out: &mut Vec<u8>) {
    let value = value as u64;
    let digits = (u64::BITS - value.leading_zeros()).div_ceil(4).max(1);
    for i in (0..digits).rev() {
        out.push(UPPER_HEX[(value >> (4 * i) & 0xF) as usize]);
    }
}

/// `Hex.unhex`: độ dài lẻ thì ký tự đầu là một byte riêng. Trả false khi có ký tự sai.
fn unhex_into(s: &[u8], out: &mut Vec<u8>) -> bool {
    let digit = |b: u8| char::from(b).to_digit(16).map(|d| d as u8);
    let (head, pairs) = s.split_at(s.len() % 2);
    if let Some(&first) = head.first() {
        let Some(value) = digit(first) else {
            return false;
        };
        out.push(value);
    }
    for &[high, low] in pairs.as_chunks::<2>().0 {
        let (Some(high), Some(low)) = (digit(high), digit(low)) else {
            return false;
        };
        out.push(high << 4 | low);
    }
    true
}

fn digest_into<D: Digest>(value: &[u8], out: &mut Vec<u8>) {
    hex_into(&D::digest(value), LOWER_HEX, out);
}

fn digests<D: Digest>(
    args: &[ArrayRef],
    nulls: Option<&NullBuffer>,
) -> std::result::Result<ArrayRef, KernelError> {
    let input = args[0].as_binary::<i32>();
    let capacity = input.len().saturating_mul(40);
    build(input.len(), nulls, capacity, |row, out| {
        digest_into::<D>(input.value(row), out);
        Ok(true)
    })
}

fn sextet(b: u8) -> Option<u32> {
    let value = match b {
        b'A'..=b'Z' => b - b'A',
        b'a'..=b'z' => b - b'a' + 26,
        b'0'..=b'9' => b - b'0' + 52,
        b'+' => 62,
        b'/' => 63,
        _ => return None,
    };
    Some(value.into())
}

/// Bộ giải mã MIME của Java: bỏ qua byte lạ. Trả false khi Java ném lỗi.
fn decode_mime(s: &[u8], out: &mut Vec<u8>) -> bool {
    let (mut bits, mut count) = (0u32, 0);
    let mut rest = s.iter();
    while let Some(&b) = rest.next() {
        if b == b'=' {
            if count == 0 || (count == 2 && rest.next() != Some(&b'=')) {
                return false;
            }
            break;
        }
        let Some(value) = sextet(b) else {
            continue;
        };
        bits = bits << 6 | value;
        count += 1;
        if count == 4 {
            out.extend_from_slice(&bits.to_be_bytes()[1..]);
            (bits, count) = (0, 0);
        }
    }
    match count {
        1 => return false,
        2 => out.push((bits >> 4) as u8),
        3 => out.extend_from_slice(&((bits >> 2) as u16).to_be_bytes()),
        _ => {}
    }
    // Sau dấu đệm không được còn ký tự base64.
    rest.all(|&b| sextet(b).is_none())
}

/// `Character.isWhitespace` của Java.
pub(super) fn java_whitespace(c: char) -> bool {
    matches!(
        c,
        '\t'..='\r'
            | '\u{1C}'..=' '
            | '\u{1680}'
            | '\u{2000}'..='\u{2006}'
            | '\u{2008}'..='\u{200A}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{205F}'
            | '\u{3000}'
    )
}

/// `UnBase64.isValidBase64`, chặt hơn bộ giải mã.
fn is_valid_base64(s: &[u8]) -> bool {
    let Ok(text) = std::str::from_utf8(s) else {
        return false;
    };
    let (mut position, mut padding) = (0usize, 0usize);
    for c in text.chars() {
        if c.is_ascii_alphanumeric() || c == '+' || c == '/' {
            if padding != 0 {
                return false;
            }
            position += 1;
        } else if c == '=' {
            padding += 1;
            if padding > 2 || position % 4 < 2 {
                return false;
            }
        } else if !java_whitespace(c) || padding != 0 {
            return false;
        }
    }
    if padding > 0 {
        (position + padding) % 4 == 0
    } else {
        position % 4 != 1
    }
}

/// `UTF8String.subStringIndex`, so theo byte và cho các lần khớp chồng nhau.
fn substring_index<'a>(s: &'a [u8], delim: &[u8], count: i32) -> &'a [u8] {
    if delim.is_empty() || count == 0 {
        return &[];
    }
    if count > 0 {
        let mut from = 0;
        let mut end = 0;
        for _ in 0..count {
            let Some(found) = find(s, delim, from) else {
                return s;
            };
            end = found;
            from = found + 1;
        }
        &s[..end]
    } else {
        // Vị trí khớp phải nhỏ hơn `end`.
        let mut end = (s.len() + 1).saturating_sub(delim.len());
        for _ in 0..count.unsigned_abs() {
            let Some(found) = (0..end).rev().find(|&i| s[i..].starts_with(delim)) else {
                return s;
            };
            end = found;
        }
        &s[end + delim.len()..]
    }
}

/// Ký tự đầu và số byte của nó, giống bộ giải mã UTF-8 của Java. `rest` khác rỗng.
fn decode_unit(rest: &[u8]) -> (char, usize) {
    if rest[0].is_ascii() {
        return (char::from(rest[0]), 1);
    }
    let len = width(rest[0]).min(rest.len());
    match std::str::from_utf8(&rest[..len])
        .ok()
        .and_then(|text| text.chars().next())
    {
        Some(c) => (c, len),
        None => (char::REPLACEMENT_CHARACTER, malformed_len(rest)),
    }
}

/// Các ký tự mà Java giải mã được, kèm byte gốc của từng ký tự.
pub(super) fn java_chars(mut s: &[u8]) -> impl Iterator<Item = (char, &[u8])> {
    std::iter::from_fn(move || {
        if s.is_empty() {
            return None;
        }
        let (c, len) = decode_unit(s);
        let (unit, rest) = s.split_at(len.min(s.len()));
        s = rest;
        Some((c, unit))
    })
}

/// `StringTranslate.buildDict`: giá trị None là xoá ký tự.
fn translate_dict(matching: &[u8], replace: &[u8]) -> HashMap<char, Option<char>> {
    let mut replacements = java_chars(replace).map(|(c, _)| c);
    let mut dict = HashMap::new();
    for (c, _) in java_chars(matching) {
        let replacement = replacements.next();
        dict.entry(c).or_insert(replacement);
    }
    dict
}

/// `UTF8String.translate`: ký tự không đổi giữ nguyên byte gốc, kể cả byte sai.
fn translate_into(s: &[u8], dict: &HashMap<char, Option<char>>, out: &mut Vec<u8>) {
    let mut buffer = [0; 4];
    for (c, unit) in java_chars(s) {
        match dict.get(&c) {
            None => out.extend_from_slice(unit),
            Some(Some(new)) => out.extend_from_slice(new.encode_utf8(&mut buffer).as_bytes()),
            Some(None) => {}
        }
    }
}

fn split_chars<'a>(mut s: &'a [u8], out: &mut Vec<&'a [u8]>) {
    out.clear();
    while let Some(&lead) = s.first() {
        let (c, rest) = s.split_at(width(lead).min(s.len()));
        out.push(c);
        s = rest;
    }
}

/// Hai hàng của bảng quy hoạch động, dùng lại giữa các dòng.
#[derive(Default)]
struct Levenshtein {
    previous: Vec<i32>,
    current: Vec<i32>,
}

impl Levenshtein {
    /// `levenshteinDistance(other)`.
    fn full(&mut self, left: &[&[u8]], right: &[&[u8]]) -> i32 {
        let (s, t) = if left.len() <= right.len() {
            (left, right)
        } else {
            (right, left)
        };
        let n = s.len();
        if n == 0 {
            return t.len() as i32;
        }
        let (p, d) = (&mut self.previous, &mut self.current);
        p.clear();
        p.extend(0..=n as i32);
        d.clear();
        d.resize(n + 1, 0);
        for (j, tc) in t.iter().enumerate() {
            d[0] = j as i32 + 1;
            for (i, sc) in s.iter().enumerate() {
                let cost = i32::from(sc != tc);
                d[i + 1] = (d[i] + 1).min(p[i + 1] + 1).min(p[i] + cost);
            }
            std::mem::swap(p, d);
        }
        p[n]
    }

    /// `levenshteinDistance(other, threshold)`: chỉ tính dải chéo, trả -1 khi vượt ngưỡng.
    fn within(&mut self, left: &[&[u8]], right: &[&[u8]], threshold: i32) -> i32 {
        let (s, t) = if left.len() <= right.len() {
            (left, right)
        } else {
            (right, left)
        };
        let (n, m) = (s.len(), t.len());
        let limit = match usize::try_from(threshold) {
            Ok(limit) if m - n <= limit => limit,
            _ => return -1,
        };
        if n == 0 {
            return m as i32;
        }
        let (p, d) = (&mut self.previous, &mut self.current);
        let boundary = n.min(limit) + 1;
        p.clear();
        p.extend(0..boundary as i32);
        p.resize(n + 1, i32::MAX);
        d.clear();
        d.resize(n + 1, i32::MAX);
        for (j, tc) in t.iter().enumerate() {
            let row = j + 1;
            d[0] = row as i32;
            let min = row.saturating_sub(limit).max(1);
            let max = n.min(row.saturating_add(limit));
            if min > 1 {
                d[min - 1] = i32::MAX;
            }
            let mut lowest = i32::MAX;
            for i in min..=max {
                d[i] = if s[i - 1] == *tc {
                    p[i - 1]
                } else {
                    d[i - 1].min(p[i]).min(p[i - 1]).saturating_add(1)
                };
                lowest = lowest.min(d[i]);
            }
            if lowest > threshold {
                return -1;
            }
            std::mem::swap(p, d);
        }
        if p[n] <= threshold {
            p[n]
        } else {
            -1
        }
    }
}

/// `ExpressionImplUtils.chr`: số âm cho chuỗi rỗng, còn lại lấy 8 bit thấp.
fn chr_into(value: i64, out: &mut Vec<u8>) {
    if value >= 0 {
        let mut buffer = [0; 4];
        let c = char::from((value & 0xFF) as u8);
        out.extend_from_slice(c.encode_utf8(&mut buffer).as_bytes());
    }
}

/// `Overlay.calculate` cho STRING. Vị trí tính bằng i64 rồi bão hoà về i32.
fn overlay_into(s: &[u8], replace: &[u8], pos: i32, len: i32, out: &mut Vec<u8>) {
    let clamp = |v: i64| v.clamp(i32::MIN.into(), i32::MAX.into()) as i32;
    let len = if len >= 0 {
        i64::from(len)
    } else {
        num_chars(replace) as i64
    };
    out.extend_from_slice(substring_sql(s, 1, clamp(i64::from(pos) - 1)));
    out.extend_from_slice(replace);
    let tail = clamp(i64::from(pos) + len);
    out.extend_from_slice(substring_sql(s, tail, i32::MAX));
}

/// `UTF8String.soundex`: chuỗi không bắt đầu bằng chữ cái ASCII thì giữ nguyên.
fn soundex_into(s: &[u8], out: &mut Vec<u8>) {
    // Mã của A tới Z, số 7 là chữ bị bỏ qua hẳn.
    const CODES: &[u8; 26] = b"01230127022455012623017202";
    let code = |b: u8| CODES[usize::from(b.to_ascii_uppercase() - b'A')];

    let Some(&first) = s.first() else {
        return;
    };
    if !first.is_ascii_alphabetic() {
        out.extend_from_slice(s);
        return;
    }
    let mut result = [b'0'; 4];
    result[0] = first.to_ascii_uppercase();
    let mut length = 1;
    let mut last = code(first);
    for &b in &s[1..] {
        if !b.is_ascii_alphabetic() {
            last = b'0';
            continue;
        }
        let next = code(b);
        if next == b'7' {
            continue;
        }
        if next != b'0' && next != last {
            result[length] = next;
            length += 1;
            if length == result.len() {
                break;
            }
        }
        last = next;
    }
    out.extend_from_slice(&result);
}

/// `UTF8String.findInSet`: thứ tự đếm từ 1 trong danh sách ngăn bằng dấu phẩy.
fn find_in_set(word: &[u8], set: &[u8]) -> i32 {
    if word.contains(&b',') {
        return 0;
    }
    set.split(|&b| b == b',')
        .position(|item| item == word)
        .map_or(0, |i| i as i32 + 1)
}

fn hashable(data_type: &DataType) -> bool {
    use DataType::*;

    match data_type {
        List(field) | Map(field, _) => return hashable(field.data_type()),
        Struct(fields) => return fields.iter().all(|field| hashable(field.data_type())),
        _ => {}
    }
    matches!(
        data_type,
        Boolean
            | Int8
            | Int16
            | Int32
            | Int64
            | Float32
            | Float64
            | Date32
            | Timestamp(TimeUnit::Microsecond, _)
            | Decimal128(_, _)
            | Binary
    )
}

/// `Murmur3_x86_32.hashUnsafeBytes`: mỗi byte dư được trộn riêng, có giữ dấu.
fn murmur3(bytes: &[u8], seed: u64) -> u64 {
    fn mix(hash: u32, block: u32) -> u32 {
        let block = block
            .wrapping_mul(0xcc9e_2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b87_3593);
        (hash ^ block)
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe654_6b64)
    }

    let mut hash = seed as u32;
    let (words, rest) = bytes.as_chunks::<4>();
    for &word in words {
        hash = mix(hash, u32::from_le_bytes(word));
    }
    for &b in rest {
        hash = mix(hash, i32::from(b as i8) as u32);
    }
    hash ^= bytes.len() as u32;
    hash ^= hash >> 16;
    hash = hash.wrapping_mul(0x85eb_ca6b);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(0xc2b2_ae35);
    u64::from(hash ^ (hash >> 16))
}

/// XXH64 của Spark trùng với bản chuẩn.
fn xxhash64(bytes: &[u8], seed: u64) -> u64 {
    XxHash64::oneshot(seed, bytes)
}

/// `BigInteger.toByteArray`: bù hai, big endian, ngắn nhất.
struct BigBytes {
    bytes: [u8; 16],
    start: usize,
}

impl BigBytes {
    fn new(value: i128) -> Self {
        let bytes = value.to_be_bytes();
        let mut start = 0;
        while start < 15
            && ((bytes[start] == 0 && bytes[start + 1] < 0x80)
                || (bytes[start] == 0xFF && bytes[start + 1] >= 0x80))
        {
            start += 1;
        }
        Self { bytes, start }
    }
}

impl AsRef<[u8]> for BigBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[self.start..]
    }
}

type Hash = fn(&[u8], u64) -> u64;

/// Nơi nhận cách đọc byte của từng phần tử trong một cột phẳng.
trait Visitor<'a> {
    type Output;

    fn visit<B: AsRef<[u8]>>(
        self,
        array: &'a dyn Array,
        bytes: impl Fn(usize) -> B + 'a,
    ) -> Self::Output;
}

/// Băm thêm một cột. Dòng null giữ nguyên giá trị băm.
struct Fold<'h> {
    hashes: &'h mut [u64],
    hash: Hash,
}

impl<'a> Visitor<'a> for Fold<'_> {
    type Output = ();

    fn visit<B: AsRef<[u8]>>(self, array: &'a dyn Array, bytes: impl Fn(usize) -> B + 'a) {
        for (row, state) in self.hashes.iter_mut().enumerate() {
            if array.is_valid(row) {
                *state = (self.hash)(bytes(row).as_ref(), *state);
            }
        }
    }
}

/// Băm thêm phần tử ở một vị trí vào giá trị băm cho trước.
type ElementHash<'a> = Box<dyn Fn(usize, u64) -> u64 + 'a>;

struct Single(Hash);

impl<'a> Visitor<'a> for Single {
    type Output = ElementHash<'a>;

    fn visit<B: AsRef<[u8]>>(
        self,
        array: &'a dyn Array,
        bytes: impl Fn(usize) -> B + 'a,
    ) -> ElementHash<'a> {
        Box::new(move |row, seed| {
            if array.is_valid(row) {
                (self.0)(bytes(row).as_ref(), seed)
            } else {
                seed
            }
        })
    }
}

/// ARRAY băm nối tiếp từng phần tử, STRUCT từng trường, MAP từng cặp khoá rồi giá trị.
fn element_hash(array: &ArrayRef, hash: Hash) -> Result<ElementHash<'_>> {
    let (parts, offsets) = match array.data_type() {
        DataType::Struct(_) => (array.as_struct().columns(), None),
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            (
                std::slice::from_ref(list.values()),
                Some(list.value_offsets()),
            )
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            (map.entries().columns(), Some(map.value_offsets()))
        }
        _ => return visit_bytes(array, Single(hash)),
    };
    let parts = parts
        .iter()
        .map(|part| element_hash(part, hash))
        .collect::<Result<Vec<_>>>()?;
    let one = move |index: usize, seed| parts.iter().fold(seed, |state, part| part(index, state));
    Ok(Box::new(move |row, seed| {
        if array.is_null(row) {
            return seed;
        }
        match offsets {
            Some(offsets) => (offsets[row]..offsets[row + 1])
                .fold(seed, |state, index| one(index as usize, state)),
            None => one(row, seed),
        }
    }))
}

fn hash_column(array: &ArrayRef, hashes: &mut [u64], hash: Hash) -> Result<()> {
    if !is_nested(array.data_type()) {
        return visit_bytes(array, Fold { hashes, hash });
    }
    let element = element_hash(array, hash)?;
    for (row, state) in hashes.iter_mut().enumerate() {
        *state = element(row, *state);
    }
    Ok(())
}

/// Đổi từng giá trị thành byte little endian như `HashExpression` của Spark.
fn visit_bytes<'a, V: Visitor<'a>>(array: &'a ArrayRef, visitor: V) -> Result<V::Output> {
    use DataType::*;

    let column = array.as_ref();
    Ok(match array.data_type() {
        Boolean => {
            let values = array.as_boolean();
            visitor.visit(column, move |row| {
                i32::from(values.value(row)).to_le_bytes()
            })
        }
        Int8 => {
            let values = array.as_primitive::<Int8Type>();
            visitor.visit(column, move |row| {
                i32::from(values.value(row)).to_le_bytes()
            })
        }
        Int16 => {
            let values = array.as_primitive::<Int16Type>();
            visitor.visit(column, move |row| {
                i32::from(values.value(row)).to_le_bytes()
            })
        }
        Int32 => {
            let values = array.as_primitive::<Int32Type>();
            visitor.visit(column, move |row| values.value(row).to_le_bytes())
        }
        Date32 => {
            let values = array.as_primitive::<Date32Type>();
            visitor.visit(column, move |row| values.value(row).to_le_bytes())
        }
        Int64 => {
            let values = array.as_primitive::<Int64Type>();
            visitor.visit(column, move |row| values.value(row).to_le_bytes())
        }
        Timestamp(TimeUnit::Microsecond, _) => {
            let values = array.as_primitive::<TimestampMicrosecondType>();
            visitor.visit(column, move |row| values.value(row).to_le_bytes())
        }
        // -0.0 băm như 0.0, mọi NaN về một dạng như floatToIntBits của Java.
        Float32 => {
            let values = array.as_primitive::<Float32Type>();
            visitor.visit(column, move |row| {
                let v = values.value(row);
                let bits = if v == 0.0 {
                    0
                } else if v.is_nan() {
                    0x7fc0_0000
                } else {
                    v.to_bits()
                };
                bits.to_le_bytes()
            })
        }
        Float64 => {
            let values = array.as_primitive::<Float64Type>();
            visitor.visit(column, move |row| {
                let v = values.value(row);
                let bits = if v == 0.0 {
                    0
                } else if v.is_nan() {
                    0x7ff8_0000_0000_0000
                } else {
                    v.to_bits()
                };
                bits.to_le_bytes()
            })
        }
        // Tới 18 chữ số thì băm như long, hơn thì băm byte của BigInteger.
        Decimal128(precision, _) if *precision <= 18 => {
            let values = array.as_primitive::<Decimal128Type>();
            visitor.visit(column, move |row| (values.value(row) as i64).to_le_bytes())
        }
        Decimal128(_, _) => {
            let values = array.as_primitive::<Decimal128Type>();
            visitor.visit(column, move |row| BigBytes::new(values.value(row)))
        }
        Binary => {
            let values = array.as_binary::<i32>();
            visitor.visit(column, move |row| values.value(row))
        }
        other => {
            return Err(EngineError::internal(format!(
                "không băm được kiểu {other}"
            )));
        }
    })
}

/// HASH và XXHASH64: bỏ qua null, kết quả không bao giờ null.
#[derive(Debug)]
struct HashExpr {
    data_type: DataType,
    args: Vec<ExprRef>,
    seed: u64,
    can_raise: bool,
}

impl SparkExpr for HashExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let murmur = self.data_type == DataType::Int32;
        let hash: Hash = if murmur { murmur3 } else { xxhash64 };
        let mut hashes = vec![self.seed; batch.num_rows()];
        for arg in &self.args {
            hash_column(&arg.evaluate(batch)?, &mut hashes, hash)?;
        }
        Ok(if murmur {
            Arc::new(Int32Array::from_iter_values(
                hashes.iter().map(|&h| h as u32 as i32),
            ))
        } else {
            Arc::new(Int64Array::from_iter_values(
                hashes.iter().map(|&h| h as i64),
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn output(write: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
        let mut out = Vec::new();
        write(&mut out);
        out
    }

    #[test]
    fn bam_giong_spark() {
        assert_eq!(murmur3(&0i32.to_le_bytes(), 42) as u32 as i32, 933_211_791);
        assert_eq!(murmur3(&1i32.to_le_bytes(), 42) as u32 as i32, -559_580_957);
        assert_eq!(xxhash64(b"", 0), 0xEF46_DB37_51D8_E999);
        assert_eq!(BigBytes::new(0).as_ref(), [0]);
        assert_eq!(BigBytes::new(128).as_ref(), [0, 0x80]);
        assert_eq!(BigBytes::new(-129).as_ref(), [0xFF, 0x7F]);
        assert_eq!(
            output(|out| digest_into::<Md5>(b"Spark", out)),
            b"8cde774d6f7333752ed72cacddb05126"
        );
    }

    #[test]
    fn hex_va_unhex() {
        assert_eq!(output(|out| hex_long(0, out)), b"0");
        assert_eq!(output(|out| hex_long(17, out)), b"11");
        assert_eq!(output(|out| hex_long(-1, out)), b"FFFFFFFFFFFFFFFF");
        assert_eq!(output(|out| assert!(unhex_into(b"abc", out))), [0x0A, 0xBC]);
        assert!(!unhex_into(b"0g", &mut Vec::new()));
    }

    #[test]
    fn giai_ma_base64_nhu_java() {
        let decode = |s: &[u8]| {
            let mut out = Vec::new();
            decode_mime(s, &mut out).then_some(out)
        };
        assert_eq!(decode(b"U3Bh\r\ncmsgU1FM"), Some(b"Spark SQL".to_vec()));
        assert_eq!(decode(b"YWI="), Some(b"ab".to_vec()));
        assert_eq!(decode(b"YQ"), Some(b"a".to_vec()));
        assert_eq!(decode(b"?"), Some(Vec::new()));
        assert_eq!(decode(b"Y"), None);
        assert_eq!(decode(b"YQ=?"), None);
        assert_eq!(decode(b"YWI=a"), None);
        assert!(is_valid_base64(b"abcd AE=="));
        assert!(!is_valid_base64(b"abcdAE="));
        assert!(!is_valid_base64(b"ab==c"));
    }

    #[test]
    fn cat_va_thay_chuoi() {
        assert_eq!(substring_index(b"www.apache.org", b".", 2), b"www.apache");
        assert_eq!(substring_index(b"www.apache.org", b".", -2), b"apache.org");
        assert_eq!(substring_index(b"aaa", b"aa", 2), b"a");
        assert_eq!(substring_index(b"a", b"abc", i32::MIN), b"a");

        let dict = translate_dict(b"abc", b"12");
        assert_eq!(
            output(|out| translate_into(b"AaBbCc\xE1", &dict, out)),
            b"A1B2C\xE1"
        );
        assert_eq!(
            output(|out| overlay_into(b"Spark SQL", b"_", 6, -1, out)),
            b"Spark_SQL"
        );
        assert_eq!(output(|out| soundex_into(b"Miller", out)), b"M460");
        assert_eq!(find_in_set(b"ab", b"abc,b,ab,c,def"), 3);
        assert_eq!(output(|out| chr_into(256, out)), b"\0");
    }

    #[test]
    fn khoang_cach_levenshtein() {
        let (mut s, mut t) = (Vec::new(), Vec::new());
        split_chars(b"kitten", &mut s);
        split_chars(b"sitting", &mut t);
        let mut distance = Levenshtein::default();
        assert_eq!(distance.full(&s, &t), 3);
        assert_eq!(distance.within(&s, &t, 3), 3);
        assert_eq!(distance.within(&s, &t, 2), -1);
        assert_eq!(distance.within(&s, &t, i32::MAX), 3);
        assert_eq!(distance.within(&s, &t, -1), -1);
    }
}
