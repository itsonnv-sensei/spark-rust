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

//! Hàm chuỗi theo `UTF8String` của Spark, chỉ collation `UTF8_BINARY`.

use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, BooleanArray, Int32Array, RecordBatch,
};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::datatypes::{DataType, Int32Type};

use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::{evaluate_where, ExprRef, SparkExpr};
use crate::proto::literal::Value;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

/// Số byte tối đa của một mảng chuỗi dùng offset 32 bit.
pub(super) const MAX_BYTES: u64 = i32::MAX as u64;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Boolean, Int32};

    let types = call.arg_types();
    let valid = match (call.function, types.as_slice(), &call.data_type) {
        // LENGTH chỉ dành cho STRING. Với BINARY, JVM gửi OCTET_LENGTH.
        (Function::Length | Function::OctetLength | Function::Ascii, [Binary], Int32) => true,
        (Function::Upper | Function::Lower | Function::Reverse, [Binary], Binary) => true,
        (Function::Trim | Function::Ltrim | Function::Rtrim, [Binary], Binary) => true,
        (Function::Trim | Function::Ltrim | Function::Rtrim, [Binary, Binary], Binary) => true,
        (Function::Substring, [Binary, Int32, Int32], Binary) => true,
        (Function::Concat | Function::ConcatWs, [Binary, ..], Binary) => {
            types.iter().all(|t| **t == Binary)
        }
        (Function::Like, [Binary, Binary], Boolean) => true,
        (Function::Contains | Function::StartsWith, [Binary, Binary], Boolean) => true,
        (Function::EndsWith, [Binary, Binary], Boolean) => true,
        (Function::Replace, [Binary, Binary, Binary], Binary) => true,
        (Function::Lpad | Function::Rpad, [Binary, Int32, Binary], Binary) => true,
        (Function::Instr, [Binary, Binary], Int32) => true,
        (Function::Locate, [Binary, Binary, Int32], Int32) => true,
        (Function::Repeat, [Binary, Int32], Binary) => true,
        _ => false,
    };
    if !valid || !matches!(call.mode, EvalMode::Legacy | EvalMode::Ansi) {
        return Err(call.unsupported());
    }

    let function = call.function;
    match function {
        Function::ConcatWs => Ok(Arc::new(ConcatWsExpr {
            can_raise: call.args.iter().any(|arg| arg.can_raise()),
            args: call.args,
        })),
        Function::Locate => Ok(Arc::new(LocateExpr {
            can_raise: call.args.iter().any(|arg| arg.can_raise()),
            args: call.args,
        })),
        Function::Like => {
            let mut chars = call.escape.chars();
            let escape = match (chars.next(), chars.next()) {
                (Some(c), None) if c.len_utf16() == 1 => c,
                _ => return Err(call.unsupported()),
            };
            // Mẫu hằng hợp lệ thì không bao giờ lỗi.
            let raises = match call.constants.get(1) {
                Some(Some(literal)) => match &literal.value {
                    Some(Value::Bytes(v)) => parse_like(&java_decode(v), escape).is_none(),
                    Some(_) => true,
                    None => false,
                },
                _ => true,
            };
            Ok(call.null_intolerant(raises, LikeKernel { escape }))
        }
        // Spark ném ArithmeticException khi kết quả dài quá 2 GB, ở mọi chế độ.
        Function::Repeat | Function::Lpad | Function::Rpad => {
            Ok(call.null_intolerant(true, StringKernel(function)))
        }
        _ => Ok(call.null_intolerant(false, StringKernel(function))),
    }
}

/// Số byte của ký tự bắt đầu bằng `lead`, giống `UTF8String.numBytesForFirstByte`.
pub(super) fn width(lead: u8) -> usize {
    match lead {
        0xC2..=0xDF => 2,
        0xE0..=0xEF => 3,
        0xF0..=0xF4 => 4,
        _ => 1,
    }
}

pub(super) fn num_chars(s: &[u8]) -> usize {
    if s.is_ascii() {
        return s.len();
    }
    let (mut i, mut chars) = (0, 0);
    while i < s.len() {
        i += width(s[i]);
        chars += 1;
    }
    chars
}

/// Vị trí byte sau `chars` ký tự đầu, không vượt quá độ dài chuỗi.
fn char_to_byte(s: &[u8], chars: usize) -> usize {
    let (mut i, mut count) = (0, 0);
    while i < s.len() && count < chars {
        i += width(s[i]);
        count += 1;
    }
    i.min(s.len())
}

/// `UTF8String.substring`: lấy các ký tự từ `start` tới trước `until`.
fn substring(s: &[u8], start: i64, until: i64) -> &[u8] {
    if until <= start || usize::try_from(start).is_ok_and(|start| start >= s.len()) {
        return &[];
    }
    let start = start.max(0);
    let from = char_to_byte(s, start as usize);
    let rest = &s[from..];
    &rest[..char_to_byte(rest, (until - start).max(0) as usize)]
}

/// `UTF8String.substringSQL`: vị trí đếm từ 1, số âm đếm từ cuối.
pub(super) fn substring_sql(s: &[u8], pos: i32, len: i32) -> &[u8] {
    let pos = if pos == i32::MIN && len == i32::MAX {
        i32::MIN + 1
    } else {
        pos
    };
    let start = match pos {
        1.. => i64::from(pos) - 1,
        0 => 0,
        _ => num_chars(s) as i64 + i64::from(pos),
    };
    let end = (start + i64::from(len)).clamp(i32::MIN.into(), i32::MAX.into());
    substring(s, start, end)
}

/// Tìm `needle` khác rỗng từ byte `from`, so theo byte.
pub(super) fn find(haystack: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    let first = *needle.first()?;
    let last = haystack.len().checked_sub(needle.len())?;
    (from..=last).find(|&i| haystack[i] == first && haystack[i..i + needle.len()] == *needle)
}

/// `UTF8String.indexOf`: vị trí ký tự, đếm từ 0, của lần khớp đầu tiên từ ký tự `start`.
pub(super) fn index_of(s: &[u8], needle: &[u8], start: usize) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    let mut i = char_to_byte(s, start);
    let mut chars = start;
    loop {
        let found = find(s, needle, i)?;
        while i < found {
            i += width(s[i]);
            chars += 1;
        }
        // Khớp nằm giữa một ký tự thì bỏ qua và tìm tiếp.
        if i == found {
            return Some(chars);
        }
    }
}

fn trim_spaces_left(s: &[u8]) -> &[u8] {
    let start = s.iter().position(|&b| b != b' ').unwrap_or(s.len());
    &s[start..]
}

fn trim_spaces_right(s: &[u8]) -> &[u8] {
    let end = s.iter().rposition(|&b| b != b' ').map_or(0, |i| i + 1);
    &s[..end]
}

/// Bỏ các ký tự đầu chuỗi có byte xuất hiện liền nhau trong `set`.
pub(super) fn trim_left<'a>(s: &'a [u8], set: &[u8]) -> &'a [u8] {
    let mut i = 0;
    while i < s.len() {
        let end = (i + width(s[i])).min(s.len());
        if find(set, &s[i..end], 0).is_none() {
            break;
        }
        i = end;
    }
    &s[i..]
}

/// Như `trim_left` nhưng ở cuối chuỗi. `starts` là vùng nhớ tạm dùng lại giữa các dòng.
fn trim_right<'a>(s: &'a [u8], set: &[u8], starts: &mut Vec<usize>) -> &'a [u8] {
    starts.clear();
    let mut i = 0;
    while i < s.len() {
        starts.push(i);
        i += width(s[i]);
    }
    let mut end = s.len();
    for &start in starts.iter().rev() {
        if find(set, &s[start..end], 0).is_none() {
            break;
        }
        end = start;
    }
    &s[..end]
}

fn reverse_into(s: &[u8], out: &mut Vec<u8>) {
    out.resize(s.len(), 0);
    let mut i = 0;
    while i < s.len() {
        let end = (i + width(s[i])).min(s.len());
        out[s.len() - end..s.len() - i].copy_from_slice(&s[i..end]);
        i = end;
    }
}

fn repeat_into(s: &[u8], count: usize, out: &mut Vec<u8>) {
    out.reserve(s.len() * count);
    for _ in 0..count {
        out.extend_from_slice(s);
    }
}

/// `UTF8String.lpad` và `rpad`. Trả false khi kết quả dài quá giới hạn.
fn pad_into(s: &[u8], len: i32, pad: &[u8], left: bool, out: &mut Vec<u8>) -> bool {
    if len <= 0 {
        return true;
    }
    let spaces = i64::from(len) - num_chars(s) as i64;
    if spaces <= 0 || pad.is_empty() {
        out.extend_from_slice(substring(s, 0, len.into()));
        return true;
    }
    let pad_chars = num_chars(pad) as i64;
    let count = (spaces / pad_chars) as u64;
    let remain = substring(pad, 0, spaces % pad_chars);
    if s.len() as u64 + pad.len() as u64 * count + remain.len() as u64 > MAX_BYTES {
        return false;
    }
    if !left {
        out.extend_from_slice(s);
    }
    repeat_into(pad, count as usize, out);
    out.extend_from_slice(remain);
    if left {
        out.extend_from_slice(s);
    }
    true
}

pub(super) fn too_long() -> KernelError {
    EngineError::internal("kết quả chuỗi của một batch vượt quá 2 GB").into()
}

/// `UTF8String.replace`: thay các lần khớp không chồng nhau, từ trái sang.
fn replace_into(
    s: &[u8],
    search: &[u8],
    replacement: &[u8],
    out: &mut Vec<u8>,
) -> std::result::Result<(), KernelError> {
    let mut start = 0;
    if !search.is_empty() {
        while let Some(found) = find(s, search, start) {
            out.extend_from_slice(&s[start..found]);
            out.extend_from_slice(replacement);
            if out.len() as u64 > MAX_BYTES {
                return Err(too_long());
            }
            start = found + search.len();
        }
    }
    out.extend_from_slice(&s[start..]);
    Ok(())
}

// ICU 78 theo Unicode 17, thư viện chuẩn của Rust cũ hơn thiếu các cặp chữ dưới đây.
pub(super) fn newer_upper(c: char) -> char {
    let code = u32::from(c);
    let upper = match code {
        0xA7CF | 0xA7D3 | 0xA7D5 => code - 1,
        0x16EBB..=0x16ED3 => code - 0x1B,
        _ => code,
    };
    char::from_u32(upper).unwrap_or(c)
}

pub(super) fn newer_lower(c: char) -> char {
    let code = u32::from(c);
    let lower = match code {
        0xA7CE | 0xA7D2 | 0xA7D4 => code + 1,
        0x16EA0..=0x16EB8 => code + 0x1B,
        _ => code,
    };
    char::from_u32(lower).unwrap_or(c)
}

/// Ký tự có hoa thường hoặc ảnh hưởng tới sigma, chỉ có từ Unicode 18 nên ICU 78 coi là chưa gán.
pub(super) fn unknown_to_icu(c: char) -> bool {
    matches!(
        u32::from(c),
        0x558 | 0x58B..=0x58C | 0x5C8..=0x5C9 | 0xB53..=0xB54 | 0x1ADE..=0x1ADF
            | 0x1AEC..=0x1AF0 | 0x208F | 0x209D..=0x209F | 0xA7DD | 0xA7E2 | 0xAB6C..=0xAB6D
            | 0x107BB..=0x107BF | 0x10EC9..=0x10ECF | 0x10EF0..=0x10EF9 | 0x11DF0
            | 0x1D127..=0x1D128 | 0x1D25B..=0x1D25C | 0x1D6A6 | 0x1DF1F..=0x1DF24
            | 0x1DF2B..=0x1DF7F | 0x1DF90..=0x1DF96 | 0x1DFCD..=0x1DFFF
    )
}

/// UPPER và LOWER theo ICU, ngôn ngữ gốc. Byte sai UTF-8 thành U+FFFD như `makeValid`.
fn change_case_into(s: &[u8], upper: bool, out: &mut Vec<u8>) {
    if s.is_ascii() {
        out.extend(s.iter().map(|b| {
            if upper {
                b.to_ascii_uppercase()
            } else {
                b.to_ascii_lowercase()
            }
        }));
        return;
    }
    let text = String::from_utf8_lossy(s);
    let newer: fn(char) -> char = if upper { newer_upper } else { newer_lower };
    let is_kept = |c: char| {
        unknown_to_icu(c) || (upper && matches!(c, '\u{277}' | '\u{27C}' | '\u{AB4B}'..='\u{AB4C}'))
    };
    let mut buffer = [0; 4];
    // Ký tự ICU không biết không phải chữ, nên chặn luôn việc xét sigma cuối từ.
    for part in text.split_inclusive(is_kept) {
        let kept = part.chars().next_back().filter(|c| is_kept(*c));
        let (body, kept) = part.split_at(part.len() - kept.map_or(0, char::len_utf8));
        // `str::to_lowercase` đã xử lý sigma cuối từ như ICU.
        let mapped = if upper {
            body.to_uppercase()
        } else {
            body.to_lowercase()
        };
        for c in mapped.chars() {
            out.extend_from_slice(newer(c).encode_utf8(&mut buffer).as_bytes());
        }
        out.extend_from_slice(kept.as_bytes());
    }
}

/// `UTF8String.trim`, `trimLeft`, `trimRight` với một hoặc hai đối số.
fn trim_one<'a>(
    function: Function,
    s: &'a [u8],
    set: Option<&[u8]>,
    starts: &mut Vec<usize>,
) -> &'a [u8] {
    let left = match (function, set) {
        (Function::Rtrim, _) => s,
        (_, None) => trim_spaces_left(s),
        (_, Some(set)) => trim_left(s, set),
    };
    match (function, set) {
        (Function::Ltrim, _) => left,
        (_, None) => trim_spaces_right(left),
        (_, Some(set)) => trim_right(left, set, starts),
    }
}

/// `ExpressionImplUtils.ascii`: mã của ký tự đầu, byte sai UTF-8 cho U+FFFD.
fn first_code_point(s: &[u8]) -> i32 {
    let Some(&lead) = s.first() else {
        return 0;
    };
    let first = &s[..width(lead).min(s.len())];
    let c = match std::str::from_utf8(first) {
        Ok(text) => text.chars().next().unwrap_or('\0'),
        Err(_) => char::REPLACEMENT_CHARACTER,
    };
    u32::from(c) as i32
}

pub(super) fn data_len(array: &BinaryArray) -> usize {
    let offsets = array.value_offsets();
    offsets
        .last()
        .zip(offsets.first())
        .map_or(0, |(last, first)| (last - first) as usize)
}

fn is_null(nulls: Option<&NullBuffer>, row: usize) -> bool {
    nulls.is_some_and(|nulls| nulls.is_null(row))
}

/// Dựng mảng chuỗi. `write` ghi giá trị của một dòng khác null vào vùng nhớ rỗng.
fn build(
    rows: usize,
    nulls: Option<&NullBuffer>,
    capacity: usize,
    mut write: impl FnMut(usize, &mut Vec<u8>) -> std::result::Result<(), KernelError>,
) -> std::result::Result<ArrayRef, KernelError> {
    let mut builder = BinaryBuilder::with_capacity(rows, capacity);
    let mut value = Vec::new();
    for row in 0..rows {
        if is_null(nulls, row) {
            builder.append_null();
            continue;
        }
        value.clear();
        write(row, &mut value)?;
        // Builder của Arrow panic khi offset tràn nên phải kiểm tra trước.
        if (builder.values_slice().len() + value.len()) as u64 > MAX_BYTES {
            return Err(too_long());
        }
        builder.append_value(&value);
    }
    Ok(Arc::new(builder.finish()))
}

pub(super) fn integers(rows: usize, value: impl Fn(usize) -> i32) -> ArrayRef {
    Arc::new(Int32Array::from_iter_values((0..rows).map(value)))
}

fn booleans(rows: usize, value: impl FnMut(usize) -> bool) -> ArrayRef {
    Arc::new(BooleanArray::new(
        BooleanBuffer::collect_bool(rows, value),
        None,
    ))
}

/// Các hàm trả null khi có đối số null. Số và kiểu đối số đã được `compile` kiểm tra.
#[derive(Debug)]
struct StringKernel(Function);

impl Kernel for StringKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let function = self.0;
        let input = args[0].as_binary::<i32>();
        let rows = input.len();
        let capacity = data_len(input);
        Ok(match function {
            Function::Length => integers(rows, |row| num_chars(input.value(row)) as i32),
            Function::OctetLength => integers(rows, |row| input.value_length(row)),
            Function::Ascii => integers(rows, |row| first_code_point(input.value(row))),
            Function::Upper | Function::Lower => build(rows, nulls, capacity, |row, out| {
                change_case_into(input.value(row), function == Function::Upper, out);
                Ok(())
            })?,
            Function::Trim | Function::Ltrim | Function::Rtrim => {
                let set = args.get(1).map(|array| array.as_binary::<i32>());
                let mut starts = Vec::new();
                build(rows, nulls, capacity, |row, out| {
                    let set = set.map(|set| set.value(row));
                    out.extend_from_slice(trim_one(function, input.value(row), set, &mut starts));
                    Ok(())
                })?
            }
            Function::Substring => {
                let pos = args[1].as_primitive::<Int32Type>();
                let len = args[2].as_primitive::<Int32Type>();
                build(rows, nulls, capacity, |row, out| {
                    let part = substring_sql(input.value(row), pos.value(row), len.value(row));
                    out.extend_from_slice(part);
                    Ok(())
                })?
            }
            Function::Reverse => build(rows, nulls, capacity, |row, out| {
                reverse_into(input.value(row), out);
                Ok(())
            })?,
            Function::Concat => {
                let inputs: Vec<&BinaryArray> =
                    args.iter().map(|array| array.as_binary::<i32>()).collect();
                let capacity = inputs.iter().map(|array| data_len(array)).sum();
                build(rows, nulls, capacity, |row, out| {
                    for array in &inputs {
                        out.extend_from_slice(array.value(row));
                        if out.len() as u64 > MAX_BYTES {
                            return Err(too_long());
                        }
                    }
                    Ok(())
                })?
            }
            Function::Contains => {
                let other = args[1].as_binary::<i32>();
                booleans(rows, |row| {
                    let needle = other.value(row);
                    needle.is_empty() || find(input.value(row), needle, 0).is_some()
                })
            }
            Function::StartsWith => {
                let other = args[1].as_binary::<i32>();
                booleans(rows, |row| input.value(row).starts_with(other.value(row)))
            }
            Function::EndsWith => {
                let other = args[1].as_binary::<i32>();
                booleans(rows, |row| input.value(row).ends_with(other.value(row)))
            }
            Function::Instr => {
                let other = args[1].as_binary::<i32>();
                integers(rows, |row| {
                    index_of(input.value(row), other.value(row), 0).map_or(0, |i| i as i32 + 1)
                })
            }
            Function::Replace => {
                let search = args[1].as_binary::<i32>();
                let replacement = args[2].as_binary::<i32>();
                build(rows, nulls, capacity, |row, out| {
                    replace_into(
                        input.value(row),
                        search.value(row),
                        replacement.value(row),
                        out,
                    )
                })?
            }
            Function::Lpad | Function::Rpad => {
                let len = args[1].as_primitive::<Int32Type>();
                let pad = args[2].as_binary::<i32>();
                let left = function == Function::Lpad;
                build(rows, nulls, capacity, |row, out| {
                    if pad_into(input.value(row), len.value(row), pad.value(row), left, out) {
                        Ok(())
                    } else {
                        Err(KernelError::Row(row))
                    }
                })?
            }
            Function::Repeat => {
                let times = args[1].as_primitive::<Int32Type>();
                build(rows, nulls, capacity, |row, out| {
                    let s = input.value(row);
                    let count = usize::try_from(times.value(row)).unwrap_or(0);
                    if s.is_empty() {
                        return Ok(());
                    }
                    if (s.len() as u64).saturating_mul(count as u64) > MAX_BYTES {
                        return Err(KernelError::Row(row));
                    }
                    repeat_into(s, count, out);
                    Ok(())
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

/// Số byte một chuỗi sai UTF-8 mà bộ giải mã của Java thay bằng một U+FFFD.
pub(super) fn malformed_len(rest: &[u8]) -> usize {
    let is_continuation = |i: usize| rest.get(i).is_some_and(|b| b & 0xC0 == 0x80);
    let (Some(&lead), Some(&second)) = (rest.first(), rest.get(1)) else {
        return 1;
    };
    let bad_second = !is_continuation(1)
        || match lead {
            0xE0 => second < 0xA0,
            0xF0 => second < 0x90,
            0xF4 => second > 0x8F,
            0xF5..=0xF7 => true,
            _ => false,
        };
    match lead {
        0xE0..=0xF7 if !bad_second => {
            // Surrogate đủ ba byte được thay chung một lần, khác với `from_utf8_lossy`.
            if is_continuation(2) {
                3
            } else {
                2
            }
        }
        _ => 1,
    }
}

/// Giải mã như `new String(bytes, UTF_8)` của Java, dùng cho LIKE.
fn java_decode(bytes: &[u8]) -> Cow<'_, str> {
    if let Ok(text) = std::str::from_utf8(bytes) {
        return Cow::Borrowed(text);
    }
    let mut text = String::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let rest = &bytes[i..];
        let len = width(rest[0]).min(rest.len());
        match std::str::from_utf8(&rest[..len]) {
            Ok(c) => {
                text.push_str(c);
                i += len;
            }
            Err(_) => {
                text.push(char::REPLACEMENT_CHARACTER);
                i += malformed_len(rest);
            }
        }
    }
    Cow::Owned(text)
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Token {
    /// Dấu `%`.
    Any,
    /// Dấu `_`.
    One,
    Char(char),
}

/// `StringUtils.escapeLikeRegex`. Trả None khi mẫu dùng ký tự thoát sai.
fn parse_like(pattern: &str, escape: char) -> Option<Vec<Token>> {
    let mut chars = pattern.chars();
    let mut tokens = Vec::with_capacity(pattern.len());
    while let Some(c) = chars.next() {
        tokens.push(if c == escape {
            match chars.next() {
                Some(next) if next == '_' || next == '%' || next == escape => Token::Char(next),
                _ => return None,
            }
        } else {
            match c {
                '_' => Token::One,
                '%' => Token::Any,
                c => Token::Char(c),
            }
        });
    }
    Some(tokens)
}

/// So khớp cả chuỗi, chỉ cần quay lui về dấu `%` gần nhất.
fn like(tokens: &[Token], text: &str) -> bool {
    let (mut at, mut next) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while let Some(c) = text[at..].chars().next() {
        match tokens.get(next) {
            Some(Token::Any) => {
                next += 1;
                star = Some((next, at));
            }
            Some(&token) if token == Token::One || token == Token::Char(c) => {
                next += 1;
                at += c.len_utf8();
            }
            _ => {
                let Some((after, from)) = star else {
                    return false;
                };
                let from = from + text[from..].chars().next().map_or(1, char::len_utf8);
                star = Some((after, from));
                next = after;
                at = from;
            }
        }
    }
    tokens[next..].iter().all(|token| *token == Token::Any)
}

#[derive(Debug)]
struct LikeKernel {
    escape: char,
}

impl Kernel for LikeKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args[0].as_binary::<i32>();
        let patterns = args[1].as_binary::<i32>();
        // Mẫu thường là hằng nên chỉ dựng lại khi mẫu đổi.
        let mut source: Option<&[u8]> = None;
        let mut tokens = Vec::new();
        let mut matched = Vec::with_capacity(input.len());
        for row in 0..input.len() {
            if is_null(nulls, row) {
                matched.push(false);
                continue;
            }
            let pattern = patterns.value(row);
            if source != Some(pattern) {
                tokens =
                    parse_like(&java_decode(pattern), self.escape).ok_or(KernelError::Row(row))?;
                source = Some(pattern);
            }
            matched.push(like(&tokens, &java_decode(input.value(row))));
        }
        Ok(Arc::new(BooleanArray::from(matched)))
    }
}

/// CONCAT_WS: bỏ qua đối số null, chỉ null khi dấu phân cách null.
#[derive(Debug)]
struct ConcatWsExpr {
    args: Vec<ExprRef>,
    can_raise: bool,
}

impl SparkExpr for ConcatWsExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Binary
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        // Spark tính mọi đối số, kể cả khi dấu phân cách null.
        let arrays = self
            .args
            .iter()
            .map(|arg| arg.evaluate(batch))
            .collect::<Result<Vec<_>>>()?;
        let inputs: Vec<&BinaryArray> = arrays
            .iter()
            .map(|array| array.as_binary::<i32>())
            .collect();
        let (separator, values) = inputs
            .split_first()
            .ok_or_else(|| EngineError::internal("CONCAT_WS thiếu dấu phân cách"))?;
        let capacity = values.iter().map(|array| data_len(array)).sum();
        build(batch.num_rows(), separator.nulls(), capacity, |row, out| {
            let mut first = true;
            for array in values.iter().filter(|array| array.is_valid(row)) {
                if !first {
                    out.extend_from_slice(separator.value(row));
                }
                first = false;
                out.extend_from_slice(array.value(row));
                if out.len() as u64 > MAX_BYTES {
                    return Err(too_long());
                }
            }
            Ok(())
        })
        .map_err(|error| error.unexpected("CONCAT_WS"))
    }
}

/// LOCATE(substr, str, start): start null cho 0 chứ không phải null.
#[derive(Debug)]
struct LocateExpr {
    args: Vec<ExprRef>,
    can_raise: bool,
}

impl SparkExpr for LocateExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Int32
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let [needle, text, start] = self.args.as_slice() else {
            return Err(EngineError::internal("LOCATE phải có ba đối số"));
        };
        let rows = batch.num_rows();
        let valid = |nulls: Option<&NullBuffer>| match nulls {
            Some(nulls) => nulls.inner().clone(),
            None => BooleanBuffer::new_set(rows),
        };
        // Spark tính start trước, rồi substr, rồi str.
        let start = start.evaluate(batch)?;
        let needle = evaluate_where(needle.as_ref(), batch, || valid(start.nulls()))?;
        let text = evaluate_where(text.as_ref(), batch, || {
            valid(NullBuffer::union(start.nulls(), needle.nulls()).as_ref())
        })?;
        let start = start.as_primitive::<Int32Type>();
        let needle = needle.as_binary::<i32>();
        let text = text.as_binary::<i32>();
        let result: Int32Array = (0..rows)
            .map(|row| {
                if start.is_null(row) {
                    return Some(0);
                }
                if needle.is_null(row) || text.is_null(row) {
                    return None;
                }
                let found = usize::try_from(start.value(row))
                    .ok()
                    .and_then(|start| start.checked_sub(1))
                    .and_then(|from| index_of(text.value(row), needle.value(row), from));
                Some(found.map_or(0, |i| i as i32 + 1))
            })
            .collect();
        Ok(Arc::new(result))
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{Field, Schema};

    use super::*;
    use crate::expr::{column, CompileContext};

    fn binary(values: &[Option<&[u8]>]) -> ArrayRef {
        Arc::new(BinaryArray::from(values.to_vec()))
    }

    fn run(kernel: &dyn Kernel, args: &[ArrayRef]) -> ArrayRef {
        let Ok(result) = kernel.evaluate(args, None) else {
            panic!("kernel báo lỗi");
        };
        result
    }

    #[test]
    fn dem_va_cat_ky_tu_nhu_spark() {
        assert_eq!(num_chars("Việt😀".as_bytes()), 5);
        assert_eq!(num_chars(b"a\xE1\x80"), 2);
        assert_eq!(substring_sql(b"Spark", -3, i32::MAX), b"ark");
        assert_eq!(substring_sql(b"Spark", -10, 7), b"Sp");
        assert_eq!(substring_sql(b"Spark", i32::MIN, i32::MAX), b"Spark");
        assert_eq!(substring_sql(b"Spark", 0, 2), b"Sp");
        assert_eq!(substring_sql(b"a\xE1", 2, 5), b"\xE1");
    }

    #[test]
    fn tim_chuoi_bo_qua_khop_giua_ky_tu() {
        assert_eq!(index_of("aébé".as_bytes(), "é".as_bytes(), 2), Some(3));
        assert_eq!(index_of("é".as_bytes(), b"\xA9", 0), None);
        assert_eq!(index_of(b"abc", b"", 2), Some(0));
        assert_eq!(index_of(b"abc", b"a", 9), None);
    }

    #[test]
    fn trim_theo_tap_ky_tu() {
        let mut starts = Vec::new();
        let set = "xé".as_bytes();
        let input = "éxaxé".as_bytes();
        assert_eq!(
            trim_one(Function::Trim, input, Some(set), &mut starts),
            b"a"
        );
        assert_eq!(trim_one(Function::Trim, b"  a  ", None, &mut starts), b"a");
        assert_eq!(trim_one(Function::Rtrim, b"   ", None, &mut starts), b"");
    }

    #[test]
    fn dao_va_dem_chuoi() {
        let mut out = Vec::new();
        reverse_into("aé😀".as_bytes(), &mut out);
        assert_eq!(out, "😀éa".as_bytes());

        out.clear();
        assert!(pad_into(b"hi", 5, b"ab", true, &mut out));
        assert_eq!(out, b"abahi");
        out.clear();
        assert!(pad_into(b"hi", 1, b"ab", false, &mut out));
        assert_eq!(out, b"h");
        out.clear();
        assert!(!pad_into(b"hi", i32::MAX, "é".as_bytes(), false, &mut out));
    }

    #[test]
    fn doi_hoa_thuong_theo_icu() {
        let change = |s: &str, upper| {
            let mut out = Vec::new();
            change_case_into(s.as_bytes(), upper, &mut out);
            String::from_utf8(out).unwrap()
        };
        assert_eq!(change("ß ŉ", true), "SS ʼN");
        assert_eq!(change("ΟΔΟΣ İ", false), "οδος i\u{307}");
        assert_eq!(change("\u{A7CF}", true), "\u{A7CE}");
        assert_eq!(change("a\u{277}\u{AB6C}b", true), "A\u{277}\u{AB6C}B");
        assert_eq!(change("AΣ\u{A7DD}Σ", false), "aς\u{A7DD}σ");
    }

    #[test]
    fn giai_ma_byte_sai_nhu_java() {
        assert_eq!(java_decode(b"a\xED\xA0\x80b"), "a\u{FFFD}b");
        assert_eq!(java_decode(b"\xED\xA0"), "\u{FFFD}");
        assert_eq!(java_decode(b"\xE1\x80a"), "\u{FFFD}a");
        assert_eq!(java_decode(b"\xC0\xAF"), "\u{FFFD}\u{FFFD}");
        assert_eq!(java_decode(b"\xF0\x80\x80"), "\u{FFFD}\u{FFFD}\u{FFFD}");
    }

    #[test]
    fn like_voi_ky_tu_thoat() {
        let check = |pattern: &str, text: &str| like(&parse_like(pattern, '\\').unwrap(), text);
        assert!(check("a%b_", "axxbyb😀"));
        assert!(check("%", ""));
        assert!(check("a\\%", "a%"));
        assert!(!check("a\\%", "ab"));
        assert!(!check("_", "ab"));
        assert!(parse_like("a\\b", '\\').is_none());
        assert!(parse_like("a\\", '\\').is_none());
    }

    #[test]
    fn like_bao_loi_dung_dong() {
        let input = binary(&[Some(b"a"), Some(b"a")]);
        let patterns = binary(&[Some(b"a"), Some(b"\\")]);
        let result = LikeKernel { escape: '\\' }.evaluate(&[input, patterns], None);
        assert!(matches!(result, Err(KernelError::Row(1))));
    }

    #[test]
    fn repeat_qua_dai_thi_bao_loi_dong() {
        let input = binary(&[Some(b"ab")]);
        let times: ArrayRef = Arc::new(Int32Array::from(vec![i32::MAX]));
        let result = StringKernel(Function::Repeat).evaluate(&[input, times], None);
        assert!(matches!(result, Err(KernelError::Row(0))));
    }

    #[test]
    fn replace_va_ascii() {
        let input = binary(&[Some(b"aaaa"), Some(b"")]);
        let search = binary(&[Some(b"aa"), Some(b"")]);
        let replacement = binary(&[Some(b"b"), Some(b"x")]);
        let result = run(
            &StringKernel(Function::Replace),
            &[input, search, replacement],
        );
        assert_eq!(&result, &binary(&[Some(b"bb"), Some(b"")]));
        assert_eq!(first_code_point("😀".as_bytes()), 0x1F600);
        assert_eq!(first_code_point(b"\xC3"), 0xFFFD);
    }

    fn batch(columns: Vec<ArrayRef>) -> (RecordBatch, Vec<ExprRef>) {
        let fields: Vec<Field> = columns
            .iter()
            .enumerate()
            .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let context = CompileContext {
            input: &schema,
            time_zone: "UTC",
            zone: None,
        };
        let args = columns
            .iter()
            .enumerate()
            .map(|(i, c)| column(i as u32, c.data_type().clone(), &context).unwrap())
            .collect();
        (RecordBatch::try_new(schema, columns).unwrap(), args)
    }

    #[test]
    fn concat_ws_bo_qua_null() {
        let (input, args) = batch(vec![
            binary(&[Some(b","), None, Some(b",")]),
            binary(&[None, Some(b"a"), Some(b"")]),
            binary(&[Some(b"b"), Some(b"b"), Some(b"c")]),
        ]);
        let expr = ConcatWsExpr {
            args,
            can_raise: false,
        };
        let expected = binary(&[Some(b"b"), None, Some(b",c")]);
        assert_eq!(&expr.evaluate(&input).unwrap(), &expected);
    }

    #[test]
    fn locate_voi_start_null_cho_khong() {
        let (input, args) = batch(vec![
            binary(&[None, None, Some(b"a"), Some(b"a")]),
            binary(&[Some(b"a"), Some(b"a"), Some(b"aa"), Some(b"aa")]),
            Arc::new(Int32Array::from(vec![None, Some(0), Some(2), Some(0)])),
        ]);
        let expr = LocateExpr {
            args,
            can_raise: false,
        };
        let expected: ArrayRef = Arc::new(Int32Array::from(vec![Some(0), None, Some(2), Some(0)]));
        assert_eq!(&expr.evaluate(&input).unwrap(), &expected);
    }
}
