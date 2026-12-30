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

//! Hàm chuỗi cho collation LCASE và RTRIM theo `CollationSupport`.
//! Tìm trong chuỗi sai UTF-8 hoặc có chữ İ thì nhờ JVM.

use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, BooleanArray, Int32Array,
};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Int32Type};

use super::string::{find, newer_lower, unknown_to_icu, width, MAX_BYTES};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;

/// Collation khác nhị phân mà engine nhận, JVM ghi tên vào `unit`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Collation {
    lcase: bool,
    rtrim: bool,
}

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Boolean, Int32};

    let Some(collation) = Collation::parse(&call.unit) else {
        return Err(call.unsupported());
    };
    let valid = match (call.function, call.arg_types().as_slice(), &call.data_type) {
        (Function::CollationKey, [Binary], Binary) => true,
        (Function::CollationContains, [Binary, Binary], Boolean) => true,
        (Function::CollationStartsWith, [Binary, Binary], Boolean) => true,
        (Function::CollationEndsWith, [Binary, Binary], Boolean) => true,
        (Function::CollationInstr, [Binary, Binary], Int32) => true,
        // Collation nhị phân có RTRIM thay chuỗi bằng hàm REPLACE thường
        (Function::CollationReplace, [Binary, Binary, Binary], Binary) => collation.lcase,
        (Function::CollationSubstringIndex, [Binary, Binary, Int32], Binary) => true,
        _ => false,
    };
    if !valid {
        return Err(call.unsupported());
    }
    let function = call.function;
    // Chỉ LCASE phải nhờ JVM
    Ok(call.null_intolerant(
        collation.lcase,
        CollationKernel {
            function,
            collation,
        },
    ))
}

/// `UTF8String.trimRight`, chỉ bỏ dấu cách 0x20.
fn trim_right(s: &[u8]) -> &[u8] {
    let end = s.iter().rposition(|&b| b != b' ').map_or(0, |i| i + 1);
    &s[..end]
}

/// Vị trí ký tự của lần khớp đầu tiên, như `UTF8String.indexOf(needle, 0)` với needle khác rỗng.
fn char_index(s: &[u8], needle: &[u8]) -> Option<usize> {
    let (mut at, mut chars) = (0, 0);
    while at + needle.len() <= s.len() {
        if s[at..].starts_with(needle) {
            return Some(chars);
        }
        at += width(s[at]);
        chars += 1;
    }
    None
}

/// `CollationAwareUTF8String.appendLowercaseCodePoint`: từng ký tự một, không xét ngữ cảnh.
fn push_lower(out: &mut String, c: char) {
    match c {
        'ς' => out.push('σ'),
        _ if unknown_to_icu(c) => out.push(c),
        // Chỉ chữ İ cho hai ký tự, giống cách Spark xử lý riêng
        _ => out.extend(c.to_lowercase().map(newer_lower)),
    }
}

/// Chuỗi được tìm sau khi đổi chữ thường, cùng vị trí của từng byte trong chuỗi gốc.
pub(super) struct Folded<'a> {
    pub(super) bytes: Cow<'a, [u8]>,
    /// Rỗng khi vị trí hai bên trùng nhau.
    origins: Vec<usize>,
}

impl Folded<'_> {
    pub(super) fn origin(&self, at: usize) -> usize {
        self.origins.get(at).copied().unwrap_or(at)
    }
}

impl Collation {
    pub(crate) fn parse(name: &str) -> Option<Self> {
        let (lcase, rtrim) = match name {
            "LCASE" => (true, false),
            "LCASE_RTRIM" => (true, true),
            "BINARY_RTRIM" => (false, true),
            _ => return None,
        };
        Some(Self { lcase, rtrim })
    }

    /// Bỏ dấu cách cuối khi collation có RTRIM.
    pub(super) fn trim(self, s: &[u8]) -> &[u8] {
        if self.rtrim {
            trim_right(s)
        } else {
            s
        }
    }

    /// Dạng đem so theo byte, `lowerCaseCodePoints` khi là LCASE.
    pub(super) fn fold(self, s: &[u8]) -> Cow<'_, [u8]> {
        if !self.lcase {
            return Cow::Borrowed(s);
        }
        if s.is_ascii() {
            return Cow::Owned(s.to_ascii_lowercase());
        }
        let mut out = String::with_capacity(s.len());
        for c in String::from_utf8_lossy(s).chars() {
            push_lower(&mut out, c);
        }
        Cow::Owned(out.into_bytes())
    }

    /// `CollationFactory.getCollationKeyBytes`.
    pub(crate) fn key(self, s: &[u8]) -> Cow<'_, [u8]> {
        self.fold(self.trim(s))
    }

    /// Có tìm theo byte trên dạng `fold` được không. Spark không cho khớp nửa chữ İ, còn chuỗi
    /// sai UTF-8 thì Spark tách ký tự theo cách riêng.
    pub(super) fn searchable(self, s: &[u8]) -> bool {
        !self.lcase || s.is_ascii() || std::str::from_utf8(s).is_ok_and(|text| !text.contains('İ'))
    }

    /// Chuỗi được tìm kèm vị trí gốc, None khi phải nhờ JVM.
    pub(super) fn target(self, s: &[u8]) -> Option<Folded<'_>> {
        if !self.lcase || s.is_ascii() {
            return Some(Folded {
                bytes: self.fold(s),
                origins: Vec::new(),
            });
        }
        if !self.searchable(s) {
            return None;
        }
        let mut out = String::with_capacity(s.len());
        let mut origins = Vec::with_capacity(s.len() + 1);
        for (at, c) in std::str::from_utf8(s).ok()?.char_indices() {
            push_lower(&mut out, c);
            origins.resize(out.len(), at);
        }
        origins.push(s.len());
        Some(Folded {
            bytes: Cow::Owned(out.into_bytes()),
            origins,
        })
    }

    /// Contains, StartsWith, EndsWith: cắt dấu cách ở cả hai vế rồi so.
    fn matches(self, function: Function, s: &[u8], pattern: &[u8]) -> Option<bool> {
        if !self.searchable(s) {
            return None;
        }
        let s = self.key(s);
        let pattern = self.key(pattern);
        Some(match function {
            Function::CollationStartsWith => s.starts_with(&pattern),
            Function::CollationEndsWith => s.ends_with(&pattern),
            _ => pattern.is_empty() || find(&s, &pattern, 0).is_some(),
        })
    }

    /// `StringInstr`: chỉ cắt dấu cách ở chuỗi cần tìm, vị trí đếm từ 1.
    fn instr(self, s: &[u8], pattern: &[u8]) -> Option<i32> {
        let pattern = self.trim(pattern);
        if pattern.is_empty() {
            return Some(1);
        }
        if !self.searchable(s) {
            return None;
        }
        let s = self.fold(s);
        let pattern = self.fold(pattern);
        // Chuỗi dài tối đa i32::MAX byte nên vị trí luôn vừa i32
        Some(char_index(&s, &pattern).map_or(0, |i| i as i32 + 1))
    }

    /// `CollationAwareUTF8String.lowercaseReplace`: thay các lần khớp không chồng nhau.
    fn replace<'a>(
        self,
        s: &'a [u8],
        search: &[u8],
        replacement: &[u8],
    ) -> std::result::Result<Cow<'a, [u8]>, KernelError> {
        if s.is_empty() || search.is_empty() {
            return Ok(Cow::Borrowed(s));
        }
        let folded = self.target(s).ok_or(KernelError::Host)?;
        let search = self.fold(search);
        let mut out = Vec::new();
        let mut start = 0;
        while let Some(found) = find(&folded.bytes, &search, start) {
            out.extend_from_slice(&s[folded.origin(start)..folded.origin(found)]);
            out.extend_from_slice(replacement);
            if out.len() as u64 > MAX_BYTES {
                return Err(EngineError::BatchTooLarge.into());
            }
            start = found + search.len();
        }
        if start == 0 {
            return Ok(Cow::Borrowed(s));
        }
        out.extend_from_slice(&s[folded.origin(start)..]);
        Ok(Cow::Owned(out))
    }

    /// `subStringIndex` và `lowercaseSubStringIndex`, các lần khớp được phép chồng nhau.
    fn substring_index<'a>(self, s: &'a [u8], delimiter: &[u8], count: i32) -> Option<&'a [u8]> {
        let delimiter = self.trim(delimiter);
        if delimiter.is_empty() || count == 0 {
            return Some(&s[..0]);
        }
        let target = self.target(s)?;
        let folded = &target.bytes;
        let delimiter = self.fold(delimiter);
        if count > 0 {
            let (mut from, mut found) = (0, 0);
            for _ in 0..count {
                let Some(at) = find(folded, &delimiter, from) else {
                    return Some(s);
                };
                found = at;
                from = at + 1;
            }
            Some(&s[..target.origin(found)])
        } else {
            let (mut end, mut begin) = (folded.len(), 0);
            for _ in 0..count.unsigned_abs() {
                let found = folded[..end]
                    .windows(delimiter.len())
                    .rposition(|w| w == &delimiter[..]);
                let Some(at) = found else {
                    return Some(s);
                };
                begin = at + delimiter.len();
                // Lần sau phải kết thúc trước lần này ít nhất một byte
                end = begin - 1;
            }
            Some(&s[target.origin(begin)..])
        }
    }
}

/// Dựng mảng chuỗi, dòng có đối số null để trống.
pub(super) fn strings<'a>(
    rows: usize,
    valid: impl Fn(usize) -> bool,
    mut value: impl FnMut(usize) -> std::result::Result<Cow<'a, [u8]>, KernelError>,
) -> std::result::Result<ArrayRef, KernelError> {
    let mut builder = BinaryBuilder::new();
    for row in 0..rows {
        if !valid(row) {
            builder.append_null();
            continue;
        }
        let bytes = value(row)?;
        // Builder của Arrow panic khi offset tràn nên phải kiểm tra trước
        if (builder.values_slice().len() + bytes.len()) as u64 > MAX_BYTES {
            return Err(EngineError::BatchTooLarge.into());
        }
        builder.append_value(&bytes);
    }
    Ok(Arc::new(builder.finish()))
}

/// Giá trị cố định độ dài của mọi dòng, None nghĩa là phải nhờ JVM.
pub(super) fn values<T: Default>(
    rows: usize,
    valid: impl Fn(usize) -> bool,
    mut value: impl FnMut(usize) -> Option<T>,
) -> std::result::Result<Vec<T>, KernelError> {
    (0..rows)
        .map(|row| {
            if valid(row) {
                value(row).ok_or(KernelError::Host)
            } else {
                Ok(T::default())
            }
        })
        .collect()
}

#[derive(Debug)]
struct CollationKernel {
    function: Function,
    collation: Collation,
}

impl Kernel for CollationKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let collation = self.collation;
        let input: &BinaryArray = args[0].as_binary::<i32>();
        let rows = input.len();
        let valid = |row: usize| nulls.is_none_or(|n| n.is_valid(row));
        match self.function {
            Function::CollationKey => {
                strings(rows, valid, |row| Ok(collation.key(input.value(row))))
            }
            Function::CollationReplace => {
                let search = args[1].as_binary::<i32>();
                let replacement = args[2].as_binary::<i32>();
                strings(rows, valid, |row| {
                    collation.replace(input.value(row), search.value(row), replacement.value(row))
                })
            }
            Function::CollationSubstringIndex => {
                let delimiter = args[1].as_binary::<i32>();
                let count = args[2].as_primitive::<Int32Type>();
                strings(rows, valid, |row| {
                    collation
                        .substring_index(input.value(row), delimiter.value(row), count.value(row))
                        .map(Cow::Borrowed)
                        .ok_or(KernelError::Host)
                })
            }
            Function::CollationInstr => {
                let pattern = args[1].as_binary::<i32>();
                let positions = values(rows, valid, |row| {
                    collation.instr(input.value(row), pattern.value(row))
                })?;
                Ok(Arc::new(Int32Array::from(positions)))
            }
            function => {
                let pattern = args[1].as_binary::<i32>();
                let found = values(rows, valid, |row| {
                    collation.matches(function, input.value(row), pattern.value(row))
                })?;
                Ok(Arc::new(BooleanArray::from(found)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LCASE: Collation = Collation {
        lcase: true,
        rtrim: false,
    };
    const LCASE_RTRIM: Collation = Collation {
        lcase: true,
        rtrim: true,
    };
    const BINARY_RTRIM: Collation = Collation {
        lcase: false,
        rtrim: true,
    };

    fn key(collation: Collation, s: &str) -> String {
        String::from_utf8(collation.key(s.as_bytes()).into_owned()).unwrap()
    }

    fn index(collation: Collation, s: &str, delimiter: &str, count: i32) -> Option<String> {
        collation
            .substring_index(s.as_bytes(), delimiter.as_bytes(), count)
            .map(|out| String::from_utf8_lossy(out).into_owned())
    }

    // CollationSupportSuite.testCompare và CollationFactory.getCollationKeyBytes
    #[test]
    fn khoa_so_sanh() {
        assert_eq!(key(LCASE, "ABCD"), key(LCASE, "abcd"));
        assert!(key(LCASE, "aa") > key(LCASE, "A"));
        assert!(key(LCASE, "b") < key(LCASE, "BB"));
        assert_eq!(key(BINARY_RTRIM, "Ab  "), "Ab");
        assert_eq!(key(LCASE_RTRIM, "Ab \t "), "ab \t");
        assert_eq!(key(LCASE, "Ab "), "ab ");
        assert_eq!(key(BINARY_RTRIM, "É "), "É");
        // getLowercaseCodePoint: sigma cuối từ như sigma thường, chữ İ thành hai ký tự
        assert_eq!(key(LCASE, "ĐƯỜNG Ớ"), "đường ớ");
        assert_eq!(key(LCASE, "ΣΑΣς"), "σασσ");
        assert_eq!(key(LCASE, "İ"), "i\u{307}");
        assert_eq!(LCASE.key(b"\xffA").as_ref(), "\u{fffd}a".as_bytes());
    }

    // lowercaseMatchLengthFrom không khớp nửa chữ İ nên phải nhờ JVM
    #[test]
    fn chuoi_dich_kho_thi_nho_jvm() {
        assert!(LCASE.target("aİ".as_bytes()).is_none());
        assert!(LCASE.target(b"a\xff").is_none());
        assert!(BINARY_RTRIM.target(b"a\xff").is_some());
        // Chữ Kelvin ba byte đổi thành chữ k một byte
        let folded = LCASE.target("\u{212A}Ⱥb".as_bytes()).unwrap();
        assert_eq!(folded.bytes.as_ref(), "kⱥb".as_bytes());
        assert_eq!(
            (folded.origin(1), folded.origin(4), folded.origin(5)),
            (3, 5, 6)
        );
    }

    // CollationSupport.Contains, StartsWith, EndsWith
    #[test]
    fn tim_chuoi_con() {
        let run = |c: Collation, f, s: &str, p: &str| c.matches(f, s.as_bytes(), p.as_bytes());
        let contains = Function::CollationContains;
        assert_eq!(run(LCASE, contains, "abcde", "BCD"), Some(true));
        assert_eq!(run(LCASE, contains, "abcde", "bd"), Some(false));
        assert_eq!(run(LCASE, contains, "", ""), Some(true));
        assert_eq!(run(LCASE_RTRIM, contains, "abc ", "C   "), Some(true));
        assert_eq!(run(LCASE, contains, "abc", "c "), Some(false));
        assert_eq!(run(BINARY_RTRIM, contains, "abc", "C"), Some(false));
        let starts = Function::CollationStartsWith;
        assert_eq!(run(LCASE, starts, "Spark", "sp"), Some(true));
        let ends = Function::CollationEndsWith;
        assert_eq!(run(LCASE, ends, "Spark", "RK"), Some(true));
        assert_eq!(run(BINARY_RTRIM, ends, "Spark  ", "rk "), Some(true));
        assert_eq!(run(LCASE, ends, "SparkÉ", "é"), Some(true));
        assert_eq!(run(LCASE, contains, "ĐƯỜNG", "ườ"), Some(true));
        assert_eq!(run(LCASE, contains, "xİ", "i"), None);
        assert_eq!(run(LCASE, contains, "xi\u{307}", "İ"), Some(true));
    }

    // CollationSupport.StringInstr, biểu thức StringInstr cộng 1 vào kết quả
    #[test]
    fn vi_tri_chuoi_con() {
        let run = |c: Collation, s: &str, p: &str| c.instr(s.as_bytes(), p.as_bytes());
        assert_eq!(run(LCASE, "aaads", "DS"), Some(4));
        assert_eq!(run(LCASE, "aaads", "x"), Some(0));
        assert_eq!(run(LCASE, "é", ""), Some(1));
        assert_eq!(run(LCASE_RTRIM, "abc", "B  "), Some(2));
        assert_eq!(run(LCASE, "abc", "b "), Some(0));
        assert_eq!(run(BINARY_RTRIM, "éab", "ab "), Some(2));
        assert_eq!(run(LCASE, "ÉAB", "ab"), Some(2));
        assert_eq!(run(LCASE, "İAB", "ab"), None);
    }

    // CollationAwareUTF8String.lowercaseReplace
    #[test]
    fn thay_chuoi() {
        let run = |s: &str, search: &str, to: &str| {
            LCASE
                .replace(s.as_bytes(), search.as_bytes(), to.as_bytes())
                .map(|out| String::from_utf8_lossy(&out).into_owned())
                .ok()
        };
        assert_eq!(run("abcABCxAbC", "abc", "é"), Some("ééxé".to_owned()));
        assert_eq!(run("aaaa", "AAA", "b"), Some("ba".to_owned()));
        assert_eq!(run("AbC", "z", "y"), Some("AbC".to_owned()));
        assert_eq!(run("é", "", "y"), Some("é".to_owned()));
        assert_eq!(run("É\u{212A}xÉ", "é", "y"), Some("y\u{212A}xy".to_owned()));
        assert_eq!(run("a\u{212A}b\u{212A}", "k", "-"), Some("a-b-".to_owned()));
        assert_eq!(run("İ", "a", "y"), None);
    }

    // CollationAwareUTF8String.lowercaseSubStringIndex và UTF8String.subStringIndex
    #[test]
    fn cat_theo_dau_phan_cach() {
        assert_eq!(index(LCASE, "xAxbxc", "X", 1).as_deref(), Some(""));
        assert_eq!(index(LCASE, "aXbxc", "x", 2).as_deref(), Some("aXb"));
        assert_eq!(index(LCASE, "aXbxc", "x", -2).as_deref(), Some("bxc"));
        assert_eq!(index(LCASE, "aaaaa", "AA", 3).as_deref(), Some("aa"));
        assert_eq!(index(LCASE, "aaaaa", "AA", -3).as_deref(), Some("aa"));
        assert_eq!(index(LCASE, "abc", "x", i32::MAX).as_deref(), Some("abc"));
        assert_eq!(index(LCASE, "abc", "x", i32::MIN).as_deref(), Some("abc"));
        assert_eq!(index(LCASE, "abc", "a", 0).as_deref(), Some(""));
        assert_eq!(
            index(BINARY_RTRIM, "a.b.c", ".  ", 2).as_deref(),
            Some("a.b")
        );
        assert_eq!(index(LCASE_RTRIM, "a.b.c", "  ", 1).as_deref(), Some(""));
        assert_eq!(index(LCASE, "É.b", ".", 1).as_deref(), Some("É"));
        assert_eq!(
            index(LCASE, "a\u{212A}bÉ\u{212A}c", "K", -2).as_deref(),
            Some("bÉ\u{212A}c")
        );
        assert_eq!(index(LCASE, "İ.b", ".", 1), None);
    }
}
