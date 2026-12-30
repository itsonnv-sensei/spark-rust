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

//! GREATEST, LEAST và hàm chuỗi cho collation LCASE, RTRIM theo `CollationSupport`.
//! Không chắc cùng kết quả thì nhờ JVM.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, Int32Array, RecordBatch};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Int32Type};

use super::collation::{strings, values, Collation};
use super::string::{find, index_of, newer_lower, trim_left, unknown_to_icu, width, MAX_BYTES};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::{ExprRef, SparkExpr};
use crate::proto::scalar_function::Function;

/// Mã thay cho chữ İ sau khi đổi chữ thường, như `COMBINED_ASCII_SMALL_I_COMBINING_DOT`.
const COMBINED: u32 = 0x0069_0307;

// Đầu chuỗi bị cắt, JVM ghi vào `count`
const BOTH: i32 = 0;
const LEFT: i32 = 1;
const RIGHT: i32 = 2;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Int32};

    let Some(rules) = Rules::parse(&call.unit) else {
        return Err(call.unsupported());
    };
    let types = call.arg_types();
    let valid = match (call.function, types.as_slice(), &call.data_type) {
        (Function::CollationGreatest | Function::CollationLeast, [Binary, Binary, ..], Binary) => {
            types.iter().all(|t| **t == Binary)
        }
        (Function::CollationFindInSet, [Binary, Binary], Int32) => true,
        (Function::CollationTrim, [Binary, Binary], Binary) => (BOTH..=RIGHT).contains(&call.count),
        (Function::CollationLocate, [Binary, Binary, Int32], Int32) => true,
        (Function::CollationTranslate, [Binary, Binary, Binary], Binary) => true,
        (Function::CollationSplitPart, [Binary, Binary, Int32], Binary) => true,
        _ => false,
    };
    if !valid {
        return Err(call.unsupported());
    }
    let function = call.function;
    if matches!(
        function,
        Function::CollationGreatest | Function::CollationLeast
    ) {
        return Ok(Arc::new(ExtremeExpr {
            can_raise: call.args.iter().any(|arg| arg.can_raise()),
            greatest: function == Function::CollationGreatest,
            collation: rules.collation,
            args: call.args,
        }));
    }
    // Khai báo có thể lỗi cho những hàm có đường nhờ JVM
    let raises = match function {
        Function::CollationFindInSet => false,
        Function::CollationLocate | Function::CollationSplitPart => rules.lcase,
        _ => true,
    };
    let side = call.count;
    Ok(call.null_intolerant(
        raises,
        TextKernel {
            function,
            side,
            rules,
        },
    ))
}

/// `getLowercaseCodePoint`: chữ thường của một ký tự, chữ İ có mã riêng.
fn lower_code(c: char) -> u32 {
    match c {
        'İ' => COMBINED,
        'ς' => u32::from('σ'),
        _ if unknown_to_icu(c) => u32::from(c),
        _ => u32::from(c.to_lowercase().next().map_or(c, newer_lower)),
    }
}

/// `lowercaseTrimLeft`, giữ nguyên cách Spark xử lý hai ký tự tạo thành chữ İ.
fn lowercase_trim_left<'a>(text: &'a str, set: &HashSet<u32>) -> &'a str {
    let mut chars = text.chars().peekable();
    let mut buffered: Option<char> = None;
    let mut cut = 0;
    // Ký tự còn trong bộ đệm bị bỏ qua khi đã hết chuỗi, như Spark
    while chars.peek().is_some() {
        let Some(c) = buffered.take().or_else(|| chars.next()) else {
            break;
        };
        let code = lower_code(c);
        if code == u32::from('i') && chars.peek().is_some() && set.contains(&COMBINED) {
            let Some(next) = chars.next() else {
                break;
            };
            if next == '\u{307}' {
                cut += c.len_utf8() + next.len_utf8();
            } else if set.contains(&code) {
                cut += c.len_utf8();
                buffered = Some(next);
            } else {
                break;
            }
        } else if set.contains(&code) {
            cut += c.len_utf8();
        } else {
            break;
        }
    }
    &text[cut..]
}

/// `StringTranslate.buildDict`, None trong giá trị nghĩa là xoá ký tự.
type Dictionary = HashMap<u32, Option<char>>;

/// Tập ký tự cần cắt, chỉ dựng lại khi đối số đổi.
#[derive(Default)]
struct TrimSet<'a> {
    source: Option<&'a [u8]>,
    codes: HashSet<u32>,
}

/// Cách xử lý chữ của một collation.
#[derive(Debug, Clone, Copy)]
struct Rules {
    collation: Collation,
    lcase: bool,
    rtrim: bool,
}

impl Rules {
    fn parse(name: &str) -> Option<Self> {
        Some(Self {
            collation: Collation::parse(name)?,
            lcase: name.starts_with("LCASE"),
            rtrim: name.ends_with("RTRIM"),
        })
    }

    /// Mã đem so khi cắt và thay ký tự.
    fn code(self, c: char) -> u32 {
        if self.lcase {
            lower_code(c)
        } else {
            u32::from(c)
        }
    }

    /// `findInSet`: đoạn đầu tiên giữa các dấu phẩy có cùng khoá, đếm từ 1.
    fn find_in_set(self, word: &[u8], set: &[u8]) -> i32 {
        if word.contains(&b',') {
            return 0;
        }
        let wanted = self.collation.key(word);
        let (mut at, mut start, mut position) = (0, 0, 1_i32);
        while at < set.len() {
            // Dấu phẩy nằm trong phạm vi một ký tự nhiều byte không được tính
            if set[at] == b',' {
                if self.collation.key(&set[start..at]) == wanted {
                    return position;
                }
                start = at + 1;
                position = position.saturating_add(1);
            }
            at += width(set[at]);
        }
        if self.collation.key(&set[start..]) == wanted {
            position
        } else {
            0
        }
    }

    /// `StringLocate`: `start` đếm từ 1, nhỏ hơn 1 cho 0. None khi phải nhờ JVM.
    fn locate(self, needle: &[u8], text: &[u8], start: i32) -> Option<i32> {
        let from = usize::try_from(start).ok().and_then(|s| s.checked_sub(1));
        let Some(from) = from else {
            return Some(0);
        };
        let needle = self.collation.trim(needle);
        if needle.is_empty() {
            return Some(1);
        }
        let odd_needle = self.lcase && std::str::from_utf8(needle).is_err();
        if odd_needle || !self.collation.searchable(text) {
            return None;
        }
        let text = self.collation.fold(text);
        let needle = self.collation.fold(needle);
        // Vị trí ký tự nhỏ hơn số byte nên luôn vừa i32
        Some(index_of(&text, &needle, from).map_or(0, |i| i as i32 + 1))
    }

    /// `StringTrim`, `StringTrimLeft`, `StringTrimRight` có tập ký tự. None khi phải nhờ JVM.
    fn trimmed<'a, 'c>(
        self,
        s: &'a [u8],
        set: &'c [u8],
        side: i32,
        cache: &mut TrimSet<'c>,
    ) -> Option<Cow<'a, [u8]>> {
        // Cắt đầu chuỗi của collation nhị phân giống hệt UTF8_BINARY
        if !self.lcase && side == LEFT {
            return Some(Cow::Borrowed(trim_left(s, set)));
        }
        if cache.source != Some(set) {
            let chars = std::str::from_utf8(set).ok()?;
            cache.codes = chars.chars().map(|c| self.code(c)).collect();
            cache.source = Some(set);
        }
        let mut text = std::str::from_utf8(s).ok()?;
        if side != RIGHT {
            text = if self.lcase {
                lowercase_trim_left(text, &cache.codes)
            } else {
                std::str::from_utf8(trim_left(text.as_bytes(), set)).ok()?
            };
        }
        if side == LEFT {
            return Some(Cow::Borrowed(text.as_bytes()));
        }
        Some(self.trim_end(text, &cache.codes))
    }

    /// `binaryTrimRight` và `lowercaseTrimRight`. RTRIM giữ lại dấu cách cuối khi tập không có.
    fn trim_end<'a>(self, text: &'a str, set: &HashSet<u32>) -> Cow<'a, [u8]> {
        let bytes = text.as_bytes();
        let kept = if self.rtrim && !set.contains(&u32::from(' ')) {
            text.trim_end_matches(' ')
        } else {
            text
        };
        let mut chars = kept.chars().rev().peekable();
        let mut buffered: Option<char> = None;
        let mut end = kept.len();
        while chars.peek().is_some() {
            let Some(c) = buffered.take().or_else(|| chars.next()) else {
                break;
            };
            let code = self.code(c);
            if code == 0x307 && chars.peek().is_some() && set.contains(&COMBINED) {
                let Some(next) = chars.next() else {
                    break;
                };
                if self.code(next) == u32::from('i') {
                    end -= c.len_utf8() + next.len_utf8();
                } else if set.contains(&code) {
                    end -= c.len_utf8();
                    buffered = Some(next);
                } else {
                    break;
                }
            } else if set.contains(&code) {
                end -= c.len_utf8();
            } else {
                break;
            }
        }
        if end == kept.len() {
            Cow::Borrowed(bytes)
        } else if kept.len() == bytes.len() {
            Cow::Borrowed(&bytes[..end])
        } else {
            let mut out = bytes[..end].to_vec();
            out.extend_from_slice(&bytes[kept.len()..]);
            Cow::Owned(out)
        }
    }

    /// Bảng thay ký tự. None khi chuỗi sai UTF-8 hoặc kết quả tuỳ thứ tự HashMap của Java.
    fn dictionary(self, matching: &[u8], replace: &[u8]) -> Option<Dictionary> {
        let matching = std::str::from_utf8(matching).ok()?;
        let mut replacements = std::str::from_utf8(replace).ok()?.chars();
        let mut exact = HashMap::new();
        for c in matching.chars() {
            let to = replacements.next();
            exact.entry(c).or_insert(to);
        }
        let mut dictionary = Dictionary::with_capacity(exact.len());
        for (from, to) in exact {
            match dictionary.entry(self.code(from)) {
                Entry::Vacant(slot) => {
                    slot.insert(to);
                }
                // Hai khoá cùng chữ thường mà thay khác nhau thì để Spark chọn
                Entry::Occupied(slot) if *slot.get() != to => return None,
                Entry::Occupied(_) => {}
            }
        }
        Some(dictionary)
    }

    /// `UTF8String.translate` và `lowercaseTranslate`. None khi chuỗi sai UTF-8.
    fn translate(self, source: &[u8], dictionary: &Dictionary) -> Option<Vec<u8>> {
        let text = std::str::from_utf8(source).ok()?;
        // Chỉ LCASE mới có khoá này
        let combines = dictionary.contains_key(&COMBINED);
        let mut chars = text.chars().peekable();
        let mut buffered: Option<char> = None;
        let mut out = String::with_capacity(text.len());
        while chars.peek().is_some() {
            let Some(c) = buffered.take().or_else(|| chars.next()) else {
                break;
            };
            let mut code = self.code(c);
            if combines && c == 'i' && chars.peek().is_some() {
                match chars.next() {
                    Some('\u{307}') => code = COMBINED,
                    next => buffered = next,
                }
            }
            match dictionary.get(&code) {
                None => out.push(c),
                Some(Some(to)) => out.push(*to),
                Some(None) => {}
            }
        }
        // Ký tự còn trong bộ đệm được chép nguyên, như Spark
        out.extend(buffered);
        Some(out.into_bytes())
    }

    /// `StringSplitSQL` với dấu phân cách đã bỏ dấu cách cuối. None khi phải nhờ JVM.
    fn split<'a>(self, s: &'a [u8], delimiter: &[u8]) -> Option<Vec<&'a [u8]>> {
        if delimiter.is_empty() || s.is_empty() {
            return Some(vec![s]);
        }
        if self.lcase && std::str::from_utf8(delimiter).is_err() {
            return None;
        }
        let folded = self.collation.target(s)?;
        let delimiter = self.collation.fold(delimiter);
        let mut pieces = Vec::new();
        let mut start = 0;
        while let Some(at) = find(&folded.bytes, &delimiter, start) {
            pieces.push(&s[folded.origin(start)..folded.origin(at)]);
            start = at + delimiter.len();
        }
        pieces.push(&s[folded.origin(start)..]);
        Some(pieces)
    }

    /// Phần thứ `part` của chuỗi, số âm đếm từ cuối, ngoài phạm vi là chuỗi rỗng.
    fn split_part<'a>(self, s: &'a [u8], delimiter: &[u8], part: i32) -> Option<&'a [u8]> {
        let pieces = self.split(s, self.collation.trim(delimiter))?;
        let index = match usize::try_from(part) {
            Ok(part) => part.checked_sub(1),
            Err(_) => pieces.len().checked_sub(part.unsigned_abs() as usize),
        };
        let piece = index.and_then(|i| pieces.get(i).copied());
        Some(piece.unwrap_or(&s[..0]))
    }
}

/// Các hàm trả null khi có đối số null. Số và kiểu đối số đã được `compile` kiểm tra.
#[derive(Debug)]
struct TextKernel {
    function: Function,
    side: i32,
    rules: Rules,
}

impl Kernel for TextKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let rules = self.rules;
        let first: &BinaryArray = args[0].as_binary::<i32>();
        let second = args[1].as_binary::<i32>();
        let rows = first.len();
        let valid = |row: usize| nulls.is_none_or(|n| n.is_valid(row));
        match self.function {
            Function::CollationFindInSet => {
                let found = values(rows, valid, |row| {
                    Some(rules.find_in_set(first.value(row), second.value(row)))
                })?;
                Ok(Arc::new(Int32Array::from(found)))
            }
            Function::CollationLocate => {
                let start = args[2].as_primitive::<Int32Type>();
                let found = values(rows, valid, |row| {
                    rules.locate(first.value(row), second.value(row), start.value(row))
                })?;
                Ok(Arc::new(Int32Array::from(found)))
            }
            Function::CollationTrim => {
                let mut cache = TrimSet::default();
                strings(rows, valid, |row| {
                    rules
                        .trimmed(first.value(row), second.value(row), self.side, &mut cache)
                        .ok_or(KernelError::Host)
                })
            }
            Function::CollationSplitPart => {
                let part = args[2].as_primitive::<Int32Type>();
                strings(rows, valid, |row| {
                    rules
                        .split_part(first.value(row), second.value(row), part.value(row))
                        .map(Cow::Borrowed)
                        .ok_or(KernelError::Host)
                })
            }
            Function::CollationTranslate => {
                let replace = args[2].as_binary::<i32>();
                let mut cache: Option<([&[u8]; 2], Dictionary)> = None;
                strings(rows, valid, |row| {
                    let pair = [second.value(row), replace.value(row)];
                    if cache.as_ref().is_none_or(|(source, _)| *source != pair) {
                        let built = rules.dictionary(pair[0], pair[1]);
                        cache = Some((pair, built.ok_or(KernelError::Host)?));
                    }
                    let translated = cache
                        .as_ref()
                        .and_then(|(_, dictionary)| rules.translate(first.value(row), dictionary));
                    translated.map(Cow::Owned).ok_or(KernelError::Host)
                })
            }
            other => {
                Err(EngineError::internal(format!("{other:?} không có kernel collation")).into())
            }
        }
    }
}

/// GREATEST và LEAST: bỏ qua null, bằng nhau thì giữ giá trị đứng trước.
#[derive(Debug)]
struct ExtremeExpr {
    collation: Collation,
    greatest: bool,
    args: Vec<ExprRef>,
    can_raise: bool,
}

impl ExtremeExpr {
    fn pick<'a>(&self, inputs: &[&'a BinaryArray], row: usize) -> Option<&'a [u8]> {
        let wanted = if self.greatest {
            Ordering::Greater
        } else {
            Ordering::Less
        };
        let mut best: Option<(&'a [u8], Cow<'a, [u8]>)> = None;
        for &array in inputs {
            if array.is_null(row) {
                continue;
            }
            let value = array.value(row);
            let key = self.collation.key(value);
            if best
                .as_ref()
                .is_none_or(|(_, current)| key.cmp(current) == wanted)
            {
                best = Some((value, key));
            }
        }
        best.map(|(value, _)| value)
    }
}

impl SparkExpr for ExtremeExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Binary
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        // Spark tính mọi đối số trên mọi dòng
        let arrays = self
            .args
            .iter()
            .map(|arg| arg.evaluate(batch))
            .collect::<Result<Vec<_>>>()?;
        let inputs: Vec<&BinaryArray> = arrays
            .iter()
            .map(|array| array.as_binary::<i32>())
            .collect();
        let mut builder = BinaryBuilder::new();
        for row in 0..batch.num_rows() {
            let Some(value) = self.pick(&inputs, row) else {
                builder.append_null();
                continue;
            };
            // Builder của Arrow panic khi offset tràn nên phải kiểm tra trước
            if (builder.values_slice().len() + value.len()) as u64 > MAX_BYTES {
                return Err(EngineError::BatchTooLarge);
            }
            builder.append_value(value);
        }
        Ok(Arc::new(builder.finish()))
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{Field, Schema};

    use super::*;
    use crate::expr::{column, CompileContext};

    fn rules(name: &str) -> Rules {
        Rules::parse(name).unwrap()
    }

    fn trim(name: &str, side: i32, s: &str, set: &str) -> String {
        let mut cache = TrimSet::default();
        let out = rules(name)
            .trimmed(s.as_bytes(), set.as_bytes(), side, &mut cache)
            .unwrap();
        String::from_utf8(out.into_owned()).unwrap()
    }

    fn translate(name: &str, s: &str, matching: &str, replace: &str) -> Option<String> {
        let rules = rules(name);
        let dictionary = rules.dictionary(matching.as_bytes(), replace.as_bytes())?;
        let out = rules.translate(s.as_bytes(), &dictionary)?;
        Some(String::from_utf8(out).unwrap())
    }

    // CollationSupportSuite.testStringTrim
    #[test]
    fn cat_hai_dau() {
        let lcase = |s: &str, set: &str| trim("LCASE", BOTH, s, set);
        assert_eq!(lcase("asd", "A"), "sd");
        assert_eq!(lcase("ddsXXXaa", "ASD"), "XXX");
        assert_eq!(lcase("ẞaaaẞ", "ß"), "aaa");
        assert_eq!(lcase("ςxς", "Σ"), "x");
        assert_eq!(lcase("i", "İ"), "i");
        assert_eq!(lcase("i\u{307}", "İ"), "");
        assert_eq!(lcase("ii\u{307}", "İi"), "");
        assert_eq!(lcase("i\u{307}", "i"), "\u{307}");
        assert_eq!(lcase("i\u{307}i", "İ"), "i");
        assert_eq!(lcase("ix\u{307}", "Ixİ"), "\u{307}");
        assert_eq!(lcase("Ixİ", "i\u{307}"), "xİ");
        assert_eq!(lcase("IXİ", "ix\u{307}"), "İ");
        assert_eq!(lcase("xi\u{307}", "\u{307}IX"), "");
        assert_eq!(lcase("a🙃b🙃c", "ac"), "🙃b🙃");
        assert_eq!(lcase("𐐅", "𐐭"), "");
    }

    // CollationSupportSuite.testStringTrimRight
    #[test]
    fn cat_cuoi_giu_dau_cach_voi_rtrim() {
        let right = |name: &str, s: &str, set: &str| trim(name, RIGHT, s, set);
        assert_eq!(right("LCASE", "ixi", "i"), "ix");
        assert_eq!(right("LCASE", "i\u{307}", "i"), "i\u{307}");
        assert_eq!(right("LCASE", "i\u{307}İ", "İ"), "");
        assert_eq!(right("LCASE", "i\u{307}i", "İ"), "i\u{307}i");
        assert_eq!(right("LCASE", "Ixİ", "i\u{307}"), "Ixİ");
        assert_eq!(right("BINARY_RTRIM", "x ", "x"), " ");
        assert_eq!(right("LCASE_RTRIM", "x ", "x"), " ");
        assert_eq!(right("BINARY_RTRIM", "   ", "x"), "   ");
        assert_eq!(right("LCASE_RTRIM", "𝔸𝔸  ", "𝔸"), "  ");
        assert_eq!(right("BINARY_RTRIM", "xB ", "b"), "xB ");
        assert_eq!(right("LCASE_RTRIM", "xB ", "b"), "x ");
    }

    // CollationAwareUTF8String.lowercaseTrimLeft và UTF8String.trimLeft
    #[test]
    fn cat_dau() {
        assert_eq!(trim("LCASE", LEFT, "xXasdxx", "x"), "asdxx");
        assert_eq!(trim("BINARY_RTRIM", LEFT, "xXasdxx", "x"), "Xasdxx");
        assert_eq!(trim("LCASE_RTRIM", LEFT, "  a  ", " "), "a  ");
    }

    // CollationAwareUTF8String.findInSet
    #[test]
    fn tim_trong_danh_sach() {
        let run = |name: &str, word: &str, set: &str| {
            rules(name).find_in_set(word.as_bytes(), set.as_bytes())
        };
        assert_eq!(run("LCASE", "AB", "abc,b,ab,c,def"), 3);
        assert_eq!(run("BINARY_RTRIM", "ab ", "a,ab"), 2);
        assert_eq!(run("BINARY_RTRIM", "AB", "a,ab"), 0);
        assert_eq!(run("LCASE", "a,b", "a,b"), 0);
        assert_eq!(run("LCASE", "", "a,"), 2);
        assert_eq!(run("LCASE", "", ""), 1);
        assert_eq!(run("LCASE_RTRIM", "Đ ", "a, ,đ"), 3);
    }

    // CollationSupportSuite.testStringLocate
    #[test]
    fn vi_tri_tu_mot_moc() {
        let run = |name: &str, needle: &str, text: &str, start| {
            rules(name).locate(needle.as_bytes(), text.as_bytes(), start)
        };
        assert_eq!(run("LCASE", "Aa", "aaads", 2), Some(2));
        assert_eq!(run("LCASE", "abC", "abCabc", 2), Some(4));
        assert_eq!(run("LCASE", "abc", "abcabc", 4), Some(4));
        assert_eq!(run("LCASE", "界x", "test大千世界X大千世界", 1), Some(8));
        assert_eq!(run("LCASE", "i", "i\u{307}", 1), Some(1));
        assert_eq!(run("LCASE", "\u{307}", "i\u{307}", 1), Some(2));
        assert_eq!(run("LCASE", "İ", "i\u{307}", 1), Some(1));
        assert_eq!(run("LCASE", "a", "a", 0), Some(0));
        assert_eq!(run("LCASE", "a", "a", i32::MIN), Some(0));
        assert_eq!(run("LCASE", "a", "a", i32::MAX), Some(0));
        assert_eq!(run("LCASE_RTRIM", "  ", "abc", 3), Some(1));
        assert_eq!(run("LCASE", "i", "İ", 1), None);
    }

    // CollationSupportSuite.testStringTranslate
    #[test]
    fn thay_tung_ky_tu() {
        let lcase = |s, matching, replace| translate("LCASE", s, matching, replace);
        let some = |s: &str| Some(s.to_owned());
        assert_eq!(lcase("Translate", "Rnlt", "12"), some("1a2sae"));
        assert_eq!(lcase("Translate", "Rnlt", "1234"), some("41a2s3a4e"));
        assert_eq!(lcase("İ", "i\u{307}", "xy"), some("İ"));
        assert_eq!(lcase("i\u{307}", "İ", "xy"), some("x"));
        assert_eq!(lcase("i\u{30A}", "İi", "xy"), some("y\u{30A}"));
        assert_eq!(lcase("İi\u{307}", "İi\u{307}", "123"), some("11"));
        assert_eq!(lcase("İi\u{307}", "xi\u{307}", "123"), some("İ23"));
        // Spark chép nguyên ký tự còn trong bộ đệm khi hết chuỗi
        assert_eq!(lcase("ix", "İx", "12"), some("ix"));
        // R và r thay khác nhau nên để Spark chọn
        assert_eq!(lcase("TRanslater", "Rrnlt", "xXxXx"), None);
        let binary = translate("BINARY_RTRIM", "Translate", "Rnlt", "12");
        assert_eq!(binary, some("Tra2sae"));
    }

    // CollationSupportSuite.testStringSplitSQL và element_at
    #[test]
    fn lay_mot_phan() {
        let run = |name: &str, s: &str, delimiter: &str, part| {
            rules(name)
                .split_part(s.as_bytes(), delimiter.as_bytes(), part)
                .map(|out| String::from_utf8_lossy(out).into_owned())
        };
        let some = |s: &str| Some(s.to_owned());
        assert_eq!(run("LCASE", "AaXbB", "axb", 1), some("A"));
        assert_eq!(run("LCASE", "AaXbB", "AXB", 2), some("B"));
        assert_eq!(run("LCASE", "AaXbB", "axb", 3), some(""));
        assert_eq!(run("LCASE", "AaXbB", "axb", -2), some("A"));
        assert_eq!(run("LCASE", "AaXbB", "axb", i32::MIN), some(""));
        assert_eq!(run("LCASE", "i\u{307}", "\u{307}", 1), some("i"));
        assert_eq!(run("LCASE", "aXXb", "x", 2), some(""));
        assert_eq!(run("LCASE", "É.é", "é", 2), some("."));
        assert_eq!(run("BINARY_RTRIM", "a.b.c", ".  ", 2), some("b"));
        assert_eq!(run("BINARY_RTRIM", "a b", "  ", 1), some("a b"));
        assert_eq!(run("LCASE", "", "x", 1), some(""));
        assert_eq!(run("LCASE", "İ", "i", 1), None);
    }

    fn text(values: &[Option<&str>]) -> ArrayRef {
        let bytes: Vec<Option<&[u8]>> = values.iter().map(|v| v.map(str::as_bytes)).collect();
        Arc::new(BinaryArray::from(bytes))
    }

    // Greatest.eval chỉ thay khi lớn hơn hẳn
    #[test]
    fn lon_nhat_giu_gia_tri_dung_truoc() {
        let columns = vec![
            text(&[Some("a"), Some("B"), None, None]),
            text(&[Some("A"), Some("a "), Some("x "), None]),
            text(&[Some("0"), Some("A"), Some("X"), None]),
        ];
        let fields: Vec<Field> = (0..columns.len())
            .map(|i| Field::new(format!("c{i}"), DataType::Binary, true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let context = CompileContext {
            input: &schema,
            time_zone: "UTC",
            zone: None,
        };
        let args: Vec<ExprRef> = (0..columns.len())
            .map(|i| column(i as u32, DataType::Binary, &context).unwrap())
            .collect();
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let run = |greatest| {
            let expr = ExtremeExpr {
                collation: Collation::parse("LCASE_RTRIM").unwrap(),
                greatest,
                args: args.clone(),
                can_raise: false,
            };
            expr.evaluate(&batch).unwrap()
        };
        assert_eq!(&run(true), &text(&[Some("a"), Some("B"), Some("x "), None]));
        assert_eq!(
            &run(false),
            &text(&[Some("0"), Some("a "), Some("x "), None])
        );
    }
}
