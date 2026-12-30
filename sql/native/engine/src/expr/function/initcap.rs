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

//! `initcap` theo `CollationAwareUTF8String.toTitleCaseICU`, collation `UTF8_BINARY`.

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::DataType;

use super::encoding::strings;
use super::string::{newer_lower, newer_upper, unknown_to_icu};
use super::{Call, Kernel, KernelError};
use crate::error::Result;
use crate::expr::ExprRef;
use crate::proto::EvalMode;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    if call.arg_types().as_slice() != [&DataType::Binary]
        || call.data_type != DataType::Binary
        || call.mode != EvalMode::Legacy
    {
        return Err(call.unsupported());
    }
    Ok(call.null_intolerant(false, InitCapKernel))
}

/// Ký tự có dạng đầu từ khác với chữ hoa và gồm nhiều hơn chữ hoa đơn.
fn special_title(c: char) -> Option<&'static str> {
    Some(match c {
        '\u{1C4}'..='\u{1C6}' => "\u{1C5}",
        '\u{1C7}'..='\u{1C9}' => "\u{1C8}",
        '\u{1CA}'..='\u{1CC}' => "\u{1CB}",
        '\u{1F1}'..='\u{1F3}' => "\u{1F2}",
        '\u{DF}' => "Ss",
        '\u{FB00}' => "Ff",
        '\u{FB01}' => "Fi",
        '\u{FB02}' => "Fl",
        '\u{FB03}' => "Ffi",
        '\u{FB04}' => "Ffl",
        '\u{FB05}' | '\u{FB06}' => "St",
        '\u{587}' => "\u{535}\u{582}",
        '\u{FB13}' => "\u{544}\u{576}",
        '\u{FB14}' => "\u{544}\u{565}",
        '\u{FB15}' => "\u{544}\u{56B}",
        '\u{FB16}' => "\u{54E}\u{576}",
        '\u{FB17}' => "\u{544}\u{56D}",
        '\u{1FB3}' | '\u{1FBC}' => "\u{1FBC}",
        '\u{1FC3}' | '\u{1FCC}' => "\u{1FCC}",
        '\u{1FF3}' | '\u{1FFC}' => "\u{1FFC}",
        '\u{1FB2}' => "\u{1FBA}\u{345}",
        '\u{1FB4}' => "\u{386}\u{345}",
        '\u{1FC2}' => "\u{1FCA}\u{345}",
        '\u{1FC4}' => "\u{389}\u{345}",
        '\u{1FF2}' => "\u{1FFA}\u{345}",
        '\u{1FF4}' => "\u{38F}\u{345}",
        '\u{1FB7}' => "\u{391}\u{342}\u{345}",
        '\u{1FC7}' => "\u{397}\u{342}\u{345}",
        '\u{1FF7}' => "\u{3A9}\u{342}\u{345}",
        _ => return None,
    })
}

/// Dạng viết hoa đầu từ của một ký tự, `appendCodepointToTitleCase`.
fn push_title(c: char, out: &mut String) {
    if let Some(title) = special_title(c) {
        out.push_str(title);
        return;
    }
    match c {
        // Nguyên âm Hy Lạp có iota viết dưới, dạng đầu từ đứng sau 8 vị trí
        '\u{1F80}'..='\u{1F87}' | '\u{1F90}'..='\u{1F97}' | '\u{1FA0}'..='\u{1FA7}' => {
            out.push(char::from_u32(u32::from(c) + 8).unwrap_or(c));
        }
        // Các ký tự giữ nguyên, gồm chữ Gruzia và các dạng đầu từ có sẵn
        '\u{1F88}'..='\u{1F8F}'
        | '\u{1F98}'..='\u{1F9F}'
        | '\u{1FA8}'..='\u{1FAF}'
        | '\u{10D0}'..='\u{10FA}'
        | '\u{10FD}'..='\u{10FF}'
        | '\u{277}'
        | '\u{27C}'
        | '\u{AB4B}'..='\u{AB4C}' => out.push(c),
        _ => out.extend(c.to_uppercase().map(newer_upper)),
    }
}

/// Từ chỉ ngăn nhau bằng dấu cách ASCII, các ký tự còn lại của từ viết thường.
fn title_case(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut word_start = true;
    // Ký tự ICU không biết giữ nguyên và chặn việc xét sigma cuối từ
    for part in text.split_inclusive(unknown_to_icu) {
        let kept = part.chars().next_back().filter(|c| unknown_to_icu(*c));
        let body = &part[..part.len() - kept.map_or(0, char::len_utf8)];
        // `str::to_lowercase` đã xử lý sigma cuối từ như ICU
        let lowered = body.to_lowercase();
        let mut lower = lowered.chars();
        for c in body.chars() {
            let first = lower.next();
            // Chữ I có chấm viết thường thành hai ký tự
            let second = if c == '\u{130}' { lower.next() } else { None };
            if word_start {
                push_title(c, &mut out);
            } else {
                out.extend(first.into_iter().chain(second).map(newer_lower));
            }
            word_start = c == ' ';
        }
        if let Some(c) = kept {
            out.push(c);
            word_start = false;
        }
    }
    out
}

/// Ghi kết quả của một chuỗi. Byte sai UTF-8 thành U+FFFD như `makeValid`.
fn init_cap_into(s: &[u8], out: &mut Vec<u8>) {
    if s.is_ascii() {
        let mut word_start = true;
        out.extend(s.iter().map(|&b| {
            let mapped = if word_start {
                b.to_ascii_uppercase()
            } else {
                b.to_ascii_lowercase()
            };
            word_start = b == b' ';
            mapped
        }));
    } else {
        out.extend_from_slice(title_case(&String::from_utf8_lossy(s)).as_bytes());
    }
}

#[derive(Debug)]
struct InitCapKernel;

impl Kernel for InitCapKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args[0].as_binary::<i32>();
        strings(input.len(), nulls, |row, out| {
            init_cap_into(input.value(row), out);
            Ok(true)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn init_cap(text: &str) -> String {
        let mut out = Vec::new();
        init_cap_into(text.as_bytes(), &mut out);
        String::from_utf8(out).unwrap()
    }

    // Giá trị theo ví dụ của InitCap và quy tắc của toTitleCaseICU
    #[test]
    fn viet_hoa_dau_tu() {
        assert_eq!(init_cap("sPark sql"), "Spark Sql");
        assert_eq!(init_cap("a1B  c-D\tE"), "A1b  C-d\te");
        assert_eq!(init_cap(""), "");
    }

    #[test]
    fn sigma_va_ky_tu_dac_biet() {
        assert_eq!(init_cap("ΣΑΣ ΟΔΟΣ"), "Σας Οδος");
        assert_eq!(init_cap("İX aİ"), "İx Ai\u{307}");
        assert_eq!(init_cap("ǆ ßa ﬁn"), "ǅ Ssa Fin");
        assert_eq!(init_cap("ა \u{1F80}"), "ა \u{1F88}");
    }
}
