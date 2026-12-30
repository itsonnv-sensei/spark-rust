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

//! Đường dẫn theo VariantPathParser và phần đi theo đường dẫn của VariantGet.

use super::build::{OwnedVariant, VariantBuilder};
use super::format::Type;
use super::value::Variant;
use super::{check_depth, VariantError, VariantResult};

/// Số nút tối đa được duyệt khi có ký tự đại diện.
const MAX_VISITS: usize = 1 << 24;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Segment {
    Key(String),
    Index(usize),
    Wildcard,
}

/// legacy_backslash giữ nguyên dấu gạch chéo ngược trong khoá có nháy.
pub(crate) fn parse_path(
    path: &str,
    legacy_backslash: bool,
    allow_wildcard: bool,
) -> VariantResult<Vec<Segment>> {
    let mut rest = path.strip_prefix('$').ok_or(VariantError::InvalidPath)?;
    let mut segments = Vec::new();
    while !rest.is_empty() {
        let (segment, next) =
            segment(rest, legacy_backslash, allow_wildcard).ok_or(VariantError::InvalidPath)?;
        segments.push(segment);
        rest = next;
    }
    Ok(segments)
}

fn segment(text: &str, legacy: bool, allow_wildcard: bool) -> Option<(Segment, &str)> {
    if let Some(rest) = text.strip_prefix('.') {
        let end = rest.find(['.', '[']).unwrap_or(rest.len());
        let (key, next) = rest.split_at(end);
        return (!key.is_empty()).then(|| (Segment::Key(key.to_string()), next));
    }
    for quote in ['\'', '"'] {
        if let Some(rest) = text.strip_prefix('[').and_then(|t| t.strip_prefix(quote)) {
            let end = closing_quote(rest, quote, legacy)?;
            let (raw, next) = rest.split_at(end);
            let next = next.strip_prefix(quote)?.strip_prefix(']')?;
            let key = if legacy {
                raw.to_string()
            } else {
                unescape(raw, quote)
            };
            return Some((Segment::Key(key), next));
        }
    }
    if allow_wildcard {
        if let Some(next) = text.strip_prefix("[*]") {
            return Some((Segment::Wildcard, next));
        }
    }
    let (digits, next) = text.strip_prefix('[')?.split_once(']')?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let index: i32 = digits.parse().ok()?;
    Some((Segment::Index(usize::try_from(index).ok()?), next))
}

/// Vị trí dấu nháy đóng, bỏ qua ký tự đã thoát khi không ở chế độ cũ.
fn closing_quote(text: &str, quote: char, legacy: bool) -> Option<usize> {
    let mut chars = text.char_indices();
    while let Some((i, c)) = chars.next() {
        if c == quote {
            return Some(i);
        }
        if c == '\\' && !legacy {
            chars.next()?;
        }
    }
    None
}

/// Đúng n chữ số hệ 16 ở đầu chuỗi.
fn hex(text: &str, n: usize) -> Option<u32> {
    let digits = text.get(..n)?;
    if !digits.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    u32::from_str_radix(digits, 16).ok()
}

/// Cặp surrogate dạng hai chuỗi thoát u, nhận phần sau dấu gạch chéo đầu tiên.
fn surrogate_pair(text: &str) -> Option<char> {
    let high = hex(text.strip_prefix('u')?, 4)?;
    let low = hex(text.get(5..)?.strip_prefix("\\u")?, 4)?;
    if !(0xD800..0xDC00).contains(&high) || !(0xDC00..0xE000).contains(&low) {
        return None;
    }
    char::from_u32(0x10000 + ((high - 0xD800) << 10) + (low - 0xDC00))
}

/// Chuỗi thoát không nhận ra được giữ nguyên.
fn unescape(raw: &str, quote: char) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(start) = rest.find('\\') {
        out.push_str(&rest[..start]);
        rest = &rest[start + 1..];
        if let Some(c) = surrogate_pair(rest) {
            out.push(c);
            rest = &rest[11..];
            continue;
        }
        if let Some(code) = rest.strip_prefix('u').and_then(|t| hex(t, 4)) {
            // Surrogate lẻ không đổi được thành char nên giữ nguyên chuỗi thoát
            match char::from_u32(code) {
                Some(c) => out.push(c),
                None => {
                    out.push('\\');
                    out.push_str(&rest[..5]);
                }
            }
            rest = &rest[5..];
            continue;
        }
        let Some(c) = rest.chars().next() else {
            out.push('\\');
            break;
        };
        match c {
            'b' => out.push('\u{8}'),
            'f' => out.push('\u{C}'),
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            '/' | '\\' => out.push(c),
            _ if c == quote => out.push(c),
            _ => {
                out.push('\\');
                out.push(c);
            }
        }
        rest = &rest[c.len_utf8()..];
    }
    out.push_str(rest);
    out
}

/// Kết quả đi theo đường dẫn.
#[derive(Debug)]
pub(crate) enum Found<'a> {
    /// Spark trả null.
    Missing,
    One(Variant<'a>),
    /// Mảng mới gom các giá trị khớp ký tự đại diện.
    Many(OwnedVariant),
}

/// Một bước không phải ký tự đại diện.
fn step<'a>(v: &Variant<'a>, segment: &Segment) -> VariantResult<Option<Variant<'a>>> {
    match segment {
        Segment::Key(key) if v.get_type()? == Type::Object => v.get_field_by_key(key),
        Segment::Index(index) if v.get_type()? == Type::Array => v.get_element_at_index(*index),
        _ => Ok(None),
    }
}

pub(crate) fn get_path<'a>(v: Variant<'a>, segments: &[Segment]) -> VariantResult<Found<'a>> {
    let mut current = v;
    for (i, segment) in segments.iter().enumerate() {
        if *segment == Segment::Wildcard {
            if current.get_type()? != Type::Array {
                return Ok(Found::Missing);
            }
            return wildcard_matches(&current, &segments[i..]).map(Found::Many);
        }
        match step(&current, segment)? {
            Some(next) => current = next,
            None => return Ok(Found::Missing),
        }
    }
    Ok(Found::One(current))
}

struct Collector {
    builder: VariantBuilder,
    offsets: Vec<usize>,
    visits: usize,
}

impl Collector {
    fn collect(&mut self, v: &Variant, segments: &[Segment]) -> VariantResult<()> {
        self.visits += 1;
        if self.visits > MAX_VISITS {
            return Err(VariantError::NeedsSpark);
        }
        let Some((segment, rest)) = segments.split_first() else {
            self.offsets.push(self.builder.write_pos());
            return self.builder.append_variant(v);
        };
        if *segment != Segment::Wildcard {
            if let Some(next) = step(v, segment)? {
                self.collect(&next, rest)?;
            }
        } else if v.get_type()? == Type::Array {
            for i in 0..v.array_size()? {
                if let Some(element) = v.get_element_at_index(i)? {
                    self.collect(&element, rest)?;
                }
            }
        }
        Ok(())
    }
}

fn wildcard_matches(v: &Variant, segments: &[Segment]) -> VariantResult<OwnedVariant> {
    check_depth(segments.len())?;
    let mut collector = Collector {
        builder: VariantBuilder::new(false),
        offsets: Vec::new(),
        visits: 0,
    };
    collector.collect(v, segments)?;
    // Mảng bắt đầu ở vị trí 0 nên offset chính là vị trí ghi
    collector
        .builder
        .finish_writing_array(0, &collector.offsets)?;
    collector.builder.result()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::variant::parse::parse_json;
    use crate::expr::TimeZone;

    fn key(name: &str) -> Segment {
        Segment::Key(name.to_string())
    }

    /// Cú pháp theo VariantPathParser trong variantExpressions.scala.
    #[test]
    fn doc_duong_dan() {
        assert_eq!(
            parse_path("$.a[0]['b.c'][\"d\"]", false, false),
            Ok(vec![key("a"), Segment::Index(0), key("b.c"), key("d")])
        );
        assert_eq!(parse_path("$", false, false), Ok(vec![]));
        assert_eq!(
            parse_path(r"$['a\'b\n']", false, false),
            Ok(vec![key("a'b\n")])
        );
        assert_eq!(
            parse_path(r"$['a\qb']", false, false),
            Ok(vec![key(r"a\qb")])
        );
        assert_eq!(
            parse_path(r"$['\ud83d\ude00']", false, false),
            Ok(vec![key("😀")])
        );
        assert_eq!(parse_path(r"$['a\n']", true, false), Ok(vec![key(r"a\n")]));
        assert_eq!(parse_path("$[*]", false, true), Ok(vec![Segment::Wildcard]));
        for path in [
            "",
            "a",
            "$.",
            "$[",
            "$[-1]",
            "$[2147483648]",
            "$['a",
            "$[*]",
            "$a",
        ] {
            assert_eq!(
                parse_path(path, false, false),
                Err(VariantError::InvalidPath),
                "{path}"
            );
        }
    }

    /// JSON rút gọn từ test variant_get path extraction.
    #[test]
    fn di_theo_duong_dan() {
        let json = r#"{"store":{"basket":[[1,2],[3,4]],"bicycle":{"color":"red"}}}"#;
        let parsed = parse_json(json.as_bytes(), false).unwrap();
        let get = |path: &str| {
            let segments = parse_path(path, false, true).unwrap();
            match get_path(parsed.as_variant().unwrap(), &segments).unwrap() {
                Found::Missing => None,
                Found::One(v) => Some(v.to_json(&TimeZone::utc()).unwrap()),
                Found::Many(v) => Some(v.as_variant().unwrap().to_json(&TimeZone::utc()).unwrap()),
            }
        };
        assert_eq!(
            get("$.store.bicycle").as_deref(),
            Some(r#"{"color":"red"}"#)
        );
        assert_eq!(get("$.store.basket[0][1]").as_deref(), Some("2"));
        assert_eq!(get("$.store.basket[*][0]").as_deref(), Some("[1,3]"));
        assert_eq!(get("$.store.basket[2]"), None);
        assert_eq!(get("$.store[0]"), None);
        assert_eq!(get("$[*]"), None);
    }
}
