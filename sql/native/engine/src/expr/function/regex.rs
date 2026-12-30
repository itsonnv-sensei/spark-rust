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

//! Biểu thức chính quy, mẫu đã được JVM viết lại. Nhóm có tên chỉ dùng để mô phỏng `$`.

use std::borrow::Cow;
use std::sync::Arc;

use ::regex::bytes::{CaptureLocations, Regex, RegexBuilder};
use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder, BooleanArray, Int32Array};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::datatypes::DataType;

use super::string::{too_long, MAX_BYTES};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;
use crate::proto::literal::Value;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

/// Đủ cho mọi mẫu JVM chấp nhận.
const SIZE_LIMIT: usize = 64 << 20;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Boolean, Int32};

    if call.mode != EvalMode::Legacy {
        return Err(call.unsupported());
    }
    let op = match (call.function, call.arg_types().as_slice(), &call.data_type) {
        (Function::Rlike, [Binary, Binary], Boolean) => Op::Matches,
        (Function::RegexpExtract, [Binary, Binary, Int32], Binary) => {
            Op::Extract(group_index(&call)?)
        }
        (Function::RegexpReplace, [Binary, Binary, Binary, Int32], Binary) => {
            Op::Replace(parse_replacement(&call.escape)?)
        }
        (Function::SplitItem, [Binary], Binary) => Op::SplitItem {
            limit: call.count,
            index: call.index,
        },
        (Function::RegexpCount, [Binary, Binary], Int32) => Op::Count,
        _ => return Err(call.unsupported()),
    };
    let kernel = RegexKernel::new(&call.pattern, op)?;
    Ok(call.null_intolerant(false, kernel))
}

fn group_index(call: &Call) -> Result<usize> {
    match call
        .constants
        .get(2)
        .and_then(|c| c.as_ref()?.value.as_ref())
    {
        Some(Value::Integral(index)) => usize::try_from(*index).map_err(EngineError::internal),
        _ => Err(call.unsupported()),
    }
}

#[derive(Debug, PartialEq)]
enum Piece {
    Text(Vec<u8>),
    Group(usize),
}

/// Chuỗi thay do JVM viết lại, chỉ có chữ thường, `$$` và `${n}`.
fn parse_replacement(replacement: &str) -> Result<Vec<Piece>> {
    let invalid = || EngineError::internal("chuỗi thay không đúng dạng");
    let mut pieces = Vec::new();
    let mut text = Vec::new();
    let mut bytes = replacement.bytes();
    while let Some(byte) = bytes.next() {
        if byte != b'$' {
            text.push(byte);
            continue;
        }
        match bytes.next() {
            Some(b'$') => text.push(b'$'),
            Some(b'{') => {
                let digits: Vec<u8> = bytes.by_ref().take_while(|b| *b != b'}').collect();
                let group = std::str::from_utf8(&digits)
                    .ok()
                    .and_then(|d| d.parse().ok())
                    .ok_or_else(invalid)?;
                if !text.is_empty() {
                    pieces.push(Piece::Text(std::mem::take(&mut text)));
                }
                pieces.push(Piece::Group(group));
            }
            _ => return Err(invalid()),
        }
    }
    if !text.is_empty() {
        pieces.push(Piece::Text(text));
    }
    Ok(pieces)
}

/// Số byte mà bộ giải mã UTF-8 của Java đổi thành một U+FFFD. `b` bắt đầu bằng chuỗi byte sai.
fn java_malformed_len(b: &[u8]) -> usize {
    let not_cont = |x: u8| x & 0xC0 != 0x80;
    match *b {
        [first @ 0xE0..=0xEF, ref rest @ ..] => {
            let bad_second = |x: u8| (first == 0xE0 && x & 0xE0 == 0x80) || not_cont(x);
            match *rest {
                [] => 1,
                [second, ..] if bad_second(second) => 1,
                [_] => 2,
                [_, third, ..] if not_cont(third) => 2,
                // Nửa surrogate mã hoá thành 3 byte
                _ => 3,
            }
        }
        [first @ 0xF0..=0xF7, ref rest @ ..] => {
            let bad_second = |x: u8| {
                (first == 0xF0 && !(0x90..=0xBF).contains(&x))
                    || (first == 0xF4 && x & 0xF0 != 0x80)
                    || not_cont(x)
            };
            if first > 0xF4 || rest.first().is_some_and(|&x| bad_second(x)) {
                1
            } else {
                match rest.get(1) {
                    Some(&third) if not_cont(third) => 2,
                    // Đủ 4 byte mà vẫn sai thì byte cuối sai
                    _ if b.len() >= 4 => 3,
                    // Chuỗi bị cụt ở cuối
                    _ => b.len(),
                }
            }
        }
        _ => 1,
    }
}

/// Ký tự UTF-8 hợp lệ ở đầu `b`.
fn first_char(b: &[u8]) -> Option<char> {
    let width = match b.first()? {
        0x00..=0x7F => 1,
        0xC2..=0xDF => 2,
        0xE0..=0xEF => 3,
        0xF0..=0xF4 => 4,
        _ => return None,
    };
    std::str::from_utf8(b.get(..width)?).ok()?.chars().next()
}

/// Chuỗi đầu vào dưới dạng Java nhìn thấy, kèm cách cắt lại byte gốc.
struct Subject<'a> {
    raw: &'a [u8],
    text: Cow<'a, [u8]>,
    /// Vị trí trong `raw` của mỗi byte trong `text`, chỉ có khi `raw` sai UTF-8.
    offsets: Option<Vec<usize>>,
}

impl<'a> Subject<'a> {
    fn new(raw: &'a [u8]) -> Self {
        if std::str::from_utf8(raw).is_ok() {
            return Self {
                raw,
                text: Cow::Borrowed(raw),
                offsets: None,
            };
        }
        let mut text = Vec::with_capacity(raw.len());
        let mut offsets = Vec::with_capacity(raw.len() + 1);
        let mut at = 0;
        while let Some(rest) = raw.get(at..).filter(|rest| !rest.is_empty()) {
            let (c, width) = match first_char(rest) {
                Some(c) => (c, c.len_utf8()),
                None => (char::REPLACEMENT_CHARACTER, java_malformed_len(rest)),
            };
            let mut buffer = [0; 4];
            let encoded = c.encode_utf8(&mut buffer).as_bytes();
            text.extend_from_slice(encoded);
            offsets.resize(text.len(), at);
            at += width;
        }
        offsets.push(raw.len());
        Self {
            raw,
            text: Cow::Owned(text),
            offsets: Some(offsets),
        }
    }

    /// Byte gốc ứng với đoạn `start..end` của `text`.
    fn original(&self, start: usize, end: usize) -> &'a [u8] {
        let (start, end) = match &self.offsets {
            Some(offsets) => (
                offsets.get(start).copied().unwrap_or(self.raw.len()),
                offsets.get(end).copied().unwrap_or(self.raw.len()),
            ),
            None => (start, end),
        };
        self.raw.get(start..end).unwrap_or_default()
    }
}

#[derive(Debug)]
enum Op {
    Matches,
    Extract(usize),
    Replace(Vec<Piece>),
    SplitItem { limit: i32, index: i32 },
    Count,
}

#[derive(Debug)]
struct RegexKernel {
    regex: Regex,
    /// Số thứ tự các nhóm có tên, đánh dấu chỗ bắt đầu của `$`.
    tails: Vec<usize>,
    op: Op,
}

impl RegexKernel {
    fn new(pattern: &str, op: Op) -> Result<Self> {
        let regex = RegexBuilder::new(pattern)
            .size_limit(SIZE_LIMIT)
            .build()
            .map_err(EngineError::internal)?;
        let tails = regex
            .capture_names()
            .enumerate()
            .filter_map(|(index, name)| name.map(|_| index))
            .collect();
        Ok(Self { regex, tails, op })
    }

    /// Lần khớp đầu tiên từ `from`, không tính ký tự xuống dòng mà `$` chỉ nhìn trước.
    fn find(
        &self,
        locs: &mut CaptureLocations,
        text: &[u8],
        from: usize,
    ) -> Option<(usize, usize)> {
        if from > text.len() {
            return None;
        }
        let found = self.regex.captures_read_at(locs, text, from)?;
        let end = self
            .tails
            .iter()
            .find_map(|&tail| locs.get(tail))
            .map_or(found.end(), |(start, _)| start);
        Some((found.start(), end))
    }

    /// Lần khớp kế tiếp khi lặp. Mẫu dùng để lặp không khớp được chuỗi rỗng.
    fn next_match(
        &self,
        locs: &mut CaptureLocations,
        text: &[u8],
        from: usize,
    ) -> Result<Option<(usize, usize)>> {
        match self.find(locs, text, from) {
            Some((start, end)) if end <= start => {
                Err(EngineError::internal("mẫu khớp chuỗi rỗng khi lặp"))
            }
            found => Ok(found),
        }
    }

    fn replace(
        &self,
        locs: &mut CaptureLocations,
        subject: &Subject,
        pieces: &[Piece],
        room: usize,
        out: &mut Vec<u8>,
    ) -> std::result::Result<(), KernelError> {
        let mut last = 0;
        while let Some((start, end)) = self.next_match(locs, &subject.text, last)? {
            out.extend_from_slice(subject.original(last, start));
            for piece in pieces {
                match piece {
                    Piece::Text(text) => out.extend_from_slice(text),
                    Piece::Group(0) => out.extend_from_slice(subject.original(start, end)),
                    Piece::Group(group) => {
                        if let Some((a, b)) = locs.get(*group) {
                            out.extend_from_slice(subject.original(a, b));
                        }
                    }
                }
                if out.len() > room {
                    return Err(too_long());
                }
            }
            last = end;
        }
        out.extend_from_slice(subject.original(last, subject.text.len()));
        Ok(())
    }

    /// Phần thứ `index` của `split`, số âm đếm từ cuối. `None` khi nằm ngoài mảng.
    fn split_item(
        &self,
        locs: &mut CaptureLocations,
        text: &[u8],
        limit: i32,
        index: i32,
        spans: &mut Vec<(usize, usize)>,
    ) -> Result<Option<(usize, usize)>> {
        spans.clear();
        let limit = usize::try_from(limit).ok().filter(|&limit| limit > 0);
        let wanted = usize::try_from(index).ok();
        let missing = |count: usize| wanted.is_none_or(|wanted| count <= wanted);
        let mut last = 0;
        while limit.is_none_or(|limit| spans.len() + 1 < limit) && missing(spans.len()) {
            let Some((start, end)) = self.next_match(locs, text, last)? else {
                break;
            };
            spans.push((last, start));
            last = end;
        }
        if missing(spans.len()) {
            spans.push((last, text.len()));
        }
        let position = match wanted {
            Some(wanted) => Some(wanted),
            None => spans.len().checked_sub(index.unsigned_abs() as usize),
        };
        Ok(position.and_then(|position| spans.get(position).copied()))
    }
}

/// Phần tách của SPLIT, dùng chung cách giải mã và mô phỏng `$` với các hàm regex khác.
#[derive(Debug)]
pub(super) struct Splitter(RegexKernel);

impl Splitter {
    pub(super) fn new(pattern: &str) -> Result<Self> {
        RegexKernel::new(pattern, Op::Matches).map(Self)
    }

    pub(super) fn locations(&self) -> CaptureLocations {
        self.0.regex.capture_locations()
    }

    /// Đưa lần lượt từng phần cho `emit`. Giới hạn 0 hoặc âm là không giới hạn.
    pub(super) fn split(
        &self,
        locs: &mut CaptureLocations,
        raw: &[u8],
        limit: i32,
        mut emit: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        let subject = Subject::new(raw);
        let limit = usize::try_from(limit).ok().filter(|&limit| limit > 0);
        let (mut last, mut count) = (0, 0);
        while limit.is_none_or(|limit| count + 1 < limit) {
            let Some((start, end)) = self.0.next_match(locs, &subject.text, last)? else {
                break;
            };
            emit(subject.original(last, start))?;
            last = end;
            count += 1;
        }
        emit(subject.original(last, subject.text.len()))
    }
}

impl Splitter {
    /// Vị trí ký tự, đếm từ 1, của lần khớp đầu tiên. 0 khi không khớp.
    pub(super) fn first_position(&self, locs: &mut CaptureLocations, raw: &[u8]) -> Result<i32> {
        let subject = Subject::new(raw);
        let Some((start, _)) = self.0.find(locs, &subject.text, 0) else {
            return Ok(0);
        };
        // Chuỗi đã giải mã là UTF-8 đúng nên đếm byte đầu của mỗi ký tự
        let before = subject.text.get(..start).unwrap_or_default();
        let chars = before.iter().filter(|&&b| b & 0xC0 != 0x80).count();
        i32::try_from(chars.saturating_add(1)).map_err(EngineError::internal)
    }

    /// Đưa nhóm `group` của mọi lần khớp cho `emit`, nhóm không tham gia là chuỗi rỗng.
    pub(super) fn each_group(
        &self,
        locs: &mut CaptureLocations,
        raw: &[u8],
        group: usize,
        mut emit: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        let subject = Subject::new(raw);
        let mut last = 0;
        while let Some((start, end)) = self.0.next_match(locs, &subject.text, last)? {
            let span = if group == 0 {
                Some((start, end))
            } else {
                locs.get(group)
            };
            emit(span.map_or(&[][..], |(a, b)| subject.original(a, b)))?;
            last = end;
        }
        Ok(())
    }
}

fn is_null(nulls: Option<&NullBuffer>, row: usize) -> bool {
    nulls.is_some_and(|nulls| nulls.is_null(row))
}

impl Kernel for RegexKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .and_then(|array| array.as_binary_opt::<i32>())
            .ok_or_else(|| EngineError::internal("hàm regex thiếu đối số chuỗi"))?;
        let rows = input.len();
        let mut locs = self.regex.capture_locations();

        match &self.op {
            Op::Matches => {
                let values = BooleanBuffer::collect_bool(rows, |row| {
                    !is_null(nulls, row)
                        && self.regex.is_match(&Subject::new(input.value(row)).text)
                });
                Ok(Arc::new(BooleanArray::new(values, None)))
            }
            Op::Count => {
                let mut counts = Vec::with_capacity(rows);
                for row in 0..rows {
                    let mut count = 0i32;
                    if !is_null(nulls, row) {
                        let subject = Subject::new(input.value(row));
                        let mut last = 0;
                        while let Some((_, end)) =
                            self.next_match(&mut locs, &subject.text, last)?
                        {
                            count = count.saturating_add(1);
                            last = end;
                        }
                    }
                    counts.push(count);
                }
                Ok(Arc::new(Int32Array::from(counts)))
            }
            op => {
                let mut builder = BinaryBuilder::with_capacity(rows, input.value_data().len());
                let mut out = Vec::new();
                let mut spans = Vec::new();
                for row in 0..rows {
                    if is_null(nulls, row) {
                        builder.append_null();
                        continue;
                    }
                    let subject = Subject::new(input.value(row));
                    // Builder của Arrow panic khi offset tràn nên phải kiểm tra trước.
                    let room = (MAX_BYTES as usize).saturating_sub(builder.values_slice().len());
                    out.clear();
                    let value: Option<&[u8]> = match op {
                        Op::Extract(group) => {
                            let found = self.find(&mut locs, &subject.text, 0);
                            let span = match (found, *group) {
                                (Some(whole), 0) => Some(whole),
                                (Some(_), group) => locs.get(group),
                                (None, _) => None,
                            };
                            Some(span.map_or(&[][..], |(a, b)| subject.original(a, b)))
                        }
                        Op::Replace(pieces) => {
                            self.replace(&mut locs, &subject, pieces, room, &mut out)?;
                            Some(out.as_slice())
                        }
                        Op::SplitItem { limit, index } => self
                            .split_item(&mut locs, &subject.text, *limit, *index, &mut spans)?
                            .map(|(a, b)| subject.original(a, b)),
                        Op::Matches | Op::Count => {
                            return Err(EngineError::internal("sai phép regex").into())
                        }
                    };
                    match value {
                        Some(value) if value.len() > room => return Err(too_long()),
                        Some(value) => builder.append_value(value),
                        None => builder.append_null(),
                    }
                }
                Ok(Arc::new(builder.finish()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::BinaryArray;

    use super::*;

    // Mẫu viết tay theo đúng dạng JVM gửi sang
    const DOT: &str = concat!(
        r"[\x{0}-\x{9}\x{b}-\x{c}\x{e}-\x{84}\x{86}-\x{2027}",
        r"\x{202a}-\x{d7ff}\x{e000}-\x{10ffff}]"
    );
    const END: &str = r"(?P<t0>(?:\x{d}\x{a}|[\x{a}\x{d}\x{85}\x{2028}\x{2029}])?)\z";

    fn run(pattern: &str, op: Op, values: &[Option<&[u8]>]) -> ArrayRef {
        let kernel = RegexKernel::new(pattern, op).unwrap();
        let input: ArrayRef = Arc::new(BinaryArray::from(values.to_vec()));
        let nulls = input.nulls().cloned();
        let Ok(result) = kernel.evaluate(&[input], nulls.as_ref()) else {
            panic!("kernel báo lỗi");
        };
        result
    }

    fn strings(array: &ArrayRef) -> Vec<Option<&[u8]>> {
        array.as_binary::<i32>().iter().collect()
    }

    #[test]
    fn giai_ma_byte_sai_nhu_java() {
        let decode = |raw: &[u8]| String::from_utf8(Subject::new(raw).text.into_owned()).unwrap();
        assert_eq!(decode(b"a\xE1\x80"), "a\u{FFFD}");
        assert_eq!(decode(b"\xED\xA0\x80"), "\u{FFFD}");
        assert_eq!(decode(b"\xED\xA0"), "\u{FFFD}");
        assert_eq!(decode(b"\xF0\x80\x80"), "\u{FFFD}\u{FFFD}\u{FFFD}");
        assert_eq!(decode(b"\xE0\x80A"), "\u{FFFD}\u{FFFD}A");
        assert_eq!(decode(b"\xF0\x9F\x98"), "\u{FFFD}");
        assert_eq!(decode(b"\xC0x\xFF"), "\u{FFFD}x\u{FFFD}");
    }

    #[test]
    fn thay_giu_nguyen_byte_goc() {
        let pieces = parse_replacement("<${1}>$$").unwrap();
        let values: [Option<&[u8]>; 3] = [Some(b"\xFFa12\xE1\x80"), Some(b"abc"), None];
        let result = run(r"([\x{30}-\x{39}]+)", Op::Replace(pieces), &values);
        let expected: [Option<&[u8]>; 3] = [Some(b"\xFFa<12>$\xE1\x80"), Some(b"abc"), None];
        assert_eq!(strings(&result), expected);
    }

    #[test]
    fn dau_cuoi_khong_nuot_ky_tu_xuong_dong() {
        let pattern = format!(r"\x{{61}}{END}");
        let pieces = parse_replacement("b").unwrap();
        let values: [Option<&[u8]>; 3] = [
            Some(b"aa\r\n"),
            Some("a\u{2028}".as_bytes()),
            Some(b"a\n\n"),
        ];
        let result = run(&pattern, Op::Replace(pieces), &values);
        let expected: [Option<&[u8]>; 3] = [
            Some(b"ab\r\n"),
            Some("b\u{2028}".as_bytes()),
            Some(b"a\n\n"),
        ];
        assert_eq!(strings(&result), expected);
    }

    #[test]
    fn tach_lay_mot_phan() {
        let item = |limit, index| {
            let op = Op::SplitItem { limit, index };
            let result = run(r"\x{2c}", op, &[Some(b",a,b,")]);
            strings(&result)[0].map(<[u8]>::to_vec)
        };
        assert_eq!(item(-1, 0), Some(b"".to_vec()));
        assert_eq!(item(-1, 2), Some(b"b".to_vec()));
        assert_eq!(item(-1, 3), Some(b"".to_vec()));
        assert_eq!(item(-1, 4), None);
        assert_eq!(item(2, 1), Some(b"a,b,".to_vec()));
        assert_eq!(item(1, 0), Some(b",a,b,".to_vec()));
        assert_eq!(item(-1, -2), Some(b"b".to_vec()));
        assert_eq!(item(-1, -5), None);
    }

    #[test]
    fn lay_nhom_va_dem() {
        let values: [Option<&[u8]>; 3] = [Some(b"xa1"), Some(b"a"), Some(b"z")];
        let extract = run(r"\x{61}([\x{30}-\x{39}])?", Op::Extract(1), &values);
        let expected: [Option<&[u8]>; 3] = [Some(b"1"), Some(b""), Some(b"")];
        assert_eq!(strings(&extract), expected);

        let values: [Option<&[u8]>; 2] = [Some("Việt😀\n".as_bytes()), Some(b"")];
        let count = run(DOT, Op::Count, &values);
        let count = count.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(count.values().to_vec(), [5, 0]);
    }
}
