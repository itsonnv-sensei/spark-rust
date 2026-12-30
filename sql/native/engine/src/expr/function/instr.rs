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

//! `instr` có vị trí bắt đầu và lần khớp, theo `UTF8String.indexOf` ba đối số.

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Int32Type};

use super::string::{integers, width};
use super::{Call, Kernel, KernelError};
use crate::error::Result;
use crate::expr::ExprRef;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Int32};

    if call.arg_types().as_slice() != [&Binary, &Binary, &Int32, &Int32] || call.data_type != Int32
    {
        return Err(call.unsupported());
    }
    // Lần khớp không dương thì Spark báo lỗi ở mọi chế độ
    Ok(call.null_intolerant(true, InstrKernel))
}

/// Byte đầu của ký tự đứng trước vị trí `i`, -1 khi không còn.
fn previous_start(s: &[u8], i: isize) -> isize {
    let mut i = i - 1;
    while i > 0 && (s[i as usize] & 0xC0) == 0x80 {
        i -= 1;
    }
    i
}

fn step(s: &[u8], at: usize) -> usize {
    s.get(at).map_or(1, |&lead| width(lead))
}

/// Số ký tự đứng trước byte `end`.
fn chars_before(s: &[u8], end: usize) -> i32 {
    let (mut i, mut chars) = (0, 0);
    while i < s.len() && i < end {
        i += width(s[i]);
        chars += 1;
    }
    chars
}

/// `UTF8String.indexOf(pattern, start, occurrence)`: vị trí ký tự từ 0, -1 khi không thấy.
fn index_of(s: &[u8], pattern: &[u8], start: i32, mut occurrence: i32) -> i32 {
    if pattern.is_empty() {
        return 0;
    }
    if start == 0 {
        return -1;
    }
    let matches = |at: usize| s.get(at..at + pattern.len()) == Some(pattern);
    let skip = if start > 0 {
        i64::from(start) - 1
    } else {
        -i64::from(start)
    };
    let mut count: i64 = 0;
    if start > 0 {
        let mut at = 0;
        while at < s.len() && count < skip {
            at += width(s[at]);
            count += 1;
        }
        if count < skip {
            return -1;
        }
        loop {
            while at <= s.len() {
                if at + pattern.len() > s.len() {
                    return -1;
                }
                if matches(at) {
                    break;
                }
                at += step(s, at);
                count += 1;
            }
            occurrence -= 1;
            if occurrence <= 0 {
                return count as i32;
            }
            at += step(s, at);
            count += 1;
        }
    }
    let mut at = s.len() as isize;
    while at > 0 && count < skip {
        at = previous_start(s, at);
        count += 1;
    }
    if count < skip {
        return -1;
    }
    loop {
        while at >= 0 {
            if matches(at as usize) {
                break;
            }
            at = previous_start(s, at);
        }
        if at < 0 {
            return -1;
        }
        occurrence -= 1;
        if occurrence <= 0 {
            return chars_before(s, at as usize);
        }
        at = previous_start(s, at);
    }
}

#[derive(Debug)]
struct InstrKernel;

impl Kernel for InstrKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args[0].as_binary::<i32>();
        let pattern = args[1].as_binary::<i32>();
        let start = args[2].as_primitive::<Int32Type>();
        let occurrence = args[3].as_primitive::<Int32Type>();
        let rows = input.len();
        let valid = |row: usize| nulls.is_none_or(|n| n.is_valid(row));
        if let Some(row) = (0..rows).find(|&row| valid(row) && occurrence.value(row) <= 0) {
            return Err(KernelError::Row(row));
        }
        Ok(integers(rows, |row| {
            if !valid(row) {
                return 0;
            }
            let found = index_of(
                input.value(row),
                pattern.value(row),
                start.value(row),
                occurrence.value(row),
            );
            found + 1
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{BinaryArray, Int32Array};

    use super::*;

    fn instr(s: &str, pattern: &str, start: i32, occurrence: i32) -> i32 {
        index_of(s.as_bytes(), pattern.as_bytes(), start, occurrence) + 1
    }

    // Ví dụ của StringInstrWithOccurrence và mô tả UTF8String.indexOf
    #[test]
    fn tim_theo_lan_khop() {
        assert_eq!(instr("abcabc", "b", 1, 1), 2);
        assert_eq!(instr("abcabc", "b", 1, 2), 5);
        assert_eq!(instr("abcabc", "b", -1, 1), 5);
        assert_eq!(instr("abcabc", "b", -3, 1), 2);
        assert_eq!(instr("abcabc", "b", 0, 1), 0);
        assert_eq!(instr("abcabc", "b", 1, 3), 0);
        assert_eq!(instr("abc", "", -5, 3), 1);
        assert_eq!(instr("", "a", -1, 1), 0);
        assert_eq!(instr("éaéa", "a", 3, 1), 4);
        assert_eq!(instr("abc", "a", i32::MIN, 1), 0);
        assert_eq!(instr("abc", "a", i32::MAX, 1), 0);
    }

    #[test]
    fn lan_khop_khong_duong_thi_bao_loi_dong() {
        let text: ArrayRef = Arc::new(BinaryArray::from(vec![b"a".as_ref(), b"a"]));
        let one: ArrayRef = Arc::new(Int32Array::from(vec![1, 1]));
        let occurrence: ArrayRef = Arc::new(Int32Array::from(vec![1, 0]));
        let args = [Arc::clone(&text), text, one, occurrence];
        let result = InstrKernel.evaluate(&args, None);
        assert!(matches!(result, Err(KernelError::Row(1))));
    }
}
