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

//! Mã hoá và kiểm tra chuỗi: URL, UTF-8, bảng mã, base32, `quote`, `luhn_check`, `bin`.

use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder, BooleanArray};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::datatypes::{DataType, Int64Type};

use super::string::{too_long, MAX_BYTES};
use super::string_more::java_chars;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;
use crate::proto::literal::Value;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

/// Số 0 của mỗi bộ chữ số thập phân trong mặt phẳng cơ bản, là những gì `char` của Java thấy.
const DIGIT_ZEROS: [u32; 37] = [
    0x0030, 0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6,
    0x0D66, 0x0DE6, 0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80,
    0x1A90, 0x1B50, 0x1BB0, 0x1C40, 0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0,
    0xFF10,
];

#[derive(Debug, Clone, Copy, PartialEq)]
enum Charset {
    Utf8,
    Ascii,
    Latin1,
}

impl Charset {
    fn parse(name: &[u8]) -> Option<Self> {
        [
            ("utf-8", Self::Utf8),
            ("us-ascii", Self::Ascii),
            ("iso-8859-1", Self::Latin1),
        ]
        .into_iter()
        .find_map(|(known, charset)| {
            name.eq_ignore_ascii_case(known.as_bytes())
                .then_some(charset)
        })
    }
}

#[derive(Debug, Clone, Copy)]
enum Encoding {
    UrlEncode,
    UrlDecode { fail: bool },
    IsValidUtf8,
    MakeValidUtf8,
    ValidateUtf8,
    TryValidateUtf8,
    Quote,
    Luhn,
    Base32,
    Encode { charset: Charset, replace: bool },
    Decode { charset: Charset, replace: bool },
    Bin,
}

fn boolean_constant(call: &Call, index: usize) -> Option<bool> {
    match call.constants.get(index)?.as_ref()?.value.as_ref()? {
        Value::Boolean(value) => Some(*value),
        _ => None,
    }
}

/// Bảng mã và cờ thay ký tự lỗi, đều là hằng.
fn charset_constants(call: &Call) -> Option<(Charset, bool)> {
    let name = match call.constants.get(1)?.as_ref()?.value.as_ref()? {
        Value::Bytes(name) => Charset::parse(name)?,
        _ => return None,
    };
    Some((name, boolean_constant(call, 3)?))
}

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Boolean, Int64};

    let kernel = match (call.function, call.arg_types().as_slice(), &call.data_type) {
        (Function::UrlEncode, [Binary], Binary) => Encoding::UrlEncode,
        (Function::UrlDecode, [Binary, Boolean], Binary) => Encoding::UrlDecode {
            fail: boolean_constant(&call, 1).ok_or_else(|| call.unsupported())?,
        },
        (Function::IsValidUtf8, [Binary], Boolean) => Encoding::IsValidUtf8,
        (Function::MakeValidUtf8, [Binary], Binary) => Encoding::MakeValidUtf8,
        (Function::ValidateUtf8, [Binary], Binary) => Encoding::ValidateUtf8,
        (Function::TryValidateUtf8, [Binary], Binary) => Encoding::TryValidateUtf8,
        (Function::Quote, [Binary], Binary) => Encoding::Quote,
        (Function::LuhnCheck, [Binary], Boolean) => Encoding::Luhn,
        (Function::Base32, [Binary], Binary) => Encoding::Base32,
        (Function::Encode, [Binary, Binary, Boolean, Boolean], Binary) => {
            let (charset, replace) = charset_constants(&call).ok_or_else(|| call.unsupported())?;
            Encoding::Encode { charset, replace }
        }
        (Function::Decode, [Binary, Binary, Boolean, Boolean], Binary) => {
            let (charset, replace) = charset_constants(&call).ok_or_else(|| call.unsupported())?;
            Encoding::Decode { charset, replace }
        }
        (Function::Bin, [Int64], Binary) => Encoding::Bin,
        _ => return Err(call.unsupported()),
    };
    if call.mode != EvalMode::Legacy {
        return Err(call.unsupported());
    }
    let raises = match kernel {
        Encoding::UrlDecode { fail } => fail,
        Encoding::ValidateUtf8 => true,
        Encoding::Encode { charset, replace } => charset != Charset::Utf8 && !replace,
        Encoding::Decode { charset, replace } => charset != Charset::Latin1 && !replace,
        _ => false,
    };
    Ok(call.null_intolerant(raises, kernel))
}

/// Dựng mảng chuỗi. `write` ghi giá trị của một dòng và trả false nếu dòng đó là null.
pub(super) fn strings(
    rows: usize,
    nulls: Option<&NullBuffer>,
    mut write: impl FnMut(usize, &mut Vec<u8>) -> std::result::Result<bool, KernelError>,
) -> std::result::Result<ArrayRef, KernelError> {
    let mut builder = BinaryBuilder::with_capacity(rows, 0);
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

/// Giải mã như `UTF8String.toString` của Java.
pub(crate) fn java_text(bytes: &[u8]) -> Cow<'_, str> {
    match std::str::from_utf8(bytes) {
        Ok(text) => Cow::Borrowed(text),
        Err(_) => Cow::Owned(java_chars(bytes).map(|(c, _)| c).collect()),
    }
}

/// `Character.isDigit` và `getNumericValue` cho một `char` của Java.
pub(super) fn decimal_digit(c: char) -> Option<u32> {
    let code = u32::from(c);
    DIGIT_ZEROS
        .iter()
        .find(|&&zero| (zero..zero + 10).contains(&code))
        .map(|zero| code - zero)
}

/// `Character.digit(c, 16)`, nhận cả chữ số Unicode và chữ toàn chiều rộng.
fn hex_digit(c: char) -> Option<u32> {
    match c {
        '\u{FF21}'..='\u{FF26}' => Some(u32::from(c) - 0xFF21 + 10),
        '\u{FF41}'..='\u{FF46}' => Some(u32::from(c) - 0xFF41 + 10),
        _ => c.to_digit(16).or_else(|| decimal_digit(c)),
    }
}

/// `URLEncoder.encode` với UTF-8.
fn url_encode(text: &str, out: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for &b in text.as_bytes() {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'-' | b'*' | b'_' => out.push(b),
            b' ' => out.push(b'+'),
            _ => out.extend_from_slice(&[b'%', HEX[usize::from(b >> 4)], HEX[usize::from(b & 15)]]),
        }
    }
}

/// `Integer.parseInt` hai ký tự cơ số 16, chấp nhận dấu nhưng không chấp nhận số âm.
fn escape_byte(first: char, second: char) -> Option<u8> {
    let low = hex_digit(second)?;
    let value = match first {
        '+' => low,
        '-' if low == 0 => 0,
        _ => hex_digit(first)? * 16 + low,
    };
    u8::try_from(value).ok()
}

/// `URLDecoder.decode` với UTF-8. None khi Java ném IllegalArgumentException.
fn url_decode(text: &str, out: &mut Vec<u8>) -> Option<()> {
    // Java đếm theo đơn vị UTF-16 nên ký tự ngoài mặt phẳng cơ bản tính là hai
    let units: usize = text.chars().map(char::len_utf16).sum();
    let mut chars = text.chars();
    let mut position = 0;
    let mut run = Vec::new();
    let mut buffer = [0; 4];
    let flush = |run: &mut Vec<u8>, out: &mut Vec<u8>| {
        out.extend_from_slice(java_text(run).as_bytes());
        run.clear();
    };
    while let Some(c) = chars.next() {
        if c == '%' {
            if position + 2 >= units {
                return None;
            }
            run.push(escape_byte(chars.next()?, chars.next()?)?);
            position += 3;
            continue;
        }
        flush(&mut run, out);
        let c = if c == '+' { ' ' } else { c };
        out.extend_from_slice(c.encode_utf8(&mut buffer).as_bytes());
        position += c.len_utf16();
    }
    flush(&mut run, out);
    Some(())
}

/// `ExpressionImplUtils.isLuhnNumber`.
fn is_luhn(text: &str) -> bool {
    let mut sum = 0;
    let mut double = false;
    for c in text.chars().rev() {
        let Some(digit) = decimal_digit(c) else {
            return false;
        };
        let value = if double { digit * 2 } else { digit };
        sum = (sum + value % 10 + value / 10) % 10;
        double = !double;
    }
    !text.is_empty() && sum == 0
}

/// Base32 theo RFC 4648 có đệm, như `Base32` của commons-codec.
fn base32(input: &[u8], out: &mut Vec<u8>) {
    const ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    for chunk in input.chunks(5) {
        let mut block = [0u8; 8];
        block[3..3 + chunk.len()].copy_from_slice(chunk);
        let bits = u64::from_be_bytes(block);
        let used = (chunk.len() * 8).div_ceil(5);
        for i in 0..8 {
            out.push(if i < used {
                ALPHABET[(bits >> (35 - 5 * i) & 31) as usize]
            } else {
                b'='
            });
        }
    }
}

/// `Encode.encode`. None khi có ký tự không ghi được và không được thay.
fn encode(input: &[u8], charset: Charset, replace: bool, out: &mut Vec<u8>) -> Option<()> {
    let text = java_text(input);
    let limit = match charset {
        Charset::Utf8 => {
            out.extend_from_slice(text.as_bytes());
            return Some(());
        }
        Charset::Ascii => 0x7F,
        Charset::Latin1 => 0xFF,
    };
    for c in text.chars() {
        match u32::from(c) {
            code if code <= limit => out.push(code as u8),
            _ if replace => out.push(b'?'),
            _ => return None,
        }
    }
    Some(())
}

/// `StringDecode.decode`. None khi byte sai và không được thay.
fn decode(input: &[u8], charset: Charset, replace: bool, out: &mut Vec<u8>) -> Option<()> {
    let mut buffer = [0; 4];
    match charset {
        Charset::Utf8 => {
            if !replace && std::str::from_utf8(input).is_err() {
                return None;
            }
            out.extend_from_slice(java_text(input).as_bytes());
        }
        Charset::Ascii | Charset::Latin1 => {
            for &b in input {
                let c = if b.is_ascii() || charset == Charset::Latin1 {
                    char::from(b)
                } else if replace {
                    char::REPLACEMENT_CHARACTER
                } else {
                    return None;
                };
                out.extend_from_slice(c.encode_utf8(&mut buffer).as_bytes());
            }
        }
    }
    Some(())
}

impl Kernel for Encoding {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let first = args
            .first()
            .ok_or_else(|| EngineError::internal("hàm thiếu đối số"))?;
        let rows = first.len();
        if matches!(self, Self::Bin) {
            let values = first.as_primitive::<Int64Type>();
            return strings(rows, nulls, |row, out| {
                out.extend_from_slice(format!("{:b}", values.value(row) as u64).as_bytes());
                Ok(true)
            });
        }
        let input = first.as_binary::<i32>();
        let boolean = |test: fn(&[u8]) -> bool| -> ArrayRef {
            let values = BooleanBuffer::collect_bool(rows, |row| test(input.value(row)));
            Arc::new(BooleanArray::new(values, None))
        };
        match *self {
            Self::IsValidUtf8 => return Ok(boolean(|s| std::str::from_utf8(s).is_ok())),
            Self::Luhn => return Ok(boolean(|s| is_luhn(&java_text(s)))),
            _ => {}
        }
        strings(rows, nulls, |row, out| {
            let value = input.value(row);
            match *self {
                Self::UrlEncode => url_encode(&java_text(value), out),
                Self::UrlDecode { fail } => {
                    if url_decode(&java_text(value), out).is_none() {
                        return if fail {
                            Err(KernelError::Row(row))
                        } else {
                            Ok(false)
                        };
                    }
                }
                Self::MakeValidUtf8 => {
                    out.extend_from_slice(String::from_utf8_lossy(value).as_bytes());
                }
                Self::ValidateUtf8 | Self::TryValidateUtf8 => {
                    if std::str::from_utf8(value).is_err() {
                        return match self {
                            Self::ValidateUtf8 => Err(KernelError::Row(row)),
                            _ => Ok(false),
                        };
                    }
                    out.extend_from_slice(value);
                }
                Self::Quote => {
                    out.push(b'\'');
                    out.extend_from_slice(java_text(value).replace('\'', "\\'").as_bytes());
                    out.push(b'\'');
                }
                Self::Base32 => base32(value, out),
                Self::Encode { charset, replace } => {
                    encode(value, charset, replace, out).ok_or(KernelError::Row(row))?;
                }
                Self::Decode { charset, replace } => {
                    decode(value, charset, replace, out).ok_or(KernelError::Row(row))?;
                }
                Self::IsValidUtf8 | Self::Luhn | Self::Bin => {
                    return Err(EngineError::internal("hàm không trả chuỗi").into())
                }
            }
            Ok(true)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decoded(text: &str) -> Option<String> {
        let mut out = Vec::new();
        url_decode(text, &mut out)?;
        String::from_utf8(out).ok()
    }

    #[test]
    fn ma_hoa_url_nhu_java() {
        let mut out = Vec::new();
        url_encode("https://spark.apache.org a~é", &mut out);
        assert_eq!(out, b"https%3A%2F%2Fspark.apache.org+a%7E%C3%A9");
        assert_eq!(decoded("a+b%20%C3%A9"), Some("a b é".to_string()));
        assert_eq!(decoded("%+1%-0"), Some("\u{1}\0".to_string()));
        assert_eq!(decoded("%C3+"), Some("\u{FFFD} ".to_string()));
        for bad in ["%", "a%2", "%zz", "%-1", "%41%"] {
            assert_eq!(decoded(bad), None, "{bad}");
        }
    }

    #[test]
    fn luhn_va_base32() {
        assert!(is_luhn("4111111111111111"));
        assert!(!is_luhn("4111111111111112"));
        assert!(!is_luhn(""));
        assert!(!is_luhn("41a1"));
        assert!(is_luhn("\u{FF11}\u{FF18}"));
        let encoded = |input: &[u8]| {
            let mut out = Vec::new();
            base32(input, &mut out);
            out
        };
        assert_eq!(encoded(b"foobar"), b"MZXW6YTBOI======");
        assert_eq!(encoded(b"f"), b"MY======");
        assert_eq!(encoded(b""), b"");
    }

    #[test]
    fn doi_bang_ma() {
        let mut out = Vec::new();
        assert!(encode("aé😀".as_bytes(), Charset::Ascii, true, &mut out).is_some());
        assert_eq!(out, b"a??");
        out.clear();
        assert!(encode("é".as_bytes(), Charset::Latin1, false, &mut out).is_some());
        assert_eq!(out, [0xE9]);
        out.clear();
        assert!(decode(b"a\xE9", Charset::Latin1, false, &mut out).is_some());
        assert_eq!(out, "aé".as_bytes());
        assert!(decode(b"\xE9", Charset::Utf8, false, &mut out).is_none());
        assert!(decode(b"\xE9", Charset::Ascii, false, &mut out).is_none());
        assert_eq!(Charset::parse(b"UTF-8"), Some(Charset::Utf8));
        assert_eq!(Charset::parse(b"utf8"), None);
    }
}
