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

//! parseJson của VariantBuilder.java, đọc JSON theo cấu hình mặc định của Jackson.

// Không dùng bộ đọc của get_json_object vì bộ đó nhận nháy đơn và ký tự điều khiển

use super::build::{OwnedVariant, VariantBuilder};
use super::format::{digit_count, MAX_DECIMAL16_PRECISION};
use super::{check_depth, utf8, VariantError, VariantResult};

/// Các giới hạn mặc định của Jackson, vượt thì để Spark.
const MAX_NUMBER_LENGTH: usize = 1000;
const MAX_NAME_LENGTH: usize = 50_000;
const MAX_STRING_LENGTH: usize = 20_000_000;

/// Chỉ đọc giá trị JSON đầu tiên, phần sau bị bỏ qua như Spark.
pub(crate) fn parse_json(text: &[u8], allow_duplicate_keys: bool) -> VariantResult<OwnedVariant> {
    let text = utf8(text)?;
    // Chưa chắc Jackson xử lý BOM của chuỗi Java thế nào
    if text.starts_with('\u{FEFF}') {
        return Err(VariantError::NeedsSpark);
    }
    let mut reader = Reader {
        input: text.as_bytes(),
        pos: 0,
        builder: VariantBuilder::new(allow_duplicate_keys),
    };
    reader.skip_space();
    reader.value(0)?;
    reader.builder.result()
}

struct Reader<'a> {
    input: &'a [u8],
    pos: usize,
    builder: VariantBuilder,
}

impl Reader<'_> {
    fn peek(&self) -> Option<u8> {
        self.input.get(self.pos).copied()
    }

    fn bump(&mut self) -> VariantResult<u8> {
        let byte = self.peek().ok_or(VariantError::InvalidJson)?;
        self.pos += 1;
        Ok(byte)
    }

    fn eat(&mut self, byte: u8) -> bool {
        let found = self.peek() == Some(byte);
        self.pos += usize::from(found);
        found
    }

    fn expect(&mut self, byte: u8) -> VariantResult<()> {
        if !self.eat(byte) {
            return Err(VariantError::InvalidJson);
        }
        Ok(())
    }

    fn skip_space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.pos += 1;
        }
    }

    /// Đọc một giá trị, depth là số container đang bao ngoài.
    fn value(&mut self, depth: usize) -> VariantResult<()> {
        match self.peek().ok_or(VariantError::InvalidJson)? {
            b'{' => self.object(depth + 1),
            b'[' => self.array(depth + 1),
            b'"' => {
                let text = self.string()?;
                self.builder.append_string(&text)
            }
            b'-' | b'0'..=b'9' => self.number(depth == 0),
            b't' => {
                self.word("true")?;
                self.builder.append_boolean(true)
            }
            b'f' => {
                self.word("false")?;
                self.builder.append_boolean(false)
            }
            b'n' => {
                self.word("null")?;
                self.builder.append_null()
            }
            _ => Err(VariantError::InvalidJson),
        }
    }

    fn object(&mut self, depth: usize) -> VariantResult<()> {
        check_depth(depth)?;
        self.pos += 1;
        let start = self.builder.write_pos();
        let mut fields = Vec::new();
        self.skip_space();
        if !self.eat(b'}') {
            loop {
                if self.peek() != Some(b'"') {
                    return Err(VariantError::InvalidJson);
                }
                let key = self.string()?;
                if key.len() > MAX_NAME_LENGTH {
                    return Err(VariantError::NeedsSpark);
                }
                self.skip_space();
                self.expect(b':')?;
                self.skip_space();
                self.builder.add_field(&mut fields, start, &key);
                self.value(depth)?;
                self.skip_space();
                if self.eat(b'}') {
                    break;
                }
                self.expect(b',')?;
                self.skip_space();
            }
        }
        self.builder.finish_writing_object(start, &mut fields)
    }

    fn array(&mut self, depth: usize) -> VariantResult<()> {
        check_depth(depth)?;
        self.pos += 1;
        let start = self.builder.write_pos();
        let mut offsets = Vec::new();
        self.skip_space();
        if !self.eat(b']') {
            loop {
                offsets.push(self.builder.write_pos() - start);
                self.value(depth)?;
                self.skip_space();
                if self.eat(b']') {
                    break;
                }
                self.expect(b',')?;
                self.skip_space();
            }
        }
        self.builder.finish_writing_array(start, &offsets)
    }

    fn hex4(&mut self) -> VariantResult<u32> {
        let mut code = 0;
        for _ in 0..4 {
            let digit = char::from(self.bump()?)
                .to_digit(16)
                .ok_or(VariantError::InvalidJson)?;
            code = code * 16 + digit;
        }
        Ok(code)
    }

    /// Ký tự của chuỗi thoát u, surrogate lẻ thì để Spark vì còn tuỳ cấu hình.
    fn unicode(&mut self) -> VariantResult<char> {
        let mut code = self.hex4()?;
        if (0xD800..0xDC00).contains(&code) {
            if !(self.eat(b'\\') && self.eat(b'u')) {
                return Err(VariantError::NeedsSpark);
            }
            let low = self.hex4()?;
            if !(0xDC00..0xE000).contains(&low) {
                return Err(VariantError::NeedsSpark);
            }
            code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
        }
        char::from_u32(code).ok_or(VariantError::NeedsSpark)
    }

    /// Chuỗi nháy kép, con trỏ đang ở dấu nháy mở.
    fn string(&mut self) -> VariantResult<String> {
        self.pos += 1;
        let mut out = Vec::new();
        loop {
            let byte = self.bump()?;
            match byte {
                b'"' => break,
                0..=0x1F => return Err(VariantError::InvalidJson),
                b'\\' => {
                    let decoded = match self.bump()? {
                        b'b' => '\u{8}',
                        b't' => '\t',
                        b'n' => '\n',
                        b'f' => '\u{C}',
                        b'r' => '\r',
                        b'"' => '"',
                        b'/' => '/',
                        b'\\' => '\\',
                        b'u' => self.unicode()?,
                        _ => return Err(VariantError::InvalidJson),
                    };
                    out.extend_from_slice(decoded.encode_utf8(&mut [0; 4]).as_bytes());
                }
                _ => out.push(byte),
            }
            if out.len() > MAX_STRING_LENGTH {
                return Err(VariantError::NeedsSpark);
            }
        }
        String::from_utf8(out).map_err(|_| VariantError::NeedsSpark)
    }

    /// Từ khoá không được dính liền ký tự định danh của Java.
    fn word(&mut self, word: &str) -> VariantResult<()> {
        for expected in word.bytes() {
            self.expect(expected)?;
        }
        match self.peek() {
            Some(b'0'..=b'9' | b'a'..=b'z' | b'A'..=b'Z' | b'_' | 0x7F) => {
                Err(VariantError::InvalidJson)
            }
            Some(0x80..) => Err(VariantError::NeedsSpark),
            _ => Ok(()),
        }
    }

    fn digits(&mut self) -> VariantResult<usize> {
        let start = self.pos;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
        match self.pos - start {
            0 => Err(VariantError::InvalidJson),
            count => Ok(count),
        }
    }

    fn number(&mut self, root: bool) -> VariantResult<()> {
        let start = self.pos;
        self.eat(b'-');
        let leading_zero = self.peek() == Some(b'0');
        if self.digits()? > 1 && leading_zero {
            return Err(VariantError::InvalidJson);
        }
        let mut integer = true;
        if self.eat(b'.') {
            self.digits()?;
            integer = false;
        }
        let mut exponent = false;
        if self.eat(b'e') || self.eat(b'E') {
            if !self.eat(b'+') {
                self.eat(b'-');
            }
            self.digits()?;
            integer = false;
            exponent = true;
        }
        // Số ở gốc phải được theo sau bởi khoảng trắng hoặc hết chuỗi
        if root && !matches!(self.peek(), None | Some(b' ' | b'\t' | b'\n' | b'\r')) {
            return Err(VariantError::InvalidJson);
        }
        let text = utf8(&self.input[start..self.pos])?;
        if text.len() > MAX_NUMBER_LENGTH {
            return Err(VariantError::NeedsSpark);
        }
        if integer {
            if let Ok(value) = text.parse::<i64>() {
                return self.builder.append_long(value);
            }
        }
        if !exponent {
            if let Some((unscaled, scale)) = exact_decimal(text) {
                return self.builder.append_decimal(unscaled, scale);
            }
        }
        let value: f64 = text.parse().map_err(|_| VariantError::NeedsSpark)?;
        self.builder.append_double(value)
    }
}

/// tryParseDecimal: chỉ nhận khi cả scale và độ chính xác không quá 38.
fn exact_decimal(text: &str) -> Option<(i128, u8)> {
    let max = MAX_DECIMAL16_PRECISION as usize;
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let scale = u8::try_from(fraction.len()).ok()?;
    if fraction.len() > max {
        return None;
    }
    let mut unscaled = 0_i128;
    for byte in whole.bytes().chain(fraction.bytes()) {
        if byte.is_ascii_digit() {
            unscaled = unscaled
                .checked_mul(10)?
                .checked_add(i128::from(byte - b'0'))?;
        }
    }
    if digit_count(unscaled) > MAX_DECIMAL16_PRECISION {
        return None;
    }
    let sign = if text.starts_with('-') { -1 } else { 1 };
    Some((unscaled * sign, scale))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::variant::format::*;
    use crate::expr::TimeZone;

    fn json(text: &str) -> VariantResult<String> {
        let parsed = parse_json(text.as_bytes(), false)?;
        parsed.as_variant()?.to_json(&TimeZone::utc())
    }

    fn kind(text: &str) -> u8 {
        parse_json(text.as_bytes(), false).unwrap().value[0] >> BASIC_TYPE_BITS
    }

    /// Chọn kiểu theo buildJson và các test variant_get cast của VariantExpressionSuite.
    #[test]
    fn chon_kieu_so() {
        assert_eq!(kind("127"), INT1);
        assert_eq!(kind("-32768"), INT2);
        assert_eq!(kind("2147483647"), INT4);
        assert_eq!(kind("2147483648"), INT8);
        assert_eq!(kind("1.0"), DECIMAL4);
        assert_eq!(kind("9223372036854775808"), DECIMAL16);
        assert_eq!(kind("1E0"), DOUBLE);
        assert_eq!(kind("9999999999999999999.9999999999999999999"), DECIMAL16);
        assert_eq!(kind("9999999999999999999.99999999999999999999"), DOUBLE);
        assert_eq!(json("-1.00").as_deref(), Ok("-1"));
        assert_eq!(json("1.10").as_deref(), Ok("1.1"));
        assert_eq!(json("-0E0").as_deref(), Ok("-0.0"));
    }

    /// Object lấy từ test variant_get path extraction.
    #[test]
    fn object_sap_khoa() {
        let text = r#"{"weight":8, "type":"apple", "x":[true, false, null]}"#;
        let wanted = r#"{"type":"apple","weight":8,"x":[true,false,null]}"#;
        assert_eq!(json(text).as_deref(), Ok(wanted));
        assert_eq!(json(r#""\ud83d\ude00\n""#).as_deref(), Ok("\"😀\\n\""));
    }

    #[test]
    fn loi_cu_phap() {
        for text in [
            "",
            "{",
            "[1,]",
            r#"{"a":1,}"#,
            "01",
            "1.",
            "+1",
            "NaN",
            "'a'",
            "12a",
            "truex",
            "\"a\tb\"",
        ] {
            assert_eq!(json(text), Err(VariantError::InvalidJson), "{text:?}");
        }
        assert_eq!(json(r#"{"a":1} x"#).as_deref(), Ok(r#"{"a":1}"#));
        assert_eq!(json("true,").as_deref(), Ok("true"));
        assert_eq!(json(r#""\ud800""#), Err(VariantError::NeedsSpark));
        assert_eq!(json(&"[".repeat(2000)), Err(VariantError::NeedsSpark));
        assert_eq!(json(r#"{"a":1,"a":2}"#), Err(VariantError::DuplicateKey));
    }
}
