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

//! `regexp_instr`, `regexp_extract_all` và `format_string` với mẫu hằng.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayBuilder, ArrayRef, AsArray, BinaryBuilder, Int32Array, ListArray, RecordBatch,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, FieldRef, Int16Type, Int32Type, Int64Type, Int8Type};

use super::encoding::{java_text, strings};
use super::regex::Splitter;
use super::string::{too_long, MAX_BYTES};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::{ExprRef, SparkExpr};
use crate::proto::literal::Value;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

/// Độ rộng lớn nhất JVM gửi sang.
const MAX_WIDTH: usize = 1000;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Int32, List};

    if call.mode != EvalMode::Legacy {
        return Err(call.unsupported());
    }
    let valid = match (call.function, call.arg_types().as_slice(), &call.data_type) {
        (Function::RegexpInstr, [Binary, Binary, Int32], Int32) => true,
        (Function::RegexpExtractAll, [Binary, Binary, Int32], List(field)) => {
            field.data_type() == &Binary
        }
        (Function::FormatString, [Binary, ..], Binary) => true,
        _ => false,
    };
    if !valid {
        return Err(call.unsupported());
    }

    match call.function {
        Function::RegexpInstr => {
            let kernel = PositionKernel(Splitter::new(&call.pattern)?);
            Ok(call.null_intolerant(false, kernel))
        }
        Function::RegexpExtractAll => {
            let field = match &call.data_type {
                List(field) => Arc::clone(field),
                _ => return Err(call.unsupported()),
            };
            let group = match call
                .constants
                .get(2)
                .and_then(|c| c.as_ref()?.value.as_ref())
            {
                Some(Value::Integral(index)) => {
                    usize::try_from(*index).map_err(EngineError::internal)?
                }
                _ => return Err(call.unsupported()),
            };
            let kernel = ExtractAllKernel {
                splitter: Splitter::new(&call.pattern)?,
                group,
                field,
            };
            Ok(call.null_intolerant(false, kernel))
        }
        _ => {
            let parts = match call
                .constants
                .first()
                .and_then(|c| c.as_ref()?.value.as_ref())
            {
                Some(Value::Bytes(pattern)) => parse_format(pattern),
                _ => None,
            };
            let parts = parts.ok_or_else(|| call.unsupported())?;
            let specs = parts.iter().filter(|p| matches!(p, Part::Spec(_))).count();
            if specs >= call.args.len() {
                return Err(call.unsupported());
            }
            Ok(Arc::new(FormatExpr {
                can_raise: call.args.iter().any(|arg| arg.can_raise()),
                args: call.args,
                parts,
            }))
        }
    }
}

fn is_null(nulls: Option<&NullBuffer>, row: usize) -> bool {
    nulls.is_some_and(|nulls| nulls.is_null(row))
}

#[derive(Debug)]
struct PositionKernel(Splitter);

impl Kernel for PositionKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .and_then(|array| array.as_binary_opt::<i32>())
            .ok_or_else(|| EngineError::internal("regexp_instr thiếu đối số chuỗi"))?;
        let mut locs = self.0.locations();
        let mut positions = Vec::with_capacity(input.len());
        for row in 0..input.len() {
            positions.push(if is_null(nulls, row) {
                0
            } else {
                self.0.first_position(&mut locs, input.value(row))?
            });
        }
        Ok(Arc::new(Int32Array::from(positions)))
    }
}

#[derive(Debug)]
struct ExtractAllKernel {
    splitter: Splitter,
    group: usize,
    field: FieldRef,
}

impl Kernel for ExtractAllKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .and_then(|array| array.as_binary_opt::<i32>())
            .ok_or_else(|| EngineError::internal("regexp_extract_all thiếu đối số chuỗi"))?;
        let rows = input.len();
        let mut locs = self.splitter.locations();
        let mut values = BinaryBuilder::new();
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0i32);
        for row in 0..rows {
            if !is_null(nulls, row) {
                let mut overflow = false;
                self.splitter
                    .each_group(&mut locs, input.value(row), self.group, |part| {
                        // Builder của Arrow panic khi offset tràn nên phải kiểm tra trước
                        overflow = overflow
                            || (values.values_slice().len() + part.len()) as u64 > MAX_BYTES
                            || values.len() >= i32::MAX as usize;
                        if !overflow {
                            values.append_value(part);
                        }
                        Ok(())
                    })?;
                if overflow {
                    return Err(too_long());
                }
            }
            offsets.push(i32::try_from(values.len()).map_err(EngineError::internal)?);
        }
        let list = ListArray::try_new(
            Arc::clone(&self.field),
            OffsetBuffer::new(offsets.into()),
            Arc::new(values.finish()),
            nulls.cloned(),
        )?;
        Ok(Arc::new(list))
    }
}

/// Phép đổi của `java.util.Formatter` mà engine nhận.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Conversion {
    Text,
    Decimal,
    Hex,
    UpperHex,
    Octal,
    Boolean,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Spec {
    conversion: Conversion,
    width: usize,
    left: bool,
    zero: bool,
    group: bool,
    plus: bool,
}

#[derive(Debug, PartialEq)]
enum Part {
    Text(Vec<u8>),
    Spec(Spec),
}

/// Tách mẫu, None khi có chỉ định ngoài danh sách.
fn parse_format(pattern: &[u8]) -> Option<Vec<Part>> {
    let mut parts = Vec::new();
    let mut text = Vec::new();
    let mut bytes = pattern.iter().copied().peekable();
    while let Some(byte) = bytes.next() {
        if byte != b'%' {
            text.push(byte);
            continue;
        }
        if bytes.next_if_eq(&b'%').is_some() {
            text.push(b'%');
            continue;
        }
        let mut spec = Spec {
            conversion: Conversion::Text,
            width: 0,
            left: false,
            zero: false,
            group: false,
            plus: false,
        };
        while let Some(flag) = bytes.next_if(|b| matches!(b, b'-' | b'0' | b',' | b'+')) {
            let slot = match flag {
                b'-' => &mut spec.left,
                b'0' => &mut spec.zero,
                b',' => &mut spec.group,
                _ => &mut spec.plus,
            };
            // Cờ lặp lại thì Java báo lỗi
            if std::mem::replace(slot, true) {
                return None;
            }
        }
        while let Some(digit) = bytes.next_if(u8::is_ascii_digit) {
            spec.width = spec.width * 10 + usize::from(digit - b'0');
            if spec.width > MAX_WIDTH {
                return None;
            }
        }
        spec.conversion = match bytes.next()? {
            b's' => Conversion::Text,
            b'd' => Conversion::Decimal,
            b'x' => Conversion::Hex,
            b'X' => Conversion::UpperHex,
            b'o' => Conversion::Octal,
            b'b' => Conversion::Boolean,
            _ => return None,
        };
        let decimal = spec.conversion == Conversion::Decimal;
        let radix = matches!(
            spec.conversion,
            Conversion::Hex | Conversion::UpperHex | Conversion::Octal
        );
        if ((spec.left || spec.zero) && spec.width == 0)
            || (spec.left && spec.zero)
            || (spec.zero && !decimal && !radix)
            || ((spec.group || spec.plus) && !decimal)
        {
            return None;
        }
        if !text.is_empty() {
            parts.push(Part::Text(std::mem::take(&mut text)));
        }
        parts.push(Part::Spec(spec));
    }
    if !text.is_empty() {
        parts.push(Part::Text(text));
    }
    Some(parts)
}

/// Giá trị một đối số ở một dòng, theo kiểu Java mà Formatter nhận.
#[derive(Debug, Clone, Copy)]
enum Argument<'a> {
    Null,
    Text(&'a [u8]),
    Boolean(bool),
    /// `bits` là độ rộng của kiểu, dùng khi in số âm theo cơ số 8 và 16.
    Integer {
        value: i64,
        bits: u32,
    },
}

fn argument(array: &ArrayRef, row: usize) -> Option<Argument<'_>> {
    if array.is_null(row) {
        return Some(Argument::Null);
    }
    let (value, bits) = match array.data_type() {
        DataType::Binary => return Some(Argument::Text(array.as_binary::<i32>().value(row))),
        DataType::Boolean => return Some(Argument::Boolean(array.as_boolean().value(row))),
        DataType::Int8 => (array.as_primitive::<Int8Type>().value(row).into(), 8),
        DataType::Int16 => (array.as_primitive::<Int16Type>().value(row).into(), 16),
        DataType::Int32 => (array.as_primitive::<Int32Type>().value(row).into(), 32),
        DataType::Int64 => (array.as_primitive::<Int64Type>().value(row), 64),
        _ => return None,
    };
    Some(Argument::Integer { value, bits })
}

/// Thêm `count` byte `byte`.
fn fill(out: &mut Vec<u8>, byte: u8, count: usize) {
    out.resize(out.len() + count, byte);
}

/// Chèn dấu cách cho đủ độ rộng. Java đếm độ rộng theo `char` UTF-16.
fn justify(out: &mut Vec<u8>, body: &str, spec: Spec) {
    let length = body.encode_utf16().count();
    let pad = spec.width.saturating_sub(length);
    if spec.left {
        out.extend_from_slice(body.as_bytes());
        fill(out, b' ', pad);
    } else {
        fill(out, b' ', pad);
        out.extend_from_slice(body.as_bytes());
    }
}

/// Số nguyên hệ 10 với dấu, dấu phẩy nhóm và số 0 đệm theo Locale.US.
fn decimal(value: i64, spec: Spec) -> String {
    let digits = value.unsigned_abs().to_string();
    let sign = if value < 0 {
        "-"
    } else if spec.plus {
        "+"
    } else {
        ""
    };
    let mut grouped = String::with_capacity(digits.len() * 2);
    for (index, digit) in digits.chars().enumerate() {
        if spec.group && index > 0 && (digits.len() - index).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    let zeros = if spec.zero {
        spec.width.saturating_sub(sign.len() + grouped.len())
    } else {
        0
    };
    format!("{sign}{}{grouped}", "0".repeat(zeros))
}

/// Cơ số 8 và 16. Số âm được cộng 2 mũ độ rộng của kiểu.
fn radix(value: i64, bits: u32, spec: Spec) -> String {
    let raw = (value as u64) & (u64::MAX >> (64 - bits));
    let digits = match spec.conversion {
        Conversion::Octal => format!("{raw:o}"),
        Conversion::UpperHex => format!("{raw:X}"),
        _ => format!("{raw:x}"),
    };
    let zeros = if spec.zero {
        spec.width.saturating_sub(digits.len())
    } else {
        0
    };
    format!("{}{digits}", "0".repeat(zeros))
}

/// Ghi một chỉ định. None khi kiểu đối số không hợp với phép đổi.
fn format_one(out: &mut Vec<u8>, spec: Spec, argument: Argument<'_>) -> Option<()> {
    match (spec.conversion, argument) {
        (Conversion::Boolean, Argument::Null) => justify(out, "false", spec),
        (Conversion::Boolean, Argument::Boolean(value)) => {
            justify(out, if value { "true" } else { "false" }, spec)
        }
        (Conversion::Boolean, _) => justify(out, "true", spec),
        (Conversion::UpperHex, Argument::Null) => justify(out, "NULL", spec),
        (_, Argument::Null) => justify(out, "null", spec),
        (Conversion::Text, Argument::Text(value)) => justify(out, &java_text(value), spec),
        (Conversion::Text, Argument::Boolean(value)) => {
            justify(out, if value { "true" } else { "false" }, spec)
        }
        (Conversion::Text, Argument::Integer { value, .. }) => {
            justify(out, &value.to_string(), spec)
        }
        (Conversion::Decimal, Argument::Integer { value, .. }) => {
            justify(out, &decimal(value, spec), spec)
        }
        (
            Conversion::Hex | Conversion::UpperHex | Conversion::Octal,
            Argument::Integer { value, bits },
        ) => justify(out, &radix(value, bits, spec), spec),
        _ => return None,
    }
    Some(())
}

/// Đối số null được in thành chữ nên kết quả không bao giờ null.
#[derive(Debug)]
struct FormatExpr {
    /// Đối số đầu là mẫu.
    args: Vec<ExprRef>,
    parts: Vec<Part>,
    can_raise: bool,
}

impl SparkExpr for FormatExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Binary
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let values = self
            .args
            .iter()
            .skip(1)
            .map(|arg| arg.evaluate(batch))
            .collect::<Result<Vec<_>>>()?;
        strings(batch.num_rows(), None, |row, out| {
            let mut next = values.iter();
            for part in &self.parts {
                match part {
                    // Mẫu đã được JVM kiểm tra là UTF-8 hợp lệ
                    Part::Text(text) => out.extend_from_slice(text),
                    Part::Spec(spec) => {
                        next.next()
                            .and_then(|array| argument(array, row))
                            .and_then(|value| format_one(out, *spec, value))
                            .ok_or_else(|| {
                                EngineError::internal("format_string nhận sai kiểu đối số")
                            })?;
                    }
                }
                if out.len() as u64 > MAX_BYTES {
                    return Err(too_long());
                }
            }
            Ok(true)
        })
        .map_err(|error| error.unexpected("format_string"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(pattern: &str, values: &[Argument<'_>]) -> Option<String> {
        let mut out = Vec::new();
        let mut next = values.iter();
        for part in parse_format(pattern.as_bytes())? {
            match part {
                Part::Text(text) => out.extend_from_slice(&text),
                Part::Spec(spec) => format_one(&mut out, spec, *next.next()?)?,
            }
        }
        String::from_utf8(out).ok()
    }

    fn int(value: i64) -> Argument<'static> {
        Argument::Integer { value, bits: 32 }
    }

    // Ví dụ của FormatString trong stringExpressions.scala
    #[test]
    fn vi_du_cua_spark() {
        let result = run("Hello World %d %s", &[int(100), Argument::Text(b"days")]);
        assert_eq!(result.as_deref(), Some("Hello World 100 days"));
    }

    // Quy tắc cờ và độ rộng theo Javadoc của java.util.Formatter
    #[test]
    fn co_va_do_rong() {
        assert_eq!(run("%,d", &[int(-1234567)]).as_deref(), Some("-1,234,567"));
        assert_eq!(run("%+08d", &[int(42)]).as_deref(), Some("+0000042"));
        assert_eq!(run("%0,8d", &[int(-1234)]).as_deref(), Some("-001,234"));
        assert_eq!(
            run("[%-5s]", &[Argument::Text(b"ab")]).as_deref(),
            Some("[ab   ]")
        );
        assert_eq!(run("%x", &[int(-1)]).as_deref(), Some("ffffffff"));
        let byte = Argument::Integer { value: -1, bits: 8 };
        assert_eq!(run("%o", &[byte]).as_deref(), Some("377"));
        assert_eq!(
            run("%X|%d", &[Argument::Null, Argument::Null]).as_deref(),
            Some("NULL|null")
        );
        assert_eq!(
            run("%b %b", &[Argument::Null, int(0)]).as_deref(),
            Some("false true")
        );
        assert_eq!(run("100%%", &[]).as_deref(), Some("100%"));
    }

    #[test]
    fn chi_dinh_ngoai_danh_sach() {
        for pattern in [
            "%.2f", "%1$s", "%-d", "%-05d", "%05s", "%+x", "%n", "%", "%--5s",
        ] {
            assert!(parse_format(pattern.as_bytes()).is_none(), "{pattern}");
        }
    }
}
