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

//! `elt`, `conv` và `format_number` cho số nguyên và DECIMAL.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::datatypes::{DataType, Decimal128Type, Int16Type, Int32Type, Int64Type, Int8Type};

use super::encoding::strings;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::{evaluate_where, ExprRef, SparkExpr};
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

/// Số chữ số thập phân nhiều nhất mà `format_number` được nhận.
const MAX_PLACES: i32 = 340;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Decimal128, Int16, Int32, Int64, Int8};

    let ansi = match call.mode {
        EvalMode::Ansi => true,
        EvalMode::Legacy => false,
        _ => return Err(call.unsupported()),
    };
    let valid = match (call.function, call.arg_types().as_slice(), &call.data_type) {
        (Function::Elt, [Int32, Binary, rest @ ..], Binary) => rest.iter().all(|t| **t == Binary),
        (Function::Conv, [Binary, Int32, Int32], Binary) => true,
        (Function::FormatNumber, [first, Int32], Binary) => {
            !ansi && matches!(first, Int8 | Int16 | Int32 | Int64 | Decimal128(_, _))
        }
        _ => false,
    };
    if !valid {
        return Err(call.unsupported());
    }
    Ok(match call.function {
        Function::Elt => Arc::new(EltExpr {
            can_raise: ansi || call.args.iter().any(|arg| arg.can_raise()),
            id: call.id,
            args: call.args,
            ansi,
        }),
        Function::Conv => call.null_intolerant(ansi, ConvKernel { ansi }),
        _ => call.null_intolerant(false, FormatKernel),
    })
}

/// Chỉ tính đối số được chọn, như Spark.
#[derive(Debug)]
struct EltExpr {
    id: u32,
    args: Vec<ExprRef>,
    ansi: bool,
    can_raise: bool,
}

impl SparkExpr for EltExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Binary
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let rows = batch.num_rows();
        let (index, inputs) = self
            .args
            .split_first()
            .ok_or_else(|| EngineError::internal("ELT thiếu đối số"))?;
        let index = index.evaluate(batch)?;
        let positions = index.as_primitive::<Int32Type>();
        // Vị trí đối số được chọn, None khi chỉ số null hoặc ngoài phạm vi
        let chosen = |row: usize| {
            positions
                .is_valid(row)
                .then(|| usize::try_from(positions.value(row)).ok())
                .flatten()
                .filter(|i| (1..=inputs.len()).contains(i))
                .map(|i| i - 1)
        };
        // Dòng đầu tiên sai chỉ số: các dòng sau nó không được gây lỗi trước
        let invalid =
            (0..rows).find(|&row| self.ansi && positions.is_valid(row) && chosen(row).is_none());
        let end = invalid.unwrap_or(rows);
        let arrays = inputs
            .iter()
            .enumerate()
            .map(|(i, input)| {
                evaluate_where(input.as_ref(), batch, || {
                    BooleanBuffer::collect_bool(rows, |row| row < end && chosen(row) == Some(i))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if let Some(row) = invalid {
            let operands: Vec<&ArrayRef> = std::iter::once(&index).chain(&arrays).collect();
            return Err(EngineError::at_row(self.id, row, &operands));
        }
        let values: Vec<_> = arrays.iter().map(|a| a.as_binary::<i32>()).collect();
        strings(rows, None, |row, out| {
            Ok(match chosen(row).map(|i| values[i]) {
                Some(value) if value.is_valid(row) => {
                    out.extend_from_slice(value.value(row));
                    true
                }
                _ => false,
            })
        })
        .map_err(|error| error.unexpected("ELT"))
    }
}

#[derive(Debug, PartialEq)]
enum Converted {
    Value(Vec<u8>),
    Null,
    Overflow,
}

/// `NumberConverter.convert` trên chuỗi đã bỏ dấu cách hai đầu.
fn convert(number: &[u8], from: i32, to: i32, ansi: bool) -> Converted {
    let valid = |base: u32| (2..=36).contains(&base);
    let (Ok(from), radix) = (u32::try_from(from), to.unsigned_abs()) else {
        return Converted::Null;
    };
    if !valid(from) || !valid(radix) || number.is_empty() {
        return Converted::Null;
    }
    let mut negative = number[0] == b'-';
    let digits = &number[usize::from(negative)..];
    let base = i64::from(from);
    // Java so sánh có dấu với ngưỡng này
    let bound = ((-1 - base) as u64 / u64::from(from)) as i64;
    let mut value: i64 = 0;
    for &b in digits {
        let Some(digit) = char::from(b).to_digit(from).filter(|_| b.is_ascii()) else {
            break;
        };
        let digit = i64::from(digit);
        let overflow = value < 0
            || (value >= bound && (((-1 - digit) as u64 / u64::from(from)) as i64) < value);
        if overflow {
            if ansi {
                return Converted::Overflow;
            }
            value = -1;
            break;
        }
        value = value.wrapping_mul(base).wrapping_add(digit);
    }
    if negative && to > 0 {
        value = if value < 0 { -1 } else { -value };
    }
    if to < 0 && value < 0 {
        value = value.wrapping_neg();
        negative = true;
    }
    let mut rest = value as u64;
    let mut text = Vec::new();
    loop {
        let digit = (rest % u64::from(radix)) as u32;
        text.extend(char::from_digit(digit, radix).map(|c| c.to_ascii_uppercase() as u8));
        rest /= u64::from(radix);
        if rest == 0 {
            break;
        }
    }
    if negative && to < 0 {
        text.push(b'-');
    }
    text.reverse();
    Converted::Value(text)
}

#[derive(Debug)]
struct ConvKernel {
    ansi: bool,
}

impl Kernel for ConvKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args[0].as_binary::<i32>();
        let from = args[1].as_primitive::<Int32Type>();
        let to = args[2].as_primitive::<Int32Type>();
        strings(input.len(), nulls, |row, out| {
            let value = input.value(row);
            let start = value.iter().position(|&b| b != b' ').unwrap_or(value.len());
            let end = value
                .iter()
                .rposition(|&b| b != b' ')
                .map_or(start, |i| i + 1);
            match convert(
                &value[start..end],
                from.value(row),
                to.value(row),
                self.ansi,
            ) {
                Converted::Value(text) => {
                    out.extend_from_slice(&text);
                    Ok(true)
                }
                Converted::Null => Ok(false),
                Converted::Overflow => Err(KernelError::Row(row)),
            }
        })
    }
}

/// `DecimalFormat` mẫu `#,###,##0.000` với locale US, làm tròn HALF_EVEN.
fn format_decimal(unscaled: i128, scale: i32, places: usize, out: &mut Vec<u8>) {
    let mut digits = unscaled.unsigned_abs().to_string().into_bytes();
    // Số chữ số đứng sau dấu chấm trong `digits`
    let mut fraction = usize::try_from(scale).unwrap_or(0);
    if scale < 0 && unscaled != 0 {
        digits.resize(digits.len() + scale.unsigned_abs() as usize, b'0');
    }
    if digits.len() <= fraction {
        let zeros = fraction + 1 - digits.len();
        digits.splice(0..0, std::iter::repeat_n(b'0', zeros));
    }
    if fraction > places {
        let keep = digits.len() - (fraction - places);
        let dropped = &digits[keep..];
        let beyond_half = dropped[1..].iter().any(|&d| d != b'0');
        let above = dropped[0] > b'5' || (dropped[0] == b'5' && beyond_half);
        let tie = dropped[0] == b'5' && !beyond_half;
        let odd = (digits[keep - 1] - b'0') % 2 == 1;
        digits.truncate(keep);
        if above || (tie && odd) {
            let mut i = digits.len();
            loop {
                if i == 0 {
                    digits.insert(0, b'1');
                    break;
                }
                i -= 1;
                if digits[i] == b'9' {
                    digits[i] = b'0';
                } else {
                    digits[i] += 1;
                    break;
                }
            }
        }
        fraction = places;
    }
    let whole = digits.len() - fraction;
    // Java giữ dấu trừ cả khi làm tròn về 0
    if unscaled < 0 {
        out.push(b'-');
    }
    for (i, &digit) in digits[..whole].iter().enumerate() {
        if i > 0 && (whole - i).is_multiple_of(3) {
            out.push(b',');
        }
        out.push(digit);
    }
    if places > 0 {
        out.push(b'.');
        out.extend_from_slice(&digits[whole..]);
        out.resize(out.len() + places - fraction, b'0');
    }
}

#[derive(Debug)]
struct FormatKernel;

impl Kernel for FormatKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = &args[0];
        let places = args[1].as_primitive::<Int32Type>();
        let (scale, value): (i32, Box<dyn Fn(usize) -> i128 + '_>) = match input.data_type() {
            DataType::Int8 => {
                let values = input.as_primitive::<Int8Type>();
                (0, Box::new(move |row| values.value(row).into()))
            }
            DataType::Int16 => {
                let values = input.as_primitive::<Int16Type>();
                (0, Box::new(move |row| values.value(row).into()))
            }
            DataType::Int32 => {
                let values = input.as_primitive::<Int32Type>();
                (0, Box::new(move |row| values.value(row).into()))
            }
            DataType::Int64 => {
                let values = input.as_primitive::<Int64Type>();
                (0, Box::new(move |row| values.value(row).into()))
            }
            DataType::Decimal128(_, scale) => {
                let values = input.as_primitive::<Decimal128Type>();
                (i32::from(*scale), Box::new(move |row| values.value(row)))
            }
            other => {
                return Err(
                    EngineError::internal(format!("format_number không nhận {other}")).into(),
                )
            }
        };
        strings(input.len(), nulls, |row, out| {
            let places = places.value(row);
            if places < 0 {
                return Ok(false);
            }
            if places > MAX_PLACES {
                return Err(EngineError::internal("format_number quá nhiều chữ số").into());
            }
            format_decimal(value(row), scale, places as usize, out);
            Ok(true)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(value: &str) -> Converted {
        Converted::Value(value.as_bytes().to_vec())
    }

    #[test]
    fn doi_co_so_nhu_spark() {
        assert_eq!(convert(b"3", 10, 2, false), text("11"));
        assert_eq!(convert(b"-15", 10, -16, false), text("-F"));
        assert_eq!(convert(b"-15", 10, 16, false), text("FFFFFFFFFFFFFFF1"));
        assert_eq!(convert(b"big", 36, 16, false), text("3A48"));
        assert_eq!(convert(b"11abc", 10, 16, false), text("B"));
        assert_eq!(convert(b"-", 10, 16, false), text("0"));
        assert_eq!(
            convert(b"9223372036854775807", 36, 16, false),
            text("FFFFFFFFFFFFFFFF")
        );
        assert_eq!(
            convert(b"9223372036854775807", 36, 16, true),
            Converted::Overflow
        );
        assert_eq!(convert(b"1", 1, 16, false), Converted::Null);
        assert_eq!(convert(b"1", 10, i32::MIN, false), Converted::Null);
        assert_eq!(convert(b"", 10, 16, false), Converted::Null);
    }

    #[test]
    fn dinh_dang_so_nhu_decimal_format() {
        let format = |unscaled, scale, places| {
            let mut out = Vec::new();
            format_decimal(unscaled, scale, places, &mut out);
            String::from_utf8(out).unwrap()
        };
        assert_eq!(format(12_332_123_456, 6, 4), "12,332.1235");
        assert_eq!(format(1_234_567, 0, 2), "1,234,567.00");
        assert_eq!(format(25, 1, 0), "2");
        assert_eq!(format(35, 1, 0), "4");
        assert_eq!(format(-1, 3, 2), "-0.00");
        assert_eq!(format(999_995, 3, 2), "1,000.00");
        assert_eq!(format(0, -2, 0), "0");
        assert_eq!(format(12, -2, 0), "1,200");
    }
}
