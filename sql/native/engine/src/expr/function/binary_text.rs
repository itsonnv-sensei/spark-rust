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

//! Hàm trên BINARY theo `ByteArray` của Spark, đếm theo byte, và `jaro_winkler_similarity`.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder, Float64Array};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Int32Type};

use super::string::MAX_BYTES;
use super::string_more::java_chars;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Float64, Int32};

    let valid = matches!(
        (call.function, call.arg_types().as_slice(), &call.data_type),
        (Function::BinarySubstring, [Binary, Int32, Int32], Binary)
            | (
                Function::BinaryOverlay,
                [Binary, Binary, Int32, Int32],
                Binary
            )
            | (Function::BinaryReverse, [Binary], Binary)
            | (
                Function::BinaryLpad | Function::BinaryRpad,
                [Binary, Int32, Binary],
                Binary
            )
            | (Function::JaroWinkler, [Binary, Binary], Float64)
    );
    if !valid || !matches!(call.mode, EvalMode::Legacy | EvalMode::Ansi) {
        return Err(call.unsupported());
    }
    let kernel = BinaryKernel(call.function);
    Ok(call.null_intolerant(false, kernel))
}

/// Dựng mảng BINARY. `write` ghi giá trị của một dòng khác null vào vùng nhớ rỗng.
pub(super) fn binaries(
    rows: usize,
    nulls: Option<&NullBuffer>,
    mut write: impl FnMut(usize, &mut Vec<u8>) -> std::result::Result<(), KernelError>,
) -> std::result::Result<ArrayRef, KernelError> {
    let mut builder = BinaryBuilder::new();
    let mut value = Vec::new();
    for row in 0..rows {
        if nulls.is_some_and(|nulls| nulls.is_null(row)) {
            builder.append_null();
            continue;
        }
        value.clear();
        write(row, &mut value)?;
        // Builder của Arrow panic khi offset tràn nên phải kiểm tra trước.
        if (builder.values_slice().len() + value.len()) as u64 > MAX_BYTES {
            return Err(EngineError::BatchTooLarge.into());
        }
        builder.append_value(&value);
    }
    Ok(Arc::new(builder.finish()))
}

/// `ByteArray.subStringSQL`: vị trí đếm từ 1, số âm đếm từ cuối.
fn sub_bytes(bytes: &[u8], pos: i32, len: i32) -> &[u8] {
    let pos = if pos == i32::MIN && len == i32::MAX {
        i32::MIN + 1
    } else {
        pos
    };
    let size = bytes.len() as i64;
    let start = match pos {
        1.. => i64::from(pos) - 1,
        0 => 0,
        _ => size + i64::from(pos),
    };
    let end = (start + i64::from(len)).min(size);
    let start = start.max(0);
    if start >= end {
        return &[];
    }
    &bytes[start as usize..end as usize]
}

/// `Overlay.calculate` cho mảng byte.
fn overlay(input: &[u8], replace: &[u8], pos: i32, len: i32, out: &mut Vec<u8>) {
    let clamp = |v: i64| v.clamp(i32::MIN.into(), i32::MAX.into()) as i32;
    let length = if len >= 0 {
        i64::from(len)
    } else {
        replace.len() as i64
    };
    out.extend_from_slice(sub_bytes(input, 1, clamp(i64::from(pos) - 1)));
    out.extend_from_slice(replace);
    let tail = clamp(i64::from(pos) + length);
    out.extend_from_slice(sub_bytes(input, tail, i32::MAX));
}

/// `ByteArray.lpad` và `rpad`. Trả false khi một dòng dài quá giới hạn của mảng Arrow.
fn pad(bytes: &[u8], len: i32, pad: &[u8], left: bool, out: &mut Vec<u8>) -> bool {
    let Ok(len) = usize::try_from(len) else {
        return true;
    };
    let kept = &bytes[..len.min(bytes.len())];
    if pad.is_empty() {
        out.extend_from_slice(kept);
        return true;
    }
    if len as u64 > MAX_BYTES {
        return false;
    }
    let fill = pad.iter().copied().cycle().take(len - kept.len());
    if left {
        out.extend(fill);
        out.extend_from_slice(kept);
    } else {
        out.extend_from_slice(kept);
        out.extend(fill);
    }
    true
}

/// Chuỗi UTF-16 như `UTF8String.toString` của Java.
fn utf16(bytes: &[u8]) -> Vec<u16> {
    let mut units = Vec::with_capacity(bytes.len());
    let mut buffer = [0u16; 2];
    for (c, _) in java_chars(bytes) {
        units.extend_from_slice(c.encode_utf16(&mut buffer));
    }
    units
}

/// `ExpressionImplUtils.jaroWinklerSimilarity`, giữ đúng thứ tự phép tính số thực.
fn jaro_winkler(s1: &[u16], s2: &[u16]) -> f64 {
    let (len1, len2) = (s1.len(), s2.len());
    if len1 == 0 && len2 == 0 {
        return 1.0;
    }
    if len1 == 0 || len2 == 0 {
        return 0.0;
    }
    let window = (len1.max(len2) / 2).saturating_sub(1);
    let mut matched1 = vec![false; len1];
    let mut matched2 = vec![false; len2];
    let mut matches = 0usize;
    for i in 0..len1 {
        let start = i.saturating_sub(window);
        let end = (i + window + 1).min(len2);
        for j in start..end {
            if matched2[j] || s1[i] != s2[j] {
                continue;
            }
            matched1[i] = true;
            matched2[j] = true;
            matches += 1;
            break;
        }
    }
    if matches == 0 {
        return 0.0;
    }
    let mut others = s2
        .iter()
        .zip(&matched2)
        .filter(|(_, m)| **m)
        .map(|(c, _)| c);
    let transpositions = s1
        .iter()
        .zip(&matched1)
        .filter(|(_, m)| **m)
        .filter(|(c, _)| others.next() != Some(*c))
        .count();
    let m = matches as f64;
    let jaro = (m / len1 as f64 + m / len2 as f64 + (m - transpositions as f64 / 2.0) / m) / 3.0;
    let prefix = s1
        .iter()
        .zip(s2)
        .take(4)
        .take_while(|(a, b)| a == b)
        .count();
    jaro + prefix as f64 * 0.1 * (1.0 - jaro)
}

/// Các hàm trả null khi có đối số null. Số và kiểu đối số đã được `compile` kiểm tra.
#[derive(Debug)]
struct BinaryKernel(Function);

impl Kernel for BinaryKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let function = self.0;
        let Some(first) = args.first() else {
            return Err(EngineError::internal("hàm BINARY thiếu đối số").into());
        };
        let input = first.as_binary::<i32>();
        let rows = input.len();
        match function {
            Function::BinarySubstring => {
                let pos = args[1].as_primitive::<Int32Type>();
                let len = args[2].as_primitive::<Int32Type>();
                binaries(rows, nulls, |row, out| {
                    let part = sub_bytes(input.value(row), pos.value(row), len.value(row));
                    out.extend_from_slice(part);
                    Ok(())
                })
            }
            Function::BinaryOverlay => {
                let replace = args[1].as_binary::<i32>();
                let pos = args[2].as_primitive::<Int32Type>();
                let len = args[3].as_primitive::<Int32Type>();
                binaries(rows, nulls, |row, out| {
                    let (value, other) = (input.value(row), replace.value(row));
                    overlay(value, other, pos.value(row), len.value(row), out);
                    Ok(())
                })
            }
            Function::BinaryReverse => binaries(rows, nulls, |row, out| {
                out.extend(input.value(row).iter().rev());
                Ok(())
            }),
            Function::BinaryLpad | Function::BinaryRpad => {
                let len = args[1].as_primitive::<Int32Type>();
                let fill = args[2].as_binary::<i32>();
                let left = function == Function::BinaryLpad;
                binaries(rows, nulls, |row, out| {
                    if pad(input.value(row), len.value(row), fill.value(row), left, out) {
                        Ok(())
                    } else {
                        Err(EngineError::BatchTooLarge.into())
                    }
                })
            }
            Function::JaroWinkler => {
                let other = args[1].as_binary::<i32>();
                let values: Vec<f64> = (0..rows)
                    .map(|row| {
                        if nulls.is_some_and(|nulls| nulls.is_null(row)) {
                            return 0.0;
                        }
                        jaro_winkler(&utf16(input.value(row)), &utf16(other.value(row)))
                    })
                    .collect();
                Ok(Arc::new(Float64Array::from(values)))
            }
            other => Err(EngineError::internal(format!("{other:?} không có kernel BINARY")).into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Giá trị theo ví dụ trong stringExpressions.scala của Spark
    #[test]
    fn cat_thay_va_dem_byte() {
        assert_eq!(sub_bytes(b"Spark SQL", 5, i32::MAX), b"k SQL");
        assert_eq!(sub_bytes(b"Spark", -10, 7), b"Sp");
        assert_eq!(sub_bytes(b"Spark", i32::MIN, i32::MAX), b"Spark");

        let mut out = Vec::new();
        overlay(b"Spark SQL", b"tructured", 2, 4, &mut out);
        assert_eq!(out, b"Structured SQL");
        out.clear();
        overlay(b"Spark SQL", b"_", 6, -1, &mut out);
        assert_eq!(out, b"Spark_SQL");

        out.clear();
        assert!(pad(b"\xaa\xbb", 5, b"\x11\x22", true, &mut out));
        assert_eq!(out, b"\x11\x22\x11\xaa\xbb");
        out.clear();
        assert!(pad(b"\xaa\xbb", 5, b"\0", false, &mut out));
        assert_eq!(out, b"\xaa\xbb\0\0\0");
        out.clear();
        assert!(pad(b"ab", -1, b"x", false, &mut out));
        assert!(out.is_empty());
    }

    // Trường hợp biên theo jaroWinklerSimilarity trong ExpressionImplUtils.java
    #[test]
    fn jaro_winkler_bien() {
        assert_eq!(jaro_winkler(&utf16(b""), &utf16(b"")), 1.0);
        assert_eq!(jaro_winkler(&utf16(b"a"), &utf16(b"")), 0.0);
        assert_eq!(jaro_winkler(&utf16(b"ABC"), &utf16(b"XYZ")), 0.0);
        let close = jaro_winkler(&utf16(b"MARTHA"), &utf16(b"MARHTA"));
        assert!((close - 0.9611111111111111).abs() < 1e-12);
    }
}
