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

//! `mask`, theo `Mask.transformInput` của Spark. Bảng loại ký tự do Java ở driver gửi sang.

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::DataType;

use super::encoding::strings;
use super::string_more::java_chars;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;
use crate::proto::EvalMode;

/// Các đoạn mã ký tự liền nhau, tăng dần, gồm cả hai đầu.
#[derive(Debug)]
struct Ranges(Vec<(u32, u32)>);

impl Ranges {
    /// Dạng `41-5a,c0-d6`, số cơ số 16.
    fn parse(text: &str) -> Option<Self> {
        text.split(',')
            .filter(|part| !part.is_empty())
            .map(|part| {
                let (low, high) = part.split_once('-')?;
                let low = u32::from_str_radix(low, 16).ok()?;
                Some((low, u32::from_str_radix(high, 16).ok()?))
            })
            .collect::<Option<Vec<_>>>()
            .map(Self)
    }

    fn contains(&self, c: char) -> bool {
        let code = u32::from(c);
        let after = self.0.partition_point(|&(low, _)| low <= code);
        after > 0 && code <= self.0[after - 1].1
    }
}

#[derive(Debug)]
struct MaskKernel {
    /// Chữ hoa, chữ thường, chữ số.
    classes: [Ranges; 3],
    /// Ký tự thay cho ba loại trên và loại còn lại, None là giữ nguyên.
    replacements: [Option<char>; 4],
}

impl MaskKernel {
    fn new(pattern: &str, unit: &str) -> Option<Self> {
        let mut tables = pattern.split(';').map(Ranges::parse);
        let classes = [tables.next()??, tables.next()??, tables.next()??];
        let mut codes = unit.split(',').map(|code| {
            let code: i64 = code.parse().ok()?;
            match u32::try_from(code) {
                Ok(code) => char::from_u32(code).map(Some),
                Err(_) => Some(None),
            }
        });
        let replacements = [
            codes.next()??,
            codes.next()??,
            codes.next()??,
            codes.next()??,
        ];
        Some(Self {
            classes,
            replacements,
        })
    }

    /// Ký tự không đổi giữ nguyên byte gốc, kể cả chuỗi byte sai UTF-8.
    fn mask(&self, input: &[u8], out: &mut Vec<u8>) {
        let mut buffer = [0; 4];
        for (c, unit) in java_chars(input) {
            let class = self.classes.iter().position(|ranges| ranges.contains(c));
            match self.replacements[class.unwrap_or(3)] {
                Some(new) => out.extend_from_slice(new.encode_utf8(&mut buffer).as_bytes()),
                None => out.extend_from_slice(unit),
            }
        }
    }
}

impl Kernel for MaskKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .and_then(|array| array.as_binary_opt::<i32>())
            .ok_or_else(|| EngineError::internal("mask thiếu đối số chuỗi"))?;
        strings(input.len(), nulls, |row, out| {
            self.mask(input.value(row), out);
            Ok(true)
        })
    }
}

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::Binary;

    let shape = matches!(
        (call.arg_types().as_slice(), &call.data_type),
        ([Binary], Binary)
    );
    if !shape || call.mode != EvalMode::Legacy {
        return Err(call.unsupported());
    }
    let kernel = MaskKernel::new(&call.pattern, &call.unit).ok_or_else(|| call.unsupported())?;
    Ok(call.null_intolerant(false, kernel))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TABLES: &str = "41-5a,c0-d6;61-7a,e0-f6;30-39,660-669";

    fn mask(unit: &str, input: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        MaskKernel::new(TABLES, unit).unwrap().mask(input, &mut out);
        out
    }

    // Theo Mask.transformInput với ký tự thay mặc định X, x, n
    #[test]
    fn thay_theo_loai_ky_tu() {
        assert_eq!(mask("88,120,110,-1", b"AbCD123-@$#"), b"XxXXnnn-@$#");
        assert_eq!(mask("81,113,100,111", b"AbCD123-@$#"), b"QqQQdddoooo");
        assert_eq!(
            mask("88,120,110,-1", "Àé٣ 中".as_bytes()),
            "Xxn 中".as_bytes()
        );
    }

    // Theo maskKeepingBytes: byte sai được giữ khi không thay loại còn lại
    #[test]
    fn byte_sai_duoc_giu_nguyen() {
        assert_eq!(mask("88,120,110,-1", b"a\xffB"), b"x\xffX");
        assert_eq!(mask("-1,-1,-1,42", b"a\xffB"), b"a*B");
    }
}
