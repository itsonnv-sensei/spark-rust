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

//! `normalize` của Spark. Chỉ nhận ký tự đã gán từ lâu để ICU4X và ICU4J cho cùng kết quả.

use std::borrow::Cow;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::DataType;
use icu_normalizer::{ComposingNormalizerBorrowed, DecomposingNormalizerBorrowed};

use super::encoding::strings;
use super::{Call, Kernel, KernelError};
use crate::error::Result;
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

/// Các khoảng mã đã gán từ Unicode 15 trở về trước, xếp tăng dần.
/// Chính sách ổn định của Unicode giữ nguyên kết quả chuẩn hoá của chúng ở bản sau.
const STABLE: &[(u32, u32)] = &[
    (0x0000, 0x0377),
    (0x037A, 0x037F),
    (0x0384, 0x038A),
    (0x038C, 0x038C),
    (0x038E, 0x03A1),
    (0x03A3, 0x052F),
    (0x0600, 0x06FF),
    (0x0900, 0x097F),
    (0x0E01, 0x0E3A),
    (0x0E3F, 0x0E5B),
    (0x1100, 0x11FF),
    (0x1D00, 0x1EFF),
    (0x2000, 0x2064),
    (0x2066, 0x2071),
    (0x2074, 0x208E),
    (0x2090, 0x209C),
    (0x20A0, 0x20C0),
    (0x20D0, 0x20F0),
    (0x2100, 0x218B),
    (0x2190, 0x23FF),
    (0x2460, 0x27BF),
    (0x3000, 0x303F),
    (0x3041, 0x3096),
    (0x3099, 0x30FF),
    (0x3131, 0x318E),
    (0x3200, 0x321E),
    (0x3220, 0x33FF),
    (0x4E00, 0x9FFF),
    (0xAC00, 0xD7A3),
    (0xF900, 0xFA6D),
    (0xFA70, 0xFAD9),
    (0xFB00, 0xFB06),
    (0xFE00, 0xFE0F),
    (0xFF01, 0xFFBE),
    (0xFFE0, 0xFFE6),
    (0x1F300, 0x1F64F),
];

fn stable(c: char) -> bool {
    let code = u32::from(c);
    let next = STABLE.partition_point(|&(_, end)| end < code);
    STABLE.get(next).is_some_and(|&(start, _)| start <= code)
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Form {
    Nfc,
    Nfd,
    Nfkc,
    Nfkd,
}

impl Form {
    /// Spark đổi tên dạng sang chữ hoa rồi so, không nhận khoảng trắng thừa.
    fn parse(name: &[u8]) -> Option<Self> {
        [
            ("nfc", Self::Nfc),
            ("nfd", Self::Nfd),
            ("nfkc", Self::Nfkc),
            ("nfkd", Self::Nfkd),
        ]
        .into_iter()
        .find_map(|(known, form)| name.eq_ignore_ascii_case(known.as_bytes()).then_some(form))
    }

    fn apply(self, text: &str) -> Cow<'_, str> {
        match self {
            Self::Nfc => ComposingNormalizerBorrowed::new_nfc().normalize(text),
            Self::Nfd => DecomposingNormalizerBorrowed::new_nfd().normalize(text),
            Self::Nfkc => ComposingNormalizerBorrowed::new_nfkc().normalize(text),
            Self::Nfkd => DecomposingNormalizerBorrowed::new_nfkd().normalize(text),
        }
    }
}

#[derive(Debug)]
struct Normalize;

impl Kernel for Normalize {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let inputs = args[0].as_binary::<i32>();
        let forms = args[1].as_binary::<i32>();
        strings(inputs.len(), nulls, |row, out| {
            // Tên dạng sai, byte hỏng hay ký tự ngoài bảng thì để Spark tính và báo lỗi
            let form = Form::parse(forms.value(row)).ok_or(KernelError::Host)?;
            let text = std::str::from_utf8(inputs.value(row)).map_err(|_| KernelError::Host)?;
            if !text.chars().all(stable) {
                return Err(KernelError::Host);
            }
            out.extend_from_slice(form.apply(text).as_bytes());
            Ok(true)
        })
    }
}

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::Binary;

    let supported = matches!(
        (call.function, call.arg_types().as_slice(), &call.data_type),
        (Function::Normalize, [Binary, Binary], Binary)
    );
    if !supported || call.mode != EvalMode::Legacy {
        return Err(call.unsupported());
    }
    Ok(call.null_intolerant(true, Normalize))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::BinaryArray;

    use super::*;

    fn run(text: &[u8], form: &str) -> std::result::Result<Vec<u8>, KernelError> {
        let args: Vec<ArrayRef> = vec![
            Arc::new(BinaryArray::from(vec![text])),
            Arc::new(BinaryArray::from(vec![form.as_bytes()])),
        ];
        let result = Normalize.evaluate(&args, None)?;
        Ok(result.as_binary::<i32>().value(0).to_vec())
    }

    // Ví dụ trong ExpressionDescription của Normalize và phụ lục 15 của Unicode
    #[test]
    fn bon_dang_chuan_hoa() {
        let ligature = "\u{FB01}".as_bytes();
        assert_eq!(run(ligature, "NFKC").unwrap(), b"fi");
        assert_eq!(run(ligature, "nfkd").unwrap(), b"fi");
        assert_eq!(run(ligature, "NFC").unwrap(), ligature);
        let composed = "\u{1EBF}".as_bytes();
        let decomposed = "e\u{0302}\u{0301}".as_bytes();
        assert_eq!(run(composed, "Nfd").unwrap(), decomposed);
        assert_eq!(run(decomposed, "NFC").unwrap(), composed);
        assert_eq!(run(b"", "NFC").unwrap(), b"");
    }

    #[test]
    fn phan_khong_chac_thi_nho_jvm() {
        assert!(matches!(run(b"a", "NFE"), Err(KernelError::Host)));
        assert!(matches!(run(b"a", " NFC"), Err(KernelError::Host)));
        assert!(matches!(run(b"\xff", "NFC"), Err(KernelError::Host)));
        let unlisted = "\u{1F900}".as_bytes();
        assert!(matches!(run(unlisted, "NFC"), Err(KernelError::Host)));
    }

    #[test]
    fn bang_khoang_ma_xep_tang_va_khong_chong() {
        assert!(STABLE.windows(2).all(|pair| pair[0].1 < pair[1].0));
        assert!(STABLE.iter().all(|&(start, end)| start <= end));
    }
}
