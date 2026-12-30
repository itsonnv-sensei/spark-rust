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

//! VARIANT của Spark trên byte. Gặp Err thì để Spark tính lại dòng đó.

// Phần nối với JVM làm ở gói sau nên hiện chưa có nơi gọi

pub(crate) mod build;
pub(crate) mod edit;
pub(crate) mod format;
pub(crate) mod parse;
pub(crate) mod path;
pub(crate) mod schema;
pub(crate) mod schema_json;
pub(crate) mod value;

/// Độ sâu lồng nhau tối đa Rust tự xử lý, sâu hơn thì để Spark tránh tràn ngăn xếp.
pub(crate) const MAX_DEPTH: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VariantError {
    /// MALFORMED_VARIANT.
    Malformed,
    /// UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT kèm mã kiểu.
    UnknownPrimitiveType(u8),
    /// VARIANT_SIZE_LIMIT khi dựng giá trị mới.
    SizeLimit,
    /// VARIANT_CONSTRUCTOR_SIZE_LIMIT khi nhận giá trị quá lớn.
    ConstructorSizeLimit,
    /// VARIANT_DUPLICATE_KEY.
    DuplicateKey,
    /// Chuỗi JSON sai cú pháp.
    InvalidJson,
    /// Đường dẫn sai cú pháp.
    InvalidPath,
    /// VARIANT_PATH_TYPE_MISMATCH, kèm số đoạn đường dẫn đã đi qua.
    PathMismatch(usize),
    /// Trường hợp Rust không chắc giống Spark.
    NeedsSpark,
}

pub(crate) type VariantResult<T> = std::result::Result<T, VariantError>;

/// Chặn đệ quy quá sâu trên dữ liệu lạ.
pub(crate) fn check_depth(depth: usize) -> VariantResult<()> {
    if depth > MAX_DEPTH {
        return Err(VariantError::NeedsSpark);
    }
    Ok(())
}

/// Khoá và chuỗi không phải UTF-8 thì Java thay ký tự, Rust không làm theo.
pub(crate) fn utf8(bytes: &[u8]) -> VariantResult<&str> {
    std::str::from_utf8(bytes).map_err(|_| VariantError::NeedsSpark)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Giới hạn độ sâu và UTF-8 là quy ước riêng của engine, không lấy từ Spark.
    #[test]
    fn gioi_han_do_sau_va_utf8() {
        assert_eq!(check_depth(MAX_DEPTH), Ok(()));
        assert_eq!(check_depth(MAX_DEPTH + 1), Err(VariantError::NeedsSpark));
        assert_eq!(utf8(b"a"), Ok("a"));
        assert_eq!(utf8(&[0xFF]), Err(VariantError::NeedsSpark));
    }
}
