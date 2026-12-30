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

//! schema_of_variant theo SchemaOfVariant và JsonInferSchema.compatibleType.

use std::cmp::Ordering;
use std::fmt::Write;

use super::format::{digit_count, Type};
use super::value::Variant;
use super::{check_depth, VariantError, VariantResult};

/// Số nút tối đa được duyệt, chặn dữ liệu dùng chung offset.
const MAX_VISITS: usize = 1 << 22;

/// DECIMAL(20,0) là kiểu thập phân chứa được BIGINT.
const LONG_AS_DECIMAL: Schema = Schema::Decimal(20, 0);

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Schema {
    Null,
    Boolean,
    Long,
    String,
    Double,
    Float,
    Decimal(u32, u32),
    Date,
    Timestamp,
    TimestampNtz,
    Binary,
    Uuid,
    Variant,
    Array(Box<Schema>),
    /// Các trường sắp theo String.compareTo của Java.
    Object(Vec<(String, Schema)>),
}

pub(crate) fn schema_of_variant(v: &Variant) -> VariantResult<String> {
    let mut out = String::new();
    print_schema(&schema_of(v)?, &mut out);
    Ok(out)
}

pub(crate) fn schema_of(v: &Variant) -> VariantResult<Schema> {
    infer(v, 0, &mut 0)
}

fn compare_utf16(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

fn infer(v: &Variant, depth: usize, visits: &mut usize) -> VariantResult<Schema> {
    check_depth(depth)?;
    *visits += 1;
    if *visits > MAX_VISITS {
        return Err(VariantError::NeedsSpark);
    }
    Ok(match v.get_type()? {
        Type::Object => {
            let mut fields = Vec::new();
            for i in 0..v.object_size()? {
                let (key, value) = v.get_field_at_index(i)?.ok_or(VariantError::Malformed)?;
                fields.push((key.to_string(), infer(&value, depth + 1, visits)?));
            }
            // Khoá phải tăng ngặt theo UTF-8 hoặc theo UTF-16 của Spark cũ
            let utf8_sorted = fields.windows(2).all(|w| w[0].0 < w[1].0);
            let utf16_sorted = fields
                .windows(2)
                .all(|w| compare_utf16(&w[0].0, &w[1].0).is_lt());
            if !utf8_sorted && !utf16_sorted {
                return Err(VariantError::Malformed);
            }
            fields.sort_by(|a, b| compare_utf16(&a.0, &b.0));
            Schema::Object(fields)
        }
        Type::Array => {
            let mut element = Schema::Null;
            for i in 0..v.array_size()? {
                let value = v.get_element_at_index(i)?.ok_or(VariantError::Malformed)?;
                element = merge_schema(&element, &infer(&value, depth + 1, visits)?)?;
            }
            Schema::Array(Box::new(element))
        }
        Type::Null => Schema::Null,
        Type::Boolean => Schema::Boolean,
        Type::Long => Schema::Long,
        Type::String => Schema::String,
        Type::Double => Schema::Double,
        Type::Decimal => {
            let (unscaled, scale) = v.get_decimal()?;
            let scale = u32::from(scale);
            Schema::Decimal(digit_count(unscaled).max(scale), scale)
        }
        Type::Date => Schema::Date,
        Type::Timestamp => Schema::Timestamp,
        Type::TimestampNtz => Schema::TimestampNtz,
        Type::Float => Schema::Float,
        Type::Binary => Schema::Binary,
        Type::Uuid => Schema::Uuid,
    })
}

/// Kiểu chung của hai kiểu, không gộp được thì là VARIANT.
pub(crate) fn merge_schema(a: &Schema, b: &Schema) -> VariantResult<Schema> {
    use Schema::*;

    if a == b {
        return Ok(a.clone());
    }
    Ok(match (a, b) {
        (Null, other) | (other, Null) => other.clone(),
        (&Decimal(p1, s1), &Decimal(p2, s2)) => {
            let scale = s1.max(s2);
            let range = (p1 - s1).max(p2 - s2);
            if range + scale > 38 {
                Double
            } else {
                Decimal(range + scale, scale)
            }
        }
        (Long, d @ Decimal(..)) | (d @ Decimal(..), Long) => merge_schema(&LONG_AS_DECIMAL, d)?,
        (Double | Float, Decimal(..)) | (Decimal(..), Double | Float) => Double,
        (Long, Float) | (Float, Long) => Float,
        (Long | Float, Double) | (Double, Long | Float) => Double,
        (Date, Timestamp) | (Timestamp, Date) => Timestamp,
        (Date, TimestampNtz) | (TimestampNtz, Date) => TimestampNtz,
        (Timestamp, TimestampNtz) | (TimestampNtz, Timestamp) => Timestamp,
        (Array(x), Array(y)) => Array(Box::new(merge_schema(x, y)?)),
        (Object(x), Object(y)) => Object(merge_fields(x, y)?),
        _ => Variant,
    })
}

/// So tên không phân biệt hoa thường theo từng ký tự như equalsIgnoreCase.
fn same_ignoring_case(a: &str, b: &str) -> bool {
    let fold = |c: char| {
        let upper = c.to_uppercase().next().unwrap_or(c);
        upper.to_lowercase().next().unwrap_or(upper)
    };
    a.chars().map(fold).eq(b.chars().map(fold))
}

fn merge_fields(
    a: &[(String, Schema)],
    b: &[(String, Schema)],
) -> VariantResult<Vec<(String, Schema)>> {
    // Spark có thể ghép theo vị trí các tên chỉ khác hoa thường, tuỳ cấu hình
    let pairs = || a.iter().zip(b);
    if a.len() == b.len()
        && pairs().all(|(x, y)| same_ignoring_case(&x.0, &y.0))
        && pairs().any(|(x, y)| x.0 != y.0)
    {
        return Err(VariantError::NeedsSpark);
    }
    let mut fields = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        match compare_utf16(&a[i].0, &b[j].0) {
            Ordering::Equal => {
                fields.push((a[i].0.clone(), merge_schema(&a[i].1, &b[j].1)?));
                i += 1;
                j += 1;
            }
            Ordering::Less => {
                fields.push(a[i].clone());
                i += 1;
            }
            Ordering::Greater => {
                fields.push(b[j].clone());
                j += 1;
            }
        }
    }
    fields.extend_from_slice(&a[i..]);
    fields.extend_from_slice(&b[j..]);
    Ok(fields)
}

/// Tên đúng mẫu định danh thì để trần, còn lại bọc dấu huyền.
fn write_name(out: &mut String, name: &str) {
    let mut bytes = name.bytes();
    let plain = bytes
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if plain {
        out.push_str(name);
    } else {
        out.push('`');
        out.push_str(&name.replace('`', "``"));
        out.push('`');
    }
}

/// Như DataType.sql nhưng STRUCT viết là OBJECT.
pub(crate) fn print_schema(schema: &Schema, out: &mut String) {
    let name = match schema {
        Schema::Null => "VOID",
        Schema::Boolean => "BOOLEAN",
        Schema::Long => "BIGINT",
        Schema::String => "STRING",
        Schema::Double => "DOUBLE",
        Schema::Float => "FLOAT",
        Schema::Date => "DATE",
        Schema::Timestamp => "TIMESTAMP",
        Schema::TimestampNtz => "TIMESTAMP_NTZ",
        Schema::Binary => "BINARY",
        Schema::Uuid => "UUID",
        Schema::Variant => "VARIANT",
        Schema::Decimal(precision, scale) => {
            // Ghi vào String không bao giờ lỗi
            let _ = write!(out, "DECIMAL({precision},{scale})");
            return;
        }
        Schema::Array(element) => {
            out.push_str("ARRAY<");
            print_schema(element, out);
            out.push('>');
            return;
        }
        Schema::Object(fields) => {
            out.push_str("OBJECT<");
            for (i, (name, field)) in fields.iter().enumerate() {
                if i != 0 {
                    out.push_str(", ");
                }
                write_name(out, name);
                out.push_str(": ");
                print_schema(field, out);
            }
            out.push('>');
            return;
        }
    };
    out.push_str(name);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::variant::parse::parse_json;

    fn schema(json: &str) -> VariantResult<String> {
        let parsed = parse_json(json.as_bytes(), false)?;
        schema_of_variant(&parsed.as_variant()?)
    }

    /// Ví dụ lấy từ tài liệu schema_of_variant_agg trong variantExpressions.scala.
    #[test]
    fn gop_kieu() {
        assert_eq!(
            schema(r#"[{"a": 1}, {"b": true}, {"c": 1.23}]"#).as_deref(),
            Ok("ARRAY<OBJECT<a: BIGINT, b: BOOLEAN, c: DECIMAL(3,2)>>")
        );
        assert_eq!(schema("[1, 2, 3]").as_deref(), Ok("ARRAY<BIGINT>"));
        assert_eq!(schema("null").as_deref(), Ok("VOID"));
        assert_eq!(schema("[]").as_deref(), Ok("ARRAY<VOID>"));
        assert_eq!(schema("[1, 1.5]").as_deref(), Ok("ARRAY<DECIMAL(21,1)>"));
        assert_eq!(schema("[1.5, 1e0]").as_deref(), Ok("ARRAY<DOUBLE>"));
        assert_eq!(schema(r#"[1, "a"]"#).as_deref(), Ok("ARRAY<VARIANT>"));
        assert_eq!(schema("0.01").as_deref(), Ok("DECIMAL(2,2)"));
        assert_eq!(schema("100.0").as_deref(), Ok("DECIMAL(3,0)"));
        assert_eq!(
            schema(r#"{"a b": 1}"#).as_deref(),
            Ok("OBJECT<`a b`: BIGINT>")
        );
        assert_eq!(
            schema(r#"[{"a": 1}, {"A": 2}]"#),
            Err(VariantError::NeedsSpark)
        );
    }
}
