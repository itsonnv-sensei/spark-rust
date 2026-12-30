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

//! `DataType.json` của `Schema`, là dạng vùng đệm của `schema_of_variant_agg`.

use super::format::Type;
use super::parse::parse_json;
use super::schema::Schema;
use super::value::Variant;
use crate::expr::function::write_json_string;

/// Ghi như `DataType.json` của Spark, trường nào cũng nullable và không có metadata.
pub(crate) fn write_schema(schema: &Schema, out: &mut Vec<u8>) {
    let name = match schema {
        Schema::Null => "void",
        Schema::Boolean => "boolean",
        Schema::Long => "long",
        Schema::String => "string",
        Schema::Double => "double",
        Schema::Float => "float",
        Schema::Date => "date",
        Schema::Timestamp => "timestamp",
        Schema::TimestampNtz => "timestamp_ntz",
        Schema::Binary => "binary",
        Schema::Uuid => "uuid",
        Schema::Variant => "variant",
        Schema::Decimal(precision, scale) => {
            let name = format!("decimal({precision},{scale})");
            write_json_string(out, name.as_bytes());
            return;
        }
        Schema::Array(element) => {
            out.extend_from_slice(br#"{"type":"array","elementType":"#);
            write_schema(element, out);
            out.extend_from_slice(br#","containsNull":true}"#);
            return;
        }
        Schema::Object(fields) => {
            out.extend_from_slice(br#"{"type":"struct","fields":["#);
            for (i, (name, field)) in fields.iter().enumerate() {
                if i != 0 {
                    out.push(b',');
                }
                out.extend_from_slice(br#"{"name":"#);
                write_json_string(out, name.as_bytes());
                out.extend_from_slice(br#","type":"#);
                write_schema(field, out);
                out.extend_from_slice(br#","nullable":true,"metadata":{}}"#);
            }
            out.extend_from_slice(b"]}");
            return;
        }
    };
    write_json_string(out, name.as_bytes());
}

/// None khi Rust không đọc lại được, khi đó bước gộp nhờ JVM.
pub(crate) fn read_schema(json: &[u8]) -> Option<Schema> {
    // Bộ đọc VARIANT giới hạn độ lồng nên không lo tràn ngăn xếp
    let parsed = parse_json(json, false).ok()?;
    read(&parsed.as_variant().ok()?)
}

fn field<'a>(v: &Variant<'a>, name: &str) -> Option<Variant<'a>> {
    v.get_field_by_key(name).ok().flatten()
}

fn text<'a>(v: &Variant<'a>) -> Option<&'a str> {
    std::str::from_utf8(v.get_string().ok()?).ok()
}

fn read(v: &Variant) -> Option<Schema> {
    if matches!(v.get_type().ok()?, Type::String) {
        return primitive(text(v)?);
    }
    match text(&field(v, "type")?)? {
        "array" => {
            let element = read(&field(v, "elementType")?)?;
            Some(Schema::Array(Box::new(element)))
        }
        "struct" => {
            let list = field(v, "fields")?;
            let mut fields = Vec::new();
            for i in 0..list.array_size().ok()? {
                let item = list.get_element_at_index(i).ok()??;
                let name = text(&field(&item, "name")?)?.to_string();
                fields.push((name, read(&field(&item, "type")?)?));
            }
            Some(Schema::Object(fields))
        }
        _ => None,
    }
}

fn primitive(name: &str) -> Option<Schema> {
    Some(match name {
        "void" => Schema::Null,
        "boolean" => Schema::Boolean,
        "long" => Schema::Long,
        "string" => Schema::String,
        "double" => Schema::Double,
        "float" => Schema::Float,
        "date" => Schema::Date,
        "timestamp" => Schema::Timestamp,
        "timestamp_ntz" => Schema::TimestampNtz,
        "binary" => Schema::Binary,
        "uuid" => Schema::Uuid,
        "variant" => Schema::Variant,
        _ => {
            let body = name.strip_prefix("decimal(")?.strip_suffix(')')?;
            let (precision, scale) = body.split_once(',')?;
            let (precision, scale) = (precision.parse().ok()?, scale.parse().ok()?);
            // Phép gộp DECIMAL cần scale không quá precision
            if scale > precision || precision > 38 {
                return None;
            }
            Schema::Decimal(precision, scale)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::super::schema::schema_of;
    use super::*;

    fn written(json: &str) -> (Schema, String) {
        let parsed = parse_json(json.as_bytes(), false).unwrap();
        let schema = schema_of(&parsed.as_variant().unwrap()).unwrap();
        let mut out = Vec::new();
        write_schema(&schema, &mut out);
        (schema, String::from_utf8(out).unwrap())
    }

    // Dạng jsonValue của ArrayType, StructType và StructField trong sql/api
    #[test]
    fn dang_json_cua_spark() {
        let (schema, text) = written(r#"[{"b": true, "a\"": 1.23}]"#);
        let wanted = concat!(
            r#"{"type":"array","elementType":{"type":"struct","fields":["#,
            r#"{"name":"a\"","type":"decimal(3,2)","nullable":true,"metadata":{}},"#,
            r#"{"name":"b","type":"boolean","nullable":true,"metadata":{}}]},"#,
            r#""containsNull":true}"#
        );
        assert_eq!(text, wanted);
        assert_eq!(read_schema(text.as_bytes()), Some(schema));
        assert_eq!(written("null").1, r#""void""#);
        assert_eq!(written("{}").1, r#"{"type":"struct","fields":[]}"#);
    }

    #[test]
    fn kieu_la_thi_nho_jvm() {
        assert_eq!(read_schema(br#""interval""#), None);
        assert_eq!(read_schema(br#""decimal(2,3)""#), None);
        assert_eq!(read_schema(br#"{"type":"map"}"#), None);
    }
}
