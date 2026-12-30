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

//! Đọc schema JSON trong đầu file. Điều gì không chắc giống Avro Java thì trả lỗi để Spark đọc.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use serde_json::{Map, Value};

use super::decode::Decoded;

/// Thuộc tính mà `SchemaConverters` dùng để ghi kiểu Catalyst.
const CATALYST_TYPE: &str = "spark.sql.catalyst.type";
const MAP_KEY_TYPE: &str = "spark.sql.catalyst.mapKey.type";
const MAX_DEPTH: u32 = 64;
/// Số nút tối đa sau khi bung các tên được dùng lại.
const MAX_NODES: u64 = 100_000;

const YEAR_MONTH: [&str; 3] = ["interval year", "interval month", "interval year to month"];
const DAY_TIME: [&str; 10] = [
    "interval day",
    "interval day to hour",
    "interval day to minute",
    "interval day to second",
    "interval hour",
    "interval hour to minute",
    "interval hour to second",
    "interval minute",
    "interval minute to second",
    "interval second",
];

/// Loại logic của một LONG.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum LongType {
    Plain,
    TimestampMillis,
    TimestampMicros,
    LocalMillis,
    LocalMicros,
    TimeMicros,
    /// Loại mà bộ đọc chỉ nhận khi đọc thành BIGINT.
    Other,
}

#[derive(Debug)]
pub(crate) enum Node {
    Null,
    Boolean,
    Int {
        date: bool,
        year_month: bool,
    },
    Long {
        logical: LongType,
        day_time: bool,
    },
    Float,
    Double,
    /// Độ chính xác và số chữ số lẻ khi là DECIMAL.
    Bytes {
        decimal: Option<(u8, i8)>,
    },
    String,
    Fixed {
        size: usize,
        decimal: Option<(u8, i8)>,
    },
    Enum(Arc<Vec<String>>),
    Array(Arc<Node>),
    Map(Arc<Node>),
    Record(Vec<(String, Arc<Node>)>),
    Union(Vec<Arc<Node>>),
}

/// Nút đã dựng kèm số nút và độ sâu sau khi bung.
#[derive(Clone)]
struct Built {
    node: Arc<Node>,
    size: u64,
    depth: u32,
}

fn leaf(node: Node) -> Built {
    Built {
        node: Arc::new(node),
        size: 1,
        depth: 1,
    }
}

fn parent(node: Node, children: &[Built]) -> Decoded<Built> {
    let size = children
        .iter()
        .fold(1_u64, |total, child| total.saturating_add(child.size));
    let depth = 1 + children.iter().map(|child| child.depth).max().unwrap_or(0);
    if size > MAX_NODES || depth > MAX_DEPTH {
        return Err("schema quá lớn hoặc quá sâu");
    }
    Ok(Built {
        node: Arc::new(node),
        size,
        depth,
    })
}

fn text<'a>(object: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    object.get(key).and_then(Value::as_str)
}

fn primitive(name: &str) -> Option<Node> {
    Some(match name {
        "null" => Node::Null,
        "boolean" => Node::Boolean,
        "int" => Node::Int {
            date: false,
            year_month: false,
        },
        "long" => Node::Long {
            logical: LongType::Plain,
            day_time: false,
        },
        "float" => Node::Float,
        "double" => Node::Double,
        "bytes" => Node::Bytes { decimal: None },
        "string" => Node::String,
        _ => return None,
    })
}

/// Chỉ nhận chuỗi thường, CHAR và VARCHAR.
fn check_string_type(object: &Map<String, Value>, key: &str) -> Decoded<()> {
    match text(object, key) {
        None | Some("string") => Ok(()),
        Some(t) if t.starts_with("char(") || t.starts_with("varchar(") => Ok(()),
        Some(_) => Err("thuộc tính kiểu chuỗi lạ"),
    }
}

/// DECIMAL khai sai thì để Spark, vì Avro bỏ qua hoặc báo lỗi tuỳ trường hợp.
fn decimal(object: &Map<String, Value>, size: Option<usize>) -> Decoded<Option<(u8, i8)>> {
    if text(object, "logicalType") != Some("decimal") {
        return Ok(None);
    }
    let invalid = "DECIMAL khai không hợp lệ";
    let precision = object
        .get("precision")
        .and_then(Value::as_u64)
        .ok_or(invalid)?;
    let scale = match object.get("scale") {
        None => 0,
        Some(scale) => scale.as_u64().ok_or(invalid)?,
    };
    // Số chữ số lớn nhất mà FIXED chứa được
    let fits = size.is_none_or(|size| {
        size > 32 || precision <= ((8.0 * size as f64 - 1.0) * 2_f64.log10()).floor() as u64
    });
    if precision == 0 || precision > 38 || scale > precision || !fits {
        return Err(invalid);
    }
    Ok(Some((precision as u8, scale as i8)))
}

#[derive(Default)]
struct Parser {
    /// Tên đã khai báo, None khi record còn đang đọc.
    names: HashMap<String, Option<Built>>,
}

impl Parser {
    fn parse(&mut self, value: &Value, space: &str, depth: u32) -> Decoded<Built> {
        if depth > MAX_DEPTH {
            return Err("schema quá sâu");
        }
        match value {
            Value::String(name) => self.reference(name, space),
            Value::Array(branches) => {
                let built = branches
                    .iter()
                    .map(|branch| {
                        if branch.is_array() {
                            return Err("union lồng union");
                        }
                        self.parse(branch, space, depth + 1)
                    })
                    .collect::<Decoded<Vec<_>>>()?;
                let nodes = built.iter().map(|b| Arc::clone(&b.node)).collect();
                parent(Node::Union(nodes), &built)
            }
            Value::Object(object) => self.object(object, space, depth),
            _ => Err("schema không hợp lệ"),
        }
    }

    fn reference(&mut self, name: &str, space: &str) -> Decoded<Built> {
        if let Some(node) = primitive(name) {
            return Ok(leaf(node));
        }
        let qualified = (!name.contains('.') && !space.is_empty())
            .then(|| format!("{space}.{name}"))
            .and_then(|full| self.names.get(&full));
        match qualified.or_else(|| self.names.get(name)) {
            Some(Some(built)) => Ok(built.clone()),
            Some(None) => Err("schema đệ quy"),
            None => Err("tên kiểu chưa khai báo"),
        }
    }

    fn object(&mut self, object: &Map<String, Value>, space: &str, depth: u32) -> Decoded<Built> {
        // Các thuộc tính này đổi lớp Java của giá trị
        if object
            .keys()
            .any(|key| key.starts_with("avro.java.") || key.starts_with("java-"))
        {
            return Err("schema chỉ định lớp Java");
        }
        let kind = text(object, "type").ok_or("thiếu type")?;
        let logical = text(object, "logicalType");
        let catalyst = text(object, CATALYST_TYPE);
        Ok(match kind {
            "int" => {
                let date = logical == Some("date");
                let year_month = match catalyst {
                    _ if date => false,
                    None => false,
                    Some(t) if YEAR_MONTH.contains(&t) => true,
                    Some(_) => return Err("thuộc tính kiểu của INT lạ"),
                };
                leaf(Node::Int { date, year_month })
            }
            "long" => leaf(long(logical, catalyst)?),
            "bytes" => leaf(Node::Bytes {
                decimal: decimal(object, None)?,
            }),
            "string" => {
                check_string_type(object, CATALYST_TYPE)?;
                leaf(Node::String)
            }
            "boolean" | "float" | "double" | "null" => leaf(primitive(kind).ok_or("kiểu lạ")?),
            "array" => {
                let items = object.get("items").ok_or("thiếu items")?;
                let items = self.parse(items, space, depth + 1)?;
                parent(Node::Array(Arc::clone(&items.node)), &[items])?
            }
            "map" => {
                check_string_type(object, MAP_KEY_TYPE)?;
                let values = object.get("values").ok_or("thiếu values")?;
                let values = self.parse(values, space, depth + 1)?;
                parent(Node::Map(Arc::clone(&values.node)), &[values])?
            }
            "record" | "error" | "enum" | "fixed" => self.named(object, kind, space, depth)?,
            _ => return Err("kiểu chưa hỗ trợ"),
        })
    }

    fn named(
        &mut self,
        object: &Map<String, Value>,
        kind: &str,
        enclosing: &str,
        depth: u32,
    ) -> Decoded<Built> {
        let name = text(object, "name").ok_or("thiếu name")?;
        let (full, space) = match name.rfind('.') {
            Some(dot) => (name.to_string(), name[..dot].to_string()),
            None => {
                let space = text(object, "namespace").unwrap_or(enclosing);
                let full = if space.is_empty() {
                    name.to_string()
                } else {
                    format!("{space}.{name}")
                };
                (full, space.to_string())
            }
        };
        if primitive(&full).is_some() || self.names.insert(full.clone(), None).is_some() {
            return Err("tên kiểu bị khai báo lại");
        }
        let built = match kind {
            "enum" => {
                let symbols = object
                    .get("symbols")
                    .and_then(Value::as_array)
                    .ok_or("thiếu symbols")?
                    .iter()
                    .map(|symbol| symbol.as_str().map(str::to_string))
                    .collect::<Option<Vec<_>>>()
                    .ok_or("symbol không phải chuỗi")?;
                leaf(Node::Enum(Arc::new(symbols)))
            }
            "fixed" => {
                let size = object
                    .get("size")
                    .and_then(Value::as_u64)
                    .and_then(|size| usize::try_from(size).ok())
                    .filter(|&size| size <= i32::MAX as usize)
                    .ok_or("size không hợp lệ")?;
                leaf(Node::Fixed {
                    size,
                    decimal: decimal(object, Some(size))?,
                })
            }
            _ => {
                let declared = object
                    .get("fields")
                    .and_then(Value::as_array)
                    .ok_or("thiếu fields")?;
                let mut seen = HashSet::new();
                let mut fields = Vec::with_capacity(declared.len());
                let mut children = Vec::with_capacity(declared.len());
                for field in declared {
                    let field = field.as_object().ok_or("field không hợp lệ")?;
                    let name = text(field, "name").ok_or("field thiếu name")?;
                    if !seen.insert(name) {
                        return Err("trùng tên field");
                    }
                    let value = field.get("type").ok_or("field thiếu type")?;
                    let child = self.parse(value, &space, depth + 1)?;
                    fields.push((name.to_string(), Arc::clone(&child.node)));
                    children.push(child);
                }
                parent(Node::Record(fields), &children)?
            }
        };
        self.names.insert(full, Some(built.clone()));
        Ok(built)
    }
}

fn long(logical: Option<&str>, catalyst: Option<&str>) -> Decoded<Node> {
    let logical = match logical {
        Some("timestamp-millis") => LongType::TimestampMillis,
        Some("timestamp-micros") => LongType::TimestampMicros,
        Some("local-timestamp-millis") => LongType::LocalMillis,
        Some("local-timestamp-micros") => LongType::LocalMicros,
        Some("time-micros") => {
            if catalyst.is_some_and(|t| !t.starts_with("time(")) {
                return Err("thuộc tính kiểu của TIME lạ");
            }
            LongType::TimeMicros
        }
        Some("timestamp-nanos" | "local-timestamp-nanos") => {
            if catalyst.is_some() {
                return Err("TIMESTAMP nano giây");
            }
            LongType::Other
        }
        // Spark đăng ký CustomDecimal cho LONG nên LONG này không đọc được thành TIMESTAMP
        Some("custom-decimal") => {
            if catalyst.is_some() {
                return Err("thuộc tính kiểu trên LONG mang DECIMAL");
            }
            LongType::Other
        }
        _ => {
            let day_time = match catalyst {
                None => false,
                Some(t) if DAY_TIME.contains(&t) => true,
                Some(_) => return Err("thuộc tính kiểu của LONG lạ"),
            };
            return Ok(Node::Long {
                logical: LongType::Plain,
                day_time,
            });
        }
    };
    Ok(Node::Long {
        logical,
        day_time: false,
    })
}

/// Cây kiểu của schema ghi trong file.
pub(crate) fn parse(json: &[u8]) -> Decoded<Arc<Node>> {
    let value: Value = serde_json::from_slice(json).map_err(|_| "schema không phải JSON chuẩn")?;
    Ok(Parser::default().parse(&value, "", 0)?.node)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Tên đầy đủ và tham chiếu tên theo đặc tả Avro, mục Names.
    #[test]
    fn ten_va_tham_chieu() {
        let json = br#"{"type":"record","name":"a.R","fields":[
            {"name":"x","type":{"type":"fixed","name":"F","size":2}},
            {"name":"y","type":"a.F"},{"name":"z","type":["null","F"]}]}"#;
        let node = parse(json).unwrap();
        assert!(matches!(&*node, Node::Record(fields) if fields.len() == 3));
    }

    #[test]
    fn de_quy_va_decimal_sai_bi_tu_choi() {
        let recursive = br#"{"type":"record","name":"R","fields":[
            {"name":"next","type":["null","R"]}]}"#;
        assert!(parse(recursive).is_err());
        let wide = br#"{"type":"fixed","name":"F","size":4,
            "logicalType":"decimal","precision":10}"#;
        assert!(parse(wide).is_err());
    }
}
