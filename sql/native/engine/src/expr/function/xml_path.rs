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

//! Các hàm xpath trên đường dẫn chỉ gồm tên thẻ, theo `UDFXPathUtil` và XPath 1.0.
//! Tài liệu không chắc thì JVM tính cả batch và tự báo lỗi.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, ListArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::DataType;

use super::xml_reader::{normalize, parse, Element, Node};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::ExprRef;

/// Bước cuối của đường dẫn.
#[derive(Debug)]
enum Last {
    Element,
    Text,
    Attribute(String),
}

/// Hàm bao ngoài đường dẫn.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Wrap {
    None,
    Sum,
    Count,
}

#[derive(Debug)]
struct Path {
    /// Tên thẻ từ gốc, luôn có ít nhất một tên.
    names: Vec<String>,
    last: Last,
    wrap: Wrap,
}

/// Một nút được chọn.
enum Item<'d, 'a> {
    Element(&'d Element<'a>),
    /// Chữ hoặc giá trị thuộc tính.
    Value(&'d str),
}

/// Ghép mọi chữ bên trong phần tử theo thứ tự tài liệu.
fn gather(element: &Element, out: &mut String) {
    for child in &element.children {
        match child {
            Node::Text(text) => out.push_str(text),
            Node::Element(inner) => gather(inner, out),
        }
    }
}

impl Item<'_, '_> {
    /// `string()` của nút.
    fn text(&self) -> String {
        match self {
            Self::Element(element) => {
                let mut out = String::new();
                gather(element, &mut out);
                out
            }
            Self::Value(value) => value.to_string(),
        }
    }
}

/// Tên thẻ hay thuộc tính được nhận trong đường dẫn.
fn is_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

impl Path {
    /// `tên(/tên)*`, có thể kết thúc bằng `/text()` hay `/@tên`, bọc trong `sum` hay `count`.
    fn new(pattern: &str) -> Option<Self> {
        let inside = |function: &str| pattern.strip_prefix(function)?.strip_suffix(')');
        let (wrap, inner) = if let Some(inner) = inside("sum(") {
            (Wrap::Sum, inner)
        } else if let Some(inner) = inside("count(") {
            (Wrap::Count, inner)
        } else {
            (Wrap::None, pattern)
        };
        let mut steps: Vec<&str> = inner.split('/').collect();
        let end = *steps.last()?;
        let last = if end == "text()" {
            Last::Text
        } else if let Some(name) = end.strip_prefix('@') {
            if !is_name(name) {
                return None;
            }
            Last::Attribute(name.to_string())
        } else {
            Last::Element
        };
        if !matches!(last, Last::Element) {
            steps.pop();
        }
        if steps.is_empty() || !steps.iter().all(|step| is_name(step)) {
            return None;
        }
        Some(Self {
            names: steps.into_iter().map(str::to_string).collect(),
            last,
            wrap,
        })
    }

    /// Thêm các nút khớp theo thứ tự tài liệu, `depth` là bước đang xét.
    fn select<'d, 'a>(
        &self,
        element: &'d Element<'a>,
        depth: usize,
        found: &mut Vec<Item<'d, 'a>>,
    ) {
        if self.names.get(depth).map(String::as_str) != Some(element.name) {
            return;
        }
        if depth + 1 < self.names.len() {
            for child in &element.children {
                if let Node::Element(inner) = child {
                    self.select(inner, depth + 1, found);
                }
            }
            return;
        }
        match &self.last {
            Last::Element => found.push(Item::Element(element)),
            Last::Text => {
                for child in &element.children {
                    if let Node::Text(text) = child {
                        found.push(Item::Value(text));
                    }
                }
            }
            Last::Attribute(name) => {
                let value = element.attributes.iter().find(|(key, _)| key == name);
                if let Some((_, value)) = value {
                    found.push(Item::Value(value));
                }
            }
        }
    }
}

/// Chuỗi thành số như `XString.toDouble`: không nhận dấu cộng và số mũ.
fn number(text: &str) -> f64 {
    let text = text.trim_matches([' ', '\t', '\n', '\r']);
    let body = text.strip_prefix('-').unwrap_or(text);
    let (whole, fraction) = body.split_once('.').unwrap_or((body, ""));
    let valid = (!whole.is_empty() || !fraction.is_empty())
        && whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit());
    if valid {
        text.parse().unwrap_or(f64::NAN)
    } else {
        f64::NAN
    }
}

/// Kiểu kết quả theo hàm được gọi.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Output {
    Boolean,
    Short,
    Int,
    Long,
    Float,
    Double,
    Text,
    List,
}

/// Kết quả của một dòng.
#[derive(Debug, PartialEq)]
enum Value {
    Null,
    Boolean(bool),
    Number(f64),
    Text(String),
    List(Vec<Option<String>>),
}

#[derive(Debug)]
struct XPath {
    path: Path,
    output: Output,
    data_type: DataType,
}

impl XPath {
    fn new(data_type: &DataType, pattern: &str) -> Option<Self> {
        let output = match data_type {
            DataType::Boolean => Output::Boolean,
            DataType::Int16 => Output::Short,
            DataType::Int32 => Output::Int,
            DataType::Int64 => Output::Long,
            DataType::Float32 => Output::Float,
            DataType::Float64 => Output::Double,
            DataType::Binary => Output::Text,
            DataType::List(field) if field.data_type() == &DataType::Binary => Output::List,
            _ => return None,
        };
        let path = Path::new(pattern)?;
        // Đổi số của `sum`, `count` sang chuỗi hay tập nút thì để Spark
        if path.wrap != Wrap::None && matches!(output, Output::Text | Output::List) {
            return None;
        }
        Some(Self {
            path,
            output,
            data_type: data_type.clone(),
        })
    }

    /// Giá trị của `sum` hoặc `count`.
    fn total(&self, found: &[Item]) -> f64 {
        if self.path.wrap == Wrap::Count {
            found.len() as f64
        } else {
            found
                .iter()
                .fold(0.0, |sum, item| sum + number(&item.text()))
        }
    }

    /// Tính một tài liệu khác rỗng, None khi phải nhờ JVM.
    fn read(&self, bytes: &[u8]) -> Option<Value> {
        let text = normalize(bytes)?;
        let document = parse(&text)?;
        // DOM giữ CDATA thành nút riêng nên `text()` khác với bộ tách này
        if document.cdata {
            return None;
        }
        let mut found = Vec::new();
        self.path.select(&document.root, 0, &mut found);
        let plain = self.path.wrap == Wrap::None;
        let value = match self.output {
            Output::Boolean if plain => Value::Boolean(!found.is_empty()),
            Output::Boolean => {
                let total = self.total(&found);
                Value::Boolean(total != 0.0 && !total.is_nan())
            }
            Output::Text => Value::Text(found.first().map(Item::text).unwrap_or_default()),
            Output::List => Value::List(
                found
                    .iter()
                    .map(|item| match item {
                        Item::Element(_) => None,
                        Item::Value(value) => Some(value.to_string()),
                    })
                    .collect(),
            ),
            _ if !plain => Value::Number(self.total(&found)),
            output => match found.first() {
                Some(item) => Value::Number(number(&item.text())),
                // Số nguyên ra 0 dù Java coi tập rỗng là NaN hay 0, FLOAT và DOUBLE thì không
                None if matches!(output, Output::Float | Output::Double) => return None,
                None => Value::Number(0.0),
            },
        };
        Some(value)
    }

    fn build(&self, values: Vec<Value>) -> std::result::Result<ArrayRef, KernelError> {
        let numbers = || {
            values.iter().map(|value| match value {
                Value::Number(number) => Some(*number),
                _ => None,
            })
        };
        Ok(match self.output {
            Output::Boolean => Arc::new(
                values
                    .iter()
                    .map(|value| match value {
                        Value::Boolean(flag) => Some(*flag),
                        _ => None,
                    })
                    .collect::<BooleanArray>(),
            ),
            // `shortValue` của `Double` đi qua int
            Output::Short => Arc::new(
                numbers()
                    .map(|n| n.map(|n| n as i32 as i16))
                    .collect::<Int16Array>(),
            ),
            Output::Int => Arc::new(
                numbers()
                    .map(|n| n.map(|n| n as i32))
                    .collect::<Int32Array>(),
            ),
            Output::Long => Arc::new(
                numbers()
                    .map(|n| n.map(|n| n as i64))
                    .collect::<Int64Array>(),
            ),
            Output::Float => Arc::new(
                numbers()
                    .map(|n| n.map(|n| n as f32))
                    .collect::<Float32Array>(),
            ),
            Output::Double => Arc::new(numbers().collect::<Float64Array>()),
            Output::Text => Arc::new(
                values
                    .iter()
                    .map(|value| match value {
                        Value::Text(text) => Some(text.as_bytes()),
                        _ => None,
                    })
                    .collect::<BinaryArray>(),
            ),
            Output::List => {
                let DataType::List(field) = &self.data_type else {
                    return Err(EngineError::internal("xpath cần kiểu ARRAY").into());
                };
                let mut items = Vec::new();
                let mut lengths = Vec::with_capacity(values.len());
                let mut valid = Vec::with_capacity(values.len());
                for value in &values {
                    let list = match value {
                        Value::List(list) => Some(list),
                        _ => None,
                    };
                    valid.push(list.is_some());
                    lengths.push(list.map_or(0, Vec::len));
                    items.extend(
                        list.into_iter()
                            .flatten()
                            .map(|item| item.as_ref().map(String::as_bytes)),
                    );
                }
                let items: ArrayRef = Arc::new(items.into_iter().collect::<BinaryArray>());
                // Số nút không vượt số byte đầu vào nên offset không tràn
                let offsets = OffsetBuffer::from_lengths(lengths);
                let nulls = Some(NullBuffer::from(valid));
                Arc::new(ListArray::try_new(
                    Arc::clone(field),
                    offsets,
                    items,
                    nulls,
                )?)
            }
        })
    }
}

impl Kernel for XPath {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("xpath thiếu đối số"))?
            .as_binary::<i32>();
        let mut values = Vec::with_capacity(input.len());
        for row in 0..input.len() {
            // Chuỗi rỗng cho null như `XPathEvaluator`
            let skip = nulls.is_some_and(|n| n.is_null(row)) || input.value(row).is_empty();
            values.push(if skip {
                Value::Null
            } else {
                self.read(input.value(row)).ok_or(KernelError::Host)?
            });
        }
        self.build(values)
    }
}

/// `pattern` là đường dẫn đã bỏ dấu gạch đầu.
pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let kernel = match call.arg_types().as_slice() {
        [&DataType::Binary] => XPath::new(&call.data_type, &call.pattern),
        _ => None,
    };
    let kernel = kernel.ok_or_else(|| call.unsupported())?;
    Ok(call.null_intolerant(true, kernel))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(data_type: DataType, path: &str, xml: &str) -> Option<Value> {
        XPath::new(&data_type, path).unwrap().read(xml.as_bytes())
    }

    fn list_type() -> DataType {
        let field = arrow::datatypes::Field::new("element", DataType::Binary, true);
        DataType::List(Arc::new(field))
    }

    fn list(items: &[Option<&str>]) -> Option<Value> {
        let items = items.iter().map(|i| i.map(str::to_string)).collect();
        Some(Value::List(items))
    }

    /// Theo `XPathExpressionSuite` phần xpath_string và xpath.
    #[test]
    fn chuoi_va_danh_sach() {
        let xml = "<a><b>bb</b><c>cc</c></a>";
        for (path, wanted) in [("a", "bbcc"), ("a/b", "bb"), ("a/c", "cc"), ("a/d", "")] {
            let found = run(DataType::Binary, path, xml);
            assert_eq!(found, Some(Value::Text(wanted.to_string())), "{path}");
        }
        let xml = "<a><b>b1</b><b>b2</b><b>b3</b><c>c1</c><c>c2</c></a>";
        assert_eq!(run(list_type(), "a/text()", xml), list(&[]));
        let wanted = list(&[Some("b1"), Some("b2"), Some("b3")]);
        assert_eq!(run(list_type(), "a/b/text()", xml), wanted);
        assert_eq!(run(list_type(), "a", "<a></a>"), list(&[None]));
        let xml = "<a><b i='1'/><b/><b i='2'/></a>";
        assert_eq!(
            run(list_type(), "a/b/@i", xml),
            list(&[Some("1"), Some("2")])
        );
    }

    /// Theo `XPathExpressionSuite` phần số và boolean.
    #[test]
    fn so_va_boolean() {
        let yes = |found| Some(Value::Boolean(found));
        assert_eq!(run(DataType::Boolean, "a/b", "<a><b>b</b></a>"), yes(true));
        assert_eq!(run(DataType::Boolean, "a/c", "<a><b>b</b></a>"), yes(false));
        let text = "<a>this is not a number</a>";
        for data_type in [DataType::Int16, DataType::Float32] {
            let found = run(data_type, "a", text);
            assert!(
                matches!(found, Some(Value::Number(n)) if n.is_nan()),
                "{found:?}"
            );
        }
        let xml = "<a><b>1</b><b>2.5</b><c>8</c></a>";
        let found = run(DataType::Float64, "sum(a/b)", xml);
        assert_eq!(found, Some(Value::Number(3.5)));
        let found = run(DataType::Int64, "count(a/b)", xml);
        assert_eq!(found, Some(Value::Number(2.0)));
        assert_eq!(run(DataType::Int32, "a/d", xml), Some(Value::Number(0.0)));
        // Tập rỗng cho FLOAT, DOUBLE và tài liệu lỗi đều để Spark
        assert_eq!(run(DataType::Float64, "a/d", xml), None);
        assert_eq!(run(DataType::Binary, "a", "<a>/a>"), None);
        assert_eq!(run(DataType::Binary, "a", "<a><![CDATA[x]]></a>"), None);
    }

    #[test]
    fn doi_chuoi_sang_so() {
        for (text, wanted) in [(" -1.5\n", -1.5), ("7.", 7.0), (".25", 0.25), ("007", 7.0)] {
            assert_eq!(number(text), wanted, "{text:?}");
        }
        for text in ["", "+1", "1e3", "- 1", "1.2.3", ".", "-", "Infinity", "NaN"] {
            assert!(number(text).is_nan(), "{text:?}");
        }
    }

    #[test]
    fn duong_dan_ngoai_tap_con_bi_tu_choi() {
        for path in [
            "",
            "/a",
            "a//b",
            "a/*",
            "a[1]",
            "a/b = 'x'",
            "text()",
            "@i",
            "a/text()/b",
            "sum(a",
            "a/.",
        ] {
            assert!(Path::new(path).is_none(), "{path}");
        }
        assert!(XPath::new(&DataType::Binary, "count(a)").is_none());
    }
}
