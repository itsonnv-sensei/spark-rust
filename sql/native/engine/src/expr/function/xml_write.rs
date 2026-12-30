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

//! `to_xml` theo `StaxXmlGenerator`, `IndentingXMLStreamWriter` và Woodstox.
//! Chỗ nào không chắc Woodstox ghi ra sao thì JVM tính cả batch.

use std::io::Write as _;
use std::ops::Range;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use super::csv_text::parts;
use super::encoding::strings;
use super::json::java_double;
use super::json_parse::{parse_shape, Shape};
use super::json_write::{java_float, write_offset};
use super::string::MAX_BYTES;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::cast::write_date;
use crate::expr::decimal_cast::write_decimal;
use crate::expr::{ExprRef, TimeZone};
use crate::proto;

// Các bit của `index`, cùng số với phía JVM
const HAS_NULL_VALUE: i32 = 1;
const SECOND_OFFSET: i32 = 2;

const MICROS: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;
/// Số ngày của các năm từ 1 tới 9999.
const DAYS: std::ops::RangeInclusive<i64> = -719_162..=2_932_896;

type Step = std::result::Result<(), KernelError>;

#[derive(Debug)]
enum Node {
    Boolean,
    Byte,
    Short,
    Int,
    Long,
    Float,
    Double,
    Decimal(u32),
    Date,
    /// true khi là TIMESTAMP có múi giờ.
    Timestamp(bool),
    Text,
    List(Box<Node>),
    /// Khoá luôn là STRING.
    Map(Box<Node>),
    /// Các trường theo thứ tự ghi.
    Struct(Vec<Member>),
}

#[derive(Debug)]
struct Member {
    column: usize,
    name: String,
    node: Node,
}

/// Tên thuộc tính khi trường được ghi thành thuộc tính.
fn attribute_name<'a>(name: &'a str, prefix: &str, value_tag: &str) -> Option<&'a str> {
    name.strip_prefix(prefix).filter(|_| name != value_tag)
}

impl Node {
    fn new(data_type: &DataType, shape: &Shape, prefix: &str, value_tag: &str) -> Option<Self> {
        let child = |data_type: &DataType, shape: &Shape| {
            Self::new(data_type, shape, prefix, value_tag).map(Box::new)
        };
        Some(match (data_type, shape) {
            (DataType::Boolean, Shape::Leaf(b'p')) => Self::Boolean,
            (DataType::Int8, Shape::Leaf(b'p')) => Self::Byte,
            (DataType::Int16, Shape::Leaf(b'p')) => Self::Short,
            (DataType::Int32, Shape::Leaf(b'p')) => Self::Int,
            (DataType::Int64, Shape::Leaf(b'p')) => Self::Long,
            (DataType::Float32, Shape::Leaf(b'p')) => Self::Float,
            (DataType::Float64, Shape::Leaf(b'p')) => Self::Double,
            (&DataType::Decimal128(_, s), Shape::Leaf(b'p')) => {
                Self::Decimal(u32::try_from(s).ok()?)
            }
            (DataType::Date32, Shape::Leaf(b'p')) => Self::Date,
            (DataType::Timestamp(TimeUnit::Microsecond, zone), Shape::Leaf(b'p')) => {
                Self::Timestamp(zone.is_some())
            }
            (DataType::Binary, Shape::Leaf(b's')) => Self::Text,
            (DataType::List(field), Shape::List(element)) => {
                Self::List(child(field.data_type(), element.as_ref())?)
            }
            (DataType::Map(entries, _), Shape::Map(key, value)) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return None;
                };
                let [key_field, value_field] = &fields[..] else {
                    return None;
                };
                if key_field.data_type() != &DataType::Binary || **key != Shape::Leaf(b's') {
                    return None;
                }
                Self::Map(child(value_field.data_type(), value.as_ref())?)
            }
            (DataType::Struct(fields), Shape::Struct(names)) if fields.len() == names.len() => {
                let members = fields
                    .iter()
                    .zip(names)
                    .enumerate()
                    .map(|(column, (field, (name, shape)))| {
                        Some(Member {
                            column,
                            name: name.clone(),
                            node: Self::new(field.data_type(), shape, prefix, value_tag)?,
                        })
                    })
                    .collect::<Option<Vec<_>>>()?;
                // Thuộc tính ghi trước, giữ nguyên thứ tự trong mỗi nhóm
                let (mut ordered, elements): (Vec<_>, Vec<_>) = members
                    .into_iter()
                    .partition(|m| attribute_name(&m.name, prefix, value_tag).is_some());
                ordered.extend(elements);
                Self::Struct(ordered)
            }
            _ => return None,
        })
    }

    fn is_nested(&self) -> bool {
        matches!(self, Self::List(_) | Self::Map(_) | Self::Struct(_))
    }
}

/// Tên mà Woodstox chắc chắn nhận và ghi nguyên.
fn valid_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
        && !name
            .get(..3)
            .is_some_and(|head| head.eq_ignore_ascii_case("xml"))
}

/// Chữ mà Woodstox không phải thoát ký tự nào.
fn writable(text: &str, attribute: bool) -> bool {
    text.chars().all(|c| match c {
        '<' | '>' | '&' => false,
        '"' | '\'' => !attribute,
        '\u{0}'..='\u{1F}' | '\u{7F}'..='\u{9F}' | '\u{2028}' => false,
        c => c < '\u{FFFE}',
    })
}

/// Trạng thái ghi của một dòng.
struct Xml<'a> {
    out: &'a mut Vec<u8>,
    indent: &'a str,
    depth: usize,
    /// `insideElementWithChild` của bộ thụt lề.
    child: bool,
    /// Thẻ mở cuối chưa có dấu đóng.
    open: bool,
    /// Tên thuộc tính đã ghi cho thẻ đang mở.
    names: Vec<String>,
}

impl Xml<'_> {
    fn close(&mut self) {
        if self.open {
            self.out.push(b'>');
            self.open = false;
        }
    }

    fn raw(&mut self, text: &str) -> Step {
        self.close();
        self.out.extend_from_slice(text.as_bytes());
        if self.out.len() as u64 > MAX_BYTES {
            return Err(EngineError::BatchTooLarge.into());
        }
        Ok(())
    }

    fn new_line(&mut self) -> Step {
        self.raw("\n")?;
        for _ in 0..self.depth {
            self.raw(self.indent)?;
        }
        Ok(())
    }

    fn start(&mut self, name: &str) -> Step {
        if !valid_name(name) {
            return Err(KernelError::Host);
        }
        if !self.indent.is_empty() {
            self.child = false;
            if self.depth > 0 {
                self.new_line()?;
            }
            self.depth += 1;
        }
        self.close();
        self.out.push(b'<');
        self.out.extend_from_slice(name.as_bytes());
        self.open = true;
        self.names.clear();
        Ok(())
    }

    fn end(&mut self, name: &str) -> Step {
        if !self.indent.is_empty() {
            self.depth = self.depth.saturating_sub(1);
            if self.child {
                self.new_line()?;
            }
            self.child = true;
        }
        // Thẻ không có nội dung: không chắc Woodstox ghi dạng tự đóng hay đủ cặp
        if self.open {
            return Err(KernelError::Host);
        }
        self.out.extend_from_slice(b"</");
        self.out.extend_from_slice(name.as_bytes());
        self.out.push(b'>');
        Ok(())
    }

    fn attribute(&mut self, name: &str, value: &str) -> Step {
        let repeated = self.names.iter().any(|n| n == name);
        if !self.open || repeated || !valid_name(name) || !writable(value, true) {
            return Err(KernelError::Host);
        }
        self.names.push(name.to_string());
        for part in [" ", name, "=\"", value, "\""] {
            self.out.extend_from_slice(part.as_bytes());
        }
        Ok(())
    }

    fn text(&mut self, value: &str) -> Step {
        if value.is_empty() || !writable(value, false) {
            return Err(KernelError::Host);
        }
        self.raw(value)
    }
}

/// Các vị trí phần tử của một dòng ARRAY hay MAP.
fn span(offsets: &[i32], row: usize) -> Range<usize> {
    offsets[row] as usize..offsets[row + 1] as usize
}

#[derive(Debug)]
struct ToXml {
    root: Node,
    row_tag: String,
    prefix: String,
    value_tag: String,
    /// `arrayElementName`.
    item: String,
    null_value: Option<String>,
    indent: String,
    offset_seconds: bool,
    zone: Option<TimeZone>,
}

impl ToXml {
    /// `unit` gồm rowTag, prefix, valueTag, indent, arrayElementName, nullValue.
    fn new(
        data_type: &DataType,
        pattern: &str,
        unit: &str,
        flags: i32,
        zone: Option<TimeZone>,
    ) -> Option<Self> {
        let &[row_tag, prefix, value_tag, indent, item, null_value] = parts(unit)?.as_slice()
        else {
            return None;
        };
        let mut rest = pattern;
        let shape = parse_shape(&mut rest)?;
        let root = Node::new(data_type, &shape, prefix, value_tag)?;
        (!prefix.is_empty() && matches!(root, Node::Struct(_))).then(|| Self {
            root,
            row_tag: row_tag.to_string(),
            prefix: prefix.to_string(),
            value_tag: value_tag.to_string(),
            item: item.to_string(),
            null_value: (flags & HAS_NULL_VALUE != 0).then(|| null_value.to_string()),
            indent: indent.to_string(),
            offset_seconds: flags & SECOND_OFFSET != 0,
            zone,
        })
    }

    /// `yyyy-MM-dd'T'HH:mm:ss[.SSS][XXX]`, phần nghìn giây bị cắt chứ không làm tròn.
    fn timestamp(&self, micros: i64, zoned: bool) -> Option<String> {
        let seconds = micros.div_euclid(MICROS);
        let offset = if zoned {
            self.zone.as_ref()?.offset_at(seconds)
        } else {
            0
        };
        let local = seconds.checked_add(offset)?;
        let days = local.div_euclid(SECONDS_PER_DAY);
        if !DAYS.contains(&days) {
            return None;
        }
        let mut out = Vec::new();
        write_date(&mut out, days as i32).ok()?;
        let time = local.rem_euclid(SECONDS_PER_DAY);
        let (hour, minute, second) = (time / 3600, time / 60 % 60, time % 60);
        let millis = micros.rem_euclid(MICROS) / 1000;
        write!(out, "T{hour:02}:{minute:02}:{second:02}.{millis:03}").ok()?;
        if zoned {
            write_offset(&mut out, offset, self.offset_seconds).ok()?;
        }
        String::from_utf8(out).ok()
    }

    /// `toString` của giá trị vô hướng, thuộc tính ghi ngày giờ bằng số bên trong Spark.
    fn scalar(
        &self,
        node: &Node,
        array: &dyn Array,
        row: usize,
        attribute: bool,
    ) -> Option<String> {
        Some(match node {
            Node::Boolean => array.as_boolean().value(row).to_string(),
            Node::Byte => array.as_primitive::<Int8Type>().value(row).to_string(),
            Node::Short => array.as_primitive::<Int16Type>().value(row).to_string(),
            Node::Int => array.as_primitive::<Int32Type>().value(row).to_string(),
            Node::Long => array.as_primitive::<Int64Type>().value(row).to_string(),
            Node::Float => java_float(array.as_primitive::<Float32Type>().value(row)),
            Node::Double => {
                let value = array.as_primitive::<Float64Type>().value(row);
                if value.is_finite() {
                    java_double(value)
                } else if value.is_nan() {
                    "NaN".to_string()
                } else if value > 0.0 {
                    "Infinity".to_string()
                } else {
                    "-Infinity".to_string()
                }
            }
            &Node::Decimal(scale) => {
                let value = array.as_primitive::<Decimal128Type>().value(row);
                let mut out = Vec::new();
                write_decimal(&mut out, value, scale, false).ok()?;
                String::from_utf8(out).ok()?
            }
            Node::Date => {
                let days = array.as_primitive::<Date32Type>().value(row);
                if attribute {
                    days.to_string()
                } else {
                    let mut out = Vec::new();
                    DAYS.contains(&i64::from(days)).then_some(())?;
                    write_date(&mut out, days).ok()?;
                    String::from_utf8(out).ok()?
                }
            }
            &Node::Timestamp(zoned) => {
                let micros = array.as_primitive::<TimestampMicrosecondType>().value(row);
                if attribute {
                    micros.to_string()
                } else {
                    self.timestamp(micros, zoned)?
                }
            }
            Node::Text => std::str::from_utf8(array.as_binary::<i32>().value(row))
                .ok()?
                .to_string(),
            Node::List(_) | Node::Map(_) | Node::Struct(_) => return None,
        })
    }

    /// `writeElement`.
    fn content(&self, xml: &mut Xml, node: &Node, array: &dyn Array, row: usize) -> Step {
        if array.is_null(row) {
            return xml.text(self.null_value.as_deref().ok_or(KernelError::Host)?);
        }
        match node {
            Node::List(element) => {
                let list = array.as_list::<i32>();
                for i in span(list.value_offsets(), row) {
                    self.child(xml, &self.item, element, list.values().as_ref(), i)?;
                }
            }
            Node::Map(value) => {
                let map = array.as_map();
                let keys = map.keys().as_binary::<i32>();
                // Thuộc tính ghi trước các thẻ con
                for attributes in [true, false] {
                    for i in span(map.value_offsets(), row) {
                        let key =
                            std::str::from_utf8(keys.value(i)).map_err(|_| KernelError::Host)?;
                        let found = attribute_name(key, &self.prefix, &self.value_tag);
                        if found.is_some() != attributes {
                            continue;
                        }
                        // Khoá trùng valueTag mà giá trị lồng nhau thì không đoán
                        if key == self.value_tag && value.is_nested() {
                            return Err(KernelError::Host);
                        }
                        self.child(xml, key, value, map.values().as_ref(), i)?;
                    }
                }
            }
            Node::Struct(members) => {
                let columns = array.as_struct().columns();
                for member in members {
                    let column = columns
                        .get(member.column)
                        .ok_or_else(|| EngineError::internal("to_xml thiếu cột của STRUCT"))?;
                    self.child(xml, &member.name, &member.node, column.as_ref(), row)?;
                }
            }
            _ => {
                let text = self.scalar(node, array, row, false);
                xml.text(&text.ok_or(KernelError::Host)?)?;
            }
        }
        Ok(())
    }

    /// `writeChild`: thuộc tính, mảng trải thành nhiều thẻ, còn lại là một thẻ.
    fn child(&self, xml: &mut Xml, name: &str, node: &Node, array: &dyn Array, row: usize) -> Step {
        if let Some(key) = attribute_name(name, &self.prefix, &self.value_tag) {
            if !array.is_null(row) {
                let value = self.scalar(node, array, row, true);
                return xml.attribute(key, &value.ok_or(KernelError::Host)?);
            }
            return match &self.null_value {
                Some(value) => xml.attribute(key, value),
                None => Ok(()),
            };
        }
        match node {
            Node::List(element) if !array.is_null(row) => {
                let list = array.as_list::<i32>();
                for i in span(list.value_offsets(), row) {
                    self.child_element(xml, name, element, list.values().as_ref(), i)?;
                }
                Ok(())
            }
            _ => self.child_element(xml, name, node, array, row),
        }
    }

    /// `writeChildElement`: giá trị null chỉ được ghi khi có nullValue.
    fn child_element(
        &self,
        xml: &mut Xml,
        name: &str,
        node: &Node,
        array: &dyn Array,
        row: usize,
    ) -> Step {
        if array.is_null(row) && self.null_value.is_none() {
            return Ok(());
        }
        if name == self.value_tag {
            return self.content(xml, node, array, row);
        }
        xml.start(name)?;
        self.content(xml, node, array, row)?;
        xml.end(name)
    }

    /// Một dòng thành một tài liệu.
    fn write(&self, rows: &dyn Array, row: usize, out: &mut Vec<u8>) -> Step {
        let mut xml = Xml {
            out,
            indent: &self.indent,
            depth: 0,
            child: false,
            open: false,
            names: Vec::new(),
        };
        self.child_element(&mut xml, &self.row_tag, &self.root, rows, row)?;
        if self.indent.is_empty() {
            xml.raw("\n")?;
        }
        Ok(())
    }
}

impl Kernel for ToXml {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("to_xml thiếu đối số"))?;
        strings(input.len(), nulls, |row, out| {
            self.write(input.as_ref(), row, out)?;
            Ok(true)
        })
    }
}

/// `pattern` là cây tên trường, `unit` là các option dạng chuỗi, `index` là các cờ.
pub(super) fn compile(call: Call, zones: &[proto::TimeZoneRules]) -> Result<ExprRef> {
    let zone = match zones {
        [rules] => Some(TimeZone::new(rules)?),
        _ => None,
    };
    let kernel = match call.arg_types().as_slice() {
        [data_type] if call.data_type == DataType::Binary => {
            ToXml::new(data_type, &call.pattern, &call.unit, call.index, zone)
        }
        _ => None,
    };
    let kernel = kernel.ok_or_else(|| call.unsupported())?;
    Ok(call.null_intolerant(true, kernel))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int32Array, ListArray, StringArray, StructArray};
    use arrow::datatypes::Field;

    use super::*;

    const UNIT: &str = "3:ROW1:_6:_VALUE4:    4:item0:";
    const FLAT: &str = "3:ROW1:_6:_VALUE0:4:item0:";

    fn structure(columns: Vec<(&str, ArrayRef)>) -> StructArray {
        let columns: Vec<_> = columns
            .into_iter()
            .map(|(name, array)| {
                let field = Field::new(name, array.data_type().clone(), true);
                (Arc::new(field), array)
            })
            .collect();
        StructArray::from(columns)
    }

    fn strings_of(values: &[Option<&str>]) -> ArrayRef {
        let bytes: Vec<_> = values.iter().map(|v| v.map(str::as_bytes)).collect();
        Arc::new(arrow::array::BinaryArray::from(bytes))
    }

    fn ints(values: &[Option<i32>]) -> ArrayRef {
        Arc::new(Int32Array::from(values.to_vec()))
    }

    fn write(data: &StructArray, shape: &str, unit: &str, flags: i32) -> Option<String> {
        let to = ToXml::new(data.data_type(), shape, unit, flags, None).unwrap();
        let mut out = Vec::new();
        to.write(data, 0, &mut out).ok()?;
        String::from_utf8(out).ok()
    }

    /// Ví dụ trong phần mô tả của `StructsToXml`.
    #[test]
    fn thut_le_nhu_vi_du_cua_spark() {
        let data = structure(vec![("a", ints(&[Some(1)])), ("b", ints(&[Some(2)]))]);
        let wanted = "<ROW>\n    <a>1</a>\n    <b>2</b>\n</ROW>";
        assert_eq!(
            write(&data, "S2;1:ap1:bp", UNIT, 0).as_deref(),
            Some(wanted)
        );
        let flat = "<ROW><a>1</a><b>2</b></ROW>\n";
        assert_eq!(write(&data, "S2;1:ap1:bp", FLAT, 0).as_deref(), Some(flat));
    }

    /// Thuộc tính đứng trước, ARRAY thành thẻ lặp như `StaxXmlGenerator.writeChild`.
    #[test]
    fn thuoc_tinh_mang_va_long_nhau() {
        let items = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![
            Some(3),
            None,
            Some(4),
        ])]);
        let inner = structure(vec![
            ("_VALUE", strings_of(&[Some("t")])),
            ("_k", ints(&[Some(5)])),
        ]);
        let data = structure(vec![
            ("s", Arc::new(inner) as ArrayRef),
            ("l", Arc::new(items) as ArrayRef),
            ("n", ints(&[None])),
            ("_id", ints(&[Some(7)])),
        ]);
        let shape = "S4;1:sS2;6:_VALUEs2:_kp1:lLp1:np3:_idp";
        let wanted = "<ROW id=\"7\">\n    <s k=\"5\">t</s>\n    <l>3</l>\n    <l>4</l>\n</ROW>";
        assert_eq!(write(&data, shape, UNIT, 0).as_deref(), Some(wanted));
        let unit = "3:ROW1:_6:_VALUE0:4:item2:NA";
        let wanted = "<ROW id=\"7\"><s k=\"5\">t</s><l>3</l><l>NA</l><l>4</l><n>NA</n></ROW>\n";
        let found = write(&data, shape, unit, HAS_NULL_VALUE);
        assert_eq!(found.as_deref(), Some(wanted));
    }

    #[test]
    fn cho_khong_chac_de_spark() {
        for text in ["", "a<b", "a&b", "a>b", "a\nb", "\u{1F600}", "\u{2028}"] {
            let data = structure(vec![("s", strings_of(&[Some(text)]))]);
            assert_eq!(write(&data, "S1;1:ss", UNIT, 0), None, "{text:?}");
        }
        let data = structure(vec![("s", strings_of(&[Some("Tiếng \"Việt\"")]))]);
        assert!(write(&data, "S1;1:ss", UNIT, 0).is_some());
        // Mọi trường null nên thẻ rỗng
        let data = structure(vec![("s", strings_of(&[None]))]);
        assert_eq!(write(&data, "S1;1:ss", UNIT, 0), None);
        let data = structure(vec![("a b", ints(&[Some(1)]))]);
        assert_eq!(write(&data, "S1;3:a bp", UNIT, 0), None);
        let data = structure(vec![(
            "a",
            Arc::new(StringArray::from(vec!["x"])) as ArrayRef,
        )]);
        assert!(ToXml::new(data.data_type(), "S1;1:as", UNIT, 0, None).is_none());
    }
}
