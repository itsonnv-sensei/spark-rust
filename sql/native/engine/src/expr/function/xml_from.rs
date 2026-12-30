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

//! `from_xml` theo `StaxXmlParser` của Spark. Bản ghi không chắc giống thì JVM tính cả batch.

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, TimeUnit};

use super::csv_text::parts;
use super::json_parse::{parse_shape, Shape};
use super::json_record::{build, parse_date, parse_timestamp, Cell};
use super::string::MAX_BYTES;
use super::xml_reader::{is_space, normalize, parse, Element, Node};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::{java_decimal, java_parse_double, java_parse_float, ExprRef, TimeZone};
use crate::proto;

// Các bit của `index`, cùng số với phía JVM
const EXCLUDE_ATTRIBUTE: i32 = 1;
const TRIM: i32 = 2;
const CASE_SENSITIVE: i32 = 4;
const HAS_NULL_VALUE: i32 = 8;

/// Số ô tối đa của các STRUCT con trong một dòng.
const MAX_CELLS: usize = 1 << 20;
const MICROS: i64 = 1_000_000;

/// Kiểu đích của một trường.
#[derive(Debug)]
enum Target {
    Boolean,
    /// BYTE và SHORT đọc bằng `toByte`, `toShort` nên nhận cả giá trị nhỏ nhất.
    Narrow(i64, i64),
    /// INT và LONG bị Spark bỏ dấu rồi mới đổi, nên giá trị nhỏ nhất là bản ghi hỏng.
    Signed(i64),
    Float,
    Double,
    Decimal(u8, i8),
    Text,
    Date,
    /// true là TIMESTAMP, false là TIMESTAMP_NTZ.
    Timestamp(bool),
    List(Box<Target>),
    Struct(Record),
}

/// Một STRUCT đích.
#[derive(Debug)]
struct Record {
    fields: Vec<(String, Target)>,
    /// Vị trí trường mang đúng tên valueTag.
    value: Option<usize>,
}

/// `skip` là cột bản ghi hỏng, bộ đọc của Spark không thấy cột này.
fn record(
    data_type: &DataType,
    shape: &Shape,
    value_tag: &str,
    skip: Option<usize>,
) -> Option<Record> {
    let (DataType::Struct(fields), Shape::Struct(names)) = (data_type, shape) else {
        return None;
    };
    if fields.len() != names.len() {
        return None;
    }
    let fields = fields
        .iter()
        .zip(names)
        .enumerate()
        .filter(|(i, _)| Some(*i) != skip)
        .map(|(_, (field, (name, shape)))| {
            Some((name.clone(), target(field.data_type(), shape, value_tag)?))
        })
        .collect::<Option<Vec<_>>>()?;
    if fields.is_empty() {
        return None;
    }
    let value = fields.iter().position(|(name, _)| name == value_tag);
    Some(Record { fields, value })
}

fn target(data_type: &DataType, shape: &Shape, value_tag: &str) -> Option<Target> {
    Some(match (data_type, shape) {
        (DataType::Struct(_), Shape::Struct(_)) => {
            Target::Struct(record(data_type, shape, value_tag, None)?)
        }
        (DataType::List(field), Shape::List(element)) => {
            match target(field.data_type(), element, value_tag)? {
                Target::List(_) => return None,
                item => Target::List(Box::new(item)),
            }
        }
        (other, Shape::Leaf(tag)) => match other {
            DataType::Boolean => Target::Boolean,
            DataType::Int8 => Target::Narrow(i8::MIN.into(), i8::MAX.into()),
            DataType::Int16 => Target::Narrow(i16::MIN.into(), i16::MAX.into()),
            DataType::Int32 => Target::Signed(i32::MAX.into()),
            DataType::Int64 => Target::Signed(i64::MAX),
            DataType::Float32 => Target::Float,
            DataType::Float64 => Target::Double,
            DataType::Decimal128(p, s) if *s >= 0 => Target::Decimal(*p, *s),
            DataType::Binary if *tag == b's' => Target::Text,
            DataType::Date32 => Target::Date,
            DataType::Timestamp(TimeUnit::Microsecond, zone) => Target::Timestamp(zone.is_some()),
            _ => return None,
        },
        _ => return None,
    })
}

/// true, false, 1, 0 không phân biệt hoa thường như `parseXmlBoolean`.
fn boolean(text: &str) -> Option<bool> {
    if text == "1" || text.eq_ignore_ascii_case("true") {
        Some(true)
    } else {
        (text == "0" || text.eq_ignore_ascii_case("false")).then_some(false)
    }
}

/// Tách một dấu đứng đầu.
fn split_sign(text: &str) -> (bool, &str) {
    match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    }
}

/// Chuỗi khác rỗng chỉ gồm chữ số ASCII.
fn digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
}

/// Dạng `123`, `1.5`, `.5` hay `1.`, có thể kèm số mũ. Java nhận thêm dạng khác thì để Spark.
fn decimal_number(text: &str) -> bool {
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, Some(split_sign(exponent).1)),
        None => (text, None),
    };
    if exponent.is_some_and(|e| !digits(e)) {
        return false;
    }
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    (!whole.is_empty() || !fraction.is_empty())
        && whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
}

/// `new BigDecimal` sau khi bỏ mọi dấu phẩy, số mũ dài thì để Spark.
fn decimal(text: &str, precision: u8, scale: i8) -> Option<i128> {
    let plain = text.replace(',', "");
    let (_, number) = split_sign(&plain);
    let exponent = number.find(['e', 'E']).map_or(0, |at| number.len() - at);
    if !decimal_number(number) || exponent > 6 {
        return None;
    }
    java_decimal(plain.as_bytes(), precision, scale)
}

fn push(cell: &mut Cell, value: Cell) {
    match cell {
        Cell::List(items) => items.push(value),
        _ => *cell = Cell::List(vec![value]),
    }
}

/// Số byte và số phần tử gần đúng mà một giá trị chiếm trong mảng Arrow.
fn weight(cell: &Cell) -> u64 {
    match cell {
        Cell::Bytes(bytes) => bytes.len() as u64 + 1,
        Cell::List(items) | Cell::Struct(items) => items.iter().map(weight).sum::<u64>() + 1,
        _ => 1,
    }
}

#[derive(Debug)]
struct FromXml {
    root: Record,
    data_type: DataType,
    /// Vị trí cột bản ghi hỏng, bản ghi đúng để null.
    corrupt: Option<usize>,
    prefix: String,
    null_value: Option<String>,
    flags: i32,
    zone: Option<TimeZone>,
}

impl FromXml {
    /// `unit` gồm prefix, valueTag, nullValue theo dạng `<số byte>:<nội dung>`.
    fn new(
        data_type: &DataType,
        pattern: &str,
        unit: &str,
        count: i32,
        flags: i32,
        zone: Option<TimeZone>,
    ) -> Option<Self> {
        let &[prefix, value_tag, null_value] = parts(unit)?.as_slice() else {
            return None;
        };
        let mut rest = pattern;
        let shape = parse_shape(&mut rest)?;
        let corrupt = usize::try_from(count).ok();
        if let (Some(at), DataType::Struct(fields)) = (corrupt, data_type) {
            if fields.get(at)?.data_type() != &DataType::Binary {
                return None;
            }
        }
        Some(Self {
            root: record(data_type, &shape, value_tag, corrupt)?,
            data_type: data_type.clone(),
            corrupt,
            prefix: prefix.to_string(),
            null_value: (flags & HAS_NULL_VALUE != 0).then(|| null_value.to_string()),
            flags,
            zone,
        })
    }

    fn has(&self, flag: i32) -> bool {
        self.flags & flag != 0
    }

    fn is_null(&self, text: &str) -> bool {
        self.null_value.as_deref() == Some(text)
    }

    /// Vị trí trường mang tên này, theo phân biệt hoa thường của phiên.
    fn find(&self, record: &Record, name: &str) -> Option<usize> {
        let exact = self.has(CASE_SENSITIVE);
        record
            .fields
            .iter()
            .position(|(field, _)| field == name || (!exact && field.eq_ignore_ascii_case(name)))
    }

    /// Bỏ một dấu như `signSafeToInt`. Phần còn lại trùng nullValue thì Spark cho 0.
    fn unsigned<'a>(&self, text: &'a str) -> Option<(bool, &'a str)> {
        let (negative, number) = split_sign(text);
        (!self.is_null(number)).then_some((negative, number))
    }

    /// Dạng chuẩn `yyyy-MM-dd[T ]HH:mm:ss[.f]`, thiếu chênh lệch thì theo múi giờ của phiên.
    fn timestamp(&self, text: &[u8], zoned: bool) -> Option<i64> {
        if !zoned {
            return parse_timestamp(text, false);
        }
        parse_timestamp(text, true).or_else(|| {
            let local = parse_timestamp(text, false)?;
            self.zone
                .as_ref()?
                .local_to_utc(local.div_euclid(MICROS))
                .checked_mul(MICROS)?
                .checked_add(local.rem_euclid(MICROS))
        })
    }

    /// `convertTo` cho một đoạn chữ hoặc giá trị thuộc tính, None khi phải nhờ JVM.
    fn value(&self, target: &Target, raw: &str) -> Option<Cell> {
        let text = if self.has(TRIM) {
            raw.trim_matches(|c: char| c <= ' ')
        } else {
            raw
        };
        if self.is_null(text) {
            return Some(Cell::Null);
        }
        Some(match target {
            Target::Boolean => Cell::Boolean(boolean(text)?),
            &Target::Narrow(low, high) => {
                if !digits(split_sign(text).1) {
                    return None;
                }
                let value = text.parse::<i64>().ok();
                Cell::Int(value.filter(|v| (low..=high).contains(v))?)
            }
            &Target::Signed(high) => {
                let (negative, number) = self.unsigned(text)?;
                if !digits(number) {
                    return None;
                }
                let value = number.parse::<i64>().ok().filter(|v| *v <= high)?;
                Cell::Int(if negative { -value } else { value })
            }
            Target::Float => {
                let (negative, number) = self.unsigned(text)?;
                if !decimal_number(number) {
                    return None;
                }
                let value = java_parse_float(number.as_bytes())?;
                Cell::Double(f64::from(if negative { -value } else { value }))
            }
            Target::Double => {
                let (negative, number) = self.unsigned(text)?;
                if !decimal_number(number) {
                    return None;
                }
                let value = java_parse_double(number.as_bytes())?;
                Cell::Double(if negative { -value } else { value })
            }
            &Target::Decimal(precision, scale) => Cell::Decimal(decimal(text, precision, scale)?),
            Target::Text => Cell::Bytes(text.as_bytes().to_vec()),
            Target::Date => Cell::Int(parse_date(text.as_bytes())?),
            &Target::Timestamp(zoned) => Cell::Int(self.timestamp(text.as_bytes(), zoned)?),
            Target::List(_) | Target::Struct(_) => return None,
        })
    }

    /// Phần tử lá theo `convertField`, có thẻ con thì để Spark.
    fn leaf(&self, target: &Target, element: &Element) -> Option<Cell> {
        let string = matches!(target, Target::Text);
        match element.children.as_slice() {
            // Thẻ rỗng là chuỗi rỗng, riêng khi nullValue rỗng thì là null
            [] if string && !self.is_null("") => Some(Cell::Bytes(Vec::new())),
            [] => Some(Cell::Null),
            [Node::Text(data)] if !string && is_space(data) => Some(Cell::Null),
            [Node::Text(data)] => self.value(target, data),
            _ => None,
        }
    }

    /// Thuộc tính thành trường có tên là prefix cộng tên thuộc tính.
    fn attributes(&self, record: &Record, element: &Element, cells: &mut [Cell]) -> Option<()> {
        if self.has(EXCLUDE_ATTRIBUTE) {
            return Some(());
        }
        for (name, value) in &element.attributes {
            let key = format!("{}{name}", self.prefix);
            let Some(at) = self.find(record, &key) else {
                continue;
            };
            let (cell, (field, target)) = (cells.get_mut(at)?, record.fields.get(at)?);
            // Khác hoa thường thì thứ tự đè giá trị của Spark phụ thuộc bảng băm
            if *field != key {
                return None;
            }
            *cell = self.value(target, value)?;
        }
        Some(())
    }

    /// `convertObject`: thẻ lạ bị bỏ, trường thường lặp lại thì lấy giá trị cuối.
    fn object(
        &self,
        record: &Record,
        element: &Element,
        cells: &mut [Cell],
        budget: &mut usize,
    ) -> Option<()> {
        for child in &element.children {
            match child {
                Node::Text(text) if is_space(text) => {}
                Node::Text(text) => {
                    let Some(at) = record.value else {
                        continue;
                    };
                    let (cell, (_, target)) = (cells.get_mut(at)?, record.fields.get(at)?);
                    match target {
                        Target::List(item) => push(cell, self.value(item, text)?),
                        Target::Struct(_) => return None,
                        other => *cell = self.value(other, text)?,
                    }
                }
                Node::Element(child) => {
                    let Some(at) = self.find(record, child.name) else {
                        continue;
                    };
                    let (cell, (_, target)) = (cells.get_mut(at)?, record.fields.get(at)?);
                    match target {
                        Target::Struct(inner) => *cell = self.nested(inner, child, budget)?,
                        Target::List(item) => {
                            let value = match item.as_ref() {
                                Target::Struct(inner) => self.nested(inner, child, budget)?,
                                other => self.leaf(other, child)?,
                            };
                            push(cell, value);
                        }
                        other => *cell = self.leaf(other, child)?,
                    }
                }
            }
        }
        Some(())
    }

    /// `convertObjectWithAttributes`: thuộc tính áp sau các nút con và đè lên.
    fn nested(&self, record: &Record, element: &Element, budget: &mut usize) -> Option<Cell> {
        *budget = budget.checked_sub(record.fields.len())?;
        let mut cells = vec![Cell::Null; record.fields.len()];
        self.object(record, element, &mut cells, budget)?;
        self.attributes(record, element, &mut cells)?;
        Some(Cell::Struct(cells))
    }

    /// Một tài liệu thành một STRUCT, None khi phải nhờ JVM.
    fn read(&self, bytes: &[u8]) -> Option<Cell> {
        let text = normalize(bytes)?;
        let document = parse(&text)?;
        let mut cells = vec![Cell::Null; self.root.fields.len()];
        let mut budget = MAX_CELLS;
        // Ở gốc thì ngược lại: thuộc tính trước, thẻ con đè lên
        self.attributes(&self.root, &document.root, &mut cells)?;
        self.object(&self.root, &document.root, &mut cells, &mut budget)?;
        if let Some(at) = self.corrupt {
            cells.insert(at.min(cells.len()), Cell::Null);
        }
        Some(Cell::Struct(cells))
    }
}

impl Kernel for FromXml {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("from_xml thiếu đối số"))?
            .as_binary::<i32>();
        let mut cells = Vec::with_capacity(input.len());
        let mut size = 0_u64;
        for row in 0..input.len() {
            if nulls.is_some_and(|n| n.is_null(row)) {
                cells.push(Cell::Null);
                continue;
            }
            // Bản ghi hỏng và chỗ không chắc đều để JVM tính, lỗi cũng do JVM ném
            let cell = self.read(input.value(row)).ok_or(KernelError::Host)?;
            size += weight(&cell);
            if size > MAX_BYTES {
                return Err(EngineError::BatchTooLarge.into());
            }
            cells.push(cell);
        }
        Ok(build(&self.data_type, cells)?)
    }
}

/// `pattern` là cây tên trường, `count` là cột bản ghi hỏng, `index` là các cờ.
pub(super) fn compile(call: Call, zones: &[proto::TimeZoneRules]) -> Result<ExprRef> {
    if call.arg_types().as_slice() != [&DataType::Binary] {
        return Err(call.unsupported());
    }
    let zone = match zones {
        [rules] => Some(TimeZone::new(rules)?),
        _ => None,
    };
    let kernel = FromXml::new(
        &call.data_type,
        &call.pattern,
        &call.unit,
        call.count,
        call.index,
        zone,
    )
    .ok_or_else(|| call.unsupported())?;
    Ok(call.null_intolerant(true, kernel))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{Field, Fields};

    use super::*;

    const UNIT: &str = "1:_6:_VALUE0:";

    fn structure(fields: &[(&str, DataType)]) -> DataType {
        let fields: Vec<_> = fields
            .iter()
            .map(|(name, data_type)| Field::new(*name, data_type.clone(), true))
            .collect();
        DataType::Struct(Fields::from(fields))
    }

    fn list(element: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("element", element, true)))
    }

    fn reader(fields: &[(&str, DataType)], shape: &str) -> FromXml {
        FromXml::new(&structure(fields), shape, UNIT, -1, TRIM, None).unwrap()
    }

    fn read(from: &FromXml, xml: &str) -> Option<Vec<Cell>> {
        match from.read(xml.as_bytes())? {
            Cell::Struct(cells) => Some(cells),
            _ => None,
        }
    }

    fn text(value: &str) -> Cell {
        Cell::Bytes(value.as_bytes().to_vec())
    }

    /// Theo ví dụ của `XmlToStructs` và `XmlExpressionsSuite`.
    #[test]
    fn kieu_nguyen_thuy() {
        let from = reader(
            &[("a", DataType::Int32), ("b", DataType::Float64)],
            "S2;1:ap1:bp",
        );
        let row = read(&from, "<p><a>1</a><b>0.8</b></p>");
        assert_eq!(row, Some(vec![Cell::Int(1), Cell::Double(0.8)]));
        let zero = read(&from, "<p><b>-0.0</b></p>");
        assert_eq!(format!("{zero:?}"), "Some([Null, Double(-0.0)])");
        // Thẻ thiếu và thẻ rỗng là null, thẻ lặp lấy giá trị cuối
        let row = read(&from, "<p><a>1</a><x><a>9</a></x><a> +7 </a><b/></p>");
        assert_eq!(row, Some(vec![Cell::Int(7), Cell::Null]));
    }

    #[test]
    fn mang_thuoc_tinh_va_the_gia_tri() {
        let inner = structure(&[("_x", DataType::Int32), ("_VALUE", DataType::Binary)]);
        let from = reader(
            &[
                ("_id", DataType::Int64),
                ("a", list(DataType::Int32)),
                ("s", inner),
            ],
            "S3;3:_idp1:aLp1:sS2;2:_xp6:_VALUEs",
        );
        let row = read(&from, "<r id='7'><a>1</a><s x=\"2\">t<y/></s><a>3</a></r>");
        let inner = Cell::Struct(vec![Cell::Int(2), text("t")]);
        let items = Cell::List(vec![Cell::Int(1), Cell::Int(3)]);
        assert_eq!(row, Some(vec![Cell::Int(7), items, inner]));
        let empty = Cell::Struct(vec![Cell::Null, Cell::Null]);
        let row = read(&from, "<r><s>  </s></r>");
        assert_eq!(row, Some(vec![Cell::Null, Cell::Null, empty]));
    }

    #[test]
    fn chuoi_rong_va_null_value() {
        let fields = [("s", DataType::Binary), ("i", DataType::Int32)];
        let from = reader(&fields, "S2;1:ss1:ip");
        let row = read(&from, "<r><s/><i>  </i></r>");
        assert_eq!(row, Some(vec![text(""), Cell::Null]));
        let flags = TRIM | HAS_NULL_VALUE;
        let unit = "1:_6:_VALUE2:NA";
        let from = FromXml::new(&structure(&fields), "S2;1:ss1:ip", unit, -1, flags, None).unwrap();
        let row = read(&from, "<r><s> NA </s><i>NA</i></r>");
        assert_eq!(row, Some(vec![Cell::Null, Cell::Null]));
    }

    /// Giới hạn theo `signSafeToInt` và `castTo` của `StaxXmlParser`.
    #[test]
    fn gia_tri_le_va_ban_ghi_hong() {
        let fields = [("b", DataType::Int8), ("i", DataType::Int32)];
        let from = reader(&fields, "S2;1:bp1:ip");
        let row = read(&from, "<r><b>-128</b><i>-2147483647</i></r>");
        assert_eq!(row, Some(vec![Cell::Int(-128), Cell::Int(-2_147_483_647)]));
        for xml in [
            "<r><i>-2147483648</i></r>",
            "<r><b>128</b></r>",
            "<r><i>1.5</i></r>",
            "<r><i>--1</i></r>",
            "<r><i><j>1</j></i></r>",
            "<r>",
            "",
        ] {
            assert_eq!(read(&from, xml), None, "{xml}");
        }
    }

    #[test]
    fn ngay_gio_va_cot_ban_ghi_hong() {
        let zoned = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let fields = [
            ("_c", DataType::Binary),
            ("d", DataType::Date32),
            ("t", zoned),
        ];
        let from =
            FromXml::new(&structure(&fields), "S3;2:_cs1:dp1:tp", UNIT, 0, TRIM, None).unwrap();
        let row = read(&from, "<r><d>1970-01-02</d><t>1970-01-01T00:00:01Z</t></r>");
        assert_eq!(row, Some(vec![Cell::Null, Cell::Int(1), Cell::Int(MICROS)]));
        // Không có múi giờ của phiên thì không đoán
        assert_eq!(read(&from, "<r><t>1970-01-01 00:00:01</t></r>"), None);
    }
}
