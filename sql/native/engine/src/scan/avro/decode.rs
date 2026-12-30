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

//! Giải mã dữ liệu nhị phân Avro thẳng vào các cột Arrow.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int32Array, Int64Array, ListArray, MapArray, StructArray, TimestampMicrosecondArray,
};
use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, TimeUnit};

use super::schema::Node;
use crate::rebase::{self, Rebase};

pub(crate) type Decoded<T> = std::result::Result<T, &'static str>;

const EOF: &str = "dữ liệu Avro bị cắt cụt";
const WRONG_TYPE: &str = "cột không khớp cách giải mã";
/// Số phần tử tối đa của một mảng hoặc map, chặn dữ liệu hỏng khai phần tử dài 0 byte.
const MAX_ITEMS: usize = 1 << 26;
const DAY_MILLIS: i64 = 86_400_000;
const DAY_MICROS: i64 = 86_400_000_000;

/// Đọc các giá trị nhị phân như `BinaryDecoder` của Avro.
pub(crate) struct Input<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Input<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    pub(crate) fn position(&self) -> usize {
        self.pos
    }

    pub(crate) fn take(&mut self, length: usize) -> Decoded<&'a [u8]> {
        let end = self.pos.checked_add(length).ok_or(EOF)?;
        let part = self.data.get(self.pos..end).ok_or(EOF)?;
        self.pos = end;
        Ok(part)
    }

    fn byte(&mut self) -> Decoded<u8> {
        let byte = *self.data.get(self.pos).ok_or(EOF)?;
        self.pos += 1;
        Ok(byte)
    }

    /// Số zigzag tối đa 10 byte.
    pub(crate) fn long(&mut self) -> Decoded<i64> {
        let mut bits = 0_u64;
        for shift in (0..70).step_by(7) {
            let byte = self.byte()?;
            bits |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok((bits >> 1) as i64 ^ -((bits & 1) as i64));
            }
        }
        Err("số nguyên Avro không hợp lệ")
    }

    /// Số zigzag tối đa 5 byte, bit thừa bị bỏ như Java.
    pub(crate) fn int(&mut self) -> Decoded<i32> {
        let mut bits = 0_u32;
        for shift in (0..35).step_by(7) {
            let byte = self.byte()?;
            bits |= u32::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok((bits >> 1) as i32 ^ -((bits & 1) as i32));
            }
        }
        Err("số nguyên Avro không hợp lệ")
    }

    pub(crate) fn bytes(&mut self) -> Decoded<&'a [u8]> {
        let length = usize::try_from(self.long()?).map_err(|_| "độ dài âm")?;
        self.take(length)
    }

    fn array<const N: usize>(&mut self) -> Decoded<[u8; N]> {
        self.take(N)?.try_into().map_err(|_| EOF)
    }

    /// Số phần tử của khối kế tiếp trong mảng hoặc map, 0 là hết.
    pub(crate) fn block_count(&mut self) -> Decoded<usize> {
        let mut count = self.long()?;
        if count < 0 {
            // Số âm thì sau đó là số byte của khối
            self.long()?;
            count = count.checked_neg().ok_or("số phần tử không hợp lệ")?;
        }
        usize::try_from(count).map_err(|_| "số phần tử không hợp lệ")
    }

    fn index(&mut self, size: usize) -> Decoded<usize> {
        usize::try_from(self.int()?)
            .ok()
            .filter(|&index| index < size)
            .ok_or("chỉ số union hoặc enum ngoài khoảng")
    }
}

/// Đọc qua một giá trị của trường không cần lấy.
pub(crate) fn skip(node: &Node, input: &mut Input) -> Decoded<()> {
    match node {
        Node::Null => {}
        Node::Boolean => {
            input.take(1)?;
        }
        Node::Int { .. } => {
            input.int()?;
        }
        Node::Long { .. } => {
            input.long()?;
        }
        Node::Float => {
            input.take(4)?;
        }
        Node::Double => {
            input.take(8)?;
        }
        Node::Bytes { .. } | Node::String => {
            input.bytes()?;
        }
        Node::Fixed { size, .. } => {
            input.take(*size)?;
        }
        Node::Enum(symbols) => {
            input.index(symbols.len())?;
        }
        Node::Array(element) => skip_items(input, |input| skip(element, input))?,
        Node::Map(value) => skip_items(input, |input| {
            input.bytes()?;
            skip(value, input)
        })?,
        Node::Record(fields) => {
            for (_, field) in fields {
                skip(field, input)?;
            }
        }
        Node::Union(branches) => {
            let index = input.index(branches.len())?;
            skip(&branches[index], input)?;
        }
    }
    Ok(())
}

fn skip_items<'a>(
    input: &mut Input<'a>,
    mut item: impl FnMut(&mut Input<'a>) -> Decoded<()>,
) -> Decoded<()> {
    let mut total = 0_usize;
    loop {
        let count = input.block_count()?;
        if count == 0 {
            return Ok(());
        }
        total = total.saturating_add(count);
        if total > MAX_ITEMS {
            return Err("quá nhiều phần tử");
        }
        for _ in 0..count {
            item(input)?;
        }
    }
}

/// Cách đổi một giá trị của file thành giá trị của cột, theo `AvroDeserializer.newWriter`.
pub(crate) enum Action {
    Boolean,
    Int,
    IntToLong,
    IntToDouble,
    DateToNtz,
    /// Ngày phải đổi lịch.
    DateRebased(Rebase),
    /// Ngày đổi lịch rồi thành TIMESTAMP_NTZ.
    DateToNtzRebased(Rebase),
    /// Thời điểm nhân `scale` ra micro giây rồi đổi lịch.
    TimeRebased {
        scale: i64,
        rebase: Rebase,
        last_switch: i64,
    },
    Long,
    /// Mili giây thành micro giây, hoặc micro giây thành nano giây của TIME.
    LongTimes1000,
    LongToDate,
    Float,
    FloatToDouble,
    Double,
    /// STRING và BYTES giữ nguyên byte.
    Bytes,
    Fixed(usize),
    Enum(Arc<Vec<String>>),
    Decimal {
        fixed: Option<usize>,
        precision: u32,
    },
    Record {
        steps: Vec<Step>,
        missing: Vec<usize>,
    },
    Array(Box<Action>),
    Map {
        node: Arc<Node>,
        value: Box<Action>,
    },
    /// Theo thứ tự nhánh của file, None là nhánh null.
    Union(Vec<Option<Action>>),
    /// Union nhiều nhánh đọc thành STRUCT, mỗi nhánh khác null là một trường.
    UnionStruct(Vec<Option<(usize, Action)>>),
}

/// Một trường của record theo thứ tự trong file.
pub(crate) enum Step {
    Skip(Arc<Node>),
    Read(usize, Action),
}

enum Values {
    Boolean(Vec<bool>),
    Int(Vec<i32>),
    Long(Vec<i64>),
    Float(Vec<f32>),
    Double(Vec<f64>),
    Decimal(Vec<i128>),
    Bytes(Vec<i32>, Vec<u8>),
    List(Vec<i32>, Box<Column>),
    Map(Vec<i32>, Box<Column>, Box<Column>),
    Struct(Vec<Column>),
}

/// Một cột đang dựng.
pub(crate) struct Column {
    data_type: DataType,
    valid: Vec<bool>,
    values: Values,
}

impl Column {
    pub(crate) fn new(data_type: &DataType) -> Decoded<Self> {
        let values = match data_type {
            DataType::Boolean => Values::Boolean(Vec::new()),
            DataType::Int32 | DataType::Date32 => Values::Int(Vec::new()),
            DataType::Int64 | DataType::Timestamp(TimeUnit::Microsecond, _) => {
                Values::Long(Vec::new())
            }
            DataType::Float32 => Values::Float(Vec::new()),
            DataType::Float64 => Values::Double(Vec::new()),
            DataType::Decimal128(_, _) => Values::Decimal(Vec::new()),
            DataType::Binary => Values::Bytes(vec![0], Vec::new()),
            DataType::List(element) => {
                Values::List(vec![0], Box::new(Column::new(element.data_type())?))
            }
            DataType::Map(entries, _) => match entries.data_type() {
                DataType::Struct(pair) if pair.len() == 2 => Values::Map(
                    vec![0],
                    Box::new(Column::new(pair[0].data_type())?),
                    Box::new(Column::new(pair[1].data_type())?),
                ),
                _ => return Err(WRONG_TYPE),
            },
            DataType::Struct(fields) => Values::Struct(
                fields
                    .iter()
                    .map(|field| Column::new(field.data_type()))
                    .collect::<Decoded<Vec<_>>>()?,
            ),
            _ => return Err(WRONG_TYPE),
        };
        Ok(Self {
            data_type: data_type.clone(),
            valid: Vec::new(),
            values,
        })
    }

    pub(crate) fn push_null(&mut self) {
        self.valid.push(false);
        match &mut self.values {
            Values::Boolean(values) => values.push(false),
            Values::Int(values) => values.push(0),
            Values::Long(values) => values.push(0),
            Values::Float(values) => values.push(0.0),
            Values::Double(values) => values.push(0.0),
            Values::Decimal(values) => values.push(0),
            Values::Bytes(offsets, _) | Values::List(offsets, _) | Values::Map(offsets, _, _) => {
                offsets.push(offsets.last().copied().unwrap_or(0));
            }
            Values::Struct(children) => children.iter_mut().for_each(Column::push_null),
        }
    }

    /// Mảng Arrow của cột, None khi các phần không khớp nhau.
    pub(crate) fn finish(self) -> Option<ArrayRef> {
        let Self {
            data_type,
            valid,
            values,
        } = self;
        let rows = valid.len();
        let nulls = valid.contains(&false).then(|| NullBuffer::from(valid));
        let offsets = |values: Vec<i32>| OffsetBuffer::new(ScalarBuffer::from(values));
        Some(match values {
            Values::Boolean(values) => {
                Arc::new(BooleanArray::new(BooleanBuffer::from(values), nulls))
            }
            Values::Int(values) if data_type == DataType::Date32 => {
                Arc::new(Date32Array::new(values.into(), nulls))
            }
            Values::Int(values) => Arc::new(Int32Array::new(values.into(), nulls)),
            Values::Long(values) if data_type == DataType::Int64 => {
                Arc::new(Int64Array::new(values.into(), nulls))
            }
            Values::Long(values) => Arc::new(
                TimestampMicrosecondArray::new(values.into(), nulls).with_data_type(data_type),
            ),
            Values::Float(values) => Arc::new(Float32Array::new(values.into(), nulls)),
            Values::Double(values) => Arc::new(Float64Array::new(values.into(), nulls)),
            Values::Decimal(values) => {
                let DataType::Decimal128(precision, scale) = data_type else {
                    return None;
                };
                let array = Decimal128Array::new(values.into(), nulls);
                Arc::new(array.with_precision_and_scale(precision, scale).ok()?)
            }
            Values::Bytes(positions, data) => Arc::new(
                BinaryArray::try_new(offsets(positions), Buffer::from_vec(data), nulls).ok()?,
            ),
            Values::List(positions, child) => {
                let DataType::List(field) = data_type else {
                    return None;
                };
                let child = child.finish()?;
                Arc::new(ListArray::try_new(field, offsets(positions), child, nulls).ok()?)
            }
            Values::Map(positions, keys, items) => {
                let DataType::Map(entries, sorted) = data_type else {
                    return None;
                };
                let DataType::Struct(pair) = entries.data_type() else {
                    return None;
                };
                let parts = vec![keys.finish()?, items.finish()?];
                let pairs = StructArray::try_new(pair.clone(), parts, None).ok()?;
                let positions = offsets(positions);
                Arc::new(MapArray::try_new(entries, positions, pairs, nulls, sorted).ok()?)
            }
            Values::Struct(children) => {
                let DataType::Struct(fields) = data_type else {
                    return None;
                };
                if fields.is_empty() {
                    return Some(Arc::new(StructArray::new_empty_fields(rows, nulls)));
                }
                let parts = children
                    .into_iter()
                    .map(Column::finish)
                    .collect::<Option<Vec<_>>>()?;
                Arc::new(StructArray::try_new(fields, parts, nulls).ok()?)
            }
        })
    }
}

/// Phần dùng chung khi giải mã một batch.
pub(crate) struct Context {
    /// Giá trị đầu của hàm băm `Utf8`, JVM dò và gửi sang.
    pub seed: Option<i32>,
    /// Số byte ước lượng đã đưa vào các cột.
    pub used: usize,
}

/// Đọc các trường của một record, `missing` là cột không có trong file.
pub(crate) fn decode_record(
    steps: &[Step],
    missing: &[usize],
    input: &mut Input,
    columns: &mut [Column],
    context: &mut Context,
) -> Decoded<()> {
    for step in steps {
        match step {
            Step::Skip(node) => skip(node, input)?,
            Step::Read(at, action) => {
                let column = columns.get_mut(*at).ok_or(WRONG_TYPE)?;
                decode(action, input, column, context)?;
            }
        }
    }
    for &at in missing {
        columns.get_mut(at).ok_or(WRONG_TYPE)?.push_null();
        context.used += 8;
    }
    Ok(())
}

fn push_offset(offsets: &mut Vec<i32>, length: usize) -> Decoded<()> {
    offsets.push(i32::try_from(length).map_err(|_| "cột vượt 2 GB")?);
    Ok(())
}

fn decode(
    action: &Action,
    input: &mut Input,
    column: &mut Column,
    context: &mut Context,
) -> Decoded<()> {
    context.used += 8;
    match action {
        Action::Union(branches) => {
            let index = input.index(branches.len())?;
            return match &branches[index] {
                Some(action) => decode(action, input, column, context),
                None => {
                    column.push_null();
                    Ok(())
                }
            };
        }
        Action::UnionStruct(branches) => {
            let index = input.index(branches.len())?;
            let Some((at, action)) = &branches[index] else {
                column.push_null();
                return Ok(());
            };
            let Values::Struct(children) = &mut column.values else {
                return Err(WRONG_TYPE);
            };
            for (position, child) in children.iter_mut().enumerate() {
                if position != *at {
                    child.push_null();
                }
            }
            decode(
                action,
                input,
                children.get_mut(*at).ok_or(WRONG_TYPE)?,
                context,
            )?;
        }
        _ => decode_value(action, input, &mut column.values, context)?,
    }
    column.valid.push(true);
    Ok(())
}

fn decode_value(
    action: &Action,
    input: &mut Input,
    values: &mut Values,
    context: &mut Context,
) -> Decoded<()> {
    match (action, values) {
        // Java coi mọi byte khác 1 là false
        (Action::Boolean, Values::Boolean(values)) => values.push(input.byte()? == 1),
        (Action::Int, Values::Int(values)) => values.push(input.int()?),
        (Action::IntToLong, Values::Long(values)) => values.push(i64::from(input.int()?)),
        (Action::IntToDouble, Values::Double(values)) => values.push(f64::from(input.int()?)),
        (Action::DateToNtz, Values::Long(values)) => {
            let micros = i64::from(input.int()?).checked_mul(DAY_MICROS);
            values.push(micros.ok_or("ngày tràn số")?);
        }
        (Action::DateRebased(rule), Values::Int(values)) => {
            values.push(rule.days(input.int()?).ok_or(rebase::REFUSED)?);
        }
        (Action::DateToNtzRebased(rule), Values::Long(values)) => {
            let days = rule.days(input.int()?).ok_or(rebase::REFUSED)?;
            let micros = i64::from(days).checked_mul(DAY_MICROS);
            values.push(micros.ok_or("ngày tràn số")?);
        }
        (
            Action::TimeRebased {
                scale,
                rebase: rule,
                last_switch,
            },
            Values::Long(values),
        ) => {
            let micros = input
                .long()?
                .checked_mul(*scale)
                .ok_or("thời gian tràn số")?;
            match rule.micros(micros, *last_switch) {
                Some(value) => values.push(value),
                None if rule.needs_table(micros, *last_switch) => return Err(rebase::NEEDS_TABLE),
                None => return Err(rebase::REFUSED),
            }
        }
        (Action::Long, Values::Long(values)) => values.push(input.long()?),
        (Action::LongTimes1000, Values::Long(values)) => {
            let scaled = input.long()?.checked_mul(1000);
            values.push(scaled.ok_or("thời gian tràn số")?);
        }
        // Java cắt bỏ bit cao khi đổi sang int
        (Action::LongToDate, Values::Int(values)) => {
            values.push((input.long()? / DAY_MILLIS) as i32);
        }
        (Action::Float, Values::Float(values)) => {
            values.push(f32::from_le_bytes(input.array()?));
        }
        (Action::FloatToDouble, Values::Double(values)) => {
            values.push(f64::from(f32::from_le_bytes(input.array()?)));
        }
        (Action::Double, Values::Double(values)) => {
            values.push(f64::from_le_bytes(input.array()?));
        }
        (Action::Bytes, Values::Bytes(offsets, data)) => {
            let value = input.bytes()?;
            context.used += value.len();
            data.extend_from_slice(value);
            push_offset(offsets, data.len())?;
        }
        (Action::Fixed(size), Values::Bytes(offsets, data)) => {
            let value = input.take(*size)?;
            context.used += value.len();
            data.extend_from_slice(value);
            push_offset(offsets, data.len())?;
        }
        (Action::Enum(symbols), Values::Bytes(offsets, data)) => {
            let value = symbols[input.index(symbols.len())?].as_bytes();
            context.used += value.len();
            data.extend_from_slice(value);
            push_offset(offsets, data.len())?;
        }
        (Action::Decimal { fixed, precision }, Values::Decimal(values)) => {
            let bytes = match fixed {
                Some(size) => input.take(*size)?,
                None => input.bytes()?,
            };
            values.push(decimal(bytes, *precision).ok_or("DECIMAL vượt độ chính xác")?);
        }
        (Action::Record { steps, missing }, Values::Struct(children)) => {
            decode_record(steps, missing, input, children, context)?;
        }
        (Action::Array(element), Values::List(offsets, child)) => {
            skip_items(input, |input| decode(element, input, child, context))?;
            push_offset(offsets, child.valid.len())?;
        }
        (Action::Map { node, value }, Values::Map(offsets, keys, items)) => {
            decode_map(node, value, input, keys, items, context)?;
            push_offset(offsets, keys.valid.len())?;
        }
        _ => return Err(WRONG_TYPE),
    }
    Ok(())
}

/// Số bù hai big endian thành DECIMAL, None khi Spark báo lỗi.
fn decimal(bytes: &[u8], precision: u32) -> Option<i128> {
    let negative = bytes.first()? & 0x80 != 0;
    let fill = if negative { 0xff } else { 0 };
    let value = if precision <= 18 {
        // Như BigInteger.longValue, chỉ giữ 64 bit thấp
        let tail = &bytes[bytes.len().saturating_sub(8)..];
        let mut wide = [fill; 8];
        wide[8 - tail.len()..].copy_from_slice(tail);
        i128::from(i64::from_be_bytes(wide))
    } else {
        let (head, tail) = bytes.split_at(bytes.len().saturating_sub(16));
        let mut wide = [fill; 16];
        wide[16 - tail.len()..].copy_from_slice(tail);
        let value = i128::from_be_bytes(wide);
        if head.iter().any(|&byte| byte != fill) || (value < 0) != negative {
            return None;
        }
        value
    };
    (value.unsigned_abs() < 10_u128.checked_pow(precision)?).then_some(value)
}

/// Java đọc map vào HashMap nên khoá trùng lấy giá trị cuối và thứ tự theo ô băm.
fn decode_map(
    node: &Node,
    value: &Action,
    input: &mut Input,
    keys: &mut Column,
    items: &mut Column,
    context: &mut Context,
) -> Decoded<()> {
    let mut names: Vec<&[u8]> = Vec::new();
    let mut starts = Vec::new();
    let mut seen: HashMap<&[u8], usize> = HashMap::new();
    let mut total = 0_usize;
    loop {
        let count = input.block_count()?;
        if count == 0 {
            break;
        }
        total = total.saturating_add(count);
        if total > MAX_ITEMS {
            return Err("quá nhiều phần tử");
        }
        for _ in 0..count {
            let key = input.bytes()?;
            let start = input.pos;
            skip(node, input)?;
            match seen.get(key) {
                Some(&at) => starts[at] = start,
                None => {
                    seen.insert(key, names.len());
                    names.push(key);
                    starts.push(start);
                }
            }
        }
    }
    let seed = context.seed.ok_or("chưa biết cách băm khoá của MAP")?;
    let order = java_order(&names, seed).ok_or("quá nhiều khoá trùng băm")?;
    for at in order {
        let Values::Bytes(offsets, data) = &mut keys.values else {
            return Err(WRONG_TYPE);
        };
        data.extend_from_slice(names[at]);
        push_offset(offsets, data.len())?;
        keys.valid.push(true);
        context.used += names[at].len() + 8;
        let mut again = Input {
            data: input.data,
            pos: starts[at],
        };
        decode(value, &mut again, items, context)?;
    }
    Ok(())
}

/// Thứ tự duyệt `HashMap` của Java, bảng bắt đầu ở 16 ô. None khi một ô phải đổi thành cây, chỉ xảy ra với khoá cố ý.
fn java_order(keys: &[&[u8]], seed: i32) -> Option<Vec<usize>> {
    let hashes: Vec<usize> = keys
        .iter()
        .map(|key| {
            let hash = key.iter().fold(seed, |hash, &byte| {
                hash.wrapping_mul(31).wrapping_add(i32::from(byte as i8))
            }) as u32;
            (hash ^ (hash >> 16)) as usize
        })
        .collect();
    let recount = |capacity: usize, length: usize| {
        let mut buckets = vec![0_u32; capacity];
        for hash in &hashes[..length] {
            buckets[hash & (capacity - 1)] += 1;
        }
        buckets
    };
    let mut capacity = 16;
    let mut buckets = vec![0_u32; capacity];
    for (index, hash) in hashes.iter().enumerate() {
        let bucket = hash & (capacity - 1);
        buckets[bucket] += 1;
        // Ô quá 8 phần tử: bảng nhỏ thì nới, bảng lớn thì Java đổi ô thành cây
        if buckets[bucket] > 8 {
            if capacity >= 64 {
                return None;
            }
            capacity *= 2;
            buckets = recount(capacity, index + 1);
        }
        if index + 1 > capacity * 3 / 4 {
            capacity *= 2;
            buckets = recount(capacity, index + 1);
        }
    }
    let mut order: Vec<usize> = (0..keys.len()).collect();
    order.sort_by_key(|&at| hashes[at] & (capacity - 1));
    Some(order)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Ví dụ zigzag trong đặc tả Avro.
    #[test]
    fn so_zigzag() {
        let data = [0x00, 0x01, 0x02, 0x7f, 0x80, 0x01];
        let mut input = Input::new(&data);
        for expected in [0, -1, 1, -64, 64] {
            assert_eq!(input.long(), Ok(expected));
        }
        assert!(input.long().is_err());
        assert!(Input::new(&[0xff; 6]).int().is_err());
    }

    /// `Decimal.setOrNull` của Spark từ chối giá trị đủ 10 mũ precision.
    #[test]
    fn decimal_bu_hai() {
        assert_eq!(decimal(&[0xff, 0x85], 3), Some(-123));
        assert_eq!(decimal(&[0x03, 0xe8], 3), None);
        assert_eq!(decimal(&[0; 20], 38), Some(0));
        assert_eq!(decimal(&[], 3), None);
    }

    /// `HashMap` của Java với khoá một ký tự: "q" băm 113 nên vào ô 1, "b" vào ô 2.
    #[test]
    fn thu_tu_khoa_theo_o_bam() {
        let keys: [&[u8]; 2] = [b"b", b"q"];
        assert_eq!(java_order(&keys, 0), Some(vec![1, 0]));
        assert_eq!(java_order(&[], 0), Some(vec![]));
    }
}
