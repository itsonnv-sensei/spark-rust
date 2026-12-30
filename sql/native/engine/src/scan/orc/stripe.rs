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

//! Tải các stream cần đọc của một stripe, bỏ row group không khớp và dựng cây bộ giải mã.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, TimeUnit};
use bytes::Bytes;

use super::column::{read_lengths, Column, Decoder, Dictionary, Limit, PREALLOCATE};
use super::compression::ByteStream;
use super::prune::Condition;
use super::rle::{BoolRle, ByteRle, IntRle};
use super::{
    corrupt, decode, proto, read_range, Calendar, OrcFile, OrcKind, Projection, ReadAt, Stripe,
};
use crate::error::{EngineError, Result};
use crate::scan::merge_ranges;

const PRESENT: i32 = 0;
const DATA: i32 = 1;
const LENGTH: i32 = 2;
const DICTIONARY_DATA: i32 = 3;
const SECONDARY: i32 = 5;
const ROW_INDEX: i32 = 6;

/// Số mục tối đa của một từ điển.
const MAX_DICTIONARY_ENTRIES: usize = 1 << 26;
/// Tổng số byte tối đa của một từ điển.
const MAX_DICTIONARY_BYTES: usize = 1 << 30;

/// Vị trí và độ dài trong file của từng stream theo cột và loại.
type Streams = HashMap<(u32, i32), (u64, u64)>;

pub(crate) struct StripeReader {
    /// Cột đã đặt đúng chỗ của đoạn row group đang đọc.
    columns: Vec<Column>,
    /// Số dòng còn lại của đoạn đang đọc.
    current: usize,
    /// Các đoạn sau, mỗi đoạn gồm cột và số dòng.
    later: VecDeque<(Vec<Column>, usize)>,
    remaining: usize,
    memory: usize,
    skipped: usize,
}

impl StripeReader {
    pub(crate) fn remaining(&self) -> usize {
        self.remaining
    }

    /// Đọc tối đa `rows` dòng. Có thể trả ít hơn khi batch quá lớn hoặc hết một đoạn row group,
    /// `remaining` giảm đúng số đã trả.
    pub(crate) fn next(&mut self, rows: usize) -> Result<Vec<ArrayRef>> {
        if self.current == 0 {
            if let Some((columns, size)) = self.later.pop_front() {
                self.columns = columns;
                self.current = size;
            }
        }
        let mut count = rows.min(self.current);
        loop {
            // Đọc trên bản sao để thử lại được với ít dòng hơn.
            let mut columns = self.columns.clone();
            let arrays = columns
                .iter_mut()
                .map(|column| column.read(count, None))
                .collect::<Result<Vec<_>>>();
            match arrays {
                Ok(arrays) => {
                    self.columns = columns;
                    self.current -= count;
                    self.remaining -= count;
                    return Ok(arrays);
                }
                Err(EngineError::BatchTooLarge) if count > 1 => count /= 2,
                Err(error) => return Err(error),
            }
        }
    }

    /// Số byte còn giữ, gồm stream đã tải, khối giải nén và từ điển.
    pub(crate) fn memory(&self) -> usize {
        self.memory
    }

    /// Số row group bị bỏ nhờ thống kê.
    pub(crate) fn skipped_groups(&self) -> usize {
        self.skipped
    }
}

/// Kiểu của file đọc được thành kiểu Arrow này hay không.
fn readable(kind: OrcKind, data_type: &DataType) -> bool {
    use OrcKind as K;
    matches!(
        (kind, data_type),
        (K::Boolean, DataType::Boolean)
            | (
                K::Byte | K::Short | K::Int | K::Long,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            )
            | (K::Float, DataType::Float32)
            | (K::Double, DataType::Float64)
            | (
                K::String | K::Binary | K::Varchar | K::Char,
                DataType::Binary
            )
            | (K::Date, DataType::Date32)
            | (K::Decimal, DataType::Decimal128(_, _))
            | (
                K::Timestamp | K::TimestampInstant,
                DataType::Timestamp(TimeUnit::Microsecond, _)
            )
            | (K::Struct, DataType::Struct(_))
            | (K::List, DataType::List(_))
            | (K::Map, DataType::Map(_, _))
    )
}

/// Kiểm tra phép chiếu khớp cây kiểu và gom các cột cần tải.
fn check(file: &OrcFile, projection: &Projection, wanted: &mut HashSet<u32>) -> Result<()> {
    let mismatch = || {
        EngineError::internal(format!(
            "cột ORC {} không đọc được thành {}",
            projection.column, projection.data_type
        ))
    };
    let kind = file
        .types
        .get(projection.column as usize)
        .ok_or_else(mismatch)?;
    if !readable(kind.kind, &projection.data_type) {
        return Err(mismatch());
    }
    wanted.insert(projection.column);
    let child_types: Vec<&DataType> = match &projection.data_type {
        DataType::Struct(fields) => fields.iter().map(|field| field.data_type()).collect(),
        DataType::List(field) => vec![field.data_type()],
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => {
                fields.iter().map(|field| field.data_type()).collect()
            }
            _ => return Err(mismatch()),
        },
        _ => Vec::new(),
    };
    if projection.children.len() != child_types.len() {
        return Err(mismatch());
    }
    for (index, (child, data_type)) in projection.children.iter().zip(child_types).enumerate() {
        let Some(child) = child else {
            // Chỉ trường của STRUCT được phép thiếu.
            if kind.kind == OrcKind::Struct {
                continue;
            }
            return Err(mismatch());
        };
        // Con của ARRAY và MAP phải đúng vị trí, trường STRUCT thì theo số cột đã chọn.
        let placed = if kind.kind == OrcKind::Struct {
            kind.children.contains(&child.column)
        } else {
            kind.children.get(index) == Some(&child.column)
        };
        if !placed || child.data_type != *data_type {
            return Err(mismatch());
        }
        check(file, child, wanted)?;
    }
    Ok(())
}

/// Stream nằm liền nhau từ đầu stripe theo thứ tự trong footer.
fn locate(stripe: &Stripe, footer: &proto::StripeFooter, wanted: &HashSet<u32>) -> Result<Streams> {
    let end = stripe.offset + stripe.index_length + stripe.data_length;
    let mut offset = stripe.offset;
    let mut streams = HashMap::new();
    for stream in &footer.streams {
        let length = stream.length.unwrap_or(0);
        let next = offset
            .checked_add(length)
            .filter(|&next| next <= end)
            .ok_or_else(|| corrupt("stream vượt khỏi stripe"))?;
        let kind = stream.kind.unwrap_or(0);
        let column = stream.column.unwrap_or(0);
        let needed = matches!(
            kind,
            PRESENT | DATA | LENGTH | DICTIONARY_DATA | SECONDARY | ROW_INDEX
        );
        if needed && wanted.contains(&column) {
            streams.insert((column, kind), (offset, length));
        }
        offset = next;
    }
    Ok(streams)
}

/// Các đoạn byte đã tải, đoạn gần nhau được gộp lại.
struct Segments(Vec<(u64, Bytes)>);

impl Segments {
    /// `streams` là vị trí và độ dài, đã kiểm tra nằm trong stripe.
    fn load(
        file: &OrcFile,
        read: &ReadAt,
        streams: impl Iterator<Item = (u64, u64)>,
    ) -> Result<Self> {
        let ranges = streams
            .filter(|&(_, length)| length > 0)
            .map(|(offset, length)| (offset, offset + length))
            .collect();
        merge_ranges(ranges)
            .into_iter()
            .map(|(start, end)| {
                let data = read_range(read, file.size, start, end - start)?;
                Ok((start, Bytes::from(data)))
            })
            .collect::<Result<Vec<_>>>()
            .map(Self)
    }

    fn slice(&self, offset: u64, length: u64) -> Result<Bytes> {
        if length == 0 {
            return Ok(Bytes::new());
        }
        let missing = || corrupt("stream chưa được tải");
        let (start, segment) = self
            .0
            .iter()
            .rev()
            .find(|(start, _)| *start <= offset)
            .ok_or_else(missing)?;
        let begin = (offset - start) as usize;
        let end = begin + length as usize;
        if end > segment.len() {
            return Err(missing());
        }
        Ok(segment.slice(begin..end))
    }

    fn size(&self) -> usize {
        self.0.iter().map(|(_, data)| data.len()).sum()
    }
}

/// Chỉ mục dòng của các cột cần đọc và các đoạn row group có thể khớp.
struct Selection {
    indexes: HashMap<u32, proto::RowIndex>,
    /// Các đoạn row group liền nhau phải đọc, dạng [đầu, cuối).
    runs: Vec<(usize, usize)>,
    skipped: usize,
}

/// None khi không bỏ được row group nào, gồm cả khi chỉ mục không dùng được.
fn select(
    file: &OrcFile,
    read: &ReadAt,
    streams: &Streams,
    wanted: &HashSet<u32>,
    conditions: &[Condition],
    rows: usize,
) -> Result<Option<Selection>> {
    let stride = file.row_index_stride;
    if stride == 0 || rows <= stride {
        return Ok(None);
    }
    let groups = rows.div_ceil(stride);
    let mut found = Vec::with_capacity(wanted.len());
    for &column in wanted {
        let Some(&range) = streams.get(&(column, ROW_INDEX)) else {
            return Ok(None);
        };
        found.push((column, range));
    }
    let data = Segments::load(file, read, found.iter().map(|&(_, range)| range))?;
    let mut indexes = HashMap::with_capacity(found.len());
    for (column, (offset, length)) in found {
        let bytes = data.slice(offset, length)?;
        let Ok(index) = decode::<proto::RowIndex>(bytes, file.compression) else {
            return Ok(None);
        };
        if index.entry.len() != groups {
            return Ok(None);
        }
        indexes.insert(column, index);
    }
    let proleptic = file.calendar == Calendar::Proleptic;
    let mut runs: Vec<(usize, usize)> = Vec::new();
    let mut skipped = 0;
    for group in 0..groups {
        let matched = conditions.iter().all(|condition| {
            let statistics = indexes
                .get(&condition.column)
                .and_then(|index| index.entry.get(group))
                .and_then(|entry| entry.statistics.as_ref());
            condition.may_match(proleptic, statistics)
        });
        if !matched {
            skipped += 1;
            continue;
        }
        match runs.last_mut() {
            Some(last) if last.1 == group => last.1 += 1,
            _ => runs.push((group, group + 1)),
        }
    }
    Ok((skipped > 0).then_some(Selection {
        indexes,
        runs,
        skipped,
    }))
}

/// Cột đã đặt về đầu từng đoạn row group, kèm số dòng của đoạn.
fn position(
    columns: &[Column],
    selection: &Selection,
    stride: usize,
    rows: usize,
) -> Result<VecDeque<(Vec<Column>, usize)>> {
    selection
        .runs
        .iter()
        .map(|&(first, end)| {
            let mut parts = columns.to_vec();
            for column in &mut parts {
                column.seek(first, &selection.indexes)?;
            }
            let size = end.saturating_mul(stride).min(rows) - first * stride;
            Ok((parts, size))
        })
        .collect()
}

struct Builder<'a> {
    file: &'a OrcFile,
    footer: proto::StripeFooter,
    streams: Streams,
    data: Segments,
    memory: usize,
    /// Gốc thời gian của cột TIMESTAMP.
    base: i64,
}

impl Builder<'_> {
    /// Stream vắng mặt được coi là rỗng, chỉ lỗi khi thật sự cần giá trị.
    fn stream(&mut self, column: u32, kind: i32) -> Result<ByteStream> {
        let data = match self.streams.get(&(column, kind)) {
            Some(&(offset, length)) if length > 0 => {
                self.memory = self.memory.saturating_add(self.file.compression.block_size);
                self.data.slice(offset, length)?
            }
            _ => Bytes::new(),
        };
        Ok(ByteStream::new(data, self.file.compression))
    }

    fn integers(&mut self, column: u32, kind: i32, signed: bool, v2: bool) -> Result<IntRle> {
        Ok(IntRle::new(self.stream(column, kind)?, signed, v2))
    }

    fn dictionary(
        &mut self,
        column: u32,
        size: usize,
        v2: bool,
        limit: Option<Limit>,
    ) -> Result<Dictionary> {
        if size > MAX_DICTIONARY_ENTRIES {
            return Err(corrupt("từ điển quá nhiều mục"));
        }
        let mut rle = self.integers(column, LENGTH, false, v2)?;
        let (lengths, total) =
            read_lengths(&mut rle, size, MAX_DICTIONARY_BYTES).map_err(|error| match error {
                EngineError::BatchTooLarge => corrupt("từ điển quá lớn"),
                other => other,
            })?;
        let mut bytes = Vec::with_capacity(total.min(PREALLOCATE));
        self.stream(column, DICTIONARY_DATA)?
            .append(&mut bytes, total)?;
        let dictionary = Dictionary::new(lengths, bytes, limit);
        self.memory = self.memory.saturating_add(dictionary.memory());
        Ok(dictionary)
    }

    fn column(&mut self, projection: &Projection) -> Result<Column> {
        let file = self.file;
        let id = projection.column;
        let kind = &file.types[id as usize];
        let encoding = self
            .footer
            .columns
            .get(id as usize)
            .ok_or_else(|| corrupt("stripe thiếu mã hoá của cột"))?;
        let (dictionary, v2) = match encoding.kind.unwrap_or(0) {
            0 => (false, false),
            1 => (true, false),
            2 => (false, true),
            3 => (true, true),
            other => return Err(corrupt(format!("mã hoá cột lạ {other}"))),
        };
        let size = encoding.dictionary_size.unwrap_or(0) as usize;
        let text = matches!(
            kind.kind,
            OrcKind::String | OrcKind::Binary | OrcKind::Varchar | OrcKind::Char
        );
        if dictionary && !text {
            return Err(corrupt("từ điển ở cột không phải chuỗi"));
        }
        let present = self
            .streams
            .contains_key(&(id, PRESENT))
            .then(|| self.stream(id, PRESENT).map(BoolRle::new))
            .transpose()?;
        let child = |builder: &mut Self, index: usize| -> Result<Box<Column>> {
            let child = projection
                .children
                .get(index)
                .and_then(Option::as_ref)
                .ok_or_else(|| EngineError::internal("thiếu cột con của ARRAY hoặc MAP"))?;
            builder.column(child).map(Box::new)
        };
        let decoder = match kind.kind {
            OrcKind::Boolean => Decoder::Boolean(BoolRle::new(self.stream(id, DATA)?)),
            OrcKind::Byte => Decoder::Byte(ByteRle::new(self.stream(id, DATA)?)),
            OrcKind::Short | OrcKind::Int | OrcKind::Long | OrcKind::Date => {
                Decoder::Integer(self.integers(id, DATA, true, v2)?)
            }
            OrcKind::Float => Decoder::Float(self.stream(id, DATA)?),
            OrcKind::Double => Decoder::Double(self.stream(id, DATA)?),
            OrcKind::String | OrcKind::Binary | OrcKind::Varchar | OrcKind::Char => {
                let length = kind.length as usize;
                let trim = kind.kind == OrcKind::Char;
                let limit = (length > 0 && (trim || kind.kind == OrcKind::Varchar))
                    .then_some(Limit { length, trim });
                if dictionary {
                    Decoder::Dictionary {
                        dictionary: Arc::new(self.dictionary(id, size, v2, limit)?),
                        indices: self.integers(id, DATA, false, v2)?,
                    }
                } else {
                    Decoder::Direct {
                        data: self.stream(id, DATA)?,
                        lengths: self.integers(id, LENGTH, false, v2)?,
                        limit,
                    }
                }
            }
            OrcKind::Decimal => Decoder::Decimal {
                data: self.stream(id, DATA)?,
                scales: self.integers(id, SECONDARY, true, v2)?,
            },
            OrcKind::Timestamp | OrcKind::TimestampInstant => Decoder::Timestamp {
                base: self.base,
                seconds: self.integers(id, DATA, true, v2)?,
                nanos: self.integers(id, SECONDARY, false, v2)?,
            },
            OrcKind::Struct => Decoder::Struct(
                projection
                    .children
                    .iter()
                    .map(|child| child.as_ref().map(|c| self.column(c)).transpose())
                    .collect::<Result<Vec<_>>>()?,
            ),
            OrcKind::List => Decoder::List {
                lengths: self.integers(id, LENGTH, false, v2)?,
                element: child(self, 0)?,
            },
            OrcKind::Map => Decoder::Map {
                lengths: self.integers(id, LENGTH, false, v2)?,
                key: child(self, 0)?,
                value: child(self, 1)?,
            },
            OrcKind::Union => return Err(EngineError::internal("không đọc UNION")),
        };
        Ok(Column {
            id,
            present,
            data_type: projection.data_type.clone(),
            decoder,
        })
    }
}

pub(super) fn open(
    file: &OrcFile,
    read: &ReadAt,
    index: usize,
    projections: &[Projection],
    base: i64,
    conditions: &[Condition],
) -> Result<StripeReader> {
    let mut wanted = HashSet::new();
    for projection in projections {
        check(file, projection, &mut wanted)?;
    }
    let stripe = file.stripe(index)?;
    let rows = usize::try_from(stripe.rows).map_err(|_| corrupt("stripe quá nhiều dòng"))?;
    let footer = file.stripe_footer(read, stripe)?;
    let streams = locate(stripe, &footer, &wanted)?;

    let selection = if conditions.is_empty() {
        None
    } else {
        select(file, read, &streams, &wanted, conditions, rows)?
    };
    // Không row group nào khớp thì không tải dữ liệu
    if let Some(empty) = selection.as_ref().filter(|s| s.runs.is_empty()) {
        return Ok(StripeReader {
            columns: Vec::new(),
            current: 0,
            later: VecDeque::new(),
            remaining: 0,
            memory: 0,
            skipped: empty.skipped,
        });
    }

    let wanted_data = streams.iter().filter(|((_, kind), _)| *kind != ROW_INDEX);
    let data = Segments::load(file, read, wanted_data.map(|(_, &range)| range))?;
    let mut builder = Builder {
        file,
        footer,
        streams,
        memory: data.size(),
        data,
        base,
    };
    let columns = projections
        .iter()
        .map(|projection| builder.column(projection))
        .collect::<Result<Vec<_>>>()?;

    // Đọc trọn stripe khi không bỏ được row group nào hoặc chỉ mục ghi sai vị trí
    let positioned = selection.and_then(|selection| {
        let parts = position(&columns, &selection, file.row_index_stride, rows).ok()?;
        Some((parts, selection.skipped))
    });
    let (mut later, skipped) = positioned.unwrap_or_else(|| (VecDeque::from([(columns, rows)]), 0));
    let (columns, current) = later.pop_front().unwrap_or_default();
    let remaining = current + later.iter().map(|(_, size)| size).sum::<usize>();
    Ok(StripeReader {
        columns,
        current,
        later,
        remaining,
        memory: builder.memory,
        skipped,
    })
}
