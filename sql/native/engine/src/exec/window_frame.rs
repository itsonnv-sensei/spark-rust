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

//! Khung trượt, khung tới cuối nhóm, khung có độ lệch và LAG, LEAD bỏ qua null.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BooleanArray, Decimal128Array, Float64Array,
    Int32Array, Int64Array, RecordBatch,
};
use arrow::buffer::NullBuffer;
use arrow::compute::{cast, interleave};
use arrow::datatypes::{
    i256, DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, TimestampMicrosecondType,
};
use arrow::row::Rows;

use super::super::sort::batch_bytes;
use super::super::Cancellation;
use super::extra::{Extra, ExtraSink};
use super::fold::{Fold, Sink};
use super::interpolate::Interpolate;
use super::{
    average_of, result_type, Choice, Count, Data, DecimalSum, DoubleSum, Failure, Layout, LongSum,
    Reader, Sealed, MEMORY_STEP,
};
use crate::error::{EngineError, Result};
use crate::expr::keys::KeyEncoder;
use crate::expr::{add_interval, add_months, TimeZone};
use crate::memory::{Reservation, TaskMemory};
use crate::proto;
use crate::proto::window_call::Function;

/// Số dòng đã xử lý giữa hai lần hỏi task có bị huỷ chưa.
const CHECK_ROWS: usize = 1 << 16;

/// Một biên của khung.
#[derive(Debug, Clone, Copy)]
enum Edge {
    Unbounded,
    Current,
    /// Độ lệch theo dòng của khung ROWS.
    Rows(i32),
    /// Độ lệch theo giá trị khoá của khung RANGE, đã đổi dấu khi thứ tự giảm.
    Offset(proto::RangeOffset),
}

fn edge(bound: Option<&proto::Bound>, rows: bool) -> Result<Edge> {
    use proto::bound::Kind;
    Ok(match bound.and_then(|b| b.kind.as_ref()) {
        Some(Kind::Unbounded(_)) => Edge::Unbounded,
        Some(Kind::CurrentRow(_)) => Edge::Current,
        Some(Kind::Rows(n)) if rows => {
            Edge::Rows(i32::try_from(*n).map_err(EngineError::internal)?)
        }
        Some(Kind::Offset(offset)) if !rows => Edge::Offset(*offset),
        _ => return Err(EngineError::internal("biên của khung window không hợp lệ")),
    })
}

/// Chép các giá trị được chọn từ nhiều mảng, nguồn 0 dành cho null.
#[derive(Default)]
struct Gather {
    sources: Vec<ArrayRef>,
    indices: Vec<(usize, usize)>,
}

impl Gather {
    fn push(&mut self, value: Option<(&ArrayRef, usize)>) {
        let Some((array, row)) = value else {
            self.indices.push((0, 0));
            return;
        };
        if self
            .sources
            .last()
            .is_none_or(|last| !Arc::ptr_eq(last, array))
        {
            self.sources.push(Arc::clone(array));
        }
        self.indices.push((self.sources.len(), row));
    }

    fn finish(self, data_type: &DataType) -> Result<ArrayRef> {
        let null = new_null_array(data_type, 1);
        let mut sources: Vec<&dyn Array> = vec![null.as_ref()];
        sources.extend(self.sources.iter().map(|s| s.as_ref()));
        Ok(interleave(&sources, &self.indices)?)
    }
}

/// Phần của đoạn [start, start + len) nằm trong [from, to), tính từ đầu đoạn.
fn overlap(start: usize, len: usize, from: usize, to: usize) -> Option<Range<usize>> {
    let (low, high) = (from.max(start), to.min(start + len));
    (low < high).then(|| low - start..high - start)
}

/// Một đoạn dòng đã chuẩn bị sẵn cho hàm đang tính.
struct Chunk {
    start: usize,
    len: usize,
    bytes: usize,
    /// Đối số đã đổi sang kiểu cần cộng, hoặc giá trị đem chọn.
    values: Option<ArrayRef>,
    nulls: Vec<NullBuffer>,
    args: Vec<ArrayRef>,
    /// Khoá so sánh của MIN, MAX.
    keys: Option<Arc<Rows>>,
}

/// Cách đổi một batch thành Chunk.
struct Prepare {
    args: Range<usize>,
    cast: Option<DataType>,
    encoder: Option<KeyEncoder>,
}

impl Prepare {
    fn chunk(&self, start: usize, batch: &RecordBatch, bytes: usize) -> Result<Chunk> {
        let columns = &batch.columns()[self.args.clone()];
        let values = match (columns.first(), &self.cast) {
            (Some(column), Some(to)) => Some(cast(column, to)?),
            (column, _) => column.cloned(),
        };
        let keys = match (&self.encoder, &values) {
            // MIN, MAX có collation nhận thêm cột khoá để so
            (Some(encoder), Some(values)) => {
                Some(Arc::new(encoder.encode(columns.get(1).unwrap_or(values))?))
            }
            _ => None,
        };
        Ok(Chunk {
            start,
            len: batch.num_rows(),
            bytes,
            values,
            nulls: columns.iter().filter_map(|c| c.logical_nulls()).collect(),
            args: columns.to_vec(),
            keys,
        })
    }
}

/// Giữ các đoạn của khung trong bộ nhớ. Phần không xin được bộ nhớ thì đọc lại từ file tạm.
struct Cache {
    sealed: Arc<Sealed>,
    reader: Reader,
    /// Số dòng reader đã đọc qua.
    end: usize,
    chunks: VecDeque<Chunk>,
    held: usize,
    reservation: Reservation,
    prepare: Prepare,
}

impl Cache {
    /// Đưa các dòng [from, to) cho `visit`, các dòng trước `keep` không còn được dùng nữa.
    fn scan(
        &mut self,
        keep: usize,
        from: usize,
        to: usize,
        visit: &mut dyn FnMut(&Chunk, Range<usize>),
    ) -> Result<()> {
        while let Some(first) = self.chunks.front() {
            if first.start + first.len > keep {
                break;
            }
            self.held = self.held.saturating_sub(first.bytes);
            self.chunks.pop_front();
        }
        let disk = matches!(self.sealed.data, Data::Disk(_));
        while self.end < to {
            let Some(next) = self.reader.peek()? else {
                break;
            };
            let len = next.num_rows();
            // Nhóm trong bộ nhớ đã được tính khi gom nên không xin thêm
            let bytes = if disk { batch_bytes(next) } else { 0 };
            let needed = self.end + len > keep;
            if needed && disk {
                let need = self.held.saturating_add(bytes);
                let fits = need <= self.reservation.size()
                    || self
                        .reservation
                        .try_resize(need.checked_next_multiple_of(MEMORY_STEP).unwrap_or(need));
                if !fits && !self.chunks.is_empty() {
                    break;
                }
            }
            let batch = self.reader.required()?;
            if needed {
                let chunk = self.prepare.chunk(self.end, &batch, bytes)?;
                self.held = self.held.saturating_add(bytes);
                self.chunks.push_back(chunk);
            }
            self.end += len;
        }
        for chunk in &self.chunks {
            if let Some(range) = overlap(chunk.start, chunk.len, from, to) {
                visit(chunk, range);
            }
        }
        if to > self.end {
            let mut tail = Reader::new(&self.sealed)?;
            let mut start = 0;
            while start < to {
                let batch = tail.required()?;
                let len = batch.num_rows();
                if let Some(range) = overlap(start, len, from.max(self.end), to) {
                    visit(&self.prepare.chunk(start, &batch, 0)?, range);
                }
                start += len;
            }
        }
        Ok(())
    }
}

/// Giá trị đang cộng dồn của khung hiện tại.
enum State {
    Count(Count),
    Long(LongSum),
    Double(DoubleSum),
    Decimal(DecimalSum),
    Fold(Box<Fold>),
    Extra(Box<Extra>),
    Pick {
        choice: Choice,
        ignore_nulls: bool,
        /// Số dòng đủ điều kiện đã gặp.
        seen: i64,
        chosen: Option<(ArrayRef, usize)>,
        /// Khoá của giá trị đang chọn, chỉ dùng cho MIN, MAX.
        best: Option<(Arc<Rows>, usize)>,
    },
}

/// Cột kết quả đang dựng.
enum Column {
    Long(Vec<Option<i64>>),
    Double(Vec<Option<f64>>),
    Decimal(Vec<Option<i128>>, u8, i8),
    Pick(Gather, DataType),
    Fold(Sink),
    Extra(ExtraSink),
}

impl Column {
    fn pad(&mut self, len: usize) {
        match self {
            Self::Long(values) => values.resize(len, None),
            Self::Double(values) => values.resize(len, None),
            Self::Decimal(values, ..) => values.resize(len, None),
            Self::Pick(gather, _) => gather.indices.resize(len, (0, 0)),
            Self::Fold(sink) => sink.pad(len),
            Self::Extra(sink) => sink.pad(len),
        }
    }

    fn finish(self) -> Result<ArrayRef> {
        Ok(match self {
            Self::Long(values) => Arc::new(Int64Array::from(values)),
            Self::Double(values) => Arc::new(Float64Array::from(values)),
            Self::Decimal(values, precision, scale) => {
                Arc::new(Decimal128Array::from(values).with_precision_and_scale(precision, scale)?)
            }
            Self::Pick(gather, data_type) => gather.finish(&data_type)?,
            Self::Fold(sink) => sink.finish()?,
            Self::Extra(sink) => sink.finish()?,
        })
    }
}

impl State {
    fn reset(&mut self) {
        match self {
            Self::Count(state) => state.count = 0,
            Self::Fold(fold) => fold.reset(),
            Self::Extra(extra) => extra.reset(),
            Self::Long(state) => (state.sum, state.seen) = (0, false),
            Self::Double(state) => (state.sum, state.count) = (0.0, 0),
            Self::Decimal(state) => (state.sum, state.count) = (i256::ZERO, 0),
            Self::Pick {
                seen, chosen, best, ..
            } => (*seen, *chosen, *best) = (0, None, None),
        }
    }

    /// Cộng thêm các dòng của một đoạn, trả lỗi tràn đầu tiên của SUM số nguyên.
    fn add(&mut self, chunk: &Chunk, range: Range<usize>) -> Option<EngineError> {
        let valid = |row: usize| chunk.nulls.iter().all(|n| n.is_valid(row));
        match (self, &chunk.values) {
            (Self::Fold(fold), _) => {
                for row in range {
                    match fold.add(&chunk.args, row) {
                        Ok(Some(error)) | Err(error) => return Some(error),
                        Ok(None) => {}
                    }
                }
            }
            (Self::Extra(extra), _) => {
                for row in range {
                    if let Err(error) = extra.add(&chunk.args, row) {
                        return Some(error);
                    }
                }
            }
            (Self::Count(state), _) => {
                let count = range.filter(|&row| valid(row)).count();
                state.count = state.count.wrapping_add(count as i64);
            }
            (Self::Long(state), Some(values)) => {
                let values = values.as_primitive::<Int64Type>();
                for row in range {
                    if values.is_valid(row) {
                        let value = values.value(row);
                        let (sum, overflow) = state.sum.overflowing_add(value);
                        if overflow && state.ansi {
                            let left: ArrayRef = Arc::new(Int64Array::from(vec![state.sum]));
                            let right: ArrayRef = Arc::new(Int64Array::from(vec![value]));
                            let id = state.expression_id;
                            return Some(EngineError::at_row(id, 0, &[&left, &right]));
                        }
                        (state.sum, state.seen) = (sum, true);
                    }
                }
            }
            (Self::Double(state), Some(values)) => {
                let values = values.as_primitive::<Float64Type>();
                for row in range {
                    if values.is_valid(row) {
                        state.sum += values.value(row);
                        state.count += 1;
                    }
                }
            }
            (Self::Decimal(state), Some(values)) => {
                let values = values.as_primitive::<Decimal128Type>();
                for row in range {
                    if values.is_valid(row) {
                        let value = i256::from_i128(values.value(row));
                        state.sum = state.sum.wrapping_add(value);
                        state.count += 1;
                    }
                }
            }
            (
                Self::Pick {
                    choice,
                    ignore_nulls,
                    seen,
                    chosen,
                    best,
                },
                Some(values),
            ) => {
                let skip_nulls = *ignore_nulls || chunk.keys.is_some();
                for row in range {
                    if skip_nulls && !valid(row) {
                        continue;
                    }
                    let take = match (*choice, &chunk.keys) {
                        (Choice::Nth(n), _) => {
                            *seen = seen.saturating_add(1);
                            *seen == n
                        }
                        (Choice::Last, _) => true,
                        // Bằng nhau thì giữ giá trị đến trước như Greatest và Least
                        (choice, Some(keys)) => {
                            let better = best.as_ref().is_none_or(|(rows, at)| match choice {
                                Choice::Max => keys.row(row) > rows.row(*at),
                                _ => keys.row(row) < rows.row(*at),
                            });
                            if better {
                                *best = Some((Arc::clone(keys), row));
                            }
                            better
                        }
                        (_, None) => false,
                    };
                    if take {
                        *chosen = Some((Arc::clone(values), row));
                    }
                }
            }
            _ => return Some(EngineError::internal("hàm window thiếu đối số")),
        }
        None
    }

    /// Ghi kết quả của khung hiện tại, lỗi tràn DECIMAL chỉ xét ở đây như Spark.
    fn write(&self, column: &mut Column) -> Result<()> {
        match (self, column) {
            (Self::Fold(fold), Column::Fold(sink)) => fold.write(sink),
            (Self::Extra(extra), Column::Extra(sink)) => extra.write(sink)?,
            (Self::Count(state), Column::Long(values)) => values.push(Some(state.count)),
            (Self::Long(state), Column::Long(values)) => {
                values.push(state.seen.then_some(state.sum));
            }
            (Self::Double(state), Column::Double(values)) => {
                values.push((state.count > 0).then(|| match state.average {
                    true => state.sum / state.count as f64,
                    false => state.sum,
                }));
            }
            (Self::Decimal(state), Column::Decimal(values, ..)) => {
                if state.count == 0 {
                    values.push(None);
                    return Ok(());
                }
                let value = match state.average {
                    true => average_of(state.sum, state.shift, state.count),
                    false => Some(state.sum),
                };
                let limit = 10_u128.pow(u32::from(state.precision).min(38));
                let value = value
                    .and_then(|v| v.to_i128())
                    .filter(|v| v.unsigned_abs() < limit);
                if value.is_none() && state.ansi {
                    return Err(state.overflow()?);
                }
                values.push(value);
            }
            (Self::Pick { chosen, .. }, Column::Pick(gather, _)) => {
                gather.push(chosen.as_ref().map(|(array, row)| (array, *row)));
            }
            _ => return Err(EngineError::internal("kết quả window sai kiểu")),
        }
        Ok(())
    }
}

/// Giá trị khoá thứ tự của khung RANGE.
#[derive(Debug, Clone, Copy)]
enum Key {
    Null,
    Int(i128),
    Float(f64),
}

fn key_at(array: &dyn Array, row: usize) -> Result<Key> {
    use DataType::*;
    if array.is_null(row) {
        return Ok(Key::Null);
    }
    Ok(match array.data_type() {
        Int8 => Key::Int(array.as_primitive::<Int8Type>().value(row).into()),
        Int16 => Key::Int(array.as_primitive::<Int16Type>().value(row).into()),
        Int32 => Key::Int(array.as_primitive::<Int32Type>().value(row).into()),
        Int64 => Key::Int(array.as_primitive::<Int64Type>().value(row).into()),
        Date32 => Key::Int(array.as_primitive::<Date32Type>().value(row).into()),
        Timestamp(..) => Key::Int(
            array
                .as_primitive::<TimestampMicrosecondType>()
                .value(row)
                .into(),
        ),
        Decimal128(..) => Key::Int(array.as_primitive::<Decimal128Type>().value(row)),
        Float32 => Key::Float(array.as_primitive::<Float32Type>().value(row).into()),
        Float64 => Key::Float(array.as_primitive::<Float64Type>().value(row)),
        other => {
            return Err(EngineError::internal(format!(
                "khung RANGE không nhận khoá {other}"
            )))
        }
    })
}

/// So như thứ tự của Spark: NaN lớn nhất và bằng nhau, -0.0 bằng 0.0, null theo nulls_first.
fn compare_keys(left: Key, right: Key, descending: bool, nulls_first: bool) -> Ordering {
    let null_order = if nulls_first {
        Ordering::Less
    } else {
        Ordering::Greater
    };
    let ordering = match (left, right) {
        (Key::Null, Key::Null) => return Ordering::Equal,
        (Key::Null, _) => return null_order,
        (_, Key::Null) => return null_order.reverse(),
        (Key::Int(a), Key::Int(b)) => a.cmp(&b),
        (Key::Float(a), Key::Float(b)) => a
            .partial_cmp(&b)
            .unwrap_or_else(|| a.is_nan().cmp(&b.is_nan())),
        // Hai khoá cùng cột nên không xảy ra
        _ => Ordering::Equal,
    };
    if descending {
        ordering.reverse()
    } else {
        ordering
    }
}

/// Độ lệch dạng số nguyên 128 bit.
fn offset_value(offset: &proto::RangeOffset) -> i128 {
    (i128::from(offset.high) << 64) | i128::from(offset.low)
}

/// Khoá cộng độ lệch như `createBoundOrdering`, None khi Spark báo tràn.
fn shift_key(
    key: Key,
    offset: &proto::RangeOffset,
    data_type: &DataType,
    zone: &TimeZone,
) -> Option<Key> {
    use DataType::*;
    let value = offset_value(offset);
    let wrapped = |key: i128, min: i128, max: i128| {
        let sum = key + value;
        if (min..=max).contains(&sum) {
            Some(Key::Int(sum))
        } else if offset.ansi {
            None
        } else {
            Some(Key::Int((sum - min).rem_euclid(max - min + 1) + min))
        }
    };
    match (key, data_type) {
        (Key::Null, _) => Some(Key::Null),
        (Key::Float(k), Float32) => Some(Key::Float(f64::from(k as f32 + offset.floating as f32))),
        (Key::Float(k), _) => Some(Key::Float(k + offset.floating)),
        (Key::Int(k), Int8) => wrapped(k, i8::MIN.into(), i8::MAX.into()),
        (Key::Int(k), Int16) => wrapped(k, i16::MIN.into(), i16::MAX.into()),
        (Key::Int(k), Int32) => wrapped(k, i32::MIN.into(), i32::MAX.into()),
        (Key::Int(k), Int64) => wrapped(k, i64::MIN.into(), i64::MAX.into()),
        (Key::Int(k), Date32) if offset.months => {
            let days = add_months(i64::try_from(k).ok()?, i64::try_from(value).ok()?);
            i32::try_from(days).ok().map(|d| Key::Int(d.into()))
        }
        (Key::Int(k), Timestamp(..)) => {
            let (months, micros) = match offset.months {
                true => (i32::try_from(value).ok()?, 0),
                false => (0, i64::try_from(value).ok()?),
            };
            let moved = add_interval(zone, i64::try_from(k).ok()?, months, micros)?;
            Some(Key::Int(moved.into()))
        }
        // DATE cộng số ngày tính trên BIGINT, DECIMAL không kiểm tra tràn
        (Key::Int(k), _) => Some(Key::Int(k.saturating_add(value))),
    }
}

/// Đọc khoá và hạng của từng dòng theo thứ tự tăng dần vị trí.
struct Cursor {
    reader: Reader,
    column: Option<usize>,
    start: usize,
    len: usize,
    keys: Option<ArrayRef>,
    peers: BooleanArray,
    /// Số dòng đã đếm hạng.
    counted: usize,
    rank: u64,
}

impl Cursor {
    fn new(sealed: &Arc<Sealed>, column: Option<usize>) -> Result<Self> {
        Ok(Self {
            reader: Reader::new(sealed)?,
            column,
            start: 0,
            len: 0,
            keys: None,
            peers: BooleanArray::from(Vec::<bool>::new()),
            counted: 0,
            rank: 0,
        })
    }

    /// Đi tới dòng `row`, không được nhỏ hơn dòng của lần gọi trước.
    fn seek(&mut self, row: usize) -> Result<()> {
        while self.counted <= row {
            if self.counted == self.start + self.len {
                let batch = self.reader.required()?;
                self.start += self.len;
                self.len = batch.num_rows();
                self.keys = self.column.map(|c| Arc::clone(batch.column(c)));
                self.peers = batch
                    .column(batch.num_columns() - 1)
                    .as_boolean_opt()
                    .ok_or_else(|| EngineError::internal("thiếu cờ khác hạng"))?
                    .clone();
            }
            self.rank += u64::from(self.peers.value(self.counted - self.start));
            self.counted += 1;
        }
        Ok(())
    }

    fn key(&self, row: usize) -> Result<Key> {
        match &self.keys {
            Some(keys) => key_at(keys.as_ref(), row - self.start),
            None => Ok(Key::Null),
        }
    }
}

/// Giá trị biên của dòng đang ra.
#[derive(Debug, Clone, Copy)]
enum Target {
    Rank(u64),
    Key(Key),
}

/// Ba con trỏ của khung RANGE: dòng đang ra, biên dưới và biên trên.
struct Cursors {
    current: Cursor,
    lower: Cursor,
    upper: Cursor,
    key_type: DataType,
    zone: Arc<TimeZone>,
    descending: bool,
    nulls_first: bool,
}

impl Cursors {
    /// Biên của dòng `row`, lỗi khi phép cộng độ lệch bị tràn.
    fn target(&mut self, edge: Edge, row: usize) -> Result<Target> {
        self.current.seek(row)?;
        let Edge::Offset(offset) = edge else {
            return Ok(Target::Rank(self.current.rank));
        };
        let key = self.current.key(row)?;
        match shift_key(key, &offset, &self.key_type, &self.zone) {
            Some(key) => Ok(Target::Key(key)),
            None => Err(self.overflow(&offset, row)?),
        }
    }

    /// JVM chạy lại phép cộng với khoá và độ lệch để ném đúng lỗi.
    fn overflow(&self, offset: &proto::RangeOffset, row: usize) -> Result<EngineError> {
        let keys = self
            .current
            .keys
            .as_ref()
            .ok_or_else(|| EngineError::internal("khung RANGE thiếu khoá"))?;
        let key: ArrayRef = keys.slice(row - self.current.start, 1);
        let value = offset_value(offset);
        let operand: ArrayRef = if offset.months {
            let months = i32::try_from(value).map_err(EngineError::internal)?;
            Arc::new(Int32Array::from(vec![months]))
        } else {
            let small = i64::try_from(value).map_err(EngineError::internal)?;
            let micros: ArrayRef = Arc::new(Int64Array::from(vec![small]));
            match self.key_type {
                DataType::Timestamp(..) => micros,
                _ => cast(&micros, &self.key_type)?,
            }
        };
        Ok(EngineError::at_row(
            offset.expression_id,
            0,
            &[&key, &operand],
        ))
    }

    /// So dòng `row` với biên, đọc bằng con trỏ trên khi `upper`.
    fn order(&mut self, upper: bool, row: usize, target: Target) -> Result<Ordering> {
        let cursor = if upper {
            &mut self.upper
        } else {
            &mut self.lower
        };
        cursor.seek(row)?;
        Ok(match target {
            Target::Rank(rank) => cursor.rank.cmp(&rank),
            Target::Key(key) => {
                compare_keys(cursor.key(row)?, key, self.descending, self.nulls_first)
            }
        })
    }
}

/// So vị trí theo dòng như `RowBoundOrdering`, kể cả phép cộng quay vòng trên Int.
fn row_order(row: usize, current: usize, offset: i32) -> Ordering {
    (row as i32)
        .wrapping_sub((current as i32).wrapping_add(offset))
        .cmp(&0)
}

/// Hàm gộp, FIRST_VALUE, LAST_VALUE, NTH_VALUE trên một khung bất kỳ.
struct Sliding {
    lower: Edge,
    upper: Edge,
    size: usize,
    /// Khung của dòng hiện tại là [lo, hi).
    lo: usize,
    hi: usize,
    /// Giá trị đang giữ là của các dòng [start, folded).
    start: usize,
    folded: usize,
    state: State,
    cache: Cache,
    cursors: Option<Cursors>,
    data_type: DataType,
    work: usize,
}

impl Sliding {
    /// Kéo hai biên cho dòng thứ `current` của nhóm, chỉ tính biên khi Spark cũng tính.
    fn advance(&mut self, current: usize) -> Result<()> {
        let (mut low, mut high) = (None, None);
        if !matches!(self.lower, Edge::Unbounded) {
            let limit = match self.upper {
                Edge::Unbounded => self.size,
                _ => self.hi,
            };
            while self.lo < limit {
                let order = self.order(false, self.lo, self.lo, current, &mut low)?;
                if order != Ordering::Less {
                    break;
                }
                self.lo += 1;
            }
        }
        if matches!(self.upper, Edge::Unbounded) {
            self.hi = self.size;
            return Ok(());
        }
        while self.hi < self.size {
            if self.order(true, self.hi, self.hi, current, &mut high)? == Ordering::Greater {
                break;
            }
            // Dòng đứng trước cả biên dưới thì không vào khung
            if !matches!(self.lower, Edge::Unbounded)
                && self.order(false, self.lo, self.hi, current, &mut low)? == Ordering::Less
            {
                self.lo += 1;
            }
            self.hi += 1;
        }
        Ok(())
    }

    /// Khung ROWS so theo `index`, khung RANGE so theo khoá của dòng `row`.
    fn order(
        &mut self,
        upper: bool,
        index: usize,
        row: usize,
        current: usize,
        target: &mut Option<Target>,
    ) -> Result<Ordering> {
        let edge = if upper { self.upper } else { self.lower };
        let Some(cursors) = &mut self.cursors else {
            let offset = match edge {
                Edge::Rows(offset) => offset,
                _ => 0,
            };
            return Ok(row_order(index, current, offset));
        };
        let value = match *target {
            Some(value) => value,
            None => cursors.target(edge, current)?,
        };
        *target = Some(value);
        // Khi xét bỏ qua dòng mới thì dùng con trỏ trên đang đứng ở dòng đó
        cursors.order(upper || row != index, row, value)
    }

    fn run(
        &mut self,
        len: usize,
        position: usize,
        cancellation: Option<&Cancellation>,
    ) -> Result<(ArrayRef, Option<Failure>)> {
        let mut column = self.column(len);
        let mut failure = None;
        for row in 0..len {
            match self.advance(position + row) {
                Ok(()) => {}
                Err(error @ EngineError::Row(_)) => {
                    failure = Some((row, error));
                    break;
                }
                Err(error) => return Err(error),
            }
            if self.lo != self.start {
                self.state.reset();
                (self.start, self.folded) = (self.lo, self.lo);
            }
            self.work = self
                .work
                .saturating_add(self.hi.saturating_sub(self.folded) + 1);
            if self.work >= CHECK_ROWS {
                self.work = 0;
                if cancellation.is_some_and(|c| (c.0)()) {
                    return Err(EngineError::Cancelled);
                }
            }
            if self.folded < self.hi {
                let state = &mut self.state;
                let mut overflow = None;
                self.cache
                    .scan(self.lo, self.folded, self.hi, &mut |chunk, range| {
                        if overflow.is_none() {
                            overflow = state.add(chunk, range);
                        }
                    })?;
                if let Some(error) = overflow {
                    failure = Some((row, error));
                    break;
                }
                self.folded = self.hi;
            }
            match self.state.write(&mut column) {
                Ok(()) => {}
                Err(error @ EngineError::Row(_)) => {
                    failure = Some((row, error));
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        column.pad(len);
        Ok((column.finish()?, failure))
    }

    fn column(&self, len: usize) -> Column {
        match &self.state {
            State::Count(_) | State::Long(_) => Column::Long(Vec::with_capacity(len)),
            State::Double(_) => Column::Double(Vec::with_capacity(len)),
            State::Decimal(state) => {
                Column::Decimal(Vec::with_capacity(len), state.precision, state.scale)
            }
            State::Pick { .. } => Column::Pick(Gather::default(), self.data_type.clone()),
            State::Fold(fold) => Column::Fold(fold.sink(len)),
            State::Extra(extra) => Column::Extra(extra.sink(len)),
        }
    }
}

/// LAG bỏ qua null: giữ k giá trị khác null gần nhất đứng trước.
struct Lag {
    args: Range<usize>,
    offset: usize,
    seen: VecDeque<(ArrayRef, usize)>,
}

impl Lag {
    fn run(&mut self, batch: &RecordBatch) -> Gather {
        let values = batch.column(self.args.start);
        let default = (self.args.len() > 1).then(|| batch.column(self.args.start + 1));
        let nulls = values.logical_nulls();
        let mut gather = Gather::default();
        for row in 0..batch.num_rows() {
            match self.seen.front() {
                Some((array, at)) if self.seen.len() == self.offset => {
                    gather.push(Some((array, *at)));
                }
                _ => gather.push(default.map(|d| (d, row))),
            }
            if nulls.as_ref().is_none_or(|n| n.is_valid(row)) {
                self.seen.push_back((Arc::clone(values), row));
                if self.seen.len() > self.offset {
                    self.seen.pop_front();
                }
            }
        }
        gather
    }
}

/// LEAD bỏ qua null: đọc trước cho tới khi đủ k giá trị khác null đứng sau.
struct Lead {
    args: Range<usize>,
    offset: usize,
    reader: Reader,
    /// Số dòng đã đọc trước.
    loaded: usize,
    /// Vị trí trong nhóm, mảng chứa và vị trí trong mảng.
    ahead: VecDeque<(usize, ArrayRef, usize)>,
}

impl Lead {
    fn run(&mut self, batch: &RecordBatch, position: usize) -> Result<Gather> {
        let default = (self.args.len() > 1).then(|| batch.column(self.args.start + 1));
        let size = self.reader.sealed.rows;
        let mut gather = Gather::default();
        for row in 0..batch.num_rows() {
            let current = position + row;
            while self.ahead.front().is_some_and(|(at, ..)| *at <= current) {
                self.ahead.pop_front();
            }
            while self.ahead.len() < self.offset && self.loaded < size {
                let next = self.reader.required()?;
                let values = next.column(self.args.start);
                let nulls = values.logical_nulls();
                for i in 0..next.num_rows() {
                    let at = self.loaded + i;
                    if at > current && nulls.as_ref().is_none_or(|n| n.is_valid(i)) {
                        self.ahead.push_back((at, Arc::clone(values), i));
                    }
                }
                self.loaded += next.num_rows();
            }
            match self.ahead.get(self.offset - 1) {
                Some((_, array, i)) => gather.push(Some((array, *i))),
                None => gather.push(default.map(|d| (d, row))),
            }
        }
        Ok(gather)
    }
}

enum Kind {
    Lag(Lag),
    Lead(Box<Lead>),
    Sliding(Box<Sliding>),
    Interpolate(Box<Interpolate>),
}

/// Một hàm window của một nhóm, tính từng đoạn ra theo thứ tự.
pub(super) struct FrameRun {
    kind: Kind,
    data_type: DataType,
}

impl FrameRun {
    pub(super) fn new(
        layout: &Layout,
        index: usize,
        sealed: &Arc<Sealed>,
        memory: &Arc<TaskMemory>,
        zone: Option<&Arc<TimeZone>>,
    ) -> Result<Self> {
        let call = &layout.calls[index];
        let args = layout.args[index].clone();
        // Hàm JVM tính chỉ mượn phần kéo biên nên kiểu này không được đọc
        let data_type = match call.function {
            Function::Host | Function::HostGroup => DataType::Null,
            _ => result_type(call)?,
        };
        if matches!(
            call.function,
            Function::InterpolateFfill | Function::InterpolateBfill | Function::InterpolateLinear
        ) {
            let fill = Interpolate::new(call.function, args, sealed)?;
            let kind = Kind::Interpolate(Box::new(fill));
            return Ok(Self { kind, data_type });
        }
        if matches!(call.function, Function::Lag | Function::Lead) {
            let offset = usize::try_from(call.offset.unsigned_abs()).unwrap_or(usize::MAX);
            if offset == 0 || args.is_empty() {
                return Err(EngineError::internal(
                    "LAG, LEAD bỏ qua null cần độ lệch khác 0",
                ));
            }
            let kind = if call.offset < 0 {
                Kind::Lag(Lag {
                    args,
                    offset,
                    seen: VecDeque::new(),
                })
            } else {
                Kind::Lead(Box::new(Lead {
                    args,
                    offset,
                    reader: Reader::new(sealed)?,
                    loaded: 0,
                    ahead: VecDeque::new(),
                }))
            };
            return Ok(Self { kind, data_type });
        }

        let frame = call
            .frame
            .as_ref()
            .ok_or_else(|| EngineError::internal("hàm window thiếu khung"))?;
        let rows = frame.unit() == proto::frame::Unit::Rows;
        let lower = edge(frame.lower.as_ref(), rows)?;
        let upper = edge(frame.upper.as_ref(), rows)?;

        let ansi = call.mode == proto::EvalMode::Ansi;
        let arg = call.args.first().map(|a| a.data_type());
        let average = call.function == Function::Avg;
        let pick = |choice| State::Pick {
            choice,
            ignore_nulls: call.ignore_nulls,
            seen: 0,
            chosen: None,
            best: None,
        };
        let mut cast_to = None;
        let state = match (call.function, arg) {
            (
                Function::CentralMoment
                | Function::Covariance
                | Function::Correlation
                | Function::MaxBy
                | Function::MinBy
                | Function::IntervalSum
                | Function::IntervalAvg,
                _,
            ) => State::Fold(Box::new(Fold::new(call)?)),
            (
                Function::CollectList
                | Function::CollectSet
                | Function::TrySum
                | Function::TryAvgInterval
                | Function::BitAnd
                | Function::BitOr
                | Function::BitXor,
                _,
            ) => State::Extra(Box::new(Extra::new(call)?)),
            (Function::Count | Function::Host | Function::HostGroup, _) => {
                State::Count(Count { count: 0 })
            }
            (Function::Sum | Function::Avg, Some(DataType::Decimal128(_, scale))) => {
                let DataType::Decimal128(precision, out_scale) = data_type else {
                    return Err(EngineError::internal("kết quả SUM DECIMAL sai kiểu"));
                };
                let shift = u32::try_from(i16::from(out_scale) - i16::from(*scale))
                    .map_err(EngineError::internal)?;
                State::Decimal(DecimalSum {
                    sum: i256::ZERO,
                    count: 0,
                    average,
                    precision,
                    scale: out_scale,
                    shift,
                    ansi,
                    expression_id: call.expression_id,
                })
            }
            (Function::Sum, Some(data)) if data.is_signed_integer() => {
                cast_to = Some(DataType::Int64);
                State::Long(LongSum {
                    sum: 0,
                    seen: false,
                    ansi,
                    expression_id: call.expression_id,
                })
            }
            (Function::Sum | Function::Avg, _) => {
                cast_to = Some(DataType::Float64);
                State::Double(DoubleSum {
                    sum: 0.0,
                    count: 0,
                    average,
                })
            }
            (Function::Min, _) => pick(Choice::Min),
            (Function::Max, _) => pick(Choice::Max),
            (Function::FirstValue, _) => pick(Choice::Nth(1)),
            (Function::LastValue, _) => pick(Choice::Last),
            (Function::NthValue, _) => pick(Choice::Nth(call.offset)),
            (function, _) => {
                return Err(EngineError::internal(format!(
                    "hàm window {function:?} không nhận khung"
                )))
            }
        };
        let encoder = matches!(call.function, Function::Min | Function::Max)
            .then(|| KeyEncoder::new(&data_type))
            .transpose()?;

        let cursors = if rows {
            None
        } else {
            let key = layout.keys[index];
            let key_type = key.map_or(DataType::Null, |k| {
                layout.extended.field(k).data_type().clone()
            });
            let offset = [lower, upper].into_iter().find_map(|e| match e {
                Edge::Offset(offset) => Some(offset),
                _ => None,
            });
            if offset.is_some() && key.is_none() {
                return Err(EngineError::internal("khung RANGE thiếu khoá"));
            }
            // TIMESTAMP_NTZ tính theo UTC
            let zone = match (&key_type, zone) {
                (DataType::Timestamp(_, Some(_)), Some(zone)) => Arc::clone(zone),
                (DataType::Timestamp(_, Some(_)), None) if offset.is_some() => {
                    return Err(EngineError::internal("khung RANGE thiếu múi giờ"))
                }
                _ => Arc::new(TimeZone::utc()),
            };
            Some(Cursors {
                current: Cursor::new(sealed, key)?,
                lower: Cursor::new(sealed, key)?,
                upper: Cursor::new(sealed, key)?,
                key_type,
                zone,
                descending: offset.is_some_and(|o| o.descending),
                nulls_first: offset.is_some_and(|o| o.nulls_first),
            })
        };
        let cache = Cache {
            sealed: Arc::clone(sealed),
            reader: Reader::new(sealed)?,
            end: 0,
            chunks: VecDeque::new(),
            held: 0,
            reservation: memory.reservation(),
            prepare: Prepare {
                args,
                cast: cast_to,
                encoder,
            },
        };
        Ok(Self {
            kind: Kind::Sliding(Box::new(Sliding {
                lower,
                upper,
                size: sealed.rows,
                lo: 0,
                hi: 0,
                start: usize::MAX,
                folded: 0,
                state,
                cache,
                cursors,
                data_type: data_type.clone(),
                work: 0,
            })),
            data_type,
        })
    }

    /// Khung [dưới, trên) của `len` dòng đầu nhóm, dừng ở dòng mà phép cộng biên lỗi.
    pub(super) fn bounds(
        &mut self,
        len: usize,
        cancellation: Option<&Cancellation>,
    ) -> Result<(super::Bounds, Option<Failure>)> {
        let Kind::Sliding(sliding) = &mut self.kind else {
            return Err(EngineError::internal("hàm JVM tính thiếu khung"));
        };
        let mut bounds = Vec::with_capacity(len);
        for row in 0..len {
            if row % CHECK_ROWS == 0 && cancellation.is_some_and(|c| (c.0)()) {
                return Err(EngineError::Cancelled);
            }
            match sliding.advance(row) {
                Ok(()) => bounds.push((sliding.lo, sliding.hi)),
                Err(error @ EngineError::Row(_)) => return Ok((bounds, Some((row, error)))),
                Err(error) => return Err(error),
            }
        }
        Ok((bounds, None))
    }

    /// Kết quả cho đoạn `batch` bắt đầu ở dòng `position` của nhóm, kèm dòng lỗi đầu tiên.
    pub(super) fn run(
        &mut self,
        batch: &RecordBatch,
        position: usize,
        cancellation: Option<&Cancellation>,
    ) -> Result<(ArrayRef, Option<Failure>)> {
        Ok(match &mut self.kind {
            Kind::Lag(lag) => (lag.run(batch).finish(&self.data_type)?, None),
            Kind::Lead(lead) => (lead.run(batch, position)?.finish(&self.data_type)?, None),
            Kind::Interpolate(fill) => (fill.run(batch, position)?, None),
            Kind::Sliding(sliding) => sliding.run(batch.num_rows(), position, cancellation)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow::compute::concat_batches;
    use arrow::datatypes::{Field, Schema, SchemaRef};
    use datafusion_execution::config::SessionConfig;
    use datafusion_execution::TaskContext;
    use datafusion_physical_plan::ExecutionPlan;
    use futures::{FutureExt, StreamExt};

    use super::super::{WindowCall, WindowExec};
    use super::*;
    use crate::exec::testing::source;
    use crate::expr::{compile, CompileContext, ExprRef};
    use crate::proto::bound::Kind as Bound;
    use crate::proto::frame::Unit;

    type Row = (i32, i32, Option<i32>);

    fn schema(types: &[DataType]) -> SchemaRef {
        let fields: Vec<_> = types
            .iter()
            .enumerate()
            .map(|(i, t)| Field::new(format!("c{i}"), t.clone(), true))
            .collect();
        Arc::new(Schema::new(fields))
    }

    /// Cột INT thứ index của đầu vào (nhóm, thứ tự, giá trị).
    fn input_column(index: u32) -> ExprRef {
        let input = schema(&[DataType::Int32, DataType::Int32, DataType::Int32]);
        let int = proto::data_type::Kind::Primitive(proto::PrimitiveType::Int.into());
        let expression = proto::Expression {
            id: 1,
            r#type: Some(proto::DataType { kind: Some(int) }),
            kind: Some(proto::expression::Kind::Column(index)),
        };
        let context = CompileContext {
            input: &input,
            time_zone: "UTC",
            zone: None,
        };
        compile(&expression, &context).unwrap()
    }

    fn batch(rows: &[Row]) -> RecordBatch {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(rows.iter().map(|r| r.2).collect::<Int32Array>()),
        ];
        let types = [DataType::Int32, DataType::Int32, DataType::Int32];
        RecordBatch::try_new(schema(&types), columns).unwrap()
    }

    fn framed(function: Function, unit: Unit, lower: Bound, upper: Bound) -> WindowCall {
        let bound = |kind| Some(proto::Bound { kind: Some(kind) });
        WindowCall {
            function,
            args: vec![input_column(2)],
            offset: 1,
            ignore_nulls: false,
            frame: Some(proto::Frame {
                unit: unit.into(),
                lower: bound(lower),
                upper: bound(upper),
            }),
            mode: proto::EvalMode::Ansi,
            expression_id: 1,
        }
    }

    fn offset(value: i64, descending: bool) -> Bound {
        Bound::Offset(proto::RangeOffset {
            high: value >> 63,
            low: value as u64,
            descending,
            nulls_first: !descending,
            ansi: true,
            ..Default::default()
        })
    }

    /// Chạy với bộ nhớ cho trước và trả từng cột kết quả dưới dạng f64.
    fn results(
        rows: &[Row],
        descending: bool,
        calls: Vec<WindowCall>,
        limit: usize,
    ) -> Vec<Vec<Option<f64>>> {
        let mut types = vec![DataType::Int32; 3];
        types.extend(calls.iter().map(|c| result_type(c).unwrap()));
        let mut sorted = rows.to_vec();
        sorted.sort_by_key(|r| (r.0, if descending { -r.1 } else { r.1 }));
        // Cắt batch nhỏ để khung đi qua nhiều đoạn
        let batches: Vec<_> = sorted.chunks(2).map(batch).collect();
        let input = source(batches[0].schema(), batches);
        let plan = WindowExec::new(
            input,
            vec![input_column(0)],
            vec![input_column(1)],
            calls,
            schema(&types),
            1024,
        )
        .unwrap();
        let config = SessionConfig::new().with_extension(TaskMemory::limited(limit));
        let context = TaskContext::default().with_session_config(config);
        let stream = plan.execute(0, Arc::new(context)).unwrap();
        let output: Vec<_> = stream.collect::<Vec<_>>().now_or_never().unwrap();
        let output: Vec<_> = output.into_iter().map(|b| b.unwrap()).collect();
        let all = concat_batches(&plan.schema(), &output).unwrap();
        all.columns()[3..]
            .iter()
            .map(|c| {
                let doubles = cast(c, &DataType::Float64).unwrap();
                doubles.as_primitive::<Float64Type>().iter().collect()
            })
            .collect()
    }

    fn some(values: &[f64]) -> Vec<Option<f64>> {
        values.iter().map(|&v| Some(v)).collect()
    }

    /// Giá trị của DataFrameWindowFramesSuite, test unbounded preceding/following range between.
    #[test]
    fn range_co_do_lech_nhu_spark() {
        let rows: Vec<Row> = [(1, 5), (2, 5), (2, 4), (2, 6), (1, 3), (2, 2)]
            .iter()
            .map(|&(g, k)| (g, k, Some(k)))
            .collect();
        let calls = vec![
            framed(
                Function::Avg,
                Unit::Range,
                Bound::Unbounded(true),
                offset(1, false),
            ),
            framed(
                Function::Avg,
                Unit::Range,
                Bound::CurrentRow(true),
                Bound::Unbounded(true),
            ),
        ];
        let expected = vec![
            some(&[3.0, 4.0, 2.0, 11.0 / 3.0, 17.0 / 4.0, 17.0 / 4.0]),
            some(&[4.0, 5.0, 17.0 / 4.0, 5.0, 11.0 / 2.0, 6.0]),
        ];
        for limit in [usize::MAX, 0] {
            assert_eq!(results(&rows, false, calls.clone(), limit), expected);
        }
    }

    /// Giá trị của DataFrameWindowFramesSuite, test reverse preceding/following range between.
    #[test]
    fn thu_tu_giam_thi_do_lech_doi_dau() {
        let rows: Vec<Row> = [1, 2, 4, 3, 2, 1]
            .iter()
            .map(|&v| (0, v, Some(v)))
            .collect();
        let following = || offset(-1, true);
        let calls = vec![
            framed(
                Function::Sum,
                Unit::Range,
                Bound::Unbounded(true),
                following(),
            ),
            framed(
                Function::Sum,
                Unit::Range,
                following(),
                Bound::Unbounded(true),
            ),
        ];
        let result = results(&rows, true, calls, usize::MAX);
        assert_eq!(result[0], some(&[7.0, 11.0, 13.0, 13.0, 13.0, 13.0]));
        let mut after = some(&[9.0, 6.0, 2.0, 2.0]);
        after.extend([None, None]);
        assert_eq!(result[1], after);
    }

    /// Đối chiếu với cách tính lại từng khung của SlidingWindowFunctionFrame.
    #[test]
    fn rows_truot_giong_tinh_lai_tung_khung() {
        let values = [
            Some(5),
            None,
            Some(3),
            Some(9),
            Some(3),
            None,
            None,
            Some(1),
            Some(7),
        ];
        let rows: Vec<Row> = (0..).zip(values).map(|(i, v)| (0, i, v)).collect();
        let functions = [
            Function::Sum,
            Function::Count,
            Function::Min,
            Function::Max,
            Function::FirstValue,
            Function::LastValue,
        ];
        for (low, high) in [(-2i64, 1i64), (1, 3), (-5, -2), (0, 0)] {
            let calls: Vec<_> = functions
                .iter()
                .map(|&f| framed(f, Unit::Rows, Bound::Rows(low), Bound::Rows(high)))
                .collect();
            let frames: Vec<Vec<Option<i32>>> = (0..values.len() as i64)
                .map(|i| {
                    (0..values.len() as i64)
                        .filter(|&j| j >= i + low && j <= i + high)
                        .map(|j| values[j as usize])
                        .collect()
                })
                .collect();
            let expect = |f: &dyn Fn(&[Option<i32>]) -> Option<i32>| -> Vec<Option<f64>> {
                frames.iter().map(|w| f(w).map(f64::from)).collect()
            };
            let present = |w: &[Option<i32>]| -> Vec<i32> { w.iter().flatten().copied().collect() };
            let expected = vec![
                expect(&|w| {
                    Some(present(w))
                        .filter(|v| !v.is_empty())
                        .map(|v| v.iter().sum())
                }),
                expect(&|w| Some(present(w).len() as i32)),
                expect(&|w| present(w).into_iter().min()),
                expect(&|w| present(w).into_iter().max()),
                expect(&|w| w.first().copied().flatten()),
                expect(&|w| w.last().copied().flatten()),
            ];
            for limit in [usize::MAX, 0] {
                assert_eq!(results(&rows, false, calls.clone(), limit), expected);
            }
        }
    }

    /// Ví dụ trong chú thích của FrameLessOffsetWindowFunctionFrame.
    #[test]
    fn lag_lead_bo_qua_null() {
        let (x, y, z, v) = (Some(1), Some(2), Some(3), Some(4));
        let values = [None, x, None, None, y, None, z, v, None];
        let rows: Vec<Row> = (0..).zip(values).map(|(i, v)| (0, i, v)).collect();
        let shift = |function, offset| WindowCall {
            function,
            args: vec![input_column(2)],
            offset,
            ignore_nulls: true,
            frame: None,
            mode: proto::EvalMode::Legacy,
            expression_id: 0,
        };
        let calls = vec![shift(Function::Lead, 2), shift(Function::Lag, -1)];
        let lead = [
            Some(2.0),
            Some(3.0),
            Some(3.0),
            Some(3.0),
            Some(4.0),
            Some(4.0),
            None,
            None,
            None,
        ];
        let lag = [
            None,
            None,
            Some(1.0),
            Some(1.0),
            Some(1.0),
            Some(2.0),
            Some(2.0),
            Some(3.0),
            Some(4.0),
        ];
        for limit in [usize::MAX, 0] {
            let result = results(&rows, false, calls.clone(), limit);
            assert_eq!(result, vec![lead.to_vec(), lag.to_vec()]);
        }
    }

    #[test]
    fn cong_do_lech_theo_kieu_khoa() {
        let utc = TimeZone::utc();
        let shifted = |key, value: i64, ansi, data_type: DataType| {
            let offset = proto::RangeOffset {
                high: value >> 63,
                low: value as u64,
                ansi,
                ..Default::default()
            };
            match shift_key(Key::Int(key), &offset, &data_type, &utc) {
                Some(Key::Int(v)) => Some(v),
                _ => None,
            }
        };
        assert_eq!(shifted(127, 1, false, DataType::Int8), Some(-128));
        assert_eq!(shifted(127, 1, true, DataType::Int8), None);
        assert_eq!(shifted(5, -7, true, DataType::Int32), Some(-2));
        // DATE cộng ngày tính trên BIGINT nên không tràn
        let max = i128::from(i32::MAX);
        assert_eq!(shifted(max, 1, true, DataType::Date32), Some(max + 1));
    }

    #[test]
    fn so_khoa_nhu_spark() {
        let nan = Key::Float(f64::NAN);
        let order = |a, b| compare_keys(a, b, false, true);
        assert_eq!(order(nan, nan), Ordering::Equal);
        assert_eq!(order(nan, Key::Float(f64::INFINITY)), Ordering::Greater);
        assert_eq!(order(Key::Float(-0.0), Key::Float(0.0)), Ordering::Equal);
        assert_eq!(order(Key::Null, nan), Ordering::Less);
        assert_eq!(compare_keys(Key::Null, nan, true, false), Ordering::Greater);
    }
}
