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

//! `SortExec` của Spark: sắp xếp ổn định trong partition, có top K và ghi tạm ra đĩa.

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{ready, Context, Poll};

use arrow::array::{new_null_array, Array, ArrayRef, AsArray, RecordBatch};
use arrow::compute::{interleave, SortOptions};
use arrow::datatypes::{DataType, Float32Type, Float64Type, SchemaRef};
use arrow::row::{OwnedRow, RowConverter, Rows, SortField};
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};

use super::group_limit::Ranks;
use super::join_table::{has_dynamic_columns, row_bytes};
use super::{batch_with_rows, plan_properties, Cancellation};
use crate::error::{EngineError, Result};
use crate::expr::nested_compare::KeyRows;
use crate::expr::{evaluate_prefix, ExprRef};
use crate::memory::{Reservation, Spillable, TaskMemory};
use crate::proto::window_call::Function;
use crate::spill::{SpillDirectory, SpillFile, SpillReader};

/// Byte chuỗi tối đa của một batch ra.
const OUTPUT_BYTES: usize = 64 << 20;
/// Byte chuỗi của một batch ghi ra đĩa, vừa phải để bước trộn tốn ít bộ nhớ.
const SPILL_BYTES: usize = 2 << 20;
/// Bộ đệm đọc của mỗi file tạm đang mở.
const READ_BUFFER: usize = 64 << 10;
/// Bước xin bộ nhớ, để ít phải gọi sang JVM.
const RESERVE_STEP: usize = 1 << 20;
/// Byte mỗi dòng cần thêm khi sắp: phần tử đem sắp và hai lần vị trí dòng.
const ROW_OVERHEAD: usize = size_of::<Entry>() + 2 * size_of::<(u32, u32)>();
/// Số dãy tối đa trộn cùng lúc.
const MAX_FAN_IN: usize = 64;

/// Một khoá sắp xếp.
#[derive(Debug, Clone)]
pub struct SortKey {
    pub expr: ExprRef,
    pub descending: bool,
    pub nulls_first: bool,
}

/// WindowGroupLimit ngay phía trên. Bớt dòng khi vừa có thứ tự thì khỏi phải chép dòng bị bỏ.
#[derive(Debug, Clone, Copy)]
pub struct GroupLimit {
    /// Số khoá đầu là khoá nhóm, các khoá còn lại là khoá thứ tự.
    pub partition_keys: usize,
    pub rank: Function,
    pub limit: u32,
}

/// Phần khoá nhóm trong byte của khoá: chừng này byte đầu, hoặc trừ đi chừng này byte cuối.
#[derive(Debug, Clone, Copy)]
enum GroupBytes {
    First(usize),
    AllBut(usize),
}

impl GroupBytes {
    /// None khi cả khoá nhóm lẫn khoá thứ tự đều có cột độ dài thay đổi.
    fn new(keys: &[SortKey], partition_keys: usize) -> Result<Option<Self>> {
        let Some((partition, order)) = keys.split_at_checked(partition_keys) else {
            return Ok(None);
        };
        if let Some(width) = encoded_width(partition)? {
            return Ok(Some(Self::First(width)));
        }
        Ok(encoded_width(order)?.map(Self::AllBut))
    }

    fn of(self, key: &[u8]) -> &[u8] {
        let end = match self {
            Self::First(bytes) => bytes.min(key.len()),
            Self::AllBut(bytes) => key.len().saturating_sub(bytes),
        };
        &key[..end]
    }
}

/// Số byte của các khoá sau khi mã hoá, None khi độ dài đổi theo giá trị.
fn encoded_width(keys: &[SortKey]) -> Result<Option<usize>> {
    let mut width = 0;
    for key in keys {
        let data_type = key.expr.data_type();
        if !data_type.is_primitive() && *data_type != DataType::Boolean {
            return Ok(None);
        }
        // Kiểu độ dài cố định thì giá trị null cũng chiếm đủ số byte
        let converter = RowConverter::new(vec![SortField::new(data_type.clone())])?;
        let null = converter.convert_columns(&[new_null_array(data_type, 1)])?;
        width += null.row(0).data().len();
    }
    Ok(Some(width))
}

#[derive(Debug)]
struct Spec {
    keys: Vec<SortKey>,
    /// So các khoá bằng cách so byte.
    converter: KeyRows,
    /// Chỉ cần chừng này dòng đầu.
    fetch: Option<usize>,
    /// Khoá null, có mặt khi dòng null phải đổi chỗ như radix sort của Spark.
    null_key: Option<OwnedRow>,
    /// Bớt dòng theo nhóm ngay sau khi sắp.
    group_limit: Option<(GroupBytes, Ranks)>,
    batch_size: usize,
    schema: SchemaRef,
}

#[derive(Debug)]
pub struct SortExec {
    input: Arc<dyn ExecutionPlan>,
    spec: Arc<Spec>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl SortExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        keys: Vec<SortKey>,
        fetch: Option<u64>,
        swap_nulls: bool,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        if keys.is_empty() || batch_size == 0 {
            return Err(EngineError::internal(
                "Sort thiếu khoá hoặc batch_size bằng 0",
            ));
        }
        let child = input.schema();
        let same_types = child.fields().len() == schema.fields().len()
            && child
                .fields()
                .iter()
                .zip(schema.fields())
                .all(|(a, b)| a.data_type() == b.data_type());
        if !same_types {
            return Err(EngineError::internal(
                "cột đầu ra của Sort không khớp toán tử con",
            ));
        }
        let fields: Vec<_> = keys
            .iter()
            .map(|key| {
                let options = SortOptions {
                    descending: key.descending,
                    nulls_first: key.nulls_first,
                };
                (key.expr.data_type().clone(), options)
            })
            .collect();
        let converter = KeyRows::new(&fields)?;
        let null_key = match keys.as_slice() {
            [key] if swap_nulls => {
                let null = new_null_array(key.expr.data_type(), 1);
                Some(converter.convert_columns(&[null])?.row(0).owned())
            }
            _ => None,
        };
        let spec = Spec {
            converter,
            keys,
            fetch: fetch.map(|rows| usize::try_from(rows).unwrap_or(usize::MAX)),
            null_key,
            group_limit: None,
            batch_size,
            schema: Arc::clone(&schema),
        };
        Ok(Self {
            input,
            spec: Arc::new(spec),
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Bỏ sớm những dòng mà WindowGroupLimit phía trên chắc chắn bỏ. Toán tử đó vẫn phải chạy.
    pub fn with_group_limit(mut self, limit: GroupLimit) -> Result<Self> {
        let bytes = GroupBytes::new(&self.spec.keys, limit.partition_keys)?;
        let spec = Arc::get_mut(&mut self.spec)
            .ok_or_else(|| EngineError::internal("Sort đã được dùng chung"))?;
        // Đang lấy top K thì không được bỏ bớt dòng trước khi đủ K
        if let (Some(bytes), None, true) = (bytes, spec.fetch, limit.limit > 0) {
            spec.group_limit = Some((bytes, Ranks::new(limit.rank, limit.limit)));
        }
        Ok(self)
    }
}

/// Spark coi mọi NaN bằng nhau và lớn nhất, -0.0 bằng 0.0. Chỉ dùng cho khoá đem so.
pub(super) fn normalize(array: ArrayRef) -> ArrayRef {
    match array.data_type() {
        DataType::Float32 => Arc::new(array.as_primitive::<Float32Type>().unary::<_, Float32Type>(
            |v| {
                if v.is_nan() {
                    f32::from_bits(0x7fc0_0000)
                } else if v == 0.0 {
                    0.0
                } else {
                    v
                }
            },
        )),
        DataType::Float64 => Arc::new(array.as_primitive::<Float64Type>().unary::<_, Float64Type>(
            |v| {
                if v.is_nan() {
                    f64::from_bits(0x7ff8_0000_0000_0000)
                } else if v == 0.0 {
                    0.0
                } else {
                    v
                }
            },
        )),
        _ => array,
    }
}

impl Spec {
    fn encode(&self, batch: &RecordBatch) -> Result<Rows> {
        let columns = self
            .keys
            .iter()
            .map(|key| Ok(normalize(key.expr.evaluate(batch)?)))
            .collect::<Result<Vec<_>>>();
        let rows = batch.num_rows();
        match columns {
            // Một cột khoá quá lớn thì tính từng nửa batch rồi ghép lại
            Err(EngineError::BatchTooLarge) if rows > 1 => {
                let half = rows / 2;
                let mut encoded = self.encode(&batch.slice(0, half))?;
                let rest = self
                    .encode(&batch.slice(half, rows - half))
                    .map_err(|error| error.after(half))?;
                for row in &rest {
                    encoded.push(row);
                }
                Ok(encoded)
            }
            columns => self.converter.convert_columns(&columns?),
        }
    }

    /// Bộ nhớ cần khi đọc lại một batch của dãy: dữ liệu, khoá và bộ đệm đọc.
    fn cost(&self, batch: &RecordBatch) -> Result<usize> {
        Ok(batch_bytes(batch)
            .saturating_add(self.encode(batch)?.size())
            .saturating_add(READ_BUFFER))
    }
}

/// Byte của phần dữ liệu mà batch trỏ tới. Cột dùng chung buffer không bị tính lặp.
pub(super) fn batch_bytes(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| {
            let data = column.to_data();
            data.get_slice_memory_size()
                .unwrap_or_else(|_| data.get_buffer_memory_size())
        })
        .sum()
}

/// Bảo đảm đang giữ ít nhất `bytes`, xin theo bước và thử đúng lượng cần nếu bị từ chối.
pub(super) fn reserve(reservation: &mut Reservation, bytes: usize) -> bool {
    if bytes <= reservation.size() {
        return true;
    }
    let step = bytes
        .checked_next_multiple_of(RESERVE_STEP)
        .unwrap_or(bytes);
    reservation.try_resize(step) || reservation.try_resize(bytes)
}

/// Số dòng đầu của `picks` cho một batch, dừng ở `max_rows` hoặc khi chuỗi đạt `max_bytes`.
pub(super) fn chunk_end(
    batches: &[RecordBatch],
    picks: &[(u32, u32)],
    max_rows: usize,
    max_bytes: usize,
) -> usize {
    let limit = picks.len().min(max_rows);
    // Mọi cột có độ dài cố định thì không phải cộng byte từng dòng
    if !batches.first().is_some_and(has_dynamic_columns) {
        return limit;
    }
    let mut bytes = 0_usize;
    for (count, &(batch, row)) in picks[..limit].iter().enumerate() {
        bytes = bytes.saturating_add(row_bytes(&batches[batch as usize], row as usize));
        if bytes >= max_bytes {
            return count + 1;
        }
    }
    limit
}

/// Gom các dòng (batch, dòng) thành một batch mới. `picks` không được rỗng.
pub(super) fn gather<B: Borrow<RecordBatch>>(
    schema: &SchemaRef,
    batches: &[B],
    picks: &[(u32, u32)],
) -> Result<RecordBatch> {
    // Chỉ đưa vào interleave các batch thật sự được dùng.
    let mut slots = vec![usize::MAX; batches.len()];
    let mut used: Vec<&RecordBatch> = Vec::new();
    let positions: Vec<(usize, usize)> = picks
        .iter()
        .map(|&(batch, row)| {
            let batch = batch as usize;
            if slots[batch] == usize::MAX {
                slots[batch] = used.len();
                used.push(batches[batch].borrow());
            }
            (slots[batch], row as usize)
        })
        .collect();
    let columns = (0..schema.fields().len())
        .map(|index| {
            let sources: Vec<&dyn Array> = used.iter().map(|b| b.column(index).as_ref()).collect();
            Ok(interleave(&sources, &positions)?)
        })
        .collect::<Result<Vec<_>>>()?;
    batch_with_rows(schema, columns, picks.len())
}

/// Các batch đang giữ trong bộ nhớ, theo thứ tự đến.
#[derive(Default)]
struct Buffer {
    batches: Vec<RecordBatch>,
    keys: Vec<Rows>,
    rows: usize,
    bytes: usize,
}

impl Buffer {
    fn push(&mut self, batch: RecordBatch, keys: Rows, bytes: usize) {
        self.rows = self.rows.saturating_add(batch.num_rows());
        self.bytes = self.bytes.saturating_add(bytes);
        self.batches.push(batch);
        self.keys.push(keys);
    }

    /// Thứ tự của các dòng cần trả ra, dòng bằng khoá giữ thứ tự đến.
    fn order(&self, spec: &Spec) -> Vec<(u32, u32)> {
        let mut order = self.sorted(spec);
        let Some((bytes, ranks)) = &spec.group_limit else {
            return order;
        };
        // Một dòng bị bỏ thì mọi dòng sau nó trong nhóm cũng bị bỏ, kể cả khi trộn nhiều dãy
        let mut ranks = ranks.clone();
        let mut previous: Option<&[u8]> = None;
        order.retain(|&(batch, row)| {
            let key = self.keys[batch as usize].row(row as usize).data();
            let peer = previous != Some(key);
            let start = peer && previous.is_none_or(|last| bytes.of(last) != bytes.of(key));
            previous = Some(key);
            ranks.keep(start, peer)
        });
        order
    }

    /// Thứ tự sắp xếp của mọi dòng, cắt còn `fetch` dòng.
    fn sorted(&self, spec: &Spec) -> Vec<(u32, u32)> {
        let mut rows = Vec::with_capacity(self.rows);
        for (batch, data) in (0_u32..).zip(&self.batches) {
            rows.extend((0..data.num_rows() as u32).map(|row| (batch, row)));
        }
        let key = |at: (u32, u32)| self.keys[at.0 as usize].row(at.1 as usize);
        if let Some(null_key) = &spec.null_key {
            // Dòng null tới sau chiếm chỗ dòng đầu tiên khác null, dòng đó bị đẩy xuống cuối.
            let mut nulls = 0;
            for at in 0..rows.len() {
                if key(rows[at]) == null_key.row() {
                    rows.swap(nulls, at);
                    nulls += 1;
                }
            }
        }
        let picked = packed_order(rows.len(), |index| key(rows[index]).data(), spec.fetch);
        if let Some(picked) = picked {
            return picked.into_iter().map(|index| rows[index]).collect();
        }
        // Khoá dài bằng nhau và nằm trọn trong tiền tố thì không cần đọc lại dòng.
        let length = rows.first().map_or(0, |&at| key(at).as_ref().len());
        let mut whole = length <= PREFIX_BYTES;
        let mut entries: Vec<Entry> = Vec::with_capacity(rows.len());
        for (index, &at) in rows.iter().enumerate() {
            let row = key(at);
            whole &= row.as_ref().len() == length;
            entries.push(Entry::new(row.as_ref(), index));
        }
        // Vị trí là tiêu chí cuối nên không có hai phần tử bằng nhau.
        let compare = |a: &Entry, b: &Entry| {
            let mut order = a.prefix.cmp(&b.prefix);
            if order == Ordering::Equal && !whole {
                order = key(rows[a.index]).cmp(&key(rows[b.index]));
            }
            order.then_with(|| a.index.cmp(&b.index))
        };
        if let Some(fetch) = spec.fetch.filter(|&n| n < entries.len()) {
            if fetch > 0 {
                entries.select_nth_unstable_by(fetch - 1, compare);
            }
            entries.truncate(fetch);
        }
        entries.sort_unstable_by(compare);
        entries.iter().map(|entry| rows[entry.index]).collect()
    }
}

/// Byte tối đa của phần khoá gói chung với vị trí dòng trong một số nguyên 128 bit.
const PACKED_BYTES: usize = size_of::<u128>() - size_of::<u32>();

/// Các vị trí byte có giá trị khác nhau giữa các khoá, None khi khoá không cùng độ dài.
fn varying_bytes<'a>(mut keys: impl Iterator<Item = &'a [u8]>) -> Option<Vec<usize>> {
    let first = keys.next()?;
    let mut different = vec![0_u8; first.len()];
    for key in keys {
        if key.len() != first.len() {
            return None;
        }
        for ((bits, a), b) in different.iter_mut().zip(first).zip(key) {
            *bits |= a ^ b;
        }
    }
    let varies = |(at, bits): (usize, &u8)| (*bits != 0).then_some(at);
    Some(different.iter().enumerate().filter_map(varies).collect())
}

/// Sắp các khoá cùng độ dài bằng số nguyên gồm các byte có thay đổi rồi tới vị trí dòng.
/// None khi không gói vừa.
fn packed_order<'a>(
    rows: usize,
    key: impl Fn(usize) -> &'a [u8],
    fetch: Option<usize>,
) -> Option<Vec<usize>> {
    let count = u32::try_from(rows).ok()?;
    let varying = varying_bytes((0..rows).map(&key))?;
    if varying.len() > PACKED_BYTES {
        return None;
    }
    let pack = |index: u32| {
        let key = key(index as usize);
        let value = varying
            .iter()
            .fold(0_u128, |value, &at| value << 8 | u128::from(key[at]));
        value << 32 | u128::from(index)
    };
    if varying.len() <= size_of::<u32>() {
        let packed = (0..count).map(|index| pack(index) as u64).collect();
        let sorted = smallest(packed, fetch);
        return Some(sorted.into_iter().map(|v| v as u32 as usize).collect());
    }
    let sorted = smallest((0..count).map(pack).collect(), fetch);
    Some(sorted.into_iter().map(|v| v as u32 as usize).collect())
}

/// `fetch` giá trị nhỏ nhất, xếp tăng dần.
fn smallest<T: Ord>(mut values: Vec<T>, fetch: Option<usize>) -> Vec<T> {
    if let Some(fetch) = fetch.filter(|&n| n < values.len()) {
        if fetch > 0 {
            values.select_nth_unstable(fetch - 1);
        }
        values.truncate(fetch);
    }
    values.sort_unstable();
    values
}

/// Số byte đầu của khoá để ngay trong mảng cần sắp.
const PREFIX_BYTES: usize = 16;

/// Một dòng cần sắp. So tiền tố trước nên hiếm khi phải đọc khoá nằm rải rác trong bộ nhớ.
struct Entry {
    prefix: [u64; 2],
    index: usize,
}

impl Entry {
    fn new(key: &[u8], index: usize) -> Self {
        let mut bytes = [0_u8; PREFIX_BYTES];
        let length = key.len().min(PREFIX_BYTES);
        bytes[..length].copy_from_slice(&key[..length]);
        let whole = u128::from_be_bytes(bytes);
        Self {
            prefix: [(whole >> 64) as u64, whole as u64],
            index,
        }
    }
}

/// Một dãy đã sắp nằm trên đĩa.
struct Run {
    file: SpillFile,
    /// Bộ nhớ lớn nhất khi đọc một batch của dãy.
    peak: usize,
}

fn peaks(runs: &[Run]) -> usize {
    runs.iter().fold(0, |sum, run| sum.saturating_add(run.peak))
}

/// Vị trí đang đọc của một dãy.
struct Cursor {
    batch: RecordBatch,
    keys: Rows,
    row: usize,
    reader: SpillReader,
    /// Giữ file tới khi đọc xong, khai sau reader để đóng reader trước.
    _file: SpillFile,
}

impl Cursor {
    /// Đọc batch kế tiếp có dòng, false khi hết dãy.
    fn load(&mut self, spec: &Spec) -> Result<bool> {
        for batch in self.reader.by_ref() {
            let batch = batch?;
            if batch.num_rows() > 0 {
                self.keys = spec.encode(&batch)?;
                self.batch = batch;
                self.row = 0;
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Trộn nhiều dãy. Dãy đứng trước được ưu tiên khi bằng khoá nên vẫn ổn định.
struct Merger {
    cursors: Vec<Cursor>,
    /// Vị trí các con trỏ còn dữ liệu, xếp giảm dần nên nhỏ nhất ở cuối.
    order: Vec<usize>,
    remaining: usize,
}

impl Merger {
    fn open(spec: &Spec, runs: Vec<Run>) -> Result<Self> {
        let mut merger = Self {
            cursors: Vec::with_capacity(runs.len()),
            order: Vec::with_capacity(runs.len()),
            remaining: spec.fetch.unwrap_or(usize::MAX),
        };
        for run in runs {
            let mut cursor = Cursor {
                batch: RecordBatch::new_empty(Arc::clone(&spec.schema)),
                keys: spec.converter.empty_rows(0, 0),
                row: 0,
                reader: run.file.open()?,
                _file: run.file,
            };
            let has_rows = cursor.load(spec)?;
            merger.cursors.push(cursor);
            if has_rows {
                merger.insert(merger.cursors.len() - 1);
            }
        }
        Ok(merger)
    }

    fn compare(&self, a: usize, b: usize) -> Ordering {
        let (left, right) = (&self.cursors[a], &self.cursors[b]);
        left.keys
            .row(left.row)
            .cmp(&right.keys.row(right.row))
            .then_with(|| a.cmp(&b))
    }

    fn insert(&mut self, index: usize) {
        let position = self
            .order
            .partition_point(|&other| self.compare(other, index) == Ordering::Greater);
        self.order.insert(position, index);
    }

    /// Batch kế tiếp. Dừng khi một con trỏ hết batch, vì batch đó còn cần để gom dòng.
    fn next(&mut self, spec: &Spec, max_bytes: usize) -> Result<Option<RecordBatch>> {
        let mut picks = Vec::new();
        let mut bytes = 0_usize;
        let mut exhausted = None;
        while picks.len() < spec.batch_size && bytes < max_bytes && self.remaining > 0 {
            let Some(index) = self.order.pop() else {
                break;
            };
            let cursor = &mut self.cursors[index];
            picks.push((index as u32, cursor.row as u32));
            bytes = bytes.saturating_add(row_bytes(&cursor.batch, cursor.row));
            cursor.row += 1;
            self.remaining -= 1;
            if cursor.row < cursor.batch.num_rows() {
                self.insert(index);
            } else {
                exhausted = Some(index);
                break;
            }
        }
        if picks.is_empty() {
            return Ok(None);
        }
        let batches: Vec<&RecordBatch> = self.cursors.iter().map(|c| &c.batch).collect();
        let output = gather(&spec.schema, &batches, &picks)?;
        if let Some(index) = exhausted {
            if self.cursors[index].load(spec)? {
                self.insert(index);
            }
        }
        Ok(Some(output))
    }
}

/// Phần dùng bộ nhớ và đĩa của một lần sắp xếp.
struct Sorter {
    spec: Arc<Spec>,
    reservation: Reservation,
    disk: Arc<SpillDirectory>,
    cancellation: Option<Arc<Cancellation>>,
    /// Theo thứ tự dữ liệu đến.
    runs: Vec<Run>,
}

impl Sorter {
    fn check_cancelled(&self) -> Result<()> {
        match &self.cancellation {
            Some(cancellation) if (cancellation.0)() => Err(EngineError::Cancelled),
            _ => Ok(()),
        }
    }

    /// Nhận một batch đầu vào. Lỗi khoá là lỗi của dòng đầu tiên, trước khi có đầu ra nào.
    fn absorb(&mut self, buffer: &mut Buffer, batch: RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let prefix = evaluate_prefix(&batch, |rows| self.spec.encode(rows))?;
        if let Some(error) = prefix.error {
            return Err(error);
        }
        let keys = prefix.value;
        let bytes = batch_bytes(&batch)
            .saturating_add(keys.size())
            .saturating_add(batch.num_rows().saturating_mul(ROW_OVERHEAD));
        if !reserve(&mut self.reservation, buffer.bytes.saturating_add(bytes)) {
            self.spill(buffer)?;
            if !reserve(&mut self.reservation, bytes) {
                // Bên khác giữ gần hết thì ép ghi ra đĩa, vẫn thiếu cũng giữ một batch đã có sẵn
                match self.reservation.resize(bytes) {
                    Ok(()) | Err(EngineError::OutOfMemory { .. }) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        buffer.push(batch, keys, bytes);
        match self.spec.fetch {
            Some(fetch) if buffer.rows >= fetch.saturating_add(fetch.max(self.spec.batch_size)) => {
                self.compact(buffer)
            }
            _ => Ok(()),
        }
    }

    /// Top K: chỉ giữ lại K dòng đứng đầu, theo đúng thứ tự đã sắp.
    fn compact(&mut self, buffer: &mut Buffer) -> Result<()> {
        let order = buffer.order(&self.spec);
        let mut kept = Buffer::default();
        let mut at = 0;
        while at < order.len() {
            self.check_cancelled()?;
            let rest = &order[at..];
            let count = chunk_end(&buffer.batches, rest, self.spec.batch_size, OUTPUT_BYTES);
            let picks = &rest[..count];
            let batch = gather(&self.spec.schema, &buffer.batches, picks)?;
            let mut keys = self.spec.converter.empty_rows(count, 0);
            for &(source, row) in picks {
                keys.push(buffer.keys[source as usize].row(row as usize));
            }
            let bytes = batch_bytes(&batch)
                .saturating_add(keys.size())
                .saturating_add(count.saturating_mul(ROW_OVERHEAD));
            kept.push(batch, keys, bytes);
            at += count;
        }
        *buffer = kept;
        if !self.reservation.try_resize(buffer.bytes) {
            return self.spill(buffer);
        }
        Ok(())
    }

    /// Ghi phần đang giữ thành một dãy đã sắp rồi trả bộ nhớ.
    fn spill(&mut self, buffer: &mut Buffer) -> Result<()> {
        if buffer.batches.is_empty() {
            return Ok(());
        }
        let run = self.write_run(buffer, &buffer.order(&self.spec))?;
        self.runs.push(run);
        *buffer = Buffer::default();
        self.reservation.free();
        Ok(())
    }

    /// Ghi các dòng theo thứ tự cho trước thành một dãy.
    fn write_run(&self, buffer: &Buffer, order: &[(u32, u32)]) -> Result<Run> {
        let mut writer = self.disk.writer(Arc::clone(&self.spec.schema))?;
        let mut peak = 0;
        let mut at = 0;
        while at < order.len() {
            self.check_cancelled()?;
            let rest = &order[at..];
            let count = chunk_end(&buffer.batches, rest, self.spec.batch_size, SPILL_BYTES);
            let chunk = gather(&self.spec.schema, &buffer.batches, &rest[..count])?;
            peak = peak.max(self.spec.cost(&chunk)?);
            writer.write(&chunk)?;
            at += count;
        }
        let file = writer.finish()?;
        log::debug!(
            "sort ghi {} dòng ra đĩa, {} byte",
            order.len(),
            file.bytes()
        );
        Ok(Run { file, peak })
    }

    /// Trộn các dãy liền nhau thành dãy lớn hơn tới khi đủ bộ nhớ để trộn lần cuối.
    fn merge_down(&mut self) -> Result<()> {
        let mut at = 0;
        loop {
            self.check_cancelled()?;
            let total = peaks(&self.runs);
            if self.runs.len() <= MAX_FAN_IN && reserve(&mut self.reservation, total) {
                return Ok(());
            }
            if self.runs.len() < 2 {
                // Không còn gì để gộp, báo lỗi hết bộ nhớ nếu vẫn không xin được.
                return self.reservation.resize(total);
            }
            if at + 1 >= self.runs.len() {
                at = 0;
            }
            let limit = (self.runs.len() - at).min(MAX_FAN_IN);
            let two = peaks(&self.runs[at..at + 2]);
            if !reserve(&mut self.reservation, two) {
                self.reservation.resize(two)?;
            }
            let mut count = 2;
            while count < limit
                && reserve(&mut self.reservation, peaks(&self.runs[at..=at + count]))
            {
                count += 1;
            }
            let group: Vec<Run> = self.runs.drain(at..at + count).collect();
            let merged = self.merge_run(group)?;
            self.runs.insert(at, merged);
            self.reservation.free();
            at += 1;
        }
    }

    fn merge_run(&self, group: Vec<Run>) -> Result<Run> {
        self.write_merged(&mut Merger::open(&self.spec, group)?)
    }

    /// Ghi mọi dòng còn lại của bước trộn thành một dãy.
    fn write_merged(&self, merger: &mut Merger) -> Result<Run> {
        let mut writer = self.disk.writer(Arc::clone(&self.spec.schema))?;
        let mut peak = 0;
        while let Some(chunk) = merger.next(&self.spec, SPILL_BYTES)? {
            self.check_cancelled()?;
            peak = peak.max(self.spec.cost(&chunk)?);
            writer.write(&chunk)?;
        }
        Ok(Run {
            file: writer.finish()?,
            peak,
        })
    }

    /// Đã đọc hết đầu vào, chuyển sang trả kết quả.
    fn finish(&mut self, mut buffer: Buffer) -> Result<State> {
        if self.runs.is_empty() {
            let order = buffer.order(&self.spec);
            return Ok(State::Emit {
                buffer,
                order,
                at: 0,
            });
        }
        self.spill(&mut buffer)?;
        self.merge_down()?;
        let runs = std::mem::take(&mut self.runs);
        Ok(State::Merge(Merger::open(&self.spec, runs)?))
    }
}

enum State {
    Read(Buffer),
    Emit {
        buffer: Buffer,
        order: Vec<(u32, u32)>,
        at: usize,
    },
    Merge(Merger),
    /// Lỗi khi bị ép ghi ra đĩa, báo ở lần đọc kế tiếp.
    Failed(EngineError),
    Done,
}

/// Phần dữ liệu của một lần sắp xếp, toán tử khác ép ghi ra đĩa được khi nó đang nghỉ.
struct Core {
    sorter: Sorter,
    state: State,
}

impl Core {
    fn absorb(&mut self, batch: RecordBatch) -> Result<()> {
        match &mut self.state {
            State::Read(buffer) => self.sorter.absorb(buffer, batch),
            State::Failed(error) => Err(error.clone()),
            _ => Err(EngineError::internal("Sort nhận thêm dòng sau khi đã sắp")),
        }
    }

    /// Một bước sau khi đã đọc hết đầu vào.
    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        match std::mem::replace(&mut self.state, State::Done) {
            State::Read(buffer) => {
                self.state = self.sorter.finish(buffer)?;
                return Ok(None);
            }
            State::Emit { buffer, order, at } => {
                if at < order.len() {
                    let spec = &self.sorter.spec;
                    let rest = &order[at..];
                    let count = chunk_end(&buffer.batches, rest, spec.batch_size, OUTPUT_BYTES);
                    let batch = gather(&spec.schema, &buffer.batches, &rest[..count])?;
                    self.state = State::Emit {
                        buffer,
                        order,
                        at: at + count,
                    };
                    return Ok(Some(batch));
                }
            }
            State::Merge(mut merger) => {
                if let Some(batch) = merger.next(&self.sorter.spec, OUTPUT_BYTES)? {
                    self.state = State::Merge(merger);
                    return Ok(Some(batch));
                }
            }
            State::Failed(error) => return Err(error),
            State::Done => {}
        }
        self.sorter.reservation.free();
        Ok(None)
    }

    fn stop(&mut self) {
        self.state = State::Done;
        self.sorter.runs.clear();
        self.sorter.reservation.free();
    }
}

impl Core {
    /// Ghi phần đang giữ trong bộ nhớ ra đĩa, dữ liệu trả ra sau đó không đổi.
    fn write_out(&mut self) -> Result<()> {
        // Ghi dở mà bị ngắt thì lần đọc kế tiếp phải báo lỗi chứ không kết thúc êm
        let broken = State::Failed(EngineError::internal("Sort bị ngắt khi đang ghi ra đĩa"));
        let run = match std::mem::replace(&mut self.state, broken) {
            State::Read(mut buffer) => {
                self.sorter.spill(&mut buffer)?;
                self.state = State::Read(buffer);
                return Ok(());
            }
            // Các dòng chưa trả đã có thứ tự nên thành một dãy duy nhất
            State::Emit { buffer, order, at } if at < order.len() => {
                self.sorter.write_run(&buffer, &order[at..])?
            }
            State::Merge(mut merger) if merger.order.len() > 1 => {
                self.sorter.write_merged(&mut merger)?
            }
            other => {
                self.state = other;
                return Ok(());
            }
        };
        // Chỉ giảm chứ không xin thêm, vì có thể đang ở giữa một lần xin của bên khác
        let kept = run.peak.min(self.sorter.reservation.size());
        self.sorter.reservation.try_resize(kept);
        self.state = State::Merge(Merger::open(&self.sorter.spec, vec![run])?);
        Ok(())
    }
}

impl Spillable for Core {
    fn spill(&mut self) -> Result<usize> {
        let held = self.sorter.reservation.size();
        if held == 0 {
            return Ok(0);
        }
        if let Err(error) = self.write_out() {
            self.state = State::Failed(error.clone());
            return Err(error);
        }
        Ok(held.saturating_sub(self.sorter.reservation.size()))
    }
}

struct SortStream {
    core: Arc<Mutex<Core>>,
    /// Thành None khi đã đọc hết hoặc đã có lỗi.
    input: Option<SendableRecordBatchStream>,
    schema: SchemaRef,
    metrics: BaselineMetrics,
}

fn lock(core: &Mutex<Core>) -> MutexGuard<'_, Core> {
    core.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Stream for SortStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let time = this.metrics.elapsed_compute().clone();
        loop {
            let mut core = lock(&this.core);
            if matches!(core.state, State::Done) {
                return Poll::Ready(None);
            }
            let step = match (core.sorter.check_cancelled(), this.input.as_mut()) {
                (Err(error), _) => Err(error.into()),
                (Ok(()), Some(input)) => {
                    // Nhả khoá trong lúc chờ đầu vào để toán tử bên dưới ép ghi ra đĩa được
                    drop(core);
                    let next = ready!(input.poll_next_unpin(cx));
                    core = lock(&this.core);
                    match next {
                        Some(Ok(batch)) => {
                            let _timer = time.timer();
                            core.absorb(batch).map(|()| None).map_err(Into::into)
                        }
                        Some(Err(error)) => Err(error),
                        None => {
                            this.input = None;
                            Ok(None)
                        }
                    }
                }
                (Ok(()), None) => {
                    let _timer = time.timer();
                    core.advance().map_err(Into::into)
                }
            };
            match step {
                Ok(Some(batch)) => {
                    return Poll::Ready(Some(Ok(batch.record_output(&this.metrics))));
                }
                Ok(None) => {}
                Err(error) => {
                    core.stop();
                    this.input = None;
                    return Poll::Ready(Some(Err(error)));
                }
            }
        }
    }
}

impl RecordBatchStream for SortStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl DisplayAs for SortExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "SortExec: keys={}, fetch={:?}",
            self.spec.keys.len(),
            self.spec.fetch
        )
    }
}

impl ExecutionPlan for SortExec {
    fn name(&self) -> &str {
        "SortExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(input), true) => Ok(Arc::new(Self::new(
                input,
                self.spec.keys.clone(),
                self.spec.fetch.map(|rows| rows as u64),
                self.spec.null_key.is_some(),
                self.schema(),
                self.spec.batch_size,
            )?)),
            _ => Err(EngineError::internal("SortExec cần đúng một toán tử con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let memory = TaskMemory::of(&context);
        let sorter = Sorter {
            spec: Arc::clone(&self.spec),
            reservation: memory.reservation(),
            disk: SpillDirectory::of(&context),
            cancellation: context.session_config().get_extension(),
            runs: Vec::new(),
        };
        // Không cần dòng nào thì không đọc đầu vào, giống Spark.
        let (input, state) = if self.spec.fetch == Some(0) {
            (None, State::Done)
        } else {
            let input = self.input.execute(partition, context)?;
            (Some(input), State::Read(Buffer::default()))
        };
        let core = Arc::new(Mutex::new(Core { sorter, state }));
        let owner: Weak<Mutex<Core>> = Arc::downgrade(&core);
        memory.register(owner);
        Ok(Box::pin(SortStream {
            core,
            input,
            schema: self.schema(),
            metrics: BaselineMetrics::new(&self.metrics, partition),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Float64Array, Int32Array};
    use arrow::compute::cast;
    use arrow::datatypes::{Field, Int32Type, Schema};
    use datafusion_execution::config::SessionConfig;
    use futures::FutureExt;

    use super::*;
    use crate::exec::testing::{narrow, source};
    use crate::expr::SparkExpr;

    /// Cột theo vị trí, báo lỗi ở giá trị INT âm đầu tiên khi `fails`.
    #[derive(Debug)]
    struct Column {
        index: usize,
        data_type: DataType,
        fails: bool,
    }

    impl SparkExpr for Column {
        fn data_type(&self) -> &DataType {
            &self.data_type
        }

        fn can_raise(&self) -> bool {
            self.fails
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            let column = batch.column(self.index);
            if self.fails {
                let values = column.as_primitive::<Int32Type>();
                if let Some(row) = (0..values.len()).find(|&i| values.value(i) < 0) {
                    return Err(EngineError::at_row(5, row, &[column]));
                }
            }
            Ok(Arc::clone(column))
        }
    }

    fn key(data_type: DataType, descending: bool, nulls_first: bool) -> SortKey {
        SortKey {
            expr: Arc::new(Column {
                index: 0,
                data_type,
                fails: false,
            }),
            descending,
            nulls_first,
        }
    }

    /// Cột 0 là khoá, cột 1 là số thứ tự dòng vào.
    fn schema(key: DataType) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("k", key, true),
            Field::new("n", DataType::Int32, true),
        ]))
    }

    fn int_batch(rows: std::ops::Range<i32>) -> RecordBatch {
        let keys: Int32Array = rows.clone().map(|n| n % 7).collect::<Vec<_>>().into();
        let numbers: Int32Array = rows.collect::<Vec<_>>().into();
        let columns: Vec<ArrayRef> = vec![Arc::new(keys), Arc::new(numbers)];
        RecordBatch::try_new(schema(DataType::Int32), columns).unwrap()
    }

    fn collect(
        plan: SortExec,
        context: TaskContext,
    ) -> Vec<datafusion_common::Result<RecordBatch>> {
        let stream = plan.execute(0, Arc::new(context)).unwrap();
        stream.collect::<Vec<_>>().now_or_never().unwrap()
    }

    fn numbers(output: Vec<datafusion_common::Result<RecordBatch>>) -> Vec<i32> {
        output
            .into_iter()
            .flat_map(|batch| {
                let batch = batch.unwrap();
                let column = batch.column(1).as_primitive::<Int32Type>();
                column.values().to_vec()
            })
            .collect()
    }

    /// Kết quả đúng: xếp ổn định theo số dư.
    fn expected(rows: i32) -> Vec<i32> {
        let mut expected: Vec<i32> = (0..rows).collect();
        expected.sort_by_key(|n| n % 7);
        expected
    }

    fn int_plan(batches: i32, fetch: Option<u64>) -> SortExec {
        let data = (0..batches)
            .map(|b| int_batch(b * 100..(b + 1) * 100))
            .collect();
        let schema = schema(DataType::Int32);
        let input = source(Arc::clone(&schema), data);
        let keys = vec![key(DataType::Int32, false, true)];
        SortExec::new(input, keys, fetch, false, schema, 64).unwrap()
    }

    #[test]
    fn so_thuc_va_null_theo_quy_tac_cua_spark() {
        let schema = schema(DataType::Float64);
        let keys = Float64Array::from(vec![
            Some(f64::NAN),
            Some(0.0),
            None,
            Some(-0.0),
            Some(-f64::NAN),
            Some(f64::INFINITY),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(keys),
            Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4, 5])),
        ];
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        for (descending, nulls_first, order) in [
            (false, true, [2, 1, 3, 5, 0, 4]),
            (true, false, [0, 4, 5, 1, 3, 2]),
        ] {
            let input = source(Arc::clone(&schema), vec![batch.clone()]);
            let keys = vec![key(DataType::Float64, descending, nulls_first)];
            let plan = SortExec::new(input, keys, None, false, Arc::clone(&schema), 4).unwrap();
            assert_eq!(numbers(collect(plan, TaskContext::default())), order);
        }
    }

    #[test]
    fn dong_null_doi_cho_nhu_radix_sort_cua_spark() {
        let schema = schema(DataType::Int32);
        let batch = |keys: Vec<Option<i32>>, first: i32| {
            let numbers: Int32Array = (first..).take(keys.len()).collect::<Vec<_>>().into();
            let columns: Vec<ArrayRef> = vec![Arc::new(Int32Array::from(keys)), Arc::new(numbers)];
            RecordBatch::try_new(Arc::clone(&schema), columns).unwrap()
        };
        for (swap_nulls, descending, nulls_first, order) in [
            (true, false, true, [2, 4, 0, 3, 1, 5]),
            (true, true, false, [5, 0, 3, 1, 2, 4]),
            (false, false, true, [2, 4, 0, 1, 3, 5]),
        ] {
            let data = vec![
                batch(vec![Some(1), Some(1), None], 0),
                batch(vec![Some(1), None, Some(2)], 3),
            ];
            let input = source(Arc::clone(&schema), data);
            let keys = vec![key(DataType::Int32, descending, nulls_first)];
            let plan =
                SortExec::new(input, keys, None, swap_nulls, Arc::clone(&schema), 4).unwrap();
            assert_eq!(numbers(collect(plan, TaskContext::default())), order);
        }
    }

    #[test]
    fn on_dinh_va_top_k() {
        let all = numbers(collect(int_plan(10, None), TaskContext::default()));
        assert_eq!(all, expected(1000));
        for fetch in [0, 1, 150, 2000] {
            let output = collect(int_plan(10, Some(fetch)), TaskContext::default());
            let count = (fetch as usize).min(1000);
            assert_eq!(numbers(output), expected(1000)[..count], "fetch {fetch}");
        }
    }

    #[test]
    fn thieu_bo_nho_thi_ghi_dia_va_van_on_dinh() {
        // Mức thấp hơn chỉ đủ trộn hai dãy một lần nên phải trộn nhiều vòng.
        for limit in [256 << 10, 140 << 10] {
            for fetch in [None, Some(15_000)] {
                let config = SessionConfig::new().with_extension(TaskMemory::limited(limit));
                let context = TaskContext::default().with_session_config(config);
                let output = numbers(collect(int_plan(200, fetch), context));
                let count = fetch.map_or(20_000, |n| n as usize);
                assert_eq!(output, expected(20_000)[..count], "limit {limit}");
            }
        }
    }

    #[test]
    fn nhuong_bo_nho_cho_phep_sap_xep_khac() {
        // Ở nhiều mức, dãy đầu giữ gần hết bộ nhớ nên dãy sau chỉ chạy được khi dãy đầu nhường
        for limit in (300..3000).step_by(100) {
            let memory = TaskMemory::limited(limit << 10);
            let config = SessionConfig::new().with_extension(memory);
            let context = Arc::new(TaskContext::default().with_session_config(config));
            let mut first = int_plan(200, None)
                .execute(0, Arc::clone(&context))
                .unwrap();
            let mut output = vec![first.next().now_or_never().unwrap().unwrap()];
            let second = int_plan(200, None).execute(0, context).unwrap();
            let second = second.collect::<Vec<_>>().now_or_never().unwrap();
            assert_eq!(numbers(second), expected(20_000), "limit {limit}");
            output.extend(first.collect::<Vec<_>>().now_or_never().unwrap());
            assert_eq!(numbers(output), expected(20_000), "limit {limit}");
        }
    }

    #[test]
    fn bi_ep_ghi_ra_dia_o_buoc_nao_cung_dung() {
        for limit in [400 << 10, 64 << 20] {
            for read in [0, 1, 7, 312] {
                let config = SessionConfig::new().with_extension(TaskMemory::limited(limit));
                let context = Arc::new(TaskContext::default().with_session_config(config));
                let memory = TaskMemory::of(&context);
                let mut stream = int_plan(200, None).execute(0, context).unwrap();
                let mut output = Vec::new();
                for _ in 0..read {
                    output.push(stream.next().now_or_never().unwrap().unwrap());
                    memory.spill(usize::MAX).unwrap();
                }
                output.extend(stream.collect::<Vec<_>>().now_or_never().unwrap());
                assert_eq!(numbers(output), expected(20_000), "đọc {read} batch");
            }
        }
    }

    #[test]
    fn ghi_ra_dia_loi_thi_lan_doc_sau_bao_loi() {
        let disk =
            SpillDirectory::new(Box::new(|| Err(EngineError::internal("không còn chỗ ghi"))));
        let config = SessionConfig::new()
            .with_extension(TaskMemory::limited(64 << 20))
            .with_extension(Arc::new(disk));
        let context = Arc::new(TaskContext::default().with_session_config(config));
        let memory = TaskMemory::of(&context);
        let mut stream = int_plan(200, None).execute(0, context).unwrap();
        assert!(stream.next().now_or_never().unwrap().unwrap().is_ok());
        assert!(memory.spill(1).is_err());
        assert!(stream.next().now_or_never().unwrap().unwrap().is_err());
        assert!(stream.next().now_or_never().unwrap().is_none());
    }

    #[test]
    fn khoa_loi_thi_khong_tra_dong_nao() {
        let schema = schema(DataType::Int32);
        let input = source(
            Arc::clone(&schema),
            vec![int_batch(0..10), int_batch(-3..0)],
        );
        let mut sort_key = key(DataType::Int32, false, true);
        sort_key.expr = Arc::new(Column {
            index: 1,
            data_type: DataType::Int32,
            fails: true,
        });
        let plan = SortExec::new(input, vec![sort_key], None, false, schema, 4).unwrap();
        let mut output = collect(plan, TaskContext::default());
        assert_eq!(output.len(), 1);
        let error = EngineError::from(output.remove(0).unwrap_err());
        assert!(matches!(error, EngineError::Row(e) if e.expression_id == 5 && e.row == 0));
    }

    #[test]
    fn khoa_qua_lon_thi_ma_hoa_tung_phan_cua_batch() {
        let schema = schema(DataType::Int32);
        let plan = |batches: Vec<RecordBatch>, index: usize, fails: bool| {
            let mut sort_key = key(DataType::Int32, false, true);
            let column = Column {
                index,
                data_type: DataType::Int32,
                fails,
            };
            sort_key.expr = narrow(Arc::new(column), 3);
            let input = source(Arc::clone(&schema), batches);
            SortExec::new(input, vec![sort_key], None, false, Arc::clone(&schema), 64).unwrap()
        };
        let batches = vec![int_batch(0..100), int_batch(100..200)];
        for limit in [20 << 10, 64 << 20] {
            let config = SessionConfig::new().with_extension(TaskMemory::limited(limit));
            let context = TaskContext::default().with_session_config(config);
            let output = numbers(collect(plan(batches.clone(), 0, false), context));
            assert_eq!(output, expected(200), "limit {limit}");
        }
        // Dòng lỗi ở phần sau vẫn được báo đúng vị trí trong batch
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![0; 9])),
            Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4, 5, 6, -1, -2])),
        ];
        let failing = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let mut output = collect(plan(vec![failing], 1, true), TaskContext::default());
        let error = EngineError::from(output.remove(0).unwrap_err());
        assert!(matches!(error, EngineError::Row(e) if e.row == 7));
    }

    /// Khoá giả ngẫu nhiên, chỉ các byte trong `varying` thay đổi.
    fn random_keys(rows: usize, length: usize, varying: &[usize]) -> Vec<Vec<u8>> {
        let mut seed = 7_u64;
        (0..rows)
            .map(|_| {
                let mut key = vec![9_u8; length];
                for &at in varying {
                    seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                    key[at] = (seed >> 61) as u8;
                }
                key
            })
            .collect()
    }

    #[test]
    fn sap_bang_so_nguyen_giong_sap_theo_byte() {
        let cases: [(usize, &[usize]); 5] = [
            (3, &[]),
            (9, &[8]),
            (23, &[2, 5, 11, 22]),
            (23, &[0, 2, 5, 11, 22]),
            (12, &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]),
        ];
        for (length, varying) in cases {
            let keys = random_keys(2000, length, varying);
            let mut expected: Vec<usize> = (0..keys.len()).collect();
            expected.sort_by(|&a, &b| keys[a].cmp(&keys[b]));
            for fetch in [None, Some(0), Some(1), Some(700), Some(9000)] {
                let sorted = packed_order(keys.len(), |i| &keys[i], fetch).unwrap();
                let count = fetch.unwrap_or(usize::MAX).min(keys.len());
                assert_eq!(sorted, expected[..count], "{length} byte, {fetch:?}");
            }
        }
    }

    #[test]
    fn khoa_khong_goi_vua_thi_khong_dung_so_nguyen() {
        let wide: Vec<usize> = (0..13).collect();
        let keys = random_keys(500, 13, &wide);
        assert!(packed_order(keys.len(), |i| &keys[i], None).is_none());
        let uneven: [&[u8]; 2] = [&[1], &[1, 2]];
        assert!(packed_order(2, |i| uneven[i], None).is_none());
        assert!(packed_order(0, |_| &[], None).is_none());
    }

    /// Nhóm, thứ tự và số dòng vào. Kiểu của hai cột đầu là `types`.
    fn grouped(types: [&DataType; 2], limit: Option<GroupLimit>) -> SortExec {
        let mut fields: Vec<Field> = types
            .iter()
            .map(|t| Field::new("k", (*t).clone(), true))
            .collect();
        fields.push(Field::new("n", DataType::Int32, true));
        let schema = Arc::new(Schema::new(fields));
        let batches = (0..60).map(|b| {
            let rows = b * 100..(b + 1) * 100;
            let group = rows.clone().map(|n| (n % 11 > 0).then_some(n * 7 % 23));
            let order = rows.clone().map(|n| (n % 13 > 0).then_some(n * 31 % 19));
            let columns = [
                Int32Array::from_iter(group),
                Int32Array::from_iter(order),
                Int32Array::from_iter_values(rows),
            ];
            let columns = columns
                .iter()
                .zip(schema.fields())
                .map(|(column, field)| cast(column, field.data_type()).unwrap())
                .collect();
            RecordBatch::try_new(Arc::clone(&schema), columns).unwrap()
        });
        let input = source(Arc::clone(&schema), batches.collect());
        let keys = (0..2).map(|index| SortKey {
            expr: Arc::new(Column {
                index,
                data_type: types[index].clone(),
                fails: false,
            }),
            descending: index == 1,
            nulls_first: index == 0,
        });
        let sort = SortExec::new(input, keys.collect(), None, false, schema, 64).unwrap();
        match limit {
            Some(limit) => sort.with_group_limit(limit).unwrap(),
            None => sort,
        }
    }

    #[test]
    fn bo_dong_som_khong_doi_ket_qua_cua_group_limit() {
        use crate::exec::WindowGroupLimitExec;
        let (int, text) = (DataType::Int32, DataType::Binary);
        let run = |types: [&DataType; 2], limit: GroupLimit, early: bool, memory: usize| {
            let sort = grouped(types, early.then_some(limit));
            assert_eq!(
                sort.spec.group_limit.is_some(),
                early && types != [&text, &text]
            );
            let keys: Vec<_> = sort.spec.keys.iter().map(|k| Arc::clone(&k.expr)).collect();
            let schema = sort.schema();
            let config = SessionConfig::new().with_extension(TaskMemory::limited(memory));
            let context = Arc::new(TaskContext::default().with_session_config(config));
            let plan = WindowGroupLimitExec::new(
                Arc::new(sort),
                keys[..1].to_vec(),
                keys[1..].to_vec(),
                limit.rank,
                limit.limit,
                schema,
            );
            let stream = plan.unwrap().execute(0, context).unwrap();
            let output = stream.collect::<Vec<_>>().now_or_never().unwrap();
            let rows = output.into_iter().flat_map(|batch| {
                let batch = batch.unwrap();
                batch
                    .column(2)
                    .as_primitive::<Int32Type>()
                    .values()
                    .to_vec()
            });
            rows.collect::<Vec<i32>>()
        };
        for types in [[&int, &int], [&text, &int], [&int, &text], [&text, &text]] {
            for rank in [Function::RowNumber, Function::Rank, Function::DenseRank] {
                for limit in [1, 3, 1000] {
                    let limit = GroupLimit {
                        partition_keys: 1,
                        rank,
                        limit,
                    };
                    let expected = run(types, limit, false, usize::MAX);
                    assert!(expected.len() >= 24);
                    for memory in [usize::MAX, 200 << 10] {
                        assert_eq!(run(types, limit, true, memory), expected, "{limit:?}");
                    }
                }
            }
        }
    }
}
