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

//! `SortMergeAsOfJoinExec` của Spark: mỗi dòng trái lấy nhiều nhất một dòng phải gần nhất.

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, UInt32Array};
use arrow::buffer::NullBuffer;
use arrow::compute::{filter_record_batch, take};
use arrow::datatypes::{
    i256, DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType,
};
use arrow::row::{RowConverter, Rows, SortField};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

use super::join_table::row_bytes;
use super::sessions::RowStore;
use super::shuffled_join::{
    Driver, DriverStream, Emitter, Feed, Picks, Shape, OUTPUT_BYTES, STEPS,
};
use super::sort::normalize;
use super::{batch_with_rows, plan_properties};
use crate::error::{EngineError, Result};
use crate::expr::{evaluate_prefix, ExprRef, Prefix};
use crate::memory::TaskMemory;
use crate::proto::{AsofComparison, AsofDirection, JoinType};
use crate::spill::SpillDirectory;

/// Số cặp ứng viên đầu tiên và nhiều nhất của một lượt xét điều kiện.
const FIRST_PAIRS: usize = 64;
const MAX_PAIRS: usize = 8192;

/// Phần của phép nối lấy từ kế hoạch.
#[derive(Debug, Clone)]
pub struct AsofSpec {
    pub left_outer: bool,
    pub left_keys: Vec<ExprRef>,
    pub right_keys: Vec<ExprRef>,
    pub direction: AsofDirection,
    /// Khác Unspecified thì chạy bằng con trỏ trên khoá ASOF.
    pub comparison: AsofComparison,
    pub left_as_of: Option<ExprRef>,
    pub right_as_of: Option<ExprRef>,
    /// Đọc mọi cột trái rồi mọi cột phải.
    pub as_of_condition: Option<ExprRef>,
    /// Điều kiện phụ. Ở chế độ con trỏ đây là cận dung sai.
    pub condition: Option<ExprRef>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Mode {
    /// Con trỏ cho chiều lùi và tiến, so thẳng hai khoá ASOF.
    Ordered,
    /// Con trỏ cho chiều gần nhất, không điều kiện.
    Nearest,
    /// Giữ cả nhóm phải rồi xét điều kiện theo thứ tự.
    Scan,
    NearestScan,
}

impl AsofSpec {
    fn mode(&self) -> Result<Mode> {
        let nearest = match self.direction {
            AsofDirection::Backward | AsofDirection::Forward => false,
            AsofDirection::Nearest => true,
            AsofDirection::Unspecified => {
                return Err(EngineError::internal("phép nối ASOF thiếu chiều"));
            }
        };
        let cursor = self.comparison != AsofComparison::Unspecified;
        let conditioned = self.as_of_condition.is_some();
        let mode = match (nearest, cursor, conditioned) {
            (false, true, false) => Mode::Ordered,
            (false, false, true) => Mode::Scan,
            (true, false, false) if self.condition.is_none() => Mode::Nearest,
            (true, false, true) => Mode::NearestScan,
            _ => return Err(EngineError::internal("phép nối ASOF có kế hoạch sai")),
        };
        let keyed = self.left_as_of.is_some() && self.right_as_of.is_some();
        if mode != Mode::Scan && !keyed {
            return Err(EngineError::internal("phép nối ASOF thiếu khoá ASOF"));
        }
        Ok(mode)
    }

    fn holds(&self, left: &[u8], right: &[u8]) -> bool {
        let order = left.cmp(right);
        match self.comparison {
            AsofComparison::Ge => order != Ordering::Less,
            AsofComparison::Gt => order == Ordering::Greater,
            AsofComparison::Le => order != Ordering::Greater,
            AsofComparison::Lt => order == Ordering::Less,
            AsofComparison::Unspecified => false,
        }
    }
}

/// Giá trị khoá của phép nối gần nhất, đủ để so hai khoảng cách không sai số.
#[derive(Debug, Clone, Copy)]
enum Value {
    Exact(i256),
    Real(f64),
}

fn value_of(column: &ArrayRef, row: usize) -> Result<Value> {
    let exact = |v: i128| Value::Exact(i256::from_i128(v));
    Ok(match column.data_type() {
        DataType::Int8 => exact(column.as_primitive::<Int8Type>().value(row).into()),
        DataType::Int16 => exact(column.as_primitive::<Int16Type>().value(row).into()),
        DataType::Int32 => exact(column.as_primitive::<Int32Type>().value(row).into()),
        DataType::Int64 => exact(column.as_primitive::<Int64Type>().value(row).into()),
        DataType::Date32 => exact(column.as_primitive::<Date32Type>().value(row).into()),
        DataType::Timestamp(TimeUnit::Microsecond, _) => exact(
            column
                .as_primitive::<TimestampMicrosecondType>()
                .value(row)
                .into(),
        ),
        DataType::Decimal128(_, _) => exact(column.as_primitive::<Decimal128Type>().value(row)),
        DataType::Float32 => Value::Real(column.as_primitive::<Float32Type>().value(row).into()),
        DataType::Float64 => Value::Real(column.as_primitive::<Float64Type>().value(row)),
        other => {
            return Err(EngineError::internal(format!(
                "khoá gần nhất kiểu {other} chưa hỗ trợ"
            )))
        }
    })
}

/// a + b < 2c tính đúng tuyệt đối trên số thực hữu hạn.
fn sum_below(a: f64, b: f64, c: f64) -> bool {
    let sum = a + b;
    if !sum.is_finite() {
        return sum_below(a * 0.5, b * 0.5, c * 0.5);
    }
    let part = sum - a;
    let error = (a - (sum - part)) + (b - part);
    let twice = 2.0 * c;
    sum < twice || (sum == twice && error < 0.0)
}

/// Dòng đứng sau khoá trái có gần hơn hẳn dòng đứng trước không, theo `isAfterCloser`.
fn after_closer(before: Value, left: Value, after: Value) -> bool {
    match (before, left, after) {
        (Value::Exact(b), Value::Exact(l), Value::Exact(a)) => {
            a.wrapping_sub(l) < l.wrapping_sub(b)
        }
        (Value::Real(b), Value::Real(l), Value::Real(a)) => {
            if b.is_finite() && l.is_finite() && a.is_finite() {
                return sum_below(a, b, l);
            }
            // Khoá NaN hoặc vô cực thì nhiều nhất một khoảng cách là hữu hạn
            let rank = |lower: f64, upper: f64| {
                if lower.is_nan() || upper.is_nan() {
                    2
                } else {
                    u8::from(lower.is_infinite() || upper.is_infinite())
                }
            };
            rank(l, a) < rank(b, l)
        }
        _ => false,
    }
}

struct Head {
    id: u64,
    batch: RecordBatch,
    keys: Option<Rows>,
    /// Dòng có ít nhất một khoá bằng là null.
    nulls: Option<NullBuffer>,
    as_of: Option<ArrayRef>,
    order: Option<Rows>,
}

/// Dòng hiện tại của một bên.
struct Side {
    feed: Feed,
    /// Số cột khoá bằng đứng đầu kết quả của feed.
    equi: usize,
    keys: Option<Arc<RowConverter>>,
    order: Option<Arc<RowConverter>>,
    head: Option<Head>,
    row: usize,
    loaded: u64,
}

impl Side {
    /// False khi bên này đã hết.
    fn fill(&mut self, cx: &mut Context<'_>) -> Poll<Result<bool>> {
        if let Some(head) = &self.head {
            if self.row < head.batch.num_rows() {
                return Poll::Ready(Ok(true));
            }
            self.head = None;
        }
        let Some((batch, columns)) = ready!(self.feed.poll(cx))? else {
            return Poll::Ready(Ok(false));
        };
        let mut columns: Vec<ArrayRef> = columns.into_iter().map(normalize).collect();
        let as_of = (columns.len() > self.equi).then(|| columns.split_off(self.equi));
        let as_of = as_of.and_then(|mut rest| rest.pop());
        let nulls = columns.iter().fold(None, |nulls, column| {
            NullBuffer::union(nulls.as_ref(), column.logical_nulls().as_ref())
        });
        let keys = match &self.keys {
            Some(converter) => Some(converter.convert_columns(&columns)?),
            None => None,
        };
        let order = match (&self.order, &as_of) {
            (Some(converter), Some(column)) => {
                Some(converter.convert_columns(std::slice::from_ref(column))?)
            }
            _ => None,
        };
        self.loaded += 1;
        self.row = 0;
        self.head = Some(Head {
            id: self.loaded,
            batch,
            keys,
            nulls,
            as_of,
            order,
        });
        Poll::Ready(Ok(true))
    }

    fn key_at(&self, row: usize) -> &[u8] {
        match self.head.as_ref().and_then(|head| head.keys.as_ref()) {
            Some(keys) => keys.row(row).data(),
            None => &[],
        }
    }

    fn key(&self) -> &[u8] {
        self.key_at(self.row)
    }

    fn key_is_null(&self) -> bool {
        self.head
            .as_ref()
            .and_then(|head| head.nulls.as_ref())
            .is_some_and(|nulls| nulls.is_null(self.row))
    }

    fn as_of_is_null(&self) -> bool {
        self.head
            .as_ref()
            .and_then(|head| head.as_of.as_ref())
            .is_none_or(|column| column.is_null(self.row))
    }

    fn order(&self) -> &[u8] {
        match self.head.as_ref().and_then(|head| head.order.as_ref()) {
            Some(order) => order.row(self.row).data(),
            None => &[],
        }
    }

    fn value(&self) -> Result<Value> {
        let column = self.head.as_ref().and_then(|head| head.as_of.as_ref());
        value_of(column.ok_or_else(broken)?, self.row)
    }

    fn pick(&self) -> Result<Pick> {
        let head = self.head.as_ref().ok_or_else(broken)?;
        Ok(Pick {
            id: head.id,
            batch: head.batch.clone(),
            row: self.row,
        })
    }
}

/// Một dòng phải được chọn.
#[derive(Clone)]
struct Pick {
    id: u64,
    batch: RecordBatch,
    row: usize,
}

/// Dòng tốt nhất đang giữ cùng khoá ASOF của nó.
struct Best {
    pick: Pick,
    order: Vec<u8>,
    value: Option<Value>,
}

enum Step {
    /// Hết lượt, gọi lại với cùng dòng trái.
    Again,
    Done(Option<Pick>),
}

fn broken() -> EngineError {
    EngineError::internal("trạng thái của phép nối ASOF không hợp lệ")
}

struct AsofDriver {
    spec: AsofSpec,
    mode: Mode,
    left: Side,
    right: Side,
    /// Khoá của nhóm đang xét.
    group: Option<Vec<u8>>,
    /// Đang bỏ qua các dòng phải của nhóm trước.
    skipping: bool,
    has_right: bool,
    best: Option<Best>,
    store: Option<RowStore>,
    collecting: bool,
    /// Số thứ tự của batch đọc lại từ nhóm đang giữ.
    chunk_id: u64,
    pairs: SchemaRef,
    left_picks: Picks,
    right_picks: Picks,
    emitter: Emitter,
    directory: Arc<SpillDirectory>,
    memory: Arc<TaskMemory>,
}

impl AsofDriver {
    fn same_group(&self) -> bool {
        self.group.as_deref() == Some(self.left.key())
    }

    /// Đặt con trỏ phải vào nhóm của dòng trái. False khi hết lượt.
    fn enter_group(&mut self, cx: &mut Context<'_>, budget: &mut usize) -> Poll<Result<bool>> {
        if !self.same_group() {
            self.group = Some(self.left.key().to_vec());
            self.best = None;
            self.skipping = true;
        }
        while self.skipping {
            if *budget == 0 {
                return Poll::Ready(Ok(false));
            }
            let order = if ready!(self.right.fill(cx))? {
                Some(
                    self.right
                        .key()
                        .cmp(self.group.as_deref().unwrap_or_default()),
                )
            } else {
                None
            };
            if order == Some(Ordering::Less) {
                self.right.row += 1;
                *budget -= 1;
            } else {
                self.has_right = order == Some(Ordering::Equal);
                self.skipping = false;
            }
        }
        Poll::Ready(Ok(true))
    }

    /// Dòng phải hiện tại còn thuộc nhóm đang xét không.
    fn in_group(&mut self, cx: &mut Context<'_>) -> Poll<Result<bool>> {
        let present = ready!(self.right.fill(cx))?;
        Poll::Ready(Ok(
            present && self.group.as_deref() == Some(self.right.key())
        ))
    }

    fn keep_current(&mut self, value: Option<Value>) -> Result<()> {
        self.best = Some(Best {
            pick: self.right.pick()?,
            order: self.right.order().to_vec(),
            value,
        });
        Ok(())
    }

    fn best_pick(&self) -> Option<Pick> {
        self.best.as_ref().map(|best| best.pick.clone())
    }

    /// Theo `moveCursor`: con trỏ phải không bao giờ lùi.
    fn ordered(&mut self, cx: &mut Context<'_>, budget: &mut usize) -> Poll<Result<Step>> {
        if !ready!(self.enter_group(cx, budget))? {
            return Poll::Ready(Ok(Step::Again));
        }
        if !self.has_right || self.left.as_of_is_null() {
            return Poll::Ready(Ok(Step::Done(None)));
        }
        let forward = self.spec.direction == AsofDirection::Forward;
        if forward {
            if let Some(best) = &self.best {
                if self.spec.holds(self.left.order(), &best.order) {
                    return Poll::Ready(Ok(Step::Done(self.best_pick())));
                }
                self.best = None;
            }
        }
        loop {
            if *budget == 0 {
                return Poll::Ready(Ok(Step::Again));
            }
            if !ready!(self.in_group(cx))? {
                break;
            }
            if !self.right.as_of_is_null() {
                if self.spec.holds(self.left.order(), self.right.order()) {
                    self.keep_current(None)?;
                    if forward {
                        self.right.row += 1;
                        break;
                    }
                } else if !forward {
                    // Dòng này chờ một dòng trái lớn hơn
                    break;
                }
            }
            self.right.row += 1;
            *budget -= 1;
        }
        Poll::Ready(Ok(Step::Done(self.best_pick())))
    }

    /// Theo `findNearestWithCursor`: bằng khoảng cách thì giữ dòng đứng trước.
    fn nearest(&mut self, cx: &mut Context<'_>, budget: &mut usize) -> Poll<Result<Step>> {
        if !ready!(self.enter_group(cx, budget))? {
            return Poll::Ready(Ok(Step::Again));
        }
        if self.left.as_of_is_null() {
            return Poll::Ready(Ok(Step::Done(None)));
        }
        loop {
            if *budget == 0 {
                return Poll::Ready(Ok(Step::Again));
            }
            if !ready!(self.in_group(cx))? {
                break;
            }
            if !self.right.as_of_is_null() {
                if self.right.order() < self.left.order() {
                    let better = self
                        .best
                        .as_ref()
                        .is_none_or(|best| best.order.as_slice() < self.right.order());
                    if better {
                        let value = self.right.value()?;
                        self.keep_current(Some(value))?;
                    }
                } else {
                    let take_after = self.right.order() == self.left.order()
                        || match self.best.as_ref().and_then(|best| best.value) {
                            None => true,
                            Some(before) => {
                                after_closer(before, self.left.value()?, self.right.value()?)
                            }
                        };
                    // Không đọc tiếp vì dòng trái sau có thể còn cần dòng này
                    if take_after {
                        return Poll::Ready(Ok(Step::Done(Some(self.right.pick()?))));
                    }
                    break;
                }
            }
            self.right.row += 1;
            *budget -= 1;
        }
        Poll::Ready(Ok(Step::Done(self.best_pick())))
    }

    /// Gom cả nhóm phải của dòng trái. False khi hết lượt.
    fn collect(&mut self, cx: &mut Context<'_>, budget: &mut usize) -> Poll<Result<bool>> {
        if !self.same_group() {
            self.group = Some(self.left.key().to_vec());
            // Trả bộ nhớ của nhóm cũ trước khi gom nhóm mới
            self.store = None;
            self.store = Some(RowStore::new(self.memory.reservation()));
            self.collecting = true;
        }
        while self.collecting {
            if *budget == 0 {
                return Poll::Ready(Ok(false));
            }
            let present = ready!(self.right.fill(cx))?;
            let group = self.group.as_deref().unwrap_or_default();
            let order = present.then(|| self.right.key().cmp(group));
            match (order, self.right.head.as_ref()) {
                (Some(Ordering::Less), _) => {
                    self.right.row += 1;
                    *budget -= 1;
                }
                (Some(Ordering::Equal), Some(head)) => {
                    let start = self.right.row;
                    let mut end = start + 1;
                    while end < head.batch.num_rows() && self.right.key_at(end) == group {
                        end += 1;
                    }
                    let store = self.store.as_mut().ok_or_else(broken)?;
                    store.add(&head.batch, start, end - start, &self.directory)?;
                    self.right.row = end;
                    *budget = budget.saturating_sub(end - start);
                }
                _ => {
                    self.store.as_mut().ok_or_else(broken)?.finish()?;
                    self.collecting = false;
                }
            }
        }
        Poll::Ready(Ok(true))
    }

    /// Ghép dòng trái hiện tại với một đoạn dòng phải.
    fn pair_batch(&self, piece: &RecordBatch) -> Result<RecordBatch> {
        let head = self.left.head.as_ref().ok_or_else(broken)?;
        let rows = piece.num_rows();
        let indices = UInt32Array::from(vec![self.left.row as u32; rows]);
        let mut columns = head
            .batch
            .columns()
            .iter()
            .map(|column| take(column.as_ref(), &indices, None))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        columns.extend(piece.columns().iter().cloned());
        batch_with_rows(&self.pairs, columns, rows)
    }

    /// Khoá ASOF của đoạn dòng phải, chỉ dùng cho phép nối gần nhất.
    fn piece_keys(&self, piece: &RecordBatch) -> Result<(ArrayRef, Rows)> {
        let expr = self.spec.right_as_of.as_ref().ok_or_else(broken)?;
        let column = normalize(expr.evaluate(piece)?);
        let converter = self.right.order.as_ref().ok_or_else(broken)?;
        let order = converter.convert_columns(std::slice::from_ref(&column))?;
        Ok((column, order))
    }

    /// Theo `findInOrder` và `findNearest`. Lỗi chỉ báo khi Spark thật sự xét tới cặp đó.
    fn search(&mut self, store: &RowStore, budget: &mut usize) -> Result<Option<Pick>> {
        let nearest = self.mode == Mode::NearestScan;
        if nearest && self.left.as_of_is_null() {
            return Ok(None);
        }
        let condition = self.spec.as_of_condition.clone().ok_or_else(broken)?;
        let residual = self.spec.condition.clone();
        let first_match = self.spec.direction == AsofDirection::Forward;
        let width = {
            let head = self.left.head.as_ref().ok_or_else(broken)?;
            row_bytes(&head.batch, self.left.row).max(1)
        };
        let cap = (OUTPUT_BYTES / width).clamp(1, MAX_PAIRS);
        let mut size = FIRST_PAIRS.min(cap);
        let mut best: Option<Pick> = None;
        let mut before: Option<(Vec<u8>, Value)> = None;
        let mut seen = false;
        for chunk in store.chunks()? {
            let chunk = chunk?;
            self.chunk_id += 1;
            let mut offset = 0;
            while offset < chunk.num_rows() {
                let rows = size.min(chunk.num_rows() - offset);
                let piece = chunk.slice(offset, rows);
                *budget = budget.saturating_sub(rows);
                let pairs = self.pair_batch(&piece)?;
                let Prefix { value, error } =
                    evaluate_prefix(&pairs, |pairs| condition.evaluate(pairs))?;
                let mask = value.as_boolean_opt().ok_or_else(broken)?.clone();
                let passes =
                    |mask: &BooleanArray, row: usize| mask.is_valid(row) && mask.value(row);
                // Điều kiện phụ chỉ tính ở cặp đã thoả điều kiện ASOF
                let mut checked = None;
                if let Some(residual) = &residual {
                    if mask.true_count() > 0 {
                        let passed = filter_record_batch(&pairs.slice(0, mask.len()), &mask)?;
                        let Prefix { value, error } =
                            evaluate_prefix(&passed, |pairs| residual.evaluate(pairs))?;
                        let value = value.as_boolean_opt().ok_or_else(broken)?.clone();
                        checked = Some((value, error));
                    }
                }
                let keys = match nearest {
                    true => Some((self.piece_keys(&piece)?, self.left.value()?)),
                    false => None,
                };
                let mut next = 0;
                for row in 0..mask.len() {
                    if !passes(&mask, row) {
                        // Đã qua đoạn thoả điều kiện thì các dòng sau không thoả nữa
                        if seen && !nearest {
                            return Ok(best);
                        }
                        continue;
                    }
                    seen = true;
                    if let Some((values, failure)) = &mut checked {
                        if next == values.len() {
                            return Err(failure.take().ok_or_else(broken)?);
                        }
                        next += 1;
                        if !passes(values, next - 1) {
                            continue;
                        }
                    }
                    let pick = Pick {
                        id: self.chunk_id,
                        batch: chunk.clone(),
                        row: offset + row,
                    };
                    let Some(((column, order), left)) = &keys else {
                        best = Some(pick);
                        if first_match {
                            return Ok(best);
                        }
                        continue;
                    };
                    if column.is_null(row) {
                        continue;
                    }
                    let right = order.row(row).data();
                    match right.cmp(self.left.order()) {
                        Ordering::Less => {
                            if before
                                .as_ref()
                                .is_none_or(|(key, _)| key.as_slice() < right)
                            {
                                before = Some((right.to_vec(), value_of(column, row)?));
                                best = Some(pick);
                            }
                        }
                        Ordering::Equal => return Ok(Some(pick)),
                        Ordering::Greater => {
                            let closer = match &before {
                                None => true,
                                Some((_, value)) => {
                                    after_closer(*value, *left, value_of(column, row)?)
                                }
                            };
                            return Ok(if closer { Some(pick) } else { best });
                        }
                    }
                }
                if let Some(error) = error {
                    return Err(error);
                }
                offset += rows;
                size = size.saturating_mul(2).min(cap);
            }
        }
        Ok(best)
    }

    fn scan(&mut self, cx: &mut Context<'_>, budget: &mut usize) -> Poll<Result<Step>> {
        if !ready!(self.collect(cx, budget))? {
            return Poll::Ready(Ok(Step::Again));
        }
        let store = self.store.take().ok_or_else(broken)?;
        let found = self.search(&store, budget);
        self.store = Some(store);
        Poll::Ready(found.map(Step::Done))
    }

    /// Ghi sự kiện của dòng trái đã xét xong.
    fn finish_left(&mut self, found: Option<Pick>) -> Result<()> {
        let needs_end = self.emitter.shape.needs_end();
        let head = self.left.head.as_ref().ok_or_else(broken)?;
        if found.is_some() || needs_end {
            let left = self.left_picks.push(head.id, &head.batch, self.left.row);
            let mut bytes = self.left_picks.row_bytes(left);
            if let Some(pick) = found {
                let right = self.right_picks.push(pick.id, &pick.batch, pick.row);
                bytes = bytes.saturating_add(self.right_picks.row_bytes(right));
                self.emitter.pair(left, right, 0, bytes);
                bytes = 0;
            }
            if needs_end {
                self.emitter.end(left, false, bytes);
            }
        }
        self.left.row += 1;
        Ok(())
    }
}

impl Driver for AsofDriver {
    fn advance(&mut self, cx: &mut Context<'_>) -> Poll<Result<bool>> {
        let mut budget = STEPS;
        while budget > 0 && !self.emitter.full() {
            if !ready!(self.left.fill(cx))? {
                return Poll::Ready(Ok(true));
            }
            let step = if self.left.key_is_null() {
                Step::Done(None)
            } else {
                ready!(match self.mode {
                    Mode::Ordered => self.ordered(cx, &mut budget),
                    Mode::Nearest => self.nearest(cx, &mut budget),
                    Mode::Scan | Mode::NearestScan => self.scan(cx, &mut budget),
                })?
            };
            match step {
                Step::Again => break,
                Step::Done(found) => self.finish_left(found)?,
            }
            budget = budget.saturating_sub(1);
        }
        Poll::Ready(Ok(false))
    }

    fn flush(&mut self) -> Result<Prefix<RecordBatch>> {
        let result = self.emitter.resolve(&self.left_picks, &self.right_picks);
        self.left_picks.clear();
        self.right_picks.clear();
        result
    }
}

#[derive(Debug, Clone)]
struct Plan {
    spec: AsofSpec,
    mode: Mode,
    shape: Shape,
    pairs: SchemaRef,
    schema: SchemaRef,
    batch_size: usize,
}

/// Con thứ nhất là bên trái, con thứ hai là bên phải, mỗi bên đã xếp theo khoá rồi khoá ASOF.
#[derive(Debug)]
pub struct AsofJoinExec {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    plan: Plan,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl AsofJoinExec {
    pub fn new(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        spec: AsofSpec,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        let mode = spec.mode()?;
        let join_type = if spec.left_outer {
            JoinType::JoinLeftOuter
        } else {
            JoinType::JoinInner
        };
        let shape = Shape::new(join_type, true)?;
        let fields: Vec<_> = left
            .schema()
            .fields()
            .iter()
            .chain(right.schema().fields())
            .cloned()
            .collect();
        let keys_match = spec.left_keys.len() == spec.right_keys.len()
            && spec
                .left_keys
                .iter()
                .zip(&spec.right_keys)
                .all(|(a, b)| a.data_type() == b.data_type());
        let columns_match = fields.len() == schema.fields().len()
            && fields
                .iter()
                .zip(schema.fields())
                .all(|(a, b)| a.data_type() == b.data_type());
        let conditions_match = [&spec.as_of_condition, &spec.condition]
            .into_iter()
            .flatten()
            .all(|c| c.data_type() == &DataType::Boolean);
        if batch_size == 0 || !keys_match || !columns_match || !conditions_match {
            return Err(EngineError::internal(
                "kế hoạch của phép nối ASOF không khớp",
            ));
        }
        Ok(Self {
            left,
            right,
            properties: plan_properties(Arc::clone(&schema)),
            plan: Plan {
                spec,
                mode,
                shape,
                pairs: Arc::new(Schema::new(fields)),
                schema,
                batch_size,
            },
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for AsofJoinExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "AsofJoinExec: mode={:?}", self.plan.mode)
    }
}

fn converter(expr: Option<&ExprRef>) -> Result<Option<Arc<RowConverter>>> {
    expr.map(|expr| {
        let field = SortField::new(expr.data_type().clone());
        Ok(Arc::new(RowConverter::new(vec![field])?))
    })
    .transpose()
}

impl ExecutionPlan for AsofJoinExec {
    fn name(&self) -> &str {
        "AsofJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.left, &self.right]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        match <[_; 2]>::try_from(children) {
            Ok([left, right]) => Ok(Arc::new(Self::new(
                left,
                right,
                self.plan.spec.clone(),
                Arc::clone(&self.plan.schema),
                self.plan.batch_size,
            )?)),
            Err(_) => Err(EngineError::internal("phép nối cần đúng hai con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let plan = &self.plan;
        let spec = &plan.spec;
        let cancellation = context.session_config().get_extension();
        let memory = TaskMemory::of(&context);
        let directory = SpillDirectory::of(&context);
        let fields: Vec<SortField> = spec
            .left_keys
            .iter()
            .map(|key| SortField::new(key.data_type().clone()))
            .collect();
        let keys = if fields.is_empty() {
            None
        } else {
            Some(Arc::new(
                RowConverter::new(fields).map_err(EngineError::from)?,
            ))
        };
        let side = |input, equi: &[ExprRef], as_of: &Option<ExprRef>| -> Result<Side> {
            // Chế độ Scan để điều kiện tự đọc khoá ASOF
            let as_of = as_of.as_ref().filter(|_| plan.mode != Mode::Scan);
            let expressions = equi.iter().chain(as_of).cloned().collect();
            Ok(Side {
                feed: Feed::new(input, expressions),
                equi: equi.len(),
                keys: keys.clone(),
                order: converter(as_of)?,
                head: None,
                row: 0,
                loaded: 0,
            })
        };
        let left = self.left.execute(partition, Arc::clone(&context))?;
        let right = self.right.execute(partition, context)?;
        // Ở chế độ con trỏ, cận dung sai được Emitter tính trên từng cặp đã chọn
        let bound = match plan.mode {
            Mode::Ordered => spec.condition.clone(),
            _ => None,
        };
        let driver = AsofDriver {
            spec: spec.clone(),
            mode: plan.mode,
            left: side(left, &spec.left_keys, &spec.left_as_of)?,
            right: side(right, &spec.right_keys, &spec.right_as_of)?,
            group: None,
            skipping: false,
            has_right: false,
            best: None,
            store: None,
            collecting: false,
            chunk_id: 0,
            pairs: Arc::clone(&plan.pairs),
            left_picks: Picks::new(self.left.schema()),
            right_picks: Picks::new(self.right.schema()),
            emitter: Emitter::new(
                plan.shape,
                bound,
                Arc::clone(&plan.pairs),
                Arc::clone(&plan.schema),
                plan.batch_size,
            ),
            directory,
            memory,
        };
        Ok(Box::pin(DriverStream::new(
            Arc::clone(&plan.schema),
            driver,
            cancellation,
            BaselineMetrics::new(&self.metrics, partition),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::Int32Array;
    use arrow::datatypes::Field;
    use datafusion_execution::config::SessionConfig;
    use futures::{FutureExt, StreamExt};

    use super::*;
    use crate::exec::testing::source;
    use crate::expr::SparkExpr;

    #[derive(Debug)]
    struct Column(usize);

    impl SparkExpr for Column {
        fn data_type(&self) -> &DataType {
            &DataType::Int32
        }

        fn can_raise(&self) -> bool {
            false
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            Ok(Arc::clone(batch.column(self.0)))
        }
    }

    /// Điều kiện luôn đúng.
    #[derive(Debug)]
    struct Always;

    impl SparkExpr for Always {
        fn data_type(&self) -> &DataType {
            &DataType::Boolean
        }

        fn can_raise(&self) -> bool {
            false
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            Ok(Arc::new(BooleanArray::from(vec![true; batch.num_rows()])))
        }
    }

    fn schema(names: &[&str]) -> SchemaRef {
        let fields = names
            .iter()
            .map(|name| Field::new(*name, DataType::Int32, true))
            .collect::<Vec<_>>();
        Arc::new(Schema::new(fields))
    }

    /// Trả cột id của dòng phải cho từng dòng trái, -1 là không khớp. Mỗi batch 2 dòng.
    fn matched(mut spec: AsofSpec, left: &[i32], right: &[i32], limit: usize) -> Vec<i32> {
        let left_schema = schema(&["t"]);
        let right_schema = schema(&["t", "id"]);
        let left_batches = left.chunks(2).map(|part| {
            let column: ArrayRef = Arc::new(Int32Array::from(part.to_vec()));
            RecordBatch::try_new(Arc::clone(&left_schema), vec![column]).unwrap()
        });
        let right_batches = right.chunks(2).enumerate().map(|(i, part)| {
            let column: ArrayRef = Arc::new(Int32Array::from(part.to_vec()));
            let ids = (0..part.len()).map(|k| (i * 2 + k) as i32);
            let ids: ArrayRef = Arc::new(Int32Array::from_iter_values(ids));
            RecordBatch::try_new(Arc::clone(&right_schema), vec![column, ids]).unwrap()
        });
        let left = source(Arc::clone(&left_schema), left_batches.collect());
        let right = source(Arc::clone(&right_schema), right_batches.collect());
        spec.left_as_of = Some(Arc::new(Column(0)));
        spec.right_as_of = Some(Arc::new(Column(0)));
        let plan = AsofJoinExec::new(left, right, spec, schema(&["t", "r", "id"]), 3).unwrap();
        let config = SessionConfig::new().with_extension(TaskMemory::limited(limit));
        let context = TaskContext::default().with_session_config(config);
        let stream = plan.execute(0, Arc::new(context)).unwrap();
        let mut found = Vec::new();
        for batch in stream.collect::<Vec<_>>().now_or_never().unwrap() {
            let batch = batch.unwrap();
            let ids = batch.column(2).as_primitive::<Int32Type>();
            let rows = 0..batch.num_rows();
            found.extend(rows.map(|row| if ids.is_null(row) { -1 } else { ids.value(row) }));
        }
        found
    }

    fn spec(direction: AsofDirection, comparison: AsofComparison) -> AsofSpec {
        AsofSpec {
            left_outer: true,
            left_keys: vec![],
            right_keys: vec![],
            direction,
            comparison,
            left_as_of: None,
            right_as_of: None,
            as_of_condition: None,
            condition: None,
        }
    }

    // Ví dụ trong chú thích của `findNearestWithCursor`.
    #[test]
    fn gan_nhat_giong_vi_du_cua_spark() {
        let nearest = spec(AsofDirection::Nearest, AsofComparison::Unspecified);
        let found = matched(nearest.clone(), &[5, 7, 9], &[3, 7, 7, 12], usize::MAX);
        assert_eq!(found, [0, 1, 1]);
        let mut scan = nearest;
        scan.as_of_condition = Some(Arc::new(Always));
        for limit in [usize::MAX, 0] {
            let found = matched(scan.clone(), &[5, 7, 9], &[3, 7, 7, 12], limit);
            assert_eq!(found, [0, 1, 1], "bộ nhớ {limit}");
        }
    }

    // Theo `findInOrder`: lùi lấy dòng thoả cuối cùng, tiến lấy dòng thoả đầu tiên.
    #[test]
    fn lui_va_tien_bang_con_tro() {
        let right = [2, 4, 4, 8];
        let left = [1, 4, 5, 9];
        let cases = [
            (AsofDirection::Backward, AsofComparison::Ge, [-1, 2, 2, 3]),
            (AsofDirection::Backward, AsofComparison::Gt, [-1, 0, 2, 3]),
            (AsofDirection::Forward, AsofComparison::Le, [0, 1, 3, -1]),
            (AsofDirection::Forward, AsofComparison::Lt, [0, 3, 3, -1]),
        ];
        for (direction, comparison, expected) in cases {
            let found = matched(spec(direction, comparison), &left, &right, usize::MAX);
            assert_eq!(found, expected, "{direction:?} {comparison:?}");
        }
    }

    #[test]
    fn so_khoang_cach_so_thuc_khong_sai_so() {
        // 1e16 + 1 làm tròn mất nên phép trừ thường sẽ coi hai khoảng bằng nhau
        let [before, left, after] = [-1.0, 1e16, 2e16].map(Value::Real);
        assert!(after_closer(before, left, after));
        assert!(!sum_below(3.0, 1.0, 2.0));
        assert!(sum_below(f64::MAX * 0.5, f64::MAX * 0.6, f64::MAX * 0.6));
        let inf = Value::Real(f64::INFINITY);
        assert!(!after_closer(Value::Real(0.0), Value::Real(1.0), inf));
    }
}
