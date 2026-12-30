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

//! Toán tử window, tương ứng `WindowExec` của Spark. Đầu vào đã xếp theo nhóm rồi theo thứ tự.

use std::collections::VecDeque;
use std::fmt;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BooleanArray, Decimal128Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, UInt32Array,
};
use arrow::compute::{cast, concat_batches, interleave, take, SortOptions};
use arrow::datatypes::{i256, DataType, Field, Float64Type, Int64Type, Schema, SchemaRef};
use arrow::row::OwnedRow;
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};

use super::sort::{batch_bytes, normalize};
use super::{batch_with_rows, plan_properties, Cancellation};
use crate::error::{EngineError, Result};
use crate::expr::keys::KeyEncoder;
use crate::expr::nested_compare::KeyRows;
use crate::expr::{ExprRef, Prefix, TimeZone};
use crate::memory::{Reservation, TaskMemory};
use crate::proto;
use crate::proto::window_call::Function;
use crate::spill::{SpillDirectory, SpillFile, SpillReader, SpillWriter};
use crate::types::widest_bytes;

#[path = "window_counter.rs"]
mod counter;
#[path = "window_extra.rs"]
mod extra;
#[path = "window_aggregate.rs"]
mod fold;
#[path = "window_frame.rs"]
mod frame;
#[path = "window_host.rs"]
mod host;
#[path = "window_interpolate.rs"]
mod interpolate;

/// Batch ra dừng ở khoảng chừng này byte.
const OUTPUT_BYTES: usize = 64 << 20;
/// Bộ nhớ được xin theo bước để ít gọi sang JVM.
const MEMORY_STEP: usize = 1 << 20;
/// Các nhóm nhỏ chờ JVM tính chung chỉ được giữ tới chừng này byte.
const BUNCH_BYTES: usize = 8 << 20;

/// So khoá của hai dòng liền nhau theo cách Spark so: NaN bằng NaN, -0.0 bằng 0.0, null bằng null.
pub(super) struct Keys {
    exprs: Vec<ExprRef>,
    /// None khi không có khoá.
    converter: Option<KeyRows>,
    last: Option<OwnedRow>,
    started: bool,
}

impl Keys {
    pub(super) fn new(exprs: Vec<ExprRef>) -> Result<Self> {
        let converter = if exprs.is_empty() {
            None
        } else {
            let fields: Vec<_> = exprs
                .iter()
                .map(|e| (e.data_type().clone(), SortOptions::default()))
                .collect();
            Some(KeyRows::new(&fields)?)
        };
        Ok(Self {
            exprs,
            converter,
            last: None,
            started: false,
        })
    }

    /// true ở dòng đầu tiên và ở mỗi dòng có khoá khác dòng ngay trước, kể cả dòng của batch cũ.
    pub(super) fn changes(&mut self, batch: &RecordBatch) -> Result<Vec<bool>> {
        let len = batch.num_rows();
        let mut changes = vec![false; len];
        if len == 0 {
            return Ok(changes);
        }
        if let Some(converter) = &self.converter {
            let columns = self
                .exprs
                .iter()
                .map(|e| Ok(normalize(e.evaluate(batch)?)))
                .collect::<Result<Vec<_>>>()?;
            let rows = converter.convert_columns(&columns)?;
            changes[0] = self
                .last
                .as_ref()
                .is_none_or(|last| last.row() != rows.row(0));
            for (i, change) in changes.iter_mut().enumerate().skip(1) {
                *change = rows.row(i) != rows.row(i - 1);
            }
            self.last = Some(rows.row(len - 1).owned());
        } else {
            changes[0] = !self.started;
        }
        self.started = true;
        Ok(changes)
    }
}

/// Một hàm window cùng các đối số đã dựng.
#[derive(Debug, Clone)]
pub struct WindowCall {
    pub function: Function,
    pub args: Vec<ExprRef>,
    /// LAG, LEAD: độ lệch có dấu, dương là dòng sau. NTILE: số nhóm. NTH_VALUE: vị trí từ 1.
    pub offset: i64,
    pub ignore_nulls: bool,
    pub frame: Option<proto::Frame>,
    pub mode: proto::EvalMode,
    /// Biểu thức gốc để báo lỗi tràn.
    pub expression_id: u32,
}

/// Cách tính giá trị của một hàm ở mỗi dòng.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    /// LAG, LEAD.
    Shift,
    /// Cả nhóm.
    Whole,
    /// Từ đầu nhóm tới dòng hiện tại.
    Rows,
    /// Từ đầu nhóm tới dòng ngang hạng cuối cùng.
    Range,
    /// Khung bất kỳ hoặc LAG, LEAD bỏ qua null.
    Framed,
    /// Hàm mà JVM tính.
    Host,
}

fn frame_kind(call: &WindowCall) -> Result<Kind> {
    use proto::bound::Kind as Bound;
    use proto::frame::Unit;
    match call.function {
        Function::Lag | Function::Lead if call.ignore_nulls && call.offset != 0 => {
            return Ok(Kind::Framed)
        }
        Function::Lag | Function::Lead => return Ok(Kind::Shift),
        Function::RowNumber
        | Function::Rank
        | Function::DenseRank
        | Function::PercentRank
        | Function::Ntile
        | Function::CounterDiff => return Ok(Kind::Rows),
        Function::InterpolateFfill | Function::InterpolateBfill | Function::InterpolateLinear => {
            return Ok(Kind::Framed)
        }
        Function::CollectList
        | Function::CollectSet
        | Function::TrySum
        | Function::TryAvgInterval
        | Function::BitAnd
        | Function::BitOr
        | Function::BitXor => return Ok(Kind::Framed),
        Function::CumeDist => return Ok(Kind::Range),
        Function::Host | Function::HostGroup => return Ok(Kind::Host),
        _ => {}
    }
    let unsupported = || EngineError::internal("frame của window chưa được hỗ trợ");
    let frame = call.frame.as_ref().ok_or_else(unsupported)?;
    let lower = frame.lower.as_ref().and_then(|b| b.kind.as_ref());
    let upper = frame.upper.as_ref().and_then(|b| b.kind.as_ref());
    let unit = frame.unit();
    let (Some(lower), Some(upper), Unit::Rows | Unit::Range) = (lower, upper, unit) else {
        return Err(unsupported());
    };
    Ok(match (lower, unit, upper) {
        (Bound::Unbounded(_), _, Bound::Unbounded(_)) => Kind::Whole,
        (Bound::Unbounded(_), Unit::Rows, Bound::CurrentRow(_) | Bound::Rows(0)) => Kind::Rows,
        (Bound::Unbounded(_), Unit::Range, Bound::CurrentRow(_)) => Kind::Range,
        _ => Kind::Framed,
    })
}

fn result_type(call: &WindowCall) -> Result<DataType> {
    use DataType::{Decimal128, Float32, Float64, Int16, Int32, Int64, Int8};
    let arg = call.args.first().map(|a| a.data_type().clone());
    let unsupported = || {
        EngineError::internal(format!(
            "hàm window {:?} không nhận đối số {arg:?}",
            call.function
        ))
    };
    Ok(match (call.function, &arg) {
        (Function::RowNumber | Function::Rank | Function::DenseRank | Function::Ntile, _) => Int32,
        (Function::PercentRank | Function::CumeDist, _) => Float64,
        (Function::Count, _) => Int64,
        (Function::Sum, Some(Int8 | Int16 | Int32 | Int64)) => Int64,
        (Function::Sum, Some(Float32 | Float64)) => Float64,
        (Function::Sum, Some(Decimal128(p, s))) => Decimal128(p.saturating_add(10).min(38), *s),
        (Function::Avg, Some(Int8 | Int16 | Int32 | Int64 | Float32 | Float64)) => Float64,
        (Function::Avg, Some(Decimal128(p, s))) => {
            Decimal128(p.saturating_add(4).min(38), s.saturating_add(4).min(38))
        }
        (
            Function::Min
            | Function::Max
            | Function::FirstValue
            | Function::LastValue
            | Function::NthValue
            | Function::Lag
            | Function::Lead
            | Function::CounterDiff
            | Function::InterpolateFfill
            | Function::InterpolateBfill
            | Function::InterpolateLinear,
            Some(data_type),
        ) => data_type.clone(),
        (
            Function::CentralMoment
            | Function::Covariance
            | Function::Correlation
            | Function::MaxBy
            | Function::MinBy
            | Function::IntervalSum
            | Function::IntervalAvg,
            Some(data),
        ) => fold::result_type(call.function, call.offset, data)?,
        (
            Function::CollectList
            | Function::CollectSet
            | Function::TrySum
            | Function::TryAvgInterval
            | Function::BitAnd
            | Function::BitOr
            | Function::BitXor,
            Some(data),
        ) => extra::result_type(call.function, call.offset, data)?,
        _ => return Err(unsupported()),
    })
}

/// Dữ liệu một đoạn dòng đưa vào một hàm.
struct Input<'a> {
    args: &'a [ArrayRef],
    /// true ở dòng mở đầu một nhóm mới.
    starts: &'a [bool],
    /// true ở dòng khác hạng với dòng trước.
    peers: &'a [bool],
    /// Số dòng của nhóm, chỉ có nghĩa với hàm cần cả nhóm.
    size: usize,
}

/// Lỗi và dòng gây lỗi.
type Failure = (usize, EngineError);

/// Dòng đầu và dòng ngay sau khung của từng dòng.
type Bounds = Vec<(usize, usize)>;

/// Giá trị tính dồn sau từng dòng.
struct Output {
    values: ArrayRef,
    /// Lỗi lúc cộng dồn: dòng này và các dòng sau không dùng được.
    fatal: Option<Failure>,
    /// Lỗi lúc lấy kết quả, chỉ xảy ra khi Spark thật sự lấy giá trị ở dòng đó.
    failures: Vec<Failure>,
}

impl Output {
    fn of(values: ArrayRef) -> Self {
        Self {
            values,
            fatal: None,
            failures: Vec::new(),
        }
    }
}

trait Running: Send {
    fn run(&mut self, input: &Input) -> Result<Output>;
}

/// ROW_NUMBER, RANK, DENSE_RANK, NTILE, PERCENT_RANK, CUME_DIST.
struct Ranking {
    function: Function,
    buckets: i64,
    row: i64,
    rank: i64,
    bucket: i64,
    threshold: i64,
}

impl Running for Ranking {
    fn run(&mut self, input: &Input) -> Result<Output> {
        let size = i64::try_from(input.size).map_err(EngineError::internal)?;
        let buckets = self.buckets.max(1);
        let (bucket_size, padded) = (size / buckets, size % buckets);
        let mut values = Vec::with_capacity(input.starts.len());
        for (&start, &peer) in input.starts.iter().zip(input.peers) {
            if start {
                (self.row, self.rank, self.bucket, self.threshold) = (0, 0, 0, 0);
            }
            if self.function == Function::Ntile && self.row >= self.threshold {
                let extra = i64::from(self.bucket < padded);
                self.threshold = self.threshold.saturating_add(bucket_size + extra);
                self.bucket += 1;
            }
            self.row += 1;
            if peer || start {
                self.rank = match self.function {
                    Function::DenseRank => self.rank + 1,
                    _ => self.row,
                };
            }
            values.push(match self.function {
                Function::RowNumber | Function::CumeDist => self.row,
                Function::Ntile => self.bucket,
                _ => self.rank,
            });
        }
        let ratio = |a: i64, b: i64| a as f64 / b as f64;
        let array: ArrayRef = match self.function {
            Function::CumeDist => Arc::new(Float64Array::from_iter_values(
                values.iter().map(|&row| ratio(row, size)),
            )),
            Function::PercentRank => Arc::new(Float64Array::from_iter_values(values.iter().map(
                |&rank| match size > 1 {
                    true => ratio(rank - 1, size - 1),
                    false => 0.0,
                },
            ))),
            _ => {
                let narrow = values
                    .into_iter()
                    .map(i32::try_from)
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|_| EngineError::internal("một nhóm window quá Int.MaxValue dòng"))?;
                Arc::new(Int32Array::from(narrow))
            }
        };
        Ok(Output::of(array))
    }
}

struct Count {
    count: i64,
}

impl Running for Count {
    fn run(&mut self, input: &Input) -> Result<Output> {
        let nulls: Vec<_> = input.args.iter().map(|a| a.logical_nulls()).collect();
        let mut values = Vec::with_capacity(input.starts.len());
        for (i, &start) in input.starts.iter().enumerate() {
            if start {
                self.count = 0;
            }
            if nulls.iter().flatten().all(|n| n.is_valid(i)) {
                self.count = self.count.wrapping_add(1);
            }
            values.push(self.count);
        }
        Ok(Output::of(Arc::new(Int64Array::from(values))))
    }
}

/// SUM trên số nguyên.
struct LongSum {
    sum: i64,
    seen: bool,
    ansi: bool,
    expression_id: u32,
}

impl Running for LongSum {
    fn run(&mut self, input: &Input) -> Result<Output> {
        let values = cast(argument(input)?, &DataType::Int64)?;
        let values = values.as_primitive::<Int64Type>();
        let mut sums = Vec::with_capacity(input.starts.len());
        let mut fatal = None;
        for (i, &start) in input.starts.iter().enumerate() {
            if start {
                (self.sum, self.seen) = (0, false);
            }
            if values.is_valid(i) {
                let value = values.value(i);
                let (sum, overflow) = self.sum.overflowing_add(value);
                if overflow && self.ansi && fatal.is_none() {
                    let left: ArrayRef = Arc::new(Int64Array::from(vec![self.sum]));
                    let right: ArrayRef = Arc::new(Int64Array::from(vec![value]));
                    let error = EngineError::at_row(self.expression_id, 0, &[&left, &right]);
                    fatal = Some((i, error));
                }
                (self.sum, self.seen) = (sum, true);
            }
            sums.push(self.seen.then_some(self.sum));
        }
        Ok(Output {
            values: Arc::new(Int64Array::from(sums)),
            fatal,
            failures: Vec::new(),
        })
    }
}

/// SUM trên số thực, AVG trên mọi kiểu không phải DECIMAL.
struct DoubleSum {
    sum: f64,
    count: i64,
    average: bool,
}

impl Running for DoubleSum {
    fn run(&mut self, input: &Input) -> Result<Output> {
        let values = cast(argument(input)?, &DataType::Float64)?;
        let values = values.as_primitive::<Float64Type>();
        let mut results = Vec::with_capacity(input.starts.len());
        for (i, &start) in input.starts.iter().enumerate() {
            if start {
                (self.sum, self.count) = (0.0, 0);
            }
            // Cộng lần lượt theo dòng từ 0.0 nên khớp từng bit với Spark
            if values.is_valid(i) {
                self.sum += values.value(i);
                self.count += 1;
            }
            results.push((self.count > 0).then(|| match self.average {
                true => self.sum / self.count as f64,
                false => self.sum,
            }));
        }
        Ok(Output::of(Arc::new(Float64Array::from(results))))
    }
}

/// SUM và AVG trên DECIMAL. Spark giữ tổng không giới hạn, chỉ xét tràn khi lấy kết quả.
struct DecimalSum {
    sum: i256,
    count: i64,
    average: bool,
    precision: u8,
    scale: i8,
    /// Số chữ số 0 thêm vào tổng trước khi chia.
    shift: u32,
    ansi: bool,
    expression_id: u32,
}

/// Thương làm tròn HALF_UP, số chia luôn dương.
fn average_of(sum: i256, shift: u32, count: i64) -> Option<i256> {
    let factor = i256::from_i128(10_i128.checked_pow(shift)?);
    let dividend = sum.checked_mul(factor)?;
    let divisor = i256::from_i128(i128::from(count));
    let quotient = dividend.checked_div(divisor)?;
    let rest = dividend.checked_rem(divisor)?.wrapping_abs();
    if rest.wrapping_add(rest) < divisor {
        return Some(quotient);
    }
    let away = if dividend < i256::ZERO {
        i256::MINUS_ONE
    } else {
        i256::ONE
    };
    quotient.checked_add(away)
}

impl Running for DecimalSum {
    fn run(&mut self, input: &Input) -> Result<Output> {
        let values = argument(input)?
            .as_primitive_opt::<arrow::datatypes::Decimal128Type>()
            .ok_or_else(|| EngineError::internal("đối số không phải DECIMAL"))?;
        let limit = 10_u128.pow(u32::from(self.precision).min(38));
        let mut results = Vec::with_capacity(input.starts.len());
        let mut failures = Vec::new();
        for (i, &start) in input.starts.iter().enumerate() {
            if start {
                (self.sum, self.count) = (i256::ZERO, 0);
            }
            if values.is_valid(i) {
                self.sum = self.sum.wrapping_add(i256::from_i128(values.value(i)));
                self.count += 1;
            }
            if self.count == 0 {
                results.push(None);
                continue;
            }
            let value = match self.average {
                true => average_of(self.sum, self.shift, self.count),
                false => Some(self.sum),
            };
            let value = value
                .and_then(|v| v.to_i128())
                .filter(|v| v.unsigned_abs() < limit);
            if value.is_none() && self.ansi {
                failures.push((i, self.overflow()?));
            }
            results.push(value);
        }
        let array =
            Decimal128Array::from(results).with_precision_and_scale(self.precision, self.scale)?;
        Ok(Output {
            values: Arc::new(array),
            fatal: None,
            failures,
        })
    }
}

impl DecimalSum {
    /// JVM chạy lại CheckOverflowInSum với tổng ở kiểu DECIMAL(38, s) để ném đúng lỗi.
    fn overflow(&self) -> Result<EngineError> {
        // AVG không thể tràn ở các kiểu JVM gửi sang
        if self.average {
            return Err(EngineError::internal("AVG DECIMAL tràn ngoài dự kiến"));
        }
        let sum = self
            .sum
            .to_i128()
            .ok_or_else(|| EngineError::internal("tổng DECIMAL vượt 128 bit"))?;
        let sum = Decimal128Array::from(vec![sum]).with_precision_and_scale(38, self.scale)?;
        let sum: ArrayRef = Arc::new(sum);
        Ok(EngineError::at_row(self.expression_id, 0, &[&sum]))
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Choice {
    /// Dòng đủ điều kiện thứ n, FIRST_VALUE là n bằng 1.
    Nth(i64),
    Last,
    Max,
    Min,
}

/// MIN, MAX, FIRST_VALUE, LAST_VALUE, NTH_VALUE: chọn một dòng rồi chép nguyên giá trị.
struct Pick {
    choice: Choice,
    ignore_nulls: bool,
    /// Giá trị đang chọn ở cuối đoạn trước, mảng một phần tử.
    carried: ArrayRef,
    seen: i64,
    /// Khoá so sánh của giá trị đang chọn, chỉ dùng cho MIN, MAX.
    best: Option<OwnedRow>,
    encoder: Option<KeyEncoder>,
}

impl Pick {
    fn new(choice: Choice, ignore_nulls: bool, data_type: &DataType) -> Result<Self> {
        let encoder = matches!(choice, Choice::Max | Choice::Min)
            .then(|| KeyEncoder::new(data_type))
            .transpose()?;
        Ok(Self {
            choice,
            ignore_nulls,
            carried: new_null_array(data_type, 1),
            seen: 0,
            best: None,
            encoder,
        })
    }
}

impl Running for Pick {
    fn run(&mut self, input: &Input) -> Result<Output> {
        const CARRIED: (usize, usize) = (0, 0);
        const NONE: (usize, usize) = (2, 0);
        let values = argument(input)?;
        let nulls = values.logical_nulls();
        let keys = match &self.encoder {
            // MIN, MAX có collation nhận thêm cột khoá để so
            Some(encoder) => Some(encoder.encode(input.args.get(1).unwrap_or(values))?),
            None => None,
        };
        let skip_nulls = self.ignore_nulls || keys.is_some();
        let mut current = CARRIED;
        let mut indices = Vec::with_capacity(input.starts.len());
        for (i, &start) in input.starts.iter().enumerate() {
            if start {
                (current, self.seen, self.best) = (NONE, 0, None);
            }
            if !(skip_nulls && nulls.as_ref().is_some_and(|n| n.is_null(i))) {
                let chosen = match (self.choice, &keys) {
                    (Choice::Nth(n), _) => {
                        self.seen = self.seen.saturating_add(1);
                        self.seen == n
                    }
                    (Choice::Last, _) => true,
                    // Bằng nhau thì giữ giá trị đến trước như Greatest và Least
                    (choice, Some(keys)) => {
                        let row = keys.row(i);
                        let better = self.best.as_ref().is_none_or(|best| match choice {
                            Choice::Max => row > best.row(),
                            _ => row < best.row(),
                        });
                        if better {
                            self.best = Some(row.owned());
                        }
                        better
                    }
                    (_, None) => false,
                };
                if chosen {
                    current = (1, i);
                }
            }
            indices.push(current);
        }
        let null = new_null_array(values.data_type(), 1);
        let sources = [self.carried.as_ref(), values.as_ref(), null.as_ref()];
        let result = interleave(&sources, &indices)?;
        if !indices.is_empty() {
            self.carried = interleave(&sources, &[current])?;
        }
        Ok(Output::of(result))
    }
}

fn argument<'a>(input: &Input<'a>) -> Result<&'a ArrayRef> {
    input
        .args
        .first()
        .ok_or_else(|| EngineError::internal("hàm window thiếu đối số"))
}

fn accumulator(call: &WindowCall) -> Result<Box<dyn Running>> {
    let data_type = result_type(call)?;
    let ansi = call.mode == proto::EvalMode::Ansi;
    let arg = call.args.first().map(|a| a.data_type());
    let pick = |choice| -> Result<Box<dyn Running>> {
        Ok(Box::new(Pick::new(choice, call.ignore_nulls, &data_type)?))
    };
    match (call.function, arg) {
        (
            Function::RowNumber
            | Function::Rank
            | Function::DenseRank
            | Function::PercentRank
            | Function::CumeDist
            | Function::Ntile,
            _,
        ) => Ok(Box::new(Ranking {
            function: call.function,
            buckets: call.offset,
            row: 0,
            rank: 0,
            bucket: 0,
            threshold: 0,
        })),
        (
            Function::CentralMoment
            | Function::Covariance
            | Function::Correlation
            | Function::MaxBy
            | Function::MinBy
            | Function::IntervalSum
            | Function::IntervalAvg,
            _,
        ) => Ok(Box::new(fold::Fold::new(call)?)),
        (Function::CounterDiff, _) => Ok(Box::new(counter::CounterDiff::new(call)?)),
        (Function::Count, _) => Ok(Box::new(Count { count: 0 })),
        (Function::Sum | Function::Avg, Some(DataType::Decimal128(_, scale))) => {
            let average = call.function == Function::Avg;
            let DataType::Decimal128(precision, out_scale) = data_type else {
                return Err(EngineError::internal("kết quả SUM DECIMAL sai kiểu"));
            };
            let shift = u32::try_from(i16::from(out_scale) - i16::from(*scale))
                .map_err(EngineError::internal)?;
            Ok(Box::new(DecimalSum {
                sum: i256::ZERO,
                count: 0,
                average,
                precision,
                scale: out_scale,
                shift,
                ansi,
                expression_id: call.expression_id,
            }))
        }
        (Function::Sum, Some(data)) if data.is_signed_integer() => Ok(Box::new(LongSum {
            sum: 0,
            seen: false,
            ansi,
            expression_id: call.expression_id,
        })),
        (Function::Sum | Function::Avg, _) => Ok(Box::new(DoubleSum {
            sum: 0.0,
            count: 0,
            average: call.function == Function::Avg,
        })),
        (Function::Min, _) => pick(Choice::Min),
        (Function::Max, _) => pick(Choice::Max),
        (Function::FirstValue, _) => pick(Choice::Nth(1)),
        (Function::LastValue, _) => pick(Choice::Last),
        (Function::NthValue, _) => pick(Choice::Nth(call.offset)),
        (function, _) => Err(EngineError::internal(format!(
            "hàm window {function:?} không tính dồn được"
        ))),
    }
}

/// Phần cố định của một toán tử, dùng chung cho mọi lần chạy.
#[derive(Debug)]
struct Layout {
    schema: SchemaRef,
    /// Cột vào, rồi đối số của từng hàm, rồi cờ khác hạng.
    extended: SchemaRef,
    inputs: usize,
    calls: Vec<WindowCall>,
    kinds: Vec<Kind>,
    /// Vị trí đối số của từng hàm trong batch mở rộng.
    args: Vec<Range<usize>>,
    /// Cột khoá thứ tự của hàm có khung RANGE với độ lệch.
    keys: Vec<Option<usize>>,
}

impl Layout {
    /// Cờ khác hạng ở cột cuối.
    fn peers(&self, batch: &RecordBatch) -> Result<Vec<bool>> {
        let column = batch.column(batch.num_columns() - 1);
        let flags = column
            .as_boolean_opt()
            .ok_or_else(|| EngineError::internal("thiếu cờ khác hạng"))?;
        Ok(flags.values().iter().collect())
    }

    fn run(
        &self,
        call: usize,
        accumulator: &mut dyn Running,
        batch: &RecordBatch,
        starts: &[bool],
        size: usize,
    ) -> Result<Output> {
        let peers = self.peers(batch)?;
        accumulator.run(&Input {
            args: &batch.columns()[self.args[call].clone()],
            starts,
            peers: &peers,
            size,
        })
    }

    /// Ghép cột vào với cột kết quả, cắt trước dòng lỗi.
    fn assemble(
        &self,
        batch: &RecordBatch,
        results: Vec<ArrayRef>,
        failure: Option<Failure>,
    ) -> Result<Prefix<RecordBatch>> {
        let mut columns = batch.columns()[..self.inputs].to_vec();
        columns.extend(results);
        let value = batch_with_rows(&self.schema, columns, batch.num_rows())?;
        Ok(match failure {
            Some((row, error)) => Prefix {
                value: value.slice(0, row),
                error: Some(error),
            },
            None => Prefix { value, error: None },
        })
    }

    /// Số byte chuỗi lớn nhất mà một dòng kết quả có thể chép từ các đối số.
    fn widest(&self, batch: &RecordBatch) -> usize {
        self.args
            .iter()
            .flat_map(|range| &batch.columns()[range.clone()])
            .map(|column| widest_bytes(column.as_ref()))
            .fold(0, usize::saturating_add)
    }
}

/// Giữ lỗi ở dòng sớm nhất, cùng dòng thì giữ lỗi đến trước.
fn earliest(first: &mut Option<Failure>, row: usize, error: &EngineError) {
    if first.as_ref().is_none_or(|(found, _)| row < *found) {
        *first = Some((row, error.clone()));
    }
}

/// Số dòng tối đa mỗi đoạn để giá trị bị nhân bản không vượt OUTPUT_BYTES.
fn chunk_rows(widest: usize) -> usize {
    (OUTPUT_BYTES / widest.max(1)).max(1)
}

/// Gom các dòng của nhóm đang đọc, đổ ra file tạm khi thiếu bộ nhớ.
struct Store {
    batches: Vec<RecordBatch>,
    writer: Option<SpillWriter>,
    held: usize,
    rows: usize,
    widest: usize,
    reservation: Reservation,
}

impl Store {
    fn new(reservation: Reservation) -> Self {
        Self {
            batches: Vec::new(),
            writer: None,
            held: 0,
            rows: 0,
            widest: 0,
            reservation,
        }
    }

    fn is_empty(&self) -> bool {
        self.rows == 0
    }

    fn add(&mut self, batch: RecordBatch, widest: usize, directory: &SpillDirectory) -> Result<()> {
        self.rows += batch.num_rows();
        self.widest = self.widest.max(widest);
        if let Some(writer) = &mut self.writer {
            return writer.write(&batch);
        }
        let need = self.held.saturating_add(batch_bytes(&batch));
        let fits = need <= self.reservation.size()
            || self
                .reservation
                .try_resize(need.checked_next_multiple_of(MEMORY_STEP).unwrap_or(need));
        // Batch đầu luôn được giữ để nhóm nhỏ không phải đụng tới đĩa
        if fits || self.batches.is_empty() {
            if fits {
                self.held = need;
            }
            self.batches.push(batch);
            return Ok(());
        }
        log::debug!("Window đổ nhóm {} dòng ra file tạm", self.rows);
        let mut writer = directory.writer(batch.schema())?;
        for held in self.batches.drain(..) {
            writer.write(&held)?;
        }
        writer.write(&batch)?;
        self.writer = Some(writer);
        self.held = 0;
        self.reservation.free();
        Ok(())
    }

    /// Bỏ nhóm đang gom dở và trả bộ nhớ.
    fn clear(&mut self) {
        self.batches.clear();
        self.writer = None;
        (self.held, self.rows, self.widest) = (0, 0, 0);
        self.reservation.free();
    }

    /// Lấy nhóm đã gom xong, sẵn sàng gom nhóm mới.
    fn seal(&mut self) -> Result<Sealed> {
        let data = match self.writer.take() {
            Some(writer) => Data::Disk(writer.finish()?),
            None => Data::Memory(std::mem::take(&mut self.batches)),
        };
        self.held = 0;
        Ok(Sealed {
            data,
            rows: std::mem::take(&mut self.rows),
            cap: chunk_rows(std::mem::take(&mut self.widest)),
        })
    }
}

enum Data {
    Memory(Vec<RecordBatch>),
    Disk(SpillFile),
}

/// Một nhóm đầy đủ, đọc lại được nhiều lần.
struct Sealed {
    data: Data,
    rows: usize,
    cap: usize,
}

/// Đọc một nhóm từ đầu theo từng đoạn. Mọi Reader của cùng nhóm cắt đoạn như nhau.
struct Reader {
    sealed: Arc<Sealed>,
    next: usize,
    file: Option<SpillReader>,
    current: Option<RecordBatch>,
    offset: usize,
    peeked: Option<RecordBatch>,
}

impl Reader {
    fn new(sealed: &Arc<Sealed>) -> Result<Self> {
        let file = match &sealed.data {
            Data::Disk(file) => Some(file.open()?),
            Data::Memory(_) => None,
        };
        Ok(Self {
            sealed: Arc::clone(sealed),
            next: 0,
            file,
            current: None,
            offset: 0,
            peeked: None,
        })
    }

    fn peek(&mut self) -> Result<Option<&RecordBatch>> {
        if self.peeked.is_none() {
            self.peeked = self.fetch()?;
        }
        Ok(self.peeked.as_ref())
    }

    fn next(&mut self) -> Result<Option<RecordBatch>> {
        match self.peeked.take() {
            Some(batch) => Ok(Some(batch)),
            None => self.fetch(),
        }
    }

    fn fetch(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(batch) = &self.current {
                let left = batch.num_rows() - self.offset;
                if left > 0 {
                    let len = left.min(self.sealed.cap);
                    let chunk = batch.slice(self.offset, len);
                    self.offset += len;
                    return Ok(Some(chunk));
                }
            }
            self.current = match (&self.sealed.data, &mut self.file) {
                (Data::Memory(batches), _) => batches.get(self.next).cloned(),
                (Data::Disk(_), Some(file)) => file.next().transpose()?,
                (Data::Disk(_), None) => None,
            };
            self.next += 1;
            self.offset = 0;
            if self.current.is_none() {
                return Ok(None);
            }
        }
    }

    fn required(&mut self) -> Result<RecordBatch> {
        self.next()?
            .ok_or_else(|| EngineError::internal("nhóm window thiếu dòng"))
    }
}

/// Đọc đối số của LAG, LEAD ở vị trí lệch so với dòng đang ra.
struct Shift {
    reader: Reader,
    /// Các đoạn còn cần, kèm vị trí dòng đầu trong nhóm.
    loaded: VecDeque<(usize, ArrayRef)>,
    next_start: usize,
}

impl Shift {
    /// Giá trị cho các dòng [from, from + default.len()), ngoài nhóm thì lấy giá trị mặc định.
    fn values(
        &mut self,
        column: usize,
        from: usize,
        offset: i64,
        default: &ArrayRef,
    ) -> Result<ArrayRef> {
        let size = self.reader.sealed.rows;
        let len = default.len();
        let at = |row: usize| {
            i64::try_from(row)
                .unwrap_or(i64::MAX)
                .saturating_add(offset)
        };
        let clamp = |v: i64| usize::try_from(v.max(0)).map_or(size, |v| v.min(size));
        let (low, high) = (clamp(at(from)), clamp(at(from + len)));
        while self
            .loaded
            .front()
            .is_some_and(|(start, values)| start + values.len() <= low)
        {
            self.loaded.pop_front();
        }
        while self.next_start < high {
            let batch = self.reader.required()?;
            let start = self.next_start;
            self.next_start += batch.num_rows();
            if self.next_start > low {
                self.loaded
                    .push_back((start, Arc::clone(batch.column(column))));
            }
        }
        let fallback = self.loaded.len();
        let indices: Vec<(usize, usize)> = (0..len)
            .map(|i| {
                let target = usize::try_from(at(from + i)).ok().filter(|&t| t < size);
                match target {
                    Some(target) => {
                        let source = self.loaded.partition_point(|(start, _)| *start <= target) - 1;
                        (source, target - self.loaded[source].0)
                    }
                    None => (fallback, i),
                }
            })
            .collect();
        let mut sources: Vec<&dyn Array> = self.loaded.iter().map(|(_, v)| v.as_ref()).collect();
        sources.push(default.as_ref());
        Ok(interleave(&sources, &indices)?)
    }
}

/// Đi trước đầu ra để lấy giá trị tại dòng ngang hạng cuối cho frame RANGE.
struct Ahead {
    reader: Reader,
    /// Số đoạn đã tính.
    computed: usize,
    accumulators: Vec<(usize, Box<dyn Running>)>,
    /// Kết quả và cờ khác hạng của đoạn tính gần nhất.
    current: Vec<Output>,
    peers: Vec<bool>,
    /// Giá trị của dải ngang hạng kéo qua ranh giới đoạn, mỗi hàm một mảng một phần tử.
    carried: Vec<ArrayRef>,
}

impl Ahead {
    fn advance(&mut self, layout: &Layout) -> Result<()> {
        let batch = self.reader.required()?;
        let starts = vec![false; batch.num_rows()];
        let size = self.reader.sealed.rows;
        self.current = self
            .accumulators
            .iter_mut()
            .map(|(call, a)| layout.run(*call, a.as_mut(), &batch, &starts, size))
            .collect::<Result<_>>()?;
        self.peers = layout.peers(&batch)?;
        self.computed += 1;
        Ok(())
    }

    /// Kết quả cho đoạn số `chunk` dài `len` dòng, kèm lỗi sớm nhất theo dòng ra.
    fn results(
        &mut self,
        layout: &Layout,
        chunk: usize,
        len: usize,
    ) -> Result<(Vec<ArrayRef>, Option<Failure>)> {
        if self.computed <= chunk {
            self.advance(layout)?;
        }
        if self.computed > chunk + 1 {
            // Cả đoạn nằm trong dải đã tính
            let first = UInt32Array::from(vec![0; len]);
            let results = self
                .carried
                .iter()
                .map(|value| Ok(take(value.as_ref(), &first, None)?))
                .collect::<Result<_>>()?;
            return Ok((results, None));
        }
        let head = self.peers.iter().position(|&p| p).unwrap_or(len);
        let runs: Vec<usize> = (head..len).filter(|&i| self.peers[i]).collect();
        let last = runs.last().copied().unwrap_or(len);
        // Nguồn 0 là dải cũ, 1 là đoạn này, 2 là dải cuối
        let mut indices = vec![(0, 0); head];
        for pair in runs.windows(2) {
            indices.resize(pair[1], (1, pair[1] - 1));
        }
        indices.resize(len, (2, 0));

        let run_start = |row: usize| runs.iter().rev().find(|&&p| p <= row).map_or(0, |&p| p);
        let mut failure = None;
        for output in &self.current {
            if let Some((row, error)) = &output.fatal {
                if *row < last {
                    earliest(&mut failure, run_start(*row), error);
                }
            }
            for (row, error) in &output.failures {
                let ends_run = *row >= head && *row < last && self.peers[row + 1];
                if ends_run {
                    earliest(&mut failure, run_start(*row), error);
                }
            }
        }

        let local: Vec<ArrayRef> = self.current.iter().map(|o| Arc::clone(&o.values)).collect();
        let previous = self.carried.clone();
        if !runs.is_empty() && failure.is_none() {
            let mut end = len - 1;
            loop {
                for output in &self.current {
                    if let Some((row, error)) = &output.fatal {
                        if *row <= end {
                            earliest(&mut failure, last, error);
                        }
                    }
                }
                if failure.is_some() || end + 1 < self.peers.len() {
                    break;
                }
                let continues = match self.reader.peek()? {
                    Some(batch) => !layout.peers(batch)?.first().copied().unwrap_or(true),
                    None => false,
                };
                if !continues {
                    break;
                }
                self.advance(layout)?;
                end = self
                    .peers
                    .iter()
                    .position(|&p| p)
                    .unwrap_or(self.peers.len())
                    .saturating_sub(1);
            }
            for output in &self.current {
                if let Some((_, error)) = output.failures.iter().find(|(row, _)| *row == end) {
                    earliest(&mut failure, last, error);
                }
            }
            let at = UInt32Array::from(vec![u32::try_from(end).map_err(EngineError::internal)?]);
            self.carried = self
                .current
                .iter()
                .map(|output| Ok(take(output.values.as_ref(), &at, None)?))
                .collect::<Result<_>>()?;
        }
        let results = local
            .iter()
            .zip(&previous)
            .zip(&self.carried)
            .map(|((local, previous), carried)| {
                let sources = [previous.as_ref(), local.as_ref(), carried.as_ref()];
                Ok(interleave(&sources, &indices)?)
            })
            .collect::<Result<_>>()?;
        Ok((results, failure))
    }
}

/// Trả kết quả của một nhóm đã gom, mỗi lần một đoạn.
struct GroupRun {
    reader: Reader,
    chunk: usize,
    position: usize,
    /// Giá trị của hàm tính trên cả nhóm.
    whole: Vec<Option<ArrayRef>>,
    rows: Vec<Option<Box<dyn Running>>>,
    shifts: Vec<Option<Shift>>,
    ahead: Ahead,
    /// Vị trí của từng hàm RANGE trong `ahead`.
    ranged: Vec<Option<usize>>,
    framed: Vec<Option<frame::FrameRun>>,
    /// Rỗng khi không hàm nào nhờ JVM.
    hosts: Vec<Option<host::HostRun>>,
}

impl GroupRun {
    /// Tính trước các hàm trên cả nhóm, lỗi của chúng thì cả nhóm không ra dòng nào.
    fn new(
        layout: &Layout,
        (mut sealed, hosts): host::Prepared,
        memory: &Arc<TaskMemory>,
        zone: Option<&Arc<TimeZone>>,
    ) -> Result<Self> {
        let collects = layout
            .calls
            .iter()
            .any(|c| matches!(c.function, Function::CollectList | Function::CollectSet));
        if collects {
            // Mỗi dòng ra chép cả danh sách nên đoạn phải ngắn theo cỡ nhóm
            let item = OUTPUT_BYTES / sealed.cap.max(1) + 16;
            let cap = OUTPUT_BYTES / item.saturating_mul(sealed.rows.max(1));
            sealed.cap = cap.clamp(1, sealed.cap.max(1));
        }
        let sealed = Arc::new(sealed);
        let mut run = Self {
            reader: Reader::new(&sealed)?,
            chunk: 0,
            position: 0,
            whole: Vec::new(),
            rows: Vec::new(),
            shifts: Vec::new(),
            ahead: Ahead {
                reader: Reader::new(&sealed)?,
                computed: 0,
                accumulators: Vec::new(),
                current: Vec::new(),
                peers: Vec::new(),
                carried: Vec::new(),
            },
            ranged: Vec::new(),
            framed: Vec::new(),
            hosts,
        };
        let mut wholes = Vec::new();
        for (index, (call, kind)) in layout.calls.iter().zip(&layout.kinds).enumerate() {
            let mut rows = None;
            let mut shift = None;
            let mut ranged = None;
            let mut framed = None;
            match kind {
                Kind::Rows => rows = Some(accumulator(call)?),
                Kind::Range => {
                    ranged = Some(run.ahead.accumulators.len());
                    run.ahead.accumulators.push((index, accumulator(call)?));
                    run.ahead
                        .carried
                        .push(new_null_array(&result_type(call)?, 1));
                }
                Kind::Shift => {
                    shift = Some(Shift {
                        reader: Reader::new(&sealed)?,
                        loaded: VecDeque::new(),
                        next_start: 0,
                    });
                }
                Kind::Whole => wholes.push((index, accumulator(call)?)),
                Kind::Framed => {
                    framed = Some(frame::FrameRun::new(layout, index, &sealed, memory, zone)?);
                }
                Kind::Host => {}
            }
            run.rows.push(rows);
            run.shifts.push(shift);
            run.ranged.push(ranged);
            run.framed.push(framed);
            run.whole.push(None);
        }
        if wholes.is_empty() {
            return Ok(run);
        }
        let mut reader = Reader::new(&sealed)?;
        while let Some(batch) = reader.next()? {
            let starts = vec![false; batch.num_rows()];
            let last_chunk = reader.peek()?.is_none();
            for (index, accumulator) in &mut wholes {
                let output =
                    layout.run(*index, accumulator.as_mut(), &batch, &starts, sealed.rows)?;
                if let Some((_, error)) = output.fatal {
                    return Err(error);
                }
                if !last_chunk {
                    continue;
                }
                let last = batch.num_rows() - 1;
                if let Some((_, error)) = output.failures.into_iter().find(|(row, _)| *row == last)
                {
                    return Err(error);
                }
                let at =
                    UInt32Array::from(vec![u32::try_from(last).map_err(EngineError::internal)?]);
                run.whole[*index] = Some(take(output.values.as_ref(), &at, None)?);
            }
        }
        Ok(run)
    }

    fn next(
        &mut self,
        layout: &Layout,
        cancellation: Option<&Cancellation>,
    ) -> Result<Option<Prefix<RecordBatch>>> {
        let Some(batch) = self.reader.next()? else {
            return Ok(None);
        };
        let len = batch.num_rows();
        let size = self.reader.sealed.rows;
        let starts = vec![false; len];
        let (ranged, mut failure) = if self.ahead.accumulators.is_empty() {
            (Vec::new(), None)
        } else {
            self.ahead.results(layout, self.chunk, len)?
        };
        let mut results = Vec::with_capacity(layout.calls.len());
        for (index, call) in layout.calls.iter().enumerate() {
            let result = if let Some(accumulator) = &mut self.rows[index] {
                let output = layout.run(index, accumulator.as_mut(), &batch, &starts, size)?;
                for (row, error) in output.fatal.iter().chain(output.failures.first()) {
                    earliest(&mut failure, *row, error);
                }
                output.values
            } else if let Some(shift) = &mut self.shifts[index] {
                let range = &layout.args[index];
                let default = match range.len() {
                    1 => new_null_array(batch.column(range.start).data_type(), len),
                    _ => Arc::clone(batch.column(range.start + 1)),
                };
                shift.values(range.start, self.position, call.offset, &default)?
            } else if let Some(framed) = &mut self.framed[index] {
                let (values, error) = framed.run(&batch, self.position, cancellation)?;
                if let Some((row, error)) = error {
                    earliest(&mut failure, row, &error);
                }
                values
            } else if let Some(host) = self.hosts.get(index).and_then(Option::as_ref) {
                let (values, error) = host.run(self.position, len)?;
                if let Some((row, error)) = error {
                    earliest(&mut failure, row, &error);
                }
                values
            } else if let Some(at) = self.ranged[index] {
                Arc::clone(&ranged[at])
            } else {
                let value = self.whole[index]
                    .as_ref()
                    .ok_or_else(|| EngineError::internal("thiếu kết quả của cả nhóm"))?;
                take(value.as_ref(), &UInt32Array::from(vec![0; len]), None)?
            };
            results.push(result);
        }
        self.chunk += 1;
        self.position += len;
        Ok(Some(layout.assemble(&batch, results, failure)?))
    }
}

/// Gộp các batch nhỏ, vì nhiều nhóm nhỏ sẽ tạo nhiều batch vụn.
struct Coalescer {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    rows: usize,
    bytes: usize,
}

impl Coalescer {
    fn push(&mut self, batch: RecordBatch) {
        if batch.num_rows() > 0 {
            self.rows += batch.num_rows();
            self.bytes = self.bytes.saturating_add(batch_bytes(&batch));
            self.batches.push(batch);
        }
    }

    fn take(&mut self) -> Result<RecordBatch> {
        self.rows = 0;
        self.bytes = 0;
        match self.batches.len() {
            1 => Ok(self.batches.remove(0)),
            _ => {
                let batch = concat_batches(&self.schema, &self.batches)?;
                self.batches.clear();
                Ok(batch)
            }
        }
    }
}

/// Một phần của batch mở rộng.
struct Segment {
    batch: RecordBatch,
    /// Chạy theo luồng: cờ mở nhóm từng dòng. Gom nhóm: chỉ phần tử đầu có nghĩa.
    starts: Vec<bool>,
    widest: usize,
}

struct WindowStream {
    layout: Arc<Layout>,
    /// Thành None khi đã hết dữ liệu hoặc đã có lỗi.
    input: Option<SendableRecordBatchStream>,
    partition: Keys,
    order: Keys,
    segments: VecDeque<Segment>,
    /// Có khi mọi hàm chỉ cần các dòng đã qua.
    streaming: Option<Vec<Box<dyn Running>>>,
    /// Chạy theo luồng: độ rộng chuỗi lớn nhất đã gặp, vì giá trị cũ còn được chép lại.
    widest: usize,
    store: Store,
    memory: Arc<TaskMemory>,
    zone: Option<Arc<TimeZone>>,
    /// Các nhóm nhỏ đã gom xong, chờ đủ một mẻ để JVM tính một lần.
    bunch: Vec<Sealed>,
    bunch_rows: usize,
    bunch_bytes: usize,
    /// Các nhóm đã tính xong phần nhờ JVM, chờ trả kết quả.
    ready: VecDeque<host::Prepared>,
    /// Lỗi của đầu vào, chỉ báo sau khi trả hết các nhóm đã gom xong.
    broken: Option<EngineError>,
    run: Option<GroupRun>,
    directory: Arc<SpillDirectory>,
    cancellation: Option<Arc<Cancellation>>,
    output: Coalescer,
    batch_size: usize,
    pending: Option<EngineError>,
    done: bool,
    metrics: BaselineMetrics,
}

impl WindowStream {
    /// Tính khoá, đối số và chia batch vào thành các đoạn.
    fn ingest(&mut self, batch: &RecordBatch) -> Result<()> {
        let len = batch.num_rows();
        if len == 0 {
            return Ok(());
        }
        let starts = self.partition.changes(batch)?;
        let mut peers = self.order.changes(batch)?;
        for (peer, &start) in peers.iter_mut().zip(&starts) {
            *peer |= start;
        }
        let mut columns = batch.columns().to_vec();
        for (call, key) in self.layout.calls.iter().zip(&self.layout.keys) {
            for arg in &call.args {
                columns.push(arg.evaluate(batch)?);
            }
            if let (Some(_), Some(order)) = (key, self.order.exprs.first()) {
                columns.push(order.evaluate(batch)?);
            }
        }
        columns.push(Arc::new(BooleanArray::from(peers)));
        let extended = batch_with_rows(&self.layout.extended, columns, len)?;
        let widest = self.layout.widest(&extended);
        self.widest = self.widest.max(widest);
        let cap = match self.streaming {
            Some(_) => chunk_rows(self.widest),
            None => len,
        };
        let mut from = 0;
        for end in 1..=len {
            let cut = end == len || end - from == cap || (self.streaming.is_none() && starts[end]);
            if cut {
                self.segments.push_back(Segment {
                    batch: extended.slice(from, end - from),
                    starts: starts[from..end].to_vec(),
                    widest,
                });
                from = end;
            }
        }
        Ok(())
    }

    fn emit(&mut self, prefix: Prefix<RecordBatch>) -> Result<()> {
        self.output.push(prefix.value);
        prefix.error.map_or(Ok(()), Err)
    }

    /// Nhóm đang gom đã đủ dòng. Nhóm nhỏ có hàm nhờ JVM thì đợi các nhóm sau để tính chung.
    fn close_group(&mut self) -> Result<()> {
        let bytes = self.store.held;
        let sealed = self.store.seal()?;
        if !self.layout.kinds.contains(&Kind::Host) {
            self.ready.push_back((sealed, Vec::new()));
            return Ok(());
        }
        if matches!(sealed.data, Data::Disk(_)) || sealed.rows >= self.batch_size {
            self.compute_bunch()?;
            self.bunch.push(sealed);
            return self.compute_bunch();
        }
        self.bunch_rows += sealed.rows;
        self.bunch_bytes = self.bunch_bytes.saturating_add(bytes);
        self.bunch.push(sealed);
        if self.bunch_rows >= self.batch_size || self.bunch_bytes >= BUNCH_BYTES {
            self.compute_bunch()?;
        }
        Ok(())
    }

    fn compute_bunch(&mut self) -> Result<()> {
        (self.bunch_rows, self.bunch_bytes) = (0, 0);
        let groups = std::mem::take(&mut self.bunch);
        if groups.is_empty() {
            return Ok(());
        }
        let host = host::Host {
            layout: &self.layout,
            memory: &self.memory,
            zone: self.zone.as_ref(),
            cancellation: self.cancellation.as_deref(),
        };
        self.ready.extend(host.prepare(groups)?);
        Ok(())
    }

    /// Đầu vào hỏng: nhóm đang gom dở bị bỏ, như Spark chưa đọc xong nhóm thì chưa trả dòng nào.
    fn stop_input(&mut self, error: EngineError) {
        self.input = None;
        self.broken = Some(error);
        self.store.clear();
    }

    /// Làm một bước nhỏ: trả một đoạn, gom một đoạn hoặc đọc một batch.
    fn step(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let timer = self.metrics.elapsed_compute().clone();
        if let Some(mut run) = self.run.take() {
            let _timer = timer.timer();
            return Poll::Ready(match run.next(&self.layout, self.cancellation.as_deref()) {
                Ok(Some(prefix)) => {
                    self.run = Some(run);
                    self.emit(prefix)
                }
                Ok(None) => Ok(()),
                Err(error) => Err(error),
            });
        }
        if let Some(prepared) = self.ready.pop_front() {
            let _timer = timer.timer();
            let run = GroupRun::new(&self.layout, prepared, &self.memory, self.zone.as_ref());
            return Poll::Ready(run.map(|run| self.run = Some(run)));
        }
        if let Some(segment) = self.segments.front() {
            let _timer = timer.timer();
            if self.streaming.is_none() && segment.starts[0] && !self.store.is_empty() {
                return Poll::Ready(self.close_group());
            }
            let Some(segment) = self.segments.pop_front() else {
                return Poll::Ready(Ok(()));
            };
            return Poll::Ready(self.consume(segment));
        }
        let Some(input) = self.input.as_mut() else {
            let _timer = timer.timer();
            if !self.store.is_empty() {
                return Poll::Ready(self.close_group());
            }
            if !self.bunch.is_empty() {
                return Poll::Ready(self.compute_bunch());
            }
            self.done = true;
            return Poll::Ready(self.broken.take().map_or(Ok(()), Err));
        };
        let next = ready!(input.poll_next_unpin(cx));
        let _timer = timer.timer();
        match next {
            Some(Ok(batch)) => {
                if let Err(error) = self.ingest(&batch) {
                    self.stop_input(error);
                }
            }
            Some(Err(error)) => self.stop_input(error.into()),
            None => self.input = None,
        }
        Poll::Ready(Ok(()))
    }

    fn consume(&mut self, segment: Segment) -> Result<()> {
        let Some(accumulators) = &mut self.streaming else {
            return self
                .store
                .add(segment.batch, segment.widest, &self.directory);
        };
        let mut results = Vec::with_capacity(accumulators.len());
        let mut failure = None;
        for (index, accumulator) in accumulators.iter_mut().enumerate() {
            let output = self.layout.run(
                index,
                accumulator.as_mut(),
                &segment.batch,
                &segment.starts,
                0,
            )?;
            for (row, error) in output.fatal.iter().chain(output.failures.first()) {
                earliest(&mut failure, *row, error);
            }
            results.push(output.values);
        }
        let prefix = self.layout.assemble(&segment.batch, results, failure)?;
        self.emit(prefix)
    }

    /// Dừng đọc, giải phóng dữ liệu đang giữ. Phần đã tính vẫn được trả trước khi báo lỗi.
    fn fail(&mut self, error: EngineError) {
        self.done = true;
        self.pending = Some(error);
        self.input = None;
        self.run = None;
        self.segments.clear();
        self.bunch.clear();
        self.ready.clear();
        self.store.clear();
    }
}

impl Stream for WindowStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if !this.done && this.cancellation.as_ref().is_some_and(|c| (c.0)()) {
                this.fail(EngineError::Cancelled);
                this.output.batches.clear();
                this.output.rows = 0;
            }
            let full = this.output.rows >= this.batch_size || this.output.bytes >= OUTPUT_BYTES;
            if full || (this.done && this.output.rows > 0) {
                return Poll::Ready(Some(match this.output.take() {
                    Ok(batch) => Ok(batch.record_output(&this.metrics)),
                    Err(error) => Err(error.into()),
                }));
            }
            if this.done {
                return Poll::Ready(this.pending.take().map(|e| Err(e.into())));
            }
            if let Err(error) = ready!(this.step(cx)) {
                this.fail(error);
            }
        }
    }
}

impl RecordBatchStream for WindowStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.layout.schema)
    }
}

/// Thêm các cột kết quả của hàm window vào sau mọi cột vào.
#[derive(Debug)]
pub struct WindowExec {
    input: Arc<dyn ExecutionPlan>,
    partition: Vec<ExprRef>,
    order: Vec<ExprRef>,
    layout: Arc<Layout>,
    batch_size: usize,
    zone: Option<Arc<TimeZone>>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl WindowExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        partition: Vec<ExprRef>,
        order: Vec<ExprRef>,
        calls: Vec<WindowCall>,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        let child = input.schema();
        let inputs = child.fields().len();
        let mut types: Vec<DataType> = child
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let mut extended = types.clone();
        let mut kinds = Vec::with_capacity(calls.len());
        let mut args = Vec::with_capacity(calls.len());
        let mut keys = Vec::with_capacity(calls.len());
        for call in &calls {
            // Kiểu của hàm JVM tính lấy từ schema đầu ra
            types.push(match call.function {
                Function::Host | Function::HostGroup => schema
                    .fields()
                    .get(types.len())
                    .map(|field| field.data_type().clone())
                    .ok_or_else(|| EngineError::internal("Window thiếu cột đầu ra"))?,
                _ => result_type(call)?,
            });
            kinds.push(frame_kind(call)?);
            let start = extended.len();
            extended.extend(call.args.iter().map(|a| a.data_type().clone()));
            args.push(start..extended.len());
            let offset = call.frame.is_some_and(|f| {
                let mut bounds = [f.lower, f.upper].into_iter().flatten();
                bounds.any(|b| matches!(b.kind, Some(proto::bound::Kind::Offset(_))))
            });
            keys.push(match (offset, order.first()) {
                (true, Some(key)) => {
                    extended.push(key.data_type().clone());
                    Some(extended.len() - 1)
                }
                (true, None) => return Err(EngineError::internal("khung RANGE thiếu khoá")),
                (false, _) => None,
            });
        }
        extended.push(DataType::Boolean);
        let matches = types.len() == schema.fields().len()
            && types
                .iter()
                .zip(schema.fields())
                .all(|(data_type, field)| data_type == field.data_type());
        if !matches {
            return Err(EngineError::internal(format!(
                "cột đầu ra của Window không khớp {types:?}"
            )));
        }
        let fields: Vec<_> = extended
            .into_iter()
            .enumerate()
            .map(|(i, data_type)| Field::new(format!("c{i}"), data_type, true))
            .collect();
        let layout = Layout {
            schema: Arc::clone(&schema),
            extended: Arc::new(Schema::new(fields)),
            inputs,
            calls,
            kinds,
            args,
            keys,
        };
        Ok(Self {
            input,
            partition,
            order,
            layout: Arc::new(layout),
            batch_size: batch_size.max(1),
            zone: None,
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Múi giờ cho khung RANGE trên TIMESTAMP.
    pub(crate) fn with_zone(mut self, zone: Option<Arc<TimeZone>>) -> Self {
        self.zone = zone;
        self
    }

    /// true khi không hàm nào cần nhìn các dòng phía sau.
    fn is_streaming(&self) -> bool {
        self.layout
            .calls
            .iter()
            .zip(&self.layout.kinds)
            .all(|(call, kind)| {
                *kind == Kind::Rows
                    && !matches!(call.function, Function::PercentRank | Function::Ntile)
            })
    }
}

impl DisplayAs for WindowExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "WindowExec: calls={}", self.layout.calls.len())
    }
}

impl ExecutionPlan for WindowExec {
    fn name(&self) -> &str {
        "WindowExec"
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
            (Some(input), true) => Ok(Arc::new(
                Self::new(
                    input,
                    self.partition.clone(),
                    self.order.clone(),
                    self.layout.calls.clone(),
                    self.schema(),
                    self.batch_size,
                )?
                .with_zone(self.zone.clone()),
            )),
            _ => Err(EngineError::internal("WindowExec cần đúng một toán tử con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let streaming = if self.is_streaming() {
            let calls = self.layout.calls.iter().map(accumulator);
            Some(calls.collect::<Result<Vec<_>>>()?)
        } else {
            None
        };
        let memory = TaskMemory::of(&context);
        let directory = SpillDirectory::of(&context);
        let cancellation = context.session_config().get_extension::<Cancellation>();
        Ok(Box::pin(WindowStream {
            layout: Arc::clone(&self.layout),
            input: Some(self.input.execute(partition, context)?),
            partition: Keys::new(self.partition.clone())?,
            order: Keys::new(self.order.clone())?,
            segments: VecDeque::new(),
            streaming,
            widest: 0,
            store: Store::new(memory.reservation()),
            bunch: Vec::new(),
            bunch_rows: 0,
            bunch_bytes: 0,
            ready: VecDeque::new(),
            broken: None,
            memory,
            zone: self.zone.clone(),
            run: None,
            directory,
            cancellation,
            output: Coalescer {
                schema: self.schema(),
                batches: Vec::new(),
                rows: 0,
                bytes: 0,
            },
            batch_size: self.batch_size,
            pending: None,
            done: false,
            metrics: BaselineMetrics::new(&self.metrics, partition),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use datafusion_execution::config::SessionConfig;
    use futures::FutureExt;

    use super::*;
    use crate::exec::testing::source;
    use crate::expr::{compile, CompileContext};

    fn schema(types: &[DataType]) -> SchemaRef {
        let fields: Vec<_> = types
            .iter()
            .enumerate()
            .map(|(i, t)| Field::new(format!("c{i}"), t.clone(), true))
            .collect();
        Arc::new(Schema::new(fields))
    }

    /// Cột INT thứ index của đầu vào (nhóm, thứ tự, giá trị).
    fn column(index: u32) -> ExprRef {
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

    fn call(function: Function, unit: proto::frame::Unit, whole: bool) -> WindowCall {
        use proto::bound::Kind as Bound;
        let bound = |kind| Some(proto::Bound { kind: Some(kind) });
        let upper = match whole {
            true => Bound::Unbounded(true),
            false => Bound::CurrentRow(true),
        };
        let args = match function {
            Function::RowNumber | Function::Rank => vec![],
            _ => vec![column(2)],
        };
        WindowCall {
            function,
            args,
            offset: 1,
            ignore_nulls: false,
            frame: Some(proto::Frame {
                unit: unit.into(),
                lower: bound(Bound::Unbounded(true)),
                upper: bound(upper),
            }),
            mode: proto::EvalMode::Ansi,
            expression_id: 1,
        }
    }

    fn batch(rows: &[(i32, i32, i32)]) -> RecordBatch {
        let column = |pick: fn(&(i32, i32, i32)) -> i32| -> ArrayRef {
            Arc::new(Int32Array::from_iter_values(rows.iter().map(pick)))
        };
        RecordBatch::try_new(
            schema(&[DataType::Int32, DataType::Int32, DataType::Int32]),
            vec![column(|r| r.0), column(|r| r.1), column(|r| r.2)],
        )
        .unwrap()
    }

    /// Chạy và trả từng cột kết quả dưới dạng i64.
    fn results(batches: Vec<RecordBatch>, calls: Vec<WindowCall>, limit: usize) -> Vec<Vec<i64>> {
        let mut types = vec![DataType::Int32; 3];
        types.extend(calls.iter().map(|c| result_type(c).unwrap()));
        let input = source(batches[0].schema(), batches);
        let plan = WindowExec::new(
            input,
            vec![column(0)],
            vec![column(1)],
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
                let longs = cast(c, &DataType::Int64).unwrap();
                longs.as_primitive::<Int64Type>().values().to_vec()
            })
            .collect()
    }

    fn input() -> Vec<RecordBatch> {
        vec![
            batch(&[(1, 1, 10), (1, 2, 20), (1, 2, 30)]),
            batch(&[(1, 2, 40)]),
            batch(&[(1, 2, 1), (1, 3, 2), (2, 1, 5)]),
        ]
    }

    #[test]
    fn chay_theo_luong_qua_nhieu_batch() {
        use proto::frame::Unit;
        let calls = vec![
            call(Function::RowNumber, Unit::Rows, false),
            call(Function::Rank, Unit::Rows, false),
            call(Function::Sum, Unit::Rows, false),
        ];
        let expected = vec![
            vec![1, 2, 3, 4, 5, 6, 1],
            vec![1, 2, 2, 2, 2, 6, 1],
            vec![10, 30, 60, 100, 101, 103, 5],
        ];
        assert_eq!(results(input(), calls, usize::MAX), expected);
    }

    #[test]
    fn range_lead_va_ca_nhom_giong_nhau_khi_do_ra_dia() {
        use proto::frame::Unit;
        let calls = || {
            vec![
                call(Function::Sum, Unit::Range, false),
                call(Function::Sum, Unit::Rows, true),
                call(Function::Lag, Unit::Rows, false),
            ]
        };
        let mut shifted = calls();
        shifted[2].offset = -1;
        let expected = vec![
            vec![10, 101, 101, 101, 101, 103, 5],
            vec![103, 103, 103, 103, 103, 103, 5],
            vec![0, 10, 20, 30, 40, 1, 0],
        ];
        for limit in [usize::MAX, 0] {
            assert_eq!(results(input(), shifted.clone(), limit), expected);
        }
    }

    #[test]
    fn khoa_so_thuc_gom_nan_va_so_khong() {
        let a: ArrayRef = Arc::new(Float64Array::from(vec![0.0, -0.0, f64::NAN, -f64::NAN]));
        let normalized = normalize(a);
        let values = normalized.as_primitive::<Float64Type>().values();
        assert_eq!(values[0].to_bits(), values[1].to_bits());
        assert_eq!(values[2].to_bits(), values[3].to_bits());
    }
}
