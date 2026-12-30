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

//! Vùng đệm của từng hàm gộp, theo `updateExpressions` và `mergeExpressions` của Spark.

use std::mem::{size_of, take};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, BinaryArray, BinaryBuilder, BooleanArray,
    Decimal128Array, Float64Array, Int64Array, PrimitiveArray,
};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::{
    i256, DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use super::hyperloglog::hyperloglog;
use super::AggregateCall;
use crate::error::{EngineError, Result, RowError};
use crate::expr::nested_compare::NestedExtreme;
use crate::proto;
use crate::proto::aggregate_call::Function;
use crate::proto::literal::Value;

/// Vùng đệm của một hàm cho mọi nhóm.
pub(super) trait Accumulator: Send {
    /// Thêm các nhóm mới ở trạng thái ban đầu.
    fn resize(&mut self, groups: usize);

    /// `ids` là nhóm của từng dòng, None khi mọi dòng thuộc nhóm 0.
    /// Trả về lỗi của dòng đầu tiên bị tràn.
    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>>;

    /// Lỗi của nhóm đầu tiên không trả được kết quả, `row` là số thứ tự nhóm.
    fn failure(&self) -> Option<RowError> {
        None
    }

    /// Lấy các cột đệm ra, vùng đệm trở thành rỗng.
    fn finish(&mut self) -> Result<Vec<ArrayRef>>;

    /// Như `finish` khi trả ra ngoài. Hàm do JVM giữ vùng đệm trả luôn kết quả ở đây.
    fn finish_results(&mut self) -> Result<Vec<ArrayRef>> {
        self.finish()
    }

    fn size(&self) -> usize;

    /// Số byte mà mọi nhóm đều chiếm khi trả ra, 0 khi nhỏ hoặc phụ thuộc dữ liệu.
    fn group_bytes(&self) -> usize {
        0
    }
}

pub(super) type Built = (Box<dyn Accumulator>, Vec<DataType>);

/// Tạo vùng đệm rỗng cùng kiểu của các cột đệm, đồng thời kiểm tra kiểu đối số.
pub(super) fn new_accumulator(call: &AggregateCall) -> Result<Built> {
    // Số cột đệm phụ thuộc độ chính xác nên cả cập nhật lẫn gộp dựng ở một chỗ.
    if call.function == Function::ApproxCountDistinct {
        return hyperloglog(call);
    }
    if matches!(
        call.function,
        Function::CollectList
            | Function::CollectSet
            | Function::CountedValues
            | Function::ModeValues
    ) {
        return super::collect::buffered(call);
    }
    if call.function == Function::ApproxPercentile {
        return super::quantile::quantiles(call);
    }
    if matches!(
        call.function,
        Function::BitmapConstruct | Function::BitmapOr | Function::BitmapAnd | Function::BitmapXor
    ) {
        return super::bitmap::bitmap(call);
    }
    if call.function == Function::ModeHash {
        return super::mode::mode_hash(call);
    }
    if matches!(call.function, Function::MaxByK | Function::MinByK) {
        return super::top_by::top_by(call);
    }
    if call.function == Function::CollectUnion {
        return super::collect_union::collect_union(call);
    }
    if call.function == Function::Histogram {
        return super::histogram::histogram(call);
    }
    if call.function == Function::Host {
        return super::host::host_states(call);
    }
    if matches!(call.function, Function::VectorSum | Function::VectorAvg) {
        return super::vector_sum::vector_sum(call);
    }
    if matches!(call.function, Function::TrySum | Function::TryAvgInterval) {
        return super::try_sum::try_sum(call);
    }
    if call.function == Function::BloomFilter {
        return super::bloom::bloom(call);
    }
    if call.function == Function::CountMinSketch {
        return super::count_min::count_min(call);
    }
    if call.function == Function::SchemaOfVariantAgg {
        return super::variant_schema::variant_schema(call);
    }
    // Bốn hàm này so theo khoá collation khi JVM ghi mã vào hll_precision
    let compares = matches!(
        call.function,
        Function::Min | Function::Max | Function::MinBy | Function::MaxBy
    );
    if compares && call.hll_precision != 0 {
        return super::collation_extreme::collated(call);
    }
    if call.interval {
        return interval_sum(call);
    }
    if call.merge {
        if let Some(built) = merging(call)? {
            return Ok(built);
        }
    }
    match (call.function, call.args.as_slice()) {
        (Function::Count, _) => Ok(count(false)),
        (Function::Sum, [arg]) => sum(call, arg.data_type(), false),
        (Function::Avg, [arg]) => sum(call, arg.data_type(), true),
        (Function::Min, [arg]) => extreme(arg.data_type(), false),
        (Function::Max, [arg]) => extreme(arg.data_type(), true),
        (Function::First, [arg]) => pick(arg.data_type(), false, call.ignore_nulls, false),
        (Function::Last, [arg]) => pick(arg.data_type(), true, call.ignore_nulls, false),
        (Function::BitAnd, [arg]) => bits(arg.data_type(), |a, b| a & b),
        (Function::BitOr, [arg]) => bits(arg.data_type(), |a, b| a | b),
        (Function::BitXor, [arg]) => bits(arg.data_type(), |a, b| a ^ b),
        (Function::CentralMoment2, [arg]) => moments(arg.data_type(), 2, false),
        (Function::CentralMoment3, [arg]) => moments(arg.data_type(), 3, false),
        (Function::CentralMoment4, [arg]) => moments(arg.data_type(), 4, false),
        (Function::Covariance, [x, y]) => comoments(&[x.data_type(), y.data_type()], false, false),
        (Function::Correlation, [x, y]) => comoments(&[x.data_type(), y.data_type()], true, false),
        (Function::Regression, [x, y]) => regression(&[x.data_type(), y.data_type()], false),
        (Function::MaxBy, [value, ordering]) => {
            by_extreme(value.data_type(), ordering.data_type(), true)
        }
        (Function::MinBy, [value, ordering]) => {
            by_extreme(value.data_type(), ordering.data_type(), false)
        }
        (function, args) => Err(arguments(function, args.len())),
    }
}

/// Các hàm mà gộp vùng đệm khác gộp dòng. None thì gộp cột đệm như gộp một giá trị.
fn merging(call: &AggregateCall) -> Result<Option<Built>> {
    let types: Vec<&DataType> = call.args.iter().map(|arg| arg.data_type()).collect();
    let built = match (call.function, types.as_slice()) {
        (Function::Count, [DataType::Int64]) => count(true),
        (Function::Sum, [sum @ DataType::Decimal128(_, _), DataType::Boolean]) => {
            decimal_sum(call, sum, false)?
        }
        (Function::Avg, [sum @ DataType::Decimal128(_, _), DataType::Int64]) => {
            decimal_sum(call, sum, true)?
        }
        (Function::Avg, [DataType::Float64, DataType::Int64]) => float_sum(true, true),
        (Function::First, [value, DataType::Boolean]) => {
            pick(value, false, call.ignore_nulls, true)?
        }
        (Function::Last, [value, DataType::Boolean]) => pick(value, true, call.ignore_nulls, true)?,
        (Function::CentralMoment2, [n, _, _]) => moments(n, 2, true)?,
        (Function::CentralMoment3, [n, _, _, _]) => moments(n, 3, true)?,
        (Function::CentralMoment4, [n, _, _, _, _]) => moments(n, 4, true)?,
        (Function::Covariance, types @ [_, _, _, _]) => comoments(types, false, true)?,
        (Function::Correlation, types @ [_, _, _, _, _, _]) => comoments(types, true, true)?,
        (Function::Regression, types @ [_, _, _, _, _, _, _]) => regression(types, true)?,
        (
            Function::Sum
            | Function::Min
            | Function::Max
            | Function::BitAnd
            | Function::BitOr
            | Function::BitXor,
            [_],
        )
        | (Function::MaxBy | Function::MinBy, [_, _]) => return Ok(None),
        (function, types) => return Err(arguments(function, types.len())),
    };
    Ok(Some(built))
}

fn arguments(function: Function, count: usize) -> EngineError {
    EngineError::internal(format!("hàm gộp {function:?} không nhận {count} đối số"))
}

pub(super) fn unsupported(data_type: &DataType) -> EngineError {
    EngineError::internal(format!("hàm gộp không nhận đối số kiểu {data_type}"))
}

fn count(merge: bool) -> Built {
    let buffer = Count {
        counts: Vec::new(),
        merge,
    };
    (Box::new(buffer), vec![DataType::Int64])
}

/// SUM và AVG, hai hàm chỉ khác cột thứ hai và cách cộng số nguyên.
fn sum(call: &AggregateCall, data_type: &DataType, average: bool) -> Result<Built> {
    use DataType::{Decimal128, Float32, Float64, Int16, Int32, Int64, Int8};
    Ok(match data_type {
        Int8 | Int16 | Int32 | Int64 if !average => {
            let ansi = match call.mode {
                proto::EvalMode::Ansi => true,
                proto::EvalMode::Legacy => false,
                mode => {
                    return Err(EngineError::internal(format!(
                        "SUM số nguyên không nhận chế độ {mode:?}"
                    )))
                }
            };
            let buffer = IntegerSum {
                sums: Vec::new(),
                seen: Vec::new(),
                ansi,
                expression_id: call.expression_id,
            };
            (Box::new(buffer), vec![Int64])
        }
        Int8 | Int16 | Int32 | Int64 | Float32 | Float64 => float_sum(average, false),
        &Decimal128(precision, scale) => {
            let precision = precision.saturating_add(10).min(38);
            decimal_sum(call, &Decimal128(precision, scale), average)?
        }
        other => return Err(unsupported(other)),
    })
}

fn float_sum(average: bool, merge: bool) -> Built {
    let buffer = FloatSum {
        sums: Vec::new(),
        counts: Vec::new(),
        average,
        merge,
    };
    let second = average.then_some(DataType::Int64);
    let types = std::iter::once(DataType::Float64).chain(second).collect();
    (Box::new(buffer), types)
}

/// `sum_type` là kiểu của cột tổng trong vùng đệm.
fn decimal_sum(call: &AggregateCall, sum_type: &DataType, average: bool) -> Result<Built> {
    let &DataType::Decimal128(precision, scale) = sum_type else {
        return Err(unsupported(sum_type));
    };
    let second = if average {
        DataType::Int64
    } else {
        DataType::Boolean
    };
    let types = vec![sum_type.clone(), second];
    let state = DecimalState {
        average,
        precision,
        scale,
        merge: call.merge,
        // Partial luôn gửi LEGACY nên chỉ bước trả kết quả mới báo tràn.
        raise: (call.mode == proto::EvalMode::Ansi).then_some(call.expression_id),
    };
    if call.late_overflow {
        let buffer = WideDecimalSum {
            sums: Vec::new(),
            counts: Vec::new(),
            overflowed: Vec::new(),
            state,
        };
        return Ok((Box::new(buffer), types));
    }
    let buffer = DecimalSum {
        sums: Vec::new(),
        valid: Vec::new(),
        counts: Vec::new(),
        // Tới 18 chữ số Spark ghi thẳng số long, không kiểm tra precision.
        limit: if precision > 18 {
            10_u128.pow(precision.into())
        } else {
            u128::MAX
        },
        state,
    };
    Ok((Box::new(buffer), types))
}

/// Chọn bản cài đặt theo kiểu lưu trữ của một kiểu độ rộng cố định.
macro_rules! by_native {
    ($data_type:expr, $build:ident($($arg:expr),*)) => {
        match $data_type {
            // BOOLEAN được tính như số 0 và 1.
            DataType::Boolean | DataType::Int8 => $build::<Int8Type>($($arg),*),
            DataType::Int16 => $build::<Int16Type>($($arg),*),
            DataType::Int32 => $build::<Int32Type>($($arg),*),
            DataType::Int64 => $build::<Int64Type>($($arg),*),
            DataType::Float32 => $build::<Float32Type>($($arg),*),
            DataType::Float64 => $build::<Float64Type>($($arg),*),
            DataType::Decimal128(_, _) => $build::<Decimal128Type>($($arg),*),
            DataType::Date32 => $build::<Date32Type>($($arg),*),
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                $build::<TimestampMicrosecondType>($($arg),*)
            }
            other => return Err(unsupported(other)),
        }
    };
}

fn extreme(data_type: &DataType, is_max: bool) -> Result<Built> {
    if crate::types::is_nested(data_type) {
        let buffer = NestedExtreme::new(data_type, is_max)?;
        return Ok((Box::new(buffer), vec![data_type.clone()]));
    }
    fn boxed<T>(data_type: &DataType, is_max: bool) -> Box<dyn Accumulator>
    where
        T: ArrowPrimitiveType,
        T::Native: SparkOrd,
    {
        Box::new(Extreme::<T> {
            values: Vec::new(),
            seen: Vec::new(),
            data_type: data_type.clone(),
            is_max,
        })
    }
    if data_type == &DataType::Binary {
        let buffer = BytesExtreme {
            best: ByteValues::default(),
            is_max,
        };
        return Ok((Box::new(buffer), vec![DataType::Binary]));
    }
    let buffer = by_native!(data_type, boxed(data_type, is_max));
    Ok((buffer, vec![data_type.clone()]))
}

pub(super) fn slots(data_type: &DataType) -> Result<Box<dyn Slots>> {
    fn boxed<T: ArrowPrimitiveType>(data_type: &DataType) -> Box<dyn Slots> {
        Box::new(Values::<T> {
            values: Vec::new(),
            valid: Vec::new(),
            input: None,
            data_type: data_type.clone(),
        })
    }
    if crate::types::is_nested(data_type) {
        return Ok(Box::new(super::nested_slots::NestedSlots::new(data_type)));
    }
    if data_type == &DataType::Binary {
        return Ok(Box::new(ByteSlots {
            values: ByteValues::default(),
            input: None,
        }));
    }
    Ok(by_native!(data_type, boxed(data_type)))
}

fn pick(data_type: &DataType, last: bool, ignore_nulls: bool, merge: bool) -> Result<Built> {
    let buffer = Pick {
        values: slots(data_type)?,
        set: Vec::new(),
        last,
        ignore_nulls,
        merge,
    };
    Ok((Box::new(buffer), vec![data_type.clone(), DataType::Boolean]))
}

fn by_extreme(value: &DataType, ordering: &DataType, is_max: bool) -> Result<Built> {
    fn boxed<T>(values: Box<dyn Slots>, data_type: &DataType, is_max: bool) -> Box<dyn Accumulator>
    where
        T: ArrowPrimitiveType,
        T::Native: SparkOrd,
    {
        Box::new(ByExtreme::<T> {
            values,
            orderings: Vec::new(),
            seen: Vec::new(),
            data_type: data_type.clone(),
            is_max,
        })
    }
    let values = slots(value)?;
    let types = vec![value.clone(), ordering.clone()];
    if crate::types::is_nested(ordering) {
        let buffer = super::nested_slots::ByNested::new(values, ordering, is_max)?;
        return Ok((Box::new(buffer), types));
    }
    if ordering == &DataType::Binary {
        let buffer = ByBytes {
            values,
            orderings: ByteValues::default(),
            is_max,
        };
        return Ok((Box::new(buffer), types));
    }
    let buffer = by_native!(ordering, boxed(values, ordering, is_max));
    Ok((buffer, types))
}

fn bits(data_type: &DataType, operator: fn(i64, i64) -> i64) -> Result<Built> {
    if !data_type.is_signed_integer() {
        return Err(unsupported(data_type));
    }
    let buffer = Bits {
        values: Vec::new(),
        seen: Vec::new(),
        operator,
        data_type: data_type.clone(),
    };
    Ok((Box::new(buffer), vec![data_type.clone()]))
}

fn moments(data_type: &DataType, order: usize, merge: bool) -> Result<Built> {
    if data_type != &DataType::Float64 {
        return Err(unsupported(data_type));
    }
    let buffer = Moments {
        states: Vec::new(),
        order,
        merge,
    };
    Ok((Box::new(buffer), vec![DataType::Float64; order + 1]))
}

fn comoments(types: &[&DataType], correlation: bool, merge: bool) -> Result<Built> {
    if let Some(other) = types.iter().find(|t| ***t != DataType::Float64) {
        return Err(unsupported(other));
    }
    let buffer = Comoments {
        states: Vec::new(),
        correlation,
        merge,
    };
    let width = if correlation { 6 } else { 4 };
    Ok((Box::new(buffer), vec![DataType::Float64; width]))
}

/// Vùng đệm của `regr_slope` và `regr_intercept`: CovPopulation rồi VariancePop của x.
fn regression(types: &[&DataType], merge: bool) -> Result<Built> {
    if let Some(other) = types.iter().find(|t| ***t != DataType::Float64) {
        return Err(unsupported(other));
    }
    let buffer = Regression {
        covariance: Vec::new(),
        variance: Vec::new(),
        merge,
    };
    Ok((Box::new(buffer), vec![DataType::Float64; 7]))
}

/// Dựng cột đệm từ giá trị thô, `valid` false là null.
fn primitive_column<T: ArrowPrimitiveType>(
    values: Vec<T::Native>,
    valid: Vec<bool>,
    data_type: &DataType,
) -> Result<ArrayRef> {
    let array = PrimitiveArray::<T>::new(values.into(), Some(NullBuffer::from(valid)));
    Ok(if data_type == &DataType::Boolean {
        cast(&array, &DataType::Boolean)?
    } else {
        // Gắn lại kiểu để giữ precision của DECIMAL và múi giờ của TIMESTAMP.
        Arc::new(array.with_data_type(data_type.clone()))
    })
}

/// Đọc đối số theo kiểu lưu trữ `T`, BOOLEAN được đổi sang số.
fn primitive_input<T: ArrowPrimitiveType>(
    arg: &ArrayRef,
    data_type: &DataType,
) -> Result<PrimitiveArray<T>> {
    let converted;
    let arg = if data_type == &DataType::Boolean {
        converted = cast(arg, &T::DATA_TYPE)?;
        &converted
    } else {
        arg
    };
    arg.as_primitive_opt::<T>()
        .cloned()
        .ok_or_else(|| unsupported(arg.data_type()))
}

fn binary_input(arg: &ArrayRef) -> Result<&BinaryArray> {
    arg.as_binary_opt::<i32>()
        .ok_or_else(|| unsupported(arg.data_type()))
}

/// Gọi `apply(nhóm, dòng)` theo thứ tự dòng cho mọi dòng khác null.
#[inline]
pub(super) fn for_each_valid(
    ids: Option<&[usize]>,
    nulls: Option<&NullBuffer>,
    rows: usize,
    mut apply: impl FnMut(usize, usize),
) {
    match (ids, nulls.filter(|nulls| nulls.null_count() > 0)) {
        (None, None) => (0..rows).for_each(|row| apply(0, row)),
        (None, Some(nulls)) => nulls.valid_indices().for_each(|row| apply(0, row)),
        (Some(ids), None) => {
            let groups = ids.iter().enumerate();
            groups.for_each(|(row, &group)| apply(group, row))
        }
        (Some(ids), Some(nulls)) => nulls.valid_indices().for_each(|row| apply(ids[row], row)),
    }
}

fn argument(args: &[ArrayRef]) -> Result<&ArrayRef> {
    args.first()
        .ok_or_else(|| EngineError::internal("hàm gộp thiếu đối số"))
}

fn double_inputs(args: &[ArrayRef]) -> Result<Vec<&Float64Array>> {
    args.iter()
        .map(|arg| {
            arg.as_primitive_opt::<Float64Type>()
                .ok_or_else(|| unsupported(arg.data_type()))
        })
        .collect()
}

/// Một dòng vùng đệm DOUBLE, cột không có nhận 0.
fn double_state<const N: usize>(columns: &[&Float64Array], row: usize) -> [f64; N] {
    std::array::from_fn(|i| columns.get(i).map_or(0.0, |column| column.value(row)))
}

struct Count {
    counts: Vec<i64>,
    merge: bool,
}

impl Accumulator for Count {
    fn resize(&mut self, groups: usize) {
        self.counts.resize(groups, 0);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let counts = &mut self.counts;
        if self.merge {
            let partial = argument(args)?;
            let partial = partial
                .as_primitive_opt::<Int64Type>()
                .ok_or_else(|| unsupported(partial.data_type()))?;
            let data = partial.values();
            for_each_valid(ids, partial.nulls(), rows, |group, row| {
                counts[group] = counts[group].wrapping_add(data[row]);
            });
            return Ok(None);
        }
        // Chỉ đếm dòng mà mọi đối số đều khác null.
        let nulls = args.iter().fold(None, |nulls: Option<NullBuffer>, arg| {
            NullBuffer::union(nulls.as_ref(), arg.logical_nulls().as_ref())
        });
        match ids {
            None => counts[0] += (rows - nulls.map_or(0, |n| n.null_count())) as i64,
            Some(_) => for_each_valid(ids, nulls.as_ref(), rows, |group, _| counts[group] += 1),
        }
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        Ok(vec![Arc::new(Int64Array::from(take(&mut self.counts)))])
    }

    fn size(&self) -> usize {
        self.counts.capacity() * size_of::<i64>()
    }
}

struct IntegerSum {
    sums: Vec<i64>,
    /// False nghĩa là đệm đang null.
    seen: Vec<bool>,
    ansi: bool,
    expression_id: u32,
}

impl Accumulator for IntegerSum {
    fn resize(&mut self, groups: usize) {
        self.sums.resize(groups, 0);
        self.seen.resize(groups, false);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let values = cast(argument(args)?, &DataType::Int64)?;
        let values = values.as_primitive::<Int64Type>();
        let data = values.values();
        let (sums, seen, ansi) = (&mut self.sums, &mut self.seen, self.ansi);
        let mut failed = None;
        for_each_valid(ids, values.nulls(), rows, |group, row| {
            let (sum, overflow) = sums[group].overflowing_add(data[row]);
            if overflow && ansi {
                failed.get_or_insert((row, sums[group], data[row]));
            }
            sums[group] = sum;
            seen[group] = true;
        });
        let literal = |v| proto::Literal {
            value: Some(Value::Integral(v)),
        };
        Ok(failed.map(|(row, sum, value)| RowError {
            row,
            expression_id: self.expression_id,
            operands: vec![literal(sum), literal(value)],
        }))
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let nulls = NullBuffer::from(take(&mut self.seen));
        let sums = Int64Array::new(take(&mut self.sums).into(), Some(nulls));
        Ok(vec![Arc::new(sums)])
    }

    fn size(&self) -> usize {
        self.sums.capacity() * size_of::<i64>() + self.seen.capacity()
    }
}

/// SUM trên FLOAT, DOUBLE và AVG trên mọi kiểu không phải DECIMAL.
struct FloatSum {
    sums: Vec<f64>,
    counts: Vec<i64>,
    average: bool,
    /// Chỉ AVG: đối số thứ hai là số dòng của vùng đệm.
    merge: bool,
}

impl Accumulator for FloatSum {
    fn resize(&mut self, groups: usize) {
        // Bắt đầu từ 0.0 dương nên -0.0 đầu tiên thành 0.0 như Spark.
        self.sums.resize(groups, 0.0);
        self.counts.resize(groups, 0);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let values = cast(argument(args)?, &DataType::Float64)?;
        let values = values.as_primitive::<Float64Type>();
        let data = values.values();
        let (sums, counts) = (&mut self.sums, &mut self.counts);
        if self.merge {
            let partial = args
                .get(1)
                .and_then(|arg| arg.as_primitive_opt::<Int64Type>())
                .ok_or_else(|| EngineError::internal("AVG thiếu cột số dòng"))?;
            let partial = partial.values();
            for_each_valid(ids, values.nulls(), rows, |group, row| {
                sums[group] += data[row];
                counts[group] = counts[group].wrapping_add(partial[row]);
            });
        } else {
            for_each_valid(ids, values.nulls(), rows, |group, row| {
                sums[group] += data[row];
                counts[group] += 1;
            });
        }
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let sums = take(&mut self.sums).into();
        let counts = take(&mut self.counts);
        Ok(if self.average {
            vec![
                Arc::new(Float64Array::new(sums, None)),
                Arc::new(Int64Array::from(counts)),
            ]
        } else {
            let seen: Vec<bool> = counts.iter().map(|&count| count > 0).collect();
            vec![Arc::new(Float64Array::new(sums, Some(seen.into())))]
        })
    }

    fn size(&self) -> usize {
        self.sums.capacity() * size_of::<f64>() + self.counts.capacity() * size_of::<i64>()
    }
}

impl Accumulator for NestedExtreme {
    fn resize(&mut self, groups: usize) {
        self.resize_groups(groups);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        self.accept(argument(args)?, ids, rows)?;
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.take_result()?])
    }

    fn size(&self) -> usize {
        self.memory()
    }
}

/// Phần chung của hai kiểu vùng đệm DECIMAL.
struct DecimalState {
    average: bool,
    precision: u8,
    scale: i8,
    merge: bool,
    /// Mã biểu thức báo lỗi khi nhóm bị tràn lúc trả kết quả.
    raise: Option<u32>,
}

/// Một dòng vào của tổng DECIMAL: giá trị (None là đã tràn) và số dòng nó đại diện.
type DecimalRow = (Option<i128>, i64);

impl DecimalState {
    /// Gọi `apply(nhóm, dòng vào)` theo thứ tự dòng.
    fn for_each(
        &self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
        mut apply: impl FnMut(usize, DecimalRow),
    ) -> Result<()> {
        let values = argument(args)?.as_primitive::<Decimal128Type>();
        let data = values.values();
        if !self.merge {
            for_each_valid(ids, values.nulls(), rows, |group, row| {
                apply(group, (Some(data[row]), 1));
            });
            return Ok(());
        }
        let second = args
            .get(1)
            .ok_or_else(|| EngineError::internal("thiếu cột đệm thứ hai"))?;
        let value = |row: usize| values.is_valid(row).then(|| data[row]);
        if self.average {
            let counts = second
                .as_primitive_opt::<Int64Type>()
                .ok_or_else(|| unsupported(second.data_type()))?;
            for_each_valid(ids, None, rows, |group, row| {
                apply(group, (value(row), counts.value(row)));
            });
        } else {
            let empty = second
                .as_boolean_opt()
                .ok_or_else(|| unsupported(second.data_type()))?;
            for_each_valid(ids, None, rows, |group, row| {
                apply(group, (value(row), i64::from(!empty.value(row))));
            });
        }
        Ok(())
    }

    /// Cột đệm thứ hai: AVG là số dòng, SUM là nhóm chưa có giá trị nào.
    fn second(&self, counts: Vec<i64>) -> ArrayRef {
        if self.average {
            Arc::new(Int64Array::from(counts))
        } else {
            let empty: Vec<bool> = counts.iter().map(|&count| count == 0).collect();
            Arc::new(BooleanArray::from(empty))
        }
    }

    /// Spark tính lại biểu thức với tổng null nên ném đúng lỗi tràn.
    fn error(&self, group: Option<usize>) -> Option<RowError> {
        let operands = if self.average { 2 } else { 1 };
        Some(RowError {
            row: group?,
            expression_id: self.raise?,
            operands: vec![proto::Literal { value: None }; operands],
        })
    }
}

/// SUM và AVG trên DECIMAL.
struct DecimalSum {
    sums: Vec<i128>,
    /// False nghĩa là đã tràn, đệm giữ null từ đó về sau.
    valid: Vec<bool>,
    counts: Vec<i64>,
    /// Trị tuyệt đối của tổng phải nhỏ hơn giới hạn này.
    limit: u128,
    state: DecimalState,
}

impl Accumulator for DecimalSum {
    fn resize(&mut self, groups: usize) {
        self.sums.resize(groups, 0);
        self.valid.resize(groups, true);
        self.counts.resize(groups, 0);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let limit = self.limit;
        let average = self.state.average;
        let (sums, valid, counts) = (&mut self.sums, &mut self.valid, &mut self.counts);
        self.state
            .for_each(args, ids, rows, |group, (value, count)| {
                counts[group] = counts[group].wrapping_add(count);
                if !valid[group] {
                    return;
                }
                let Some(value) = value else {
                    // Đệm SUM rỗng không tính là tràn.
                    valid[group] = !(average || count > 0);
                    return;
                };
                // Tổng hai số 38 chữ số có thể vượt cả i128.
                let sum = sums[group].checked_add(value);
                match sum.filter(|sum| sum.unsigned_abs() < limit) {
                    Some(sum) => sums[group] = sum,
                    None => valid[group] = false,
                }
            })?;
        Ok(None)
    }

    fn failure(&self) -> Option<RowError> {
        let group = self
            .valid
            .iter()
            .zip(&self.counts)
            .position(|(&valid, &count)| !valid && count > 0);
        self.state.error(group)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let nulls = NullBuffer::from(take(&mut self.valid));
        let sums = Decimal128Array::new(take(&mut self.sums).into(), Some(nulls))
            .with_precision_and_scale(self.state.precision, self.state.scale)?;
        let counts = take(&mut self.counts);
        Ok(vec![Arc::new(sums), self.state.second(counts)])
    }

    fn size(&self) -> usize {
        self.sums.capacity() * size_of::<i128>()
            + self.valid.capacity()
            + self.counts.capacity() * size_of::<i64>()
    }
}

/// SUM và AVG trên DECIMAL khi Spark giữ tổng trong biến, tổng trung gian vượt 38 chữ số được.
struct WideDecimalSum {
    sums: Vec<i256>,
    counts: Vec<i64>,
    /// Vùng đệm đưa vào đã tràn từ bước trước.
    overflowed: Vec<bool>,
    state: DecimalState,
}

/// Tổng nằm trong precision thì trả về dạng i128.
fn narrowed(sum: i256, precision: u8) -> Option<i128> {
    let limit = 10_u128.pow(precision.into());
    sum.to_i128().filter(|sum| sum.unsigned_abs() < limit)
}

impl Accumulator for WideDecimalSum {
    fn resize(&mut self, groups: usize) {
        self.sums.resize(groups, i256::ZERO);
        self.counts.resize(groups, 0);
        self.overflowed.resize(groups, false);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let average = self.state.average;
        let (sums, counts) = (&mut self.sums, &mut self.counts);
        let overflowed = &mut self.overflowed;
        self.state
            .for_each(args, ids, rows, |group, (value, count)| {
                counts[group] = counts[group].wrapping_add(count);
                match value {
                    // Cần hơn 10 mũ 38 dòng mới tràn 256 bit.
                    Some(value) => {
                        sums[group] = sums[group].wrapping_add(i256::from_i128(value));
                    }
                    None => overflowed[group] |= average || count > 0,
                }
            })?;
        Ok(None)
    }

    fn failure(&self) -> Option<RowError> {
        let precision = self.state.precision;
        let group = (0..self.sums.len()).find(|&i| {
            self.counts[i] > 0
                && (self.overflowed[i] || narrowed(self.sums[i], precision).is_none())
        });
        self.state.error(group)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let precision = self.state.precision;
        let sums: Decimal128Array = take(&mut self.sums)
            .into_iter()
            .zip(take(&mut self.overflowed))
            .map(|(sum, overflowed)| narrowed(sum, precision).filter(|_| !overflowed))
            .collect();
        let sums = sums.with_precision_and_scale(precision, self.state.scale)?;
        let counts = take(&mut self.counts);
        Ok(vec![Arc::new(sums), self.state.second(counts)])
    }

    fn size(&self) -> usize {
        self.sums.capacity() * size_of::<i256>()
            + self.counts.capacity() * size_of::<i64>()
            + self.overflowed.capacity()
    }
}

/// Thứ tự của Spark: NaN lớn hơn mọi số, -0.0 bằng 0.0.
trait SparkOrd: Copy {
    fn greater(self, other: Self) -> bool;
}

macro_rules! integer_ord {
    ($($t:ty),+) => {
        $(impl SparkOrd for $t {
            #[inline]
            fn greater(self, other: Self) -> bool {
                self > other
            }
        })+
    };
}
integer_ord!(i8, i16, i32, i64, i128);

macro_rules! float_ord {
    ($($t:ty),+) => {
        $(impl SparkOrd for $t {
            #[inline]
            fn greater(self, other: Self) -> bool {
                self > other || (self.is_nan() && !other.is_nan())
            }
        })+
    };
}
float_ord!(f32, f64);

/// MIN và MAX. Bằng nhau thì giữ giá trị cũ.
struct Extreme<T: ArrowPrimitiveType> {
    values: Vec<T::Native>,
    seen: Vec<bool>,
    /// Kiểu của cột đệm.
    data_type: DataType,
    is_max: bool,
}

impl<T> Accumulator for Extreme<T>
where
    T: ArrowPrimitiveType,
    T::Native: SparkOrd,
{
    fn resize(&mut self, groups: usize) {
        self.values.resize(groups, T::Native::default());
        self.seen.resize(groups, false);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let values = primitive_input::<T>(argument(args)?, &self.data_type)?;
        let data = values.values();
        let (best, seen, is_max) = (&mut self.values, &mut self.seen, self.is_max);
        for_each_valid(ids, values.nulls(), rows, |group, row| {
            let value = data[row];
            let better = if is_max {
                value.greater(best[group])
            } else {
                best[group].greater(value)
            };
            if better || !seen[group] {
                best[group] = value;
                seen[group] = true;
            }
        });
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let (values, seen) = (take(&mut self.values), take(&mut self.seen));
        Ok(vec![primitive_column::<T>(values, seen, &self.data_type)?])
    }

    fn size(&self) -> usize {
        self.values.capacity() * size_of::<T::Native>() + self.seen.capacity()
    }
}

/// Một chuỗi byte của mỗi nhóm, None là null hoặc chưa có.
#[derive(Default)]
struct ByteValues {
    values: Vec<Option<Vec<u8>>>,
    /// Tổng dung lượng đã cấp cho các chuỗi.
    heap: usize,
}

impl ByteValues {
    fn resize(&mut self, groups: usize) {
        self.values.resize_with(groups, || None);
    }

    fn get(&self, group: usize) -> Option<&[u8]> {
        self.values[group].as_deref()
    }

    /// Thay giá trị của nhóm, dùng lại vùng nhớ cũ khi nó không quá lớn.
    fn set(&mut self, group: usize, value: Option<&[u8]>) {
        let slot = &mut self.values[group];
        let old = slot.as_ref().map_or(0, Vec::capacity);
        match value {
            Some(value) => {
                let buffer = slot.get_or_insert_with(Vec::new);
                buffer.clear();
                buffer.extend_from_slice(value);
                // Chuỗi ngắn thay chuỗi dài thì trả bớt để bộ nhớ không phình.
                if buffer.capacity() > value.len().saturating_mul(2).saturating_add(32) {
                    buffer.shrink_to(value.len());
                }
            }
            None => *slot = None,
        }
        let new = slot.as_ref().map_or(0, Vec::capacity);
        self.heap = self.heap.saturating_sub(old).saturating_add(new);
    }

    fn finish(&mut self) -> Result<ArrayRef> {
        let values = take(&mut self.values);
        self.heap = 0;
        let total: usize = values.iter().flatten().map(Vec::len).sum();
        // Builder của Arrow panic khi offset tràn nên phải kiểm tra trước.
        if total > i32::MAX as usize {
            return Err(EngineError::internal(
                "vùng đệm chuỗi của hàm gộp vượt 2 GB",
            ));
        }
        let mut builder = BinaryBuilder::with_capacity(values.len(), total);
        for value in values {
            match value {
                Some(value) => builder.append_value(&value),
                None => builder.append_null(),
            }
        }
        Ok(Arc::new(builder.finish()))
    }

    fn size(&self) -> usize {
        self.values.capacity() * size_of::<Option<Vec<u8>>>() + self.heap
    }
}

/// MIN và MAX trên chuỗi, so theo byte không dấu.
struct BytesExtreme {
    best: ByteValues,
    is_max: bool,
}

impl Accumulator for BytesExtreme {
    fn resize(&mut self, groups: usize) {
        self.best.resize(groups);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let values = binary_input(argument(args)?)?;
        let (best, is_max) = (&mut self.best, self.is_max);
        for_each_valid(ids, values.nulls(), rows, |group, row| {
            let value = values.value(row);
            let better = best
                .get(group)
                .is_none_or(|old| if is_max { value > old } else { value < old });
            if better {
                best.set(group, Some(value));
            }
        });
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.best.finish()?])
    }

    fn size(&self) -> usize {
        self.best.size()
    }
}

/// Một giá trị của mỗi nhóm, chép nguyên từng bit từ dòng được chọn.
pub(super) trait Slots: Send {
    fn resize(&mut self, groups: usize);
    /// Nhận cột của batch hiện tại trước khi gọi `store`.
    fn load(&mut self, input: &ArrayRef) -> Result<()>;
    /// Chép giá trị, kể cả null, ở dòng `row` vào nhóm.
    fn store(&mut self, group: usize, row: usize);
    fn finish(&mut self) -> Result<ArrayRef>;
    fn size(&self) -> usize;
}

struct Values<T: ArrowPrimitiveType> {
    values: Vec<T::Native>,
    valid: Vec<bool>,
    input: Option<PrimitiveArray<T>>,
    data_type: DataType,
}

impl<T: ArrowPrimitiveType> Slots for Values<T> {
    fn resize(&mut self, groups: usize) {
        self.values.resize(groups, T::Native::default());
        self.valid.resize(groups, false);
    }

    fn load(&mut self, input: &ArrayRef) -> Result<()> {
        self.input = Some(primitive_input::<T>(input, &self.data_type)?);
        Ok(())
    }

    #[inline]
    fn store(&mut self, group: usize, row: usize) {
        if let Some(input) = &self.input {
            self.values[group] = input.value(row);
            self.valid[group] = input.is_valid(row);
        }
    }

    fn finish(&mut self) -> Result<ArrayRef> {
        self.input = None;
        let (values, valid) = (take(&mut self.values), take(&mut self.valid));
        primitive_column::<T>(values, valid, &self.data_type)
    }

    fn size(&self) -> usize {
        self.values.capacity() * size_of::<T::Native>() + self.valid.capacity()
    }
}

struct ByteSlots {
    values: ByteValues,
    input: Option<BinaryArray>,
}

impl Slots for ByteSlots {
    fn resize(&mut self, groups: usize) {
        self.values.resize(groups);
    }

    fn load(&mut self, input: &ArrayRef) -> Result<()> {
        self.input = Some(binary_input(input)?.clone());
        Ok(())
    }

    fn store(&mut self, group: usize, row: usize) {
        if let Some(input) = &self.input {
            let value = input.is_valid(row).then(|| input.value(row));
            self.values.set(group, value);
        }
    }

    fn finish(&mut self) -> Result<ArrayRef> {
        self.input = None;
        self.values.finish()
    }

    fn size(&self) -> usize {
        self.values.size()
    }
}

/// FIRST và LAST.
struct Pick {
    values: Box<dyn Slots>,
    /// Cột valueSet của Spark.
    set: Vec<bool>,
    last: bool,
    ignore_nulls: bool,
    merge: bool,
}

impl Accumulator for Pick {
    fn resize(&mut self, groups: usize) {
        self.values.resize(groups);
        self.set.resize(groups, false);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let arg = argument(args)?;
        self.values.load(arg)?;
        let (values, set, last) = (&mut self.values, &mut self.set, self.last);
        if self.merge {
            let flags = args
                .get(1)
                .and_then(|flags| flags.as_boolean_opt())
                .ok_or_else(|| EngineError::internal("thiếu cột valueSet"))?;
            for_each_valid(ids, None, rows, |group, row| {
                let flag = flags.is_valid(row) && flags.value(row);
                // FIRST giữ bên trái nếu đã có, LAST lấy bên phải nếu nó có giá trị.
                if (last && flag) || (!last && !set[group]) {
                    values.store(group, row);
                    set[group] = flag;
                }
            });
            return Ok(None);
        }
        let nulls = if self.ignore_nulls {
            arg.logical_nulls()
        } else {
            None
        };
        for_each_valid(ids, nulls.as_ref(), rows, |group, row| {
            if last || !set[group] {
                values.store(group, row);
                set[group] = true;
            }
        });
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let set = BooleanArray::from(take(&mut self.set));
        Ok(vec![self.values.finish()?, Arc::new(set)])
    }

    fn size(&self) -> usize {
        self.values.size() + self.set.capacity()
    }
}

/// MAX_BY và MIN_BY. Thứ tự bằng nhau thì lấy giá trị của dòng sau.
struct ByExtreme<T: ArrowPrimitiveType> {
    values: Box<dyn Slots>,
    orderings: Vec<T::Native>,
    seen: Vec<bool>,
    /// Kiểu của cột thứ tự.
    data_type: DataType,
    is_max: bool,
}

impl<T> Accumulator for ByExtreme<T>
where
    T: ArrowPrimitiveType,
    T::Native: SparkOrd,
{
    fn resize(&mut self, groups: usize) {
        self.values.resize(groups);
        self.orderings.resize(groups, T::Native::default());
        self.seen.resize(groups, false);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let [value, ordering] = args else {
            return Err(EngineError::internal("MAX_BY và MIN_BY cần hai đối số"));
        };
        self.values.load(value)?;
        let ordering = primitive_input::<T>(ordering, &self.data_type)?;
        let data = ordering.values();
        let (values, best, seen, is_max) = (
            &mut self.values,
            &mut self.orderings,
            &mut self.seen,
            self.is_max,
        );
        // Dòng có thứ tự null không đổi gì.
        for_each_valid(ids, ordering.nulls(), rows, |group, row| {
            let (old, new) = (best[group], data[row]);
            let (old_wins, new_wins) = if is_max {
                (old.greater(new), new.greater(old))
            } else {
                (new.greater(old), old.greater(new))
            };
            if !seen[group] || !old_wins {
                values.store(group, row);
            }
            if !seen[group] || new_wins {
                best[group] = new;
                seen[group] = true;
            }
        });
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let (orderings, seen) = (take(&mut self.orderings), take(&mut self.seen));
        Ok(vec![
            self.values.finish()?,
            primitive_column::<T>(orderings, seen, &self.data_type)?,
        ])
    }

    fn size(&self) -> usize {
        self.values.size()
            + self.orderings.capacity() * size_of::<T::Native>()
            + self.seen.capacity()
    }
}

/// MAX_BY và MIN_BY khi thứ tự là chuỗi.
struct ByBytes {
    values: Box<dyn Slots>,
    orderings: ByteValues,
    is_max: bool,
}

impl Accumulator for ByBytes {
    fn resize(&mut self, groups: usize) {
        self.values.resize(groups);
        self.orderings.resize(groups);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let [value, ordering] = args else {
            return Err(EngineError::internal("MAX_BY và MIN_BY cần hai đối số"));
        };
        self.values.load(value)?;
        let ordering = binary_input(ordering)?;
        let (values, best, is_max) = (&mut self.values, &mut self.orderings, self.is_max);
        for_each_valid(ids, ordering.nulls(), rows, |group, row| {
            let new = ordering.value(row);
            let (old_wins, new_wins) = match best.get(group) {
                Some(old) if is_max => (old > new, new > old),
                Some(old) => (old < new, new < old),
                None => (false, true),
            };
            if !old_wins {
                values.store(group, row);
            }
            if new_wins {
                best.set(group, Some(new));
            }
        });
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.values.finish()?, self.orderings.finish()?])
    }

    fn size(&self) -> usize {
        self.values.size() + self.orderings.size()
    }
}

/// BIT_AND, BIT_OR và BIT_XOR, tính trên i64 đã mở rộng dấu.
struct Bits {
    values: Vec<i64>,
    seen: Vec<bool>,
    operator: fn(i64, i64) -> i64,
    data_type: DataType,
}

impl Accumulator for Bits {
    fn resize(&mut self, groups: usize) {
        self.values.resize(groups, 0);
        self.seen.resize(groups, false);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let values = cast(argument(args)?, &DataType::Int64)?;
        let values = values.as_primitive::<Int64Type>();
        let data = values.values();
        let (result, seen, operator) = (&mut self.values, &mut self.seen, self.operator);
        for_each_valid(ids, values.nulls(), rows, |group, row| {
            result[group] = if seen[group] {
                operator(result[group], data[row])
            } else {
                data[row]
            };
            seen[group] = true;
        });
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let nulls = NullBuffer::from(take(&mut self.seen));
        let values = Int64Array::new(take(&mut self.values).into(), Some(nulls));
        Ok(vec![cast(&values, &self.data_type)?])
    }

    fn size(&self) -> usize {
        self.values.capacity() * size_of::<i64>() + self.seen.capacity()
    }
}

/// Lấy các cột đệm DOUBLE đầu tiên từ trạng thái của mọi nhóm.
fn double_columns<const N: usize>(states: &[[f64; N]], width: usize) -> Vec<ArrayRef> {
    (0..width.min(N))
        .map(|i| {
            let column = Float64Array::from_iter_values(states.iter().map(|state| state[i]));
            Arc::new(column) as ArrayRef
        })
        .collect()
}

/// Phương sai, độ lệch chuẩn, skewness và kurtosis.
struct Moments {
    /// n, avg, m2, m3, m4.
    states: Vec<[f64; 5]>,
    order: usize,
    merge: bool,
}

/// Cộng một giá trị, đúng thứ tự phép toán của Spark để khớp từng bit.
pub(crate) fn add_moment([n, avg, m2, m3, m4]: [f64; 5], x: f64, order: usize) -> [f64; 5] {
    let new_n = n + 1.0;
    let delta = x - avg;
    let delta_n = delta / new_n;
    let new_avg = avg + delta_n;
    let new_m2 = m2 + delta * (delta - delta_n);
    let delta2 = delta * delta;
    let delta_n2 = delta_n * delta_n;
    let new_m3 = if order >= 3 {
        m3 - 3.0 * delta_n * new_m2 + delta * (delta2 - delta_n2)
    } else {
        0.0
    };
    let new_m4 = if order >= 4 {
        m4 - 4.0 * delta_n * new_m3 - 6.0 * delta_n2 * new_m2
            + delta * (delta * delta2 - delta_n * delta_n2)
    } else {
        0.0
    };
    [new_n, new_avg, new_m2, new_m3, new_m4]
}

/// Gộp hai vùng đệm, đúng thứ tự phép toán của `CentralMomentAgg.mergeExpressions`.
fn merge_moments(left: [f64; 5], right: [f64; 5], order: usize) -> [f64; 5] {
    let [n1, avg1, m2_1, m3_1, m4_1] = left;
    let [n2, avg2, m2_2, m3_2, m4_2] = right;
    let new_n = n1 + n2;
    let (empty1, empty2) = (n1 == 0.0, n2 == 0.0);
    let delta = if empty1 || empty2 { 0.0 } else { avg2 - avg1 };
    let delta_n = if new_n == 0.0 { 0.0 } else { delta / new_n };
    let new_avg = if empty1 {
        avg2
    } else if empty2 {
        avg1
    } else {
        avg1 + delta_n * n2
    };
    let new_m2 = m2_1 + m2_2 + delta * delta_n * n1 * n2;
    let new_m3 = if order >= 3 {
        m3_1 + m3_2
            + delta_n * delta_n * delta * n1 * n2 * (n1 - n2)
            + 3.0 * delta_n * (n1 * m2_2 - n2 * m2_1)
    } else {
        0.0
    };
    let new_m4 = if order >= 4 {
        m4_1 + m4_2
            + delta_n * delta_n * delta_n * delta * n1 * n2 * (n1 * n1 - n1 * n2 + n2 * n2)
            + 6.0 * delta_n * delta_n * (n1 * n1 * m2_2 + n2 * n2 * m2_1)
            + 4.0 * delta_n * (n1 * m3_2 - n2 * m3_1)
    } else {
        0.0
    };
    [new_n, new_avg, new_m2, new_m3, new_m4]
}

impl Accumulator for Moments {
    fn resize(&mut self, groups: usize) {
        self.states.resize(groups, [0.0; 5]);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let columns = double_inputs(args)?;
        let first = columns
            .first()
            .ok_or_else(|| EngineError::internal("hàm gộp thiếu đối số"))?;
        let (states, order) = (&mut self.states, self.order);
        if self.merge {
            for_each_valid(ids, first.nulls(), rows, |group, row| {
                let right = double_state(&columns, row);
                states[group] = merge_moments(states[group], right, order);
            });
        } else {
            let data = first.values();
            for_each_valid(ids, first.nulls(), rows, |group, row| {
                states[group] = add_moment(states[group], data[row], order);
            });
        }
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        Ok(double_columns(&take(&mut self.states), self.order + 1))
    }

    fn size(&self) -> usize {
        self.states.capacity() * size_of::<[f64; 5]>()
    }
}

/// Hiệp phương sai và tương quan Pearson.
struct Comoments {
    /// n, xAvg, yAvg, ck, xMk, yMk.
    states: Vec<[f64; 6]>,
    correlation: bool,
    merge: bool,
}

/// Cộng một cặp giá trị, đúng thứ tự phép toán của Spark để khớp từng bit.
pub(crate) fn add_comoment(
    [n, x_avg, y_avg, ck, x_mk, y_mk]: [f64; 6],
    x: f64,
    y: f64,
) -> [f64; 6] {
    let new_n = n + 1.0;
    let dx = x - x_avg;
    let dx_n = dx / new_n;
    let dy = y - y_avg;
    let dy_n = dy / new_n;
    let new_x_avg = x_avg + dx_n;
    let new_y_avg = y_avg + dy_n;
    [
        new_n,
        new_x_avg,
        new_y_avg,
        ck + dx * (y - new_y_avg),
        x_mk + dx * (x - new_x_avg),
        y_mk + dy * (y - new_y_avg),
    ]
}

/// Gộp hai vùng đệm theo `mergeExpressions` của `Covariance` và `PearsonCorrelation`.
fn merge_comoments(left: [f64; 6], right: [f64; 6]) -> [f64; 6] {
    let [n1, x1, y1, ck1, x_mk1, y_mk1] = left;
    let [n2, x2, y2, ck2, x_mk2, y_mk2] = right;
    let new_n = n1 + n2;
    let (empty1, empty2) = (n1 == 0.0, n2 == 0.0);
    let either = empty1 || empty2;
    let dx = if either { 0.0 } else { x2 - x1 };
    let dy = if either { 0.0 } else { y2 - y1 };
    let dx_n = if new_n == 0.0 { 0.0 } else { dx / new_n };
    let dy_n = if new_n == 0.0 { 0.0 } else { dy / new_n };
    let average = |a: f64, b: f64, step: f64| {
        if empty1 {
            b
        } else if empty2 {
            a
        } else {
            a + step * n2
        }
    };
    [
        new_n,
        average(x1, x2, dx_n),
        average(y1, y2, dy_n),
        ck1 + ck2 + dx * dy_n * n1 * n2,
        x_mk1 + x_mk2 + dx * dx_n * n1 * n2,
        y_mk1 + y_mk2 + dy * dy_n * n1 * n2,
    ]
}

impl Accumulator for Comoments {
    fn resize(&mut self, groups: usize) {
        self.states.resize(groups, [0.0; 6]);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let columns = double_inputs(args)?;
        let [x, y, ..] = columns.as_slice() else {
            return Err(EngineError::internal("hàm tương quan cần hai đối số"));
        };
        let states = &mut self.states;
        if self.merge {
            for_each_valid(ids, x.nulls(), rows, |group, row| {
                let right = double_state(&columns, row);
                states[group] = merge_comoments(states[group], right);
            });
        } else {
            let (x_data, y_data) = (x.values(), y.values());
            let nulls = NullBuffer::union(x.nulls(), y.nulls());
            for_each_valid(ids, nulls.as_ref(), rows, |group, row| {
                states[group] = add_comoment(states[group], x_data[row], y_data[row]);
            });
        }
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let width = if self.correlation { 6 } else { 4 };
        Ok(double_columns(&take(&mut self.states), width))
    }

    fn size(&self) -> usize {
        self.states.capacity() * size_of::<[f64; 6]>()
    }
}

/// `RegrSlope` và `RegrIntercept`: cả hai phần chỉ tính dòng có đủ x và y.
struct Regression {
    /// n, xAvg, yAvg, ck. Hai phần tử cuối không trả ra.
    covariance: Vec<[f64; 6]>,
    /// n, avg, m2 của x.
    variance: Vec<[f64; 5]>,
    merge: bool,
}

impl Accumulator for Regression {
    fn resize(&mut self, groups: usize) {
        self.covariance.resize(groups, [0.0; 6]);
        self.variance.resize(groups, [0.0; 5]);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let columns = double_inputs(args)?;
        let (covariance, variance) = (&mut self.covariance, &mut self.variance);
        if self.merge {
            let (Some(left), Some(right)) = (columns.get(..4), columns.get(4..7)) else {
                return Err(EngineError::internal("hàm hồi quy cần bảy cột đệm"));
            };
            for_each_valid(ids, None, rows, |group, row| {
                covariance[group] = merge_comoments(covariance[group], double_state(left, row));
                variance[group] = merge_moments(variance[group], double_state(right, row), 2);
            });
        } else {
            let [x, y] = columns.as_slice() else {
                return Err(EngineError::internal("hàm hồi quy cần hai đối số"));
            };
            let (x_data, y_data) = (x.values(), y.values());
            let nulls = NullBuffer::union(x.nulls(), y.nulls());
            for_each_valid(ids, nulls.as_ref(), rows, |group, row| {
                covariance[group] = add_comoment(covariance[group], x_data[row], y_data[row]);
                variance[group] = add_moment(variance[group], x_data[row], 2);
            });
        }
        Ok(None)
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let mut columns = double_columns(&take(&mut self.covariance), 4);
        columns.extend(double_columns(&take(&mut self.variance), 3));
        Ok(columns)
    }

    fn size(&self) -> usize {
        self.covariance.capacity() * size_of::<[f64; 6]>()
            + self.variance.capacity() * size_of::<[f64; 5]>()
    }
}

fn interval_sum(call: &AggregateCall) -> Result<Built> {
    let average = call.function == Function::Avg;
    let Some(arg) = call.args.first() else {
        return Err(arguments(call.function, 0));
    };
    let data_type = arg.data_type().clone();
    let buffer = IntervalSum {
        sums: Vec::new(),
        counts: Vec::new(),
        average,
        merge: call.merge,
        narrow: data_type == DataType::Int32,
        expression_id: call.expression_id,
    };
    let second = average.then_some(DataType::Int64);
    let types = std::iter::once(data_type).chain(second).collect();
    Ok((Box::new(buffer), types))
}

/// SUM và AVG trên INTERVAL: tổng giữ kiểu đối số, tràn luôn báo lỗi.
struct IntervalSum {
    sums: Vec<i64>,
    counts: Vec<i64>,
    average: bool,
    merge: bool,
    /// INTERVAL năm tháng nên tổng phải nằm trong i32.
    narrow: bool,
    expression_id: u32,
}

impl Accumulator for IntervalSum {
    fn resize(&mut self, groups: usize) {
        self.sums.resize(groups, 0);
        self.counts.resize(groups, 0);
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let values = cast(argument(args)?, &DataType::Int64)?;
        let values = values.as_primitive::<Int64Type>();
        let data = values.values();
        let partial = if self.merge && self.average {
            let counts = args.get(1).and_then(|a| a.as_primitive_opt::<Int64Type>());
            Some(counts.ok_or_else(|| EngineError::internal("AVG thiếu cột số dòng"))?)
        } else {
            None
        };
        let (sums, counts, narrow) = (&mut self.sums, &mut self.counts, self.narrow);
        let mut failed = None;
        for_each_valid(ids, values.nulls(), rows, |group, row| {
            let sum = sums[group]
                .checked_add(data[row])
                .filter(|&sum| !narrow || i32::try_from(sum).is_ok());
            match sum {
                Some(sum) => sums[group] = sum,
                None => {
                    failed.get_or_insert((row, sums[group], data[row]));
                }
            }
            counts[group] += partial.map_or(1, |partial| partial.value(row));
        });
        let literal = |v| proto::Literal {
            value: Some(Value::Integral(v)),
        };
        Ok(failed.map(|(row, sum, value)| RowError {
            row,
            expression_id: self.expression_id,
            operands: vec![literal(sum), literal(value)],
        }))
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        let counts = take(&mut self.counts);
        let seen = || counts.iter().map(|&count| count > 0).collect::<Vec<_>>();
        let nulls = (!self.average).then(|| NullBuffer::from(seen()));
        let sums = Int64Array::new(take(&mut self.sums).into(), nulls);
        let sums: ArrayRef = if self.narrow {
            cast(&sums, &DataType::Int32)?
        } else {
            Arc::new(sums)
        };
        Ok(if self.average {
            vec![sums, Arc::new(Int64Array::from(counts))]
        } else {
            vec![sums]
        })
    }

    fn size(&self) -> usize {
        (self.sums.capacity() + self.counts.capacity()) * size_of::<i64>()
    }
}
