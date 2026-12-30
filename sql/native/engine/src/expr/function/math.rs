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

//! Hàm số: làm tròn, `sqrt`, `signum`, `greatest`, `least`, NaN và phép trên bit.

use std::fmt::Write as _;
use std::ops::{BitAnd, BitOr, BitXor, Not};
use std::str::FromStr;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayAccessor, ArrayRef, AsArray, BooleanArray, PrimitiveArray, RecordBatch,
};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::compute::kernels::zip::zip;
use arrow::compute::{binary, interleave};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type,
    Int32Type, Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::decimal_cast::java_digits;
use crate::expr::{evaluate_where, ExprRef, SparkExpr};
use crate::proto::literal::Value;
use crate::proto::scalar_function::Function;
use crate::proto::{self, EvalMode};

/// Scale âm nhất được nhận, xa hơn mọi giá trị của các kiểu số nguyên và số thực.
const MIN_SCALE: i32 = -400;
/// Quá mức này `Double.toString` của số rất nhỏ có thể khác chữ số ngắn nhất.
const MAX_FLOAT_SCALE: i32 = 300;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    if !matches!(call.mode, EvalMode::Legacy | EvalMode::Ansi) {
        return Err(call.unsupported());
    }
    match call.function {
        Function::Round
        | Function::Bround
        | Function::RoundCeil
        | Function::RoundFloor
        | Function::TruncateNumber => round(call),
        Function::Ceil | Function::Floor => ceil_floor(call),
        Function::Sqrt | Function::Signum => double_unary(call),
        Function::Greatest | Function::Least => extremum(call),
        Function::IsNan => is_nan(call),
        Function::Nanvl => nanvl(call),
        Function::BitAnd | Function::BitOr | Function::BitXor | Function::BitNot => bitwise(call),
        Function::ShiftLeft | Function::ShiftRight | Function::ShiftRightUnsigned => shift(call),
        _ => Err(call.unsupported()),
    }
}

#[derive(Debug, Clone, Copy)]
enum Rounding {
    HalfUp,
    HalfEven,
    Ceiling,
    Floor,
    /// Bỏ phần dư, về phía 0.
    Down,
}

#[derive(Debug, Clone, Copy)]
enum MathKernel {
    /// Bỏ `drop` chữ số rồi thêm `zeros` số 0.
    Decimal {
        drop: u32,
        zeros: u32,
        precision: u8,
        scale: i8,
        rounding: Rounding,
    },
    /// Làm tròn tới `10^digits`.
    Integer {
        digits: u32,
        rounding: Rounding,
        ansi: bool,
    },
    Float {
        scale: i32,
        rounding: Rounding,
    },
    CeilFloorDouble {
        ceil: bool,
        ansi: bool,
    },
    /// `ceil` và `floor` của BIGINT.
    Identity,
    Sqrt,
    Signum,
    /// signum của INTERVAL.
    IntervalSignum,
    Bits(Function),
}

/// Thương của `value` chia `10^drop`, làm tròn theo `rounding`.
fn round_drop(value: i128, drop: u32, rounding: Rounding) -> i128 {
    // Từ 39 chữ số trở lên thì mọi giá trị của Spark đều dưới nửa đơn vị.
    let power = 10i128.checked_pow(drop);
    let (quotient, remainder) = match power {
        Some(power) => (value / power, value % power),
        None => (0, value),
    };
    let rest = remainder.unsigned_abs();
    let away = match rounding {
        Rounding::HalfUp => power.is_some_and(|p| rest >= p.unsigned_abs() - rest),
        Rounding::HalfEven => power.is_some_and(|p| {
            let other = p.unsigned_abs() - rest;
            rest > other || (rest == other && quotient % 2 != 0)
        }),
        Rounding::Ceiling => remainder > 0,
        Rounding::Floor => remainder < 0,
        Rounding::Down => false,
    };
    if away {
        quotient + remainder.signum()
    } else {
        quotient
    }
}

/// `quotient * 10^zeros`, `None` khi vượt i128.
fn append_zeros(quotient: i128, zeros: u32) -> Option<i128> {
    if quotient == 0 {
        return Some(0);
    }
    10i128.checked_pow(zeros)?.checked_mul(quotient)
}

/// ROUND của số nguyên. LEGACY giữ các bit thấp, ANSI trả `None` khi ra ngoài `min..=max`.
fn round_integer(
    value: i128,
    digits: u32,
    rounding: Rounding,
    ansi: bool,
    (min, max): (i128, i128),
) -> Option<i128> {
    let quotient = round_drop(value, digits, rounding);
    if ansi {
        append_zeros(quotient, digits).filter(|v| (min..=max).contains(v))
    } else {
        Some(quotient.wrapping_mul(10i128.wrapping_pow(digits)))
    }
}

/// Giống `BigDecimal(Double.toString(x)).setScale(scale, mode)` rồi đổi lại kiểu cũ.
fn round_float<F>(value: F, scale: i32, rounding: Rounding, text: &mut String) -> F
where
    F: Copy + Default + Into<f64> + FromStr,
{
    let wide: f64 = value.into();
    if !wide.is_finite() {
        return value;
    }
    // BigDecimal không có số 0 âm.
    if wide == 0.0 {
        return F::default();
    }
    if scale >= 0 && wide.fract() == 0.0 {
        return value;
    }
    let Some((digits, places)) = java_digits(wide) else {
        return value;
    };
    if scale >= places {
        return value;
    }
    let quotient = round_drop(digits, places.abs_diff(scale), rounding);
    if quotient == 0 {
        return F::default();
    }
    text.clear();
    // Ghi vào String không thể lỗi, chuỗi số dạng này luôn đọc lại được.
    let _ = write!(text, "{quotient}e{}", -scale);
    text.parse().unwrap_or(value)
}

fn round_floats<T>(input: &ArrayRef, scale: i32, rounding: Rounding) -> PrimitiveArray<T>
where
    T: ArrowPrimitiveType,
    T::Native: Into<f64> + FromStr,
{
    let array = input.as_primitive::<T>();
    let mut text = String::new();
    let values: Vec<T::Native> = array
        .values()
        .iter()
        .map(|&v| round_float(v, scale, rounding, &mut text))
        .collect();
    PrimitiveArray::new(values.into(), array.nulls().cloned())
}

/// Áp `f` cho từng dòng, `None` ở dòng khác null là lỗi của Spark.
fn try_map<I, O>(
    array: &ArrayRef,
    nulls: Option<&NullBuffer>,
    mut f: impl FnMut(I::Native) -> Option<O::Native>,
) -> std::result::Result<PrimitiveArray<O>, KernelError>
where
    I: ArrowPrimitiveType,
    O: ArrowPrimitiveType,
{
    let input = array.as_primitive::<I>();
    let mut values = Vec::with_capacity(input.len());
    for (row, &value) in input.values().iter().enumerate() {
        match f(value) {
            Some(result) => values.push(result),
            None if nulls.is_none_or(|n| n.is_valid(row)) => return Err(KernelError::Row(row)),
            None => values.push(Default::default()),
        }
    }
    Ok(PrimitiveArray::new(values.into(), array.nulls().cloned()))
}

/// `& | ^ ~` trên một kiểu số nguyên.
fn bits<T>(op: Function, args: &[ArrayRef]) -> std::result::Result<ArrayRef, KernelError>
where
    T: ArrowPrimitiveType,
    T::Native: BitAnd<Output = T::Native>
        + BitOr<Output = T::Native>
        + BitXor<Output = T::Native>
        + Not<Output = T::Native>,
{
    let result: PrimitiveArray<T> = match (op, args) {
        (Function::BitNot, [child]) => child.as_primitive::<T>().unary(|v| !v),
        (_, [left, right]) => {
            let (l, r) = (left.as_primitive::<T>(), right.as_primitive::<T>());
            match op {
                Function::BitAnd => binary::<_, _, _, T>(l, r, |a, b| a & b)?,
                Function::BitOr => binary::<_, _, _, T>(l, r, |a, b| a | b)?,
                _ => binary::<_, _, _, T>(l, r, |a, b| a ^ b)?,
            }
        }
        _ => return Err(EngineError::internal("sai số đối số của phép trên bit").into()),
    };
    Ok(Arc::new(result))
}

/// Dịch bit như Java: số bit dịch chỉ lấy 5 hoặc 6 bit thấp.
fn shifts(
    op: Function,
    value: &ArrayRef,
    count: &ArrayRef,
) -> std::result::Result<ArrayRef, KernelError> {
    let count = count.as_primitive::<Int32Type>();
    macro_rules! shift {
        ($type:ty, $signed:ty, $unsigned:ty) => {{
            let value = value.as_primitive::<$type>();
            let apply: fn($signed, i32) -> $signed = match op {
                Function::ShiftLeft => |v, n| v.wrapping_shl(n as u32),
                Function::ShiftRight => |v, n| v.wrapping_shr(n as u32),
                _ => |v, n| (v as $unsigned).wrapping_shr(n as u32) as $signed,
            };
            Ok(Arc::new(binary::<_, _, _, $type>(value, count, apply)?))
        }};
    }
    match value.data_type() {
        DataType::Int32 => shift!(Int32Type, i32, u32),
        DataType::Int64 => shift!(Int64Type, i64, u64),
        other => Err(EngineError::internal(format!("không dịch bit được kiểu {other}")).into()),
    }
}

impl Kernel for MathKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let Some(input) = args.first() else {
            return Err(EngineError::internal("hàm số thiếu đối số").into());
        };
        let result: ArrayRef = match *self {
            Self::Decimal {
                drop,
                zeros,
                precision,
                scale,
                rounding,
            } => {
                let limit = 10u128.checked_pow(precision.into());
                let array = try_map::<Decimal128Type, Decimal128Type>(input, nulls, |v| {
                    append_zeros(round_drop(v, drop, rounding), zeros)
                        .filter(|r| limit.is_some_and(|limit| r.unsigned_abs() < limit))
                })?;
                Arc::new(array.with_data_type(DataType::Decimal128(precision, scale)))
            }
            Self::Integer {
                digits,
                rounding,
                ansi,
            } => {
                macro_rules! integers {
                    ($type:ty, $native:ty) => {{
                        let range = (<$native>::MIN.into(), <$native>::MAX.into());
                        Arc::new(try_map::<$type, $type>(input, nulls, |v| {
                            round_integer(v.into(), digits, rounding, ansi, range)
                                .map(|r| r as $native)
                        })?)
                    }};
                }
                match input.data_type() {
                    DataType::Int8 => integers!(Int8Type, i8),
                    DataType::Int16 => integers!(Int16Type, i16),
                    DataType::Int32 => integers!(Int32Type, i32),
                    DataType::Int64 => integers!(Int64Type, i64),
                    other => {
                        return Err(EngineError::internal(format!(
                            "không làm tròn được kiểu {other}"
                        ))
                        .into())
                    }
                }
            }
            Self::Float { scale, rounding } => {
                if input.data_type() == &DataType::Float32 {
                    Arc::new(round_floats::<Float32Type>(input, scale, rounding))
                } else {
                    Arc::new(round_floats::<Float64Type>(input, scale, rounding))
                }
            }
            Self::CeilFloorDouble { ceil, ansi } => {
                Arc::new(try_map::<Float64Type, Int64Type>(input, nulls, |v| {
                    let v = if ceil { v.ceil() } else { v.floor() };
                    // Đúng điều kiện của `MathUtils.doubleToLong`, NaN thành 0.
                    let overflow = v < i64::MIN as f64 || v >= i64::MAX as f64;
                    (!(ansi && overflow)).then_some(v as i64)
                })?)
            }
            Self::Identity => Arc::clone(input),
            Self::IntervalSignum => {
                let wide = arrow::compute::cast(input, &DataType::Float64)?;
                let array = wide.as_primitive::<Float64Type>();
                Arc::new(array.unary::<_, Float64Type>(|v| {
                    if v == 0.0 {
                        v
                    } else {
                        1.0_f64.copysign(v)
                    }
                }))
            }
            Self::Sqrt => {
                let array = input.as_primitive::<Float64Type>();
                Arc::new(array.unary::<_, Float64Type>(f64::sqrt))
            }
            Self::Signum => {
                let array = input.as_primitive::<Float64Type>();
                Arc::new(array.unary::<_, Float64Type>(|v| {
                    // `Math.signum` giữ nguyên NaN và số 0 có dấu.
                    if v == 0.0 || v.is_nan() {
                        v
                    } else {
                        1.0_f64.copysign(v)
                    }
                }))
            }
            Self::Bits(op) => match (op, args) {
                (
                    Function::ShiftLeft | Function::ShiftRight | Function::ShiftRightUnsigned,
                    [value, count],
                ) => shifts(op, value, count)?,
                _ => match input.data_type() {
                    DataType::Int8 => bits::<Int8Type>(op, args)?,
                    DataType::Int16 => bits::<Int16Type>(op, args)?,
                    DataType::Int32 => bits::<Int32Type>(op, args)?,
                    DataType::Int64 => bits::<Int64Type>(op, args)?,
                    other => {
                        return Err(EngineError::internal(format!(
                            "không tính bit được kiểu {other}"
                        ))
                        .into())
                    }
                },
            },
        };
        Ok(result)
    }
}

/// Scale hằng của `round`. Hằng null không được nhận.
fn constant_scale(call: &Call) -> Option<i32> {
    match call.constants.get(1) {
        Some(Some(proto::Literal {
            value: Some(Value::Integral(v)),
        })) => i32::try_from(*v).ok().filter(|&v| v >= MIN_SCALE),
        _ => None,
    }
}

/// Kernel làm tròn DECIMAL(p, s) tới `scale`, kèm cờ có thể lỗi. Theo `RoundBase.dataType`.
fn round_decimal(
    (p, s): (u8, i8),
    (out_p, out_s): (u8, i8),
    scale: i32,
    rounding: Rounding,
) -> Option<(MathKernel, bool)> {
    let (p, s) = (i32::from(p), i32::from(s));
    if s < 0 {
        return None;
    }
    let (new_scale, expected) = if scale < 0 {
        (0, (p - s + 1).max(1 - scale))
    } else {
        (s.min(scale), p - s + 1 + s.min(scale))
    };
    // `ExactDecimalBound` cũng là `RoundBase` nhưng có precision rộng hơn.
    if i32::from(out_s) != new_scale || i32::from(out_p) < expected.min(38) {
        return None;
    }
    let kernel = MathKernel::Decimal {
        drop: u32::try_from(s - scale.min(s)).ok()?,
        zeros: u32::try_from(-scale.min(0)).ok()?,
        precision: out_p,
        scale: out_s,
        rounding,
    };
    // Chỉ scale âm mới có thể làm kết quả vượt 38 chữ số, khi đó Spark báo lỗi ở mọi chế độ.
    let raises = scale < 0 && (p - s).max(-scale) >= i32::from(out_p);
    Some((kernel, raises))
}

fn round(call: Call) -> Result<ExprRef> {
    let rounding = match call.function {
        Function::Round => Rounding::HalfUp,
        Function::Bround => Rounding::HalfEven,
        Function::RoundCeil => Rounding::Ceiling,
        Function::TruncateNumber => Rounding::Down,
        _ => Rounding::Floor,
    };
    let half = matches!(
        rounding,
        Rounding::HalfUp | Rounding::HalfEven | Rounding::Down
    );
    let ansi = call.mode == EvalMode::Ansi;
    let plan = constant_scale(&call).and_then(|scale| match call.arg_types().as_slice() {
        [DataType::Decimal128(p, s), DataType::Int32] => match call.data_type {
            DataType::Decimal128(op, os) => round_decimal((*p, *s), (op, os), scale, rounding),
            _ => None,
        },
        [input, DataType::Int32] if half && **input == call.data_type => match input {
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                let digits = scale.min(0).unsigned_abs();
                let kernel = MathKernel::Integer {
                    digits,
                    rounding,
                    ansi,
                };
                Some((kernel, ansi && digits > 0))
            }
            DataType::Float32 | DataType::Float64 if scale <= MAX_FLOAT_SCALE => {
                Some((MathKernel::Float { scale, rounding }, false))
            }
            _ => None,
        },
        _ => None,
    });
    match plan {
        Some((kernel, raises)) => Ok(call.null_intolerant(raises, kernel)),
        None => Err(call.unsupported()),
    }
}

/// `ceil` và `floor` một đối số.
fn ceil_floor(call: Call) -> Result<ExprRef> {
    let ceil = call.function == Function::Ceil;
    let ansi = call.mode == EvalMode::Ansi;
    let plan = match call.arg_types().as_slice() {
        [DataType::Int64] if call.data_type == DataType::Int64 => {
            Some((MathKernel::Identity, false))
        }
        [DataType::Float64] if call.data_type == DataType::Int64 => {
            Some((MathKernel::CeilFloorDouble { ceil, ansi }, ansi))
        }
        [DataType::Decimal128(p, s)] if *s >= 0 => {
            let (precision, scale) = if *s == 0 {
                (*p, 0)
            } else {
                (
                    p.saturating_sub(s.unsigned_abs()).saturating_add(1).min(38),
                    0,
                )
            };
            let rounding = if ceil {
                Rounding::Ceiling
            } else {
                Rounding::Floor
            };
            let kernel = MathKernel::Decimal {
                drop: u32::from(s.unsigned_abs()),
                zeros: 0,
                precision,
                scale,
                rounding,
            };
            (call.data_type == DataType::Decimal128(precision, scale)).then_some((kernel, false))
        }
        _ => None,
    };
    match plan {
        Some((kernel, raises)) => Ok(call.null_intolerant(raises, kernel)),
        None => Err(call.unsupported()),
    }
}

/// `sqrt` và `signum` trên DOUBLE.
fn double_unary(call: Call) -> Result<ExprRef> {
    if call.function == Function::Signum
        && matches!(
            call.arg_types().as_slice(),
            [DataType::Int32] | [DataType::Int64]
        )
        && call.data_type == DataType::Float64
    {
        return Ok(call.null_intolerant(false, MathKernel::IntervalSignum));
    }
    if call.arg_types() != [&DataType::Float64] || call.data_type != DataType::Float64 {
        return Err(call.unsupported());
    }
    let kernel = if call.function == Function::Sqrt {
        MathKernel::Sqrt
    } else {
        MathKernel::Signum
    };
    Ok(call.null_intolerant(false, kernel))
}

fn is_integral(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

fn bitwise(call: Call) -> Result<ExprRef> {
    let arity = if call.function == Function::BitNot {
        1
    } else {
        2
    };
    let supported = call.args.len() == arity
        && is_integral(&call.data_type)
        && call.arg_types().iter().all(|t| **t == call.data_type);
    if !supported {
        return Err(call.unsupported());
    }
    let kernel = MathKernel::Bits(call.function);
    Ok(call.null_intolerant(false, kernel))
}

fn shift(call: Call) -> Result<ExprRef> {
    let supported = matches!(call.data_type, DataType::Int32 | DataType::Int64)
        && call.arg_types() == [&call.data_type, &DataType::Int32];
    if !supported {
        return Err(call.unsupported());
    }
    let kernel = MathKernel::Bits(call.function);
    Ok(call.null_intolerant(false, kernel))
}

/// `greatest` và `least`, bỏ qua null và giữ giá trị đứng trước khi bằng nhau.
#[derive(Debug)]
struct ExtremumExpr {
    data_type: DataType,
    children: Vec<ExprRef>,
    greatest: bool,
    can_raise: bool,
}

fn extremum(call: Call) -> Result<ExprRef> {
    let comparable = is_integral(&call.data_type)
        || matches!(
            call.data_type,
            DataType::Boolean
                | DataType::Float32
                | DataType::Float64
                | DataType::Date32
                | DataType::Timestamp(TimeUnit::Microsecond, _)
                | DataType::Binary
                | DataType::Decimal128(_, _)
        );
    let same = call.arg_types().iter().all(|t| **t == call.data_type);
    let comparable = comparable || crate::types::is_nested(&call.data_type);
    if !comparable || !same || call.args.len() < 2 {
        return Err(call.unsupported());
    }
    Ok(Arc::new(ExtremumExpr {
        greatest: call.function == Function::Greatest,
        can_raise: call.args.iter().any(|arg| arg.can_raise()),
        data_type: call.data_type,
        children: call.args,
    }))
}

/// Chọn cột thắng ở từng dòng. Dòng toàn null lấy cột đầu, vốn cũng null.
fn choose<A>(
    columns: &[A],
    rows: usize,
    greatest: bool,
    greater: impl Fn(A::Item, A::Item) -> bool,
) -> Vec<(usize, usize)>
where
    A: ArrayAccessor,
    A::Item: Copy,
{
    (0..rows)
        .map(|row| {
            let mut best: Option<(usize, A::Item)> = None;
            for (index, column) in columns.iter().enumerate() {
                if column.is_null(row) {
                    continue;
                }
                let value = column.value(row);
                let wins = best.is_none_or(|(_, current)| {
                    if greatest {
                        greater(value, current)
                    } else {
                        greater(current, value)
                    }
                });
                if wins {
                    best = Some((index, value));
                }
            }
            (best.map_or(0, |(index, _)| index), row)
        })
        .collect()
}

/// Thứ tự của Spark: NaN lớn hơn mọi số, hai dấu của số 0 bằng nhau.
fn float_greater(a: f64, b: f64) -> bool {
    a > b || (a.is_nan() && !b.is_nan())
}

impl SparkExpr for ExtremumExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        // Spark tính mọi con ở mọi dòng.
        let arrays = self
            .children
            .iter()
            .map(|child| child.evaluate(batch))
            .collect::<Result<Vec<_>>>()?;
        let (rows, greatest) = (batch.num_rows(), self.greatest);
        macro_rules! primitive {
            ($type:ty, $greater:expr) => {{
                let columns: Vec<_> = arrays.iter().map(|a| a.as_primitive::<$type>()).collect();
                choose(&columns, rows, greatest, $greater)
            }};
        }
        let chosen = match &self.data_type {
            DataType::List(_) | DataType::Struct(_) => {
                crate::expr::nested_compare::choose(&arrays, greatest)?
            }
            DataType::Int8 => primitive!(Int8Type, |a, b| a > b),
            DataType::Int16 => primitive!(Int16Type, |a, b| a > b),
            DataType::Int32 => primitive!(Int32Type, |a, b| a > b),
            DataType::Int64 => primitive!(Int64Type, |a, b| a > b),
            DataType::Date32 => primitive!(Date32Type, |a, b| a > b),
            DataType::Timestamp(_, _) => primitive!(TimestampMicrosecondType, |a, b| a > b),
            DataType::Decimal128(_, _) => primitive!(Decimal128Type, |a, b| a > b),
            DataType::Boolean => {
                let columns: Vec<_> = arrays.iter().map(|a| a.as_boolean()).collect();
                choose(&columns, rows, greatest, |a, b| a & !b)
            }
            DataType::Float32 => {
                primitive!(Float32Type, |a: f32, b: f32| float_greater(
                    a.into(),
                    b.into()
                ))
            }
            DataType::Float64 => primitive!(Float64Type, float_greater),
            DataType::Binary => {
                let columns: Vec<_> = arrays.iter().map(|a| a.as_binary::<i32>()).collect();
                choose(&columns, rows, greatest, |a, b| a > b)
            }
            other => {
                return Err(EngineError::internal(format!(
                    "không so sánh được kiểu {other}"
                )))
            }
        };
        let sources: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
        Ok(interleave(&sources, &chosen)?)
    }
}

/// Các dòng khác null mang NaN.
fn nan_rows(array: &ArrayRef) -> Result<BooleanBuffer> {
    let rows = array.len();
    match array.data_type() {
        DataType::Float32 => {
            let values = array.as_primitive::<Float32Type>();
            Ok(BooleanBuffer::collect_bool(rows, |i| {
                values.is_valid(i) && values.value(i).is_nan()
            }))
        }
        DataType::Float64 => {
            let values = array.as_primitive::<Float64Type>();
            Ok(BooleanBuffer::collect_bool(rows, |i| {
                values.is_valid(i) && values.value(i).is_nan()
            }))
        }
        other => Err(EngineError::internal(format!("kiểu {other} không có NaN"))),
    }
}

fn is_float(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float32 | DataType::Float64)
}

/// `isnan` trả false cho null.
#[derive(Debug)]
struct IsNanExpr {
    child: ExprRef,
}

fn is_nan(call: Call) -> Result<ExprRef> {
    match call.args.as_slice() {
        [child] if is_float(child.data_type()) && call.data_type == DataType::Boolean => {
            Ok(Arc::new(IsNanExpr {
                child: Arc::clone(child),
            }))
        }
        _ => Err(call.unsupported()),
    }
}

impl SparkExpr for IsNanExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Boolean
    }

    fn can_raise(&self) -> bool {
        self.child.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let child = self.child.evaluate(batch)?;
        Ok(Arc::new(BooleanArray::new(nan_rows(&child)?, None)))
    }
}

/// `nanvl` chỉ tính vế phải ở dòng mà vế trái là NaN.
#[derive(Debug)]
struct NanvlExpr {
    left: ExprRef,
    right: ExprRef,
    can_raise: bool,
}

fn nanvl(call: Call) -> Result<ExprRef> {
    match call.args.as_slice() {
        [left, right]
            if is_float(&call.data_type)
                && left.data_type() == &call.data_type
                && right.data_type() == &call.data_type =>
        {
            Ok(Arc::new(NanvlExpr {
                can_raise: left.can_raise() || right.can_raise(),
                left: Arc::clone(left),
                right: Arc::clone(right),
            }))
        }
        _ => Err(call.unsupported()),
    }
}

impl SparkExpr for NanvlExpr {
    fn data_type(&self) -> &DataType {
        self.left.data_type()
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let left = self.left.evaluate(batch)?;
        let nan = nan_rows(&left)?;
        if nan.count_set_bits() == 0 {
            return Ok(left);
        }
        let right = evaluate_where(self.right.as_ref(), batch, || nan.clone())?;
        Ok(zip(&BooleanArray::new(nan, None), &right, &left)?)
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, Decimal128Array, Float64Array, Int64Array, Int8Array};

    use super::*;
    use crate::error::RowError;
    use crate::expr::logic::testing::{batch, col, ints};

    fn run(
        function: Function,
        mode: EvalMode,
        to: DataType,
        columns: Vec<ArrayRef>,
        scale: Option<i32>,
    ) -> Result<ArrayRef> {
        let mut columns = columns;
        let mut constants = vec![None; columns.len()];
        if let Some(scale) = scale {
            columns.push(ints(&vec![Some(scale); columns[0].len()]));
            constants.push(Some(proto::Literal {
                value: Some(Value::Integral(scale.into())),
            }));
        }
        let args = columns
            .iter()
            .enumerate()
            .map(|(i, c)| col(i, c.data_type().clone()))
            .collect();
        let call = Call {
            id: 1,
            data_type: to,
            function,
            mode,
            args,
            constants,
            escape: String::new(),
            zone: None,
            unit: String::new(),
            seed: 0,
            count: 0,
            pattern: String::new(),
            index: 0,
        };
        compile(call)?.evaluate(&batch(columns))
    }

    fn doubles(values: &[Option<f64>]) -> ArrayRef {
        Arc::new(Float64Array::from(values.to_vec()))
    }

    fn bits_of(array: &ArrayRef) -> Vec<Option<u64>> {
        let values = array.as_primitive::<Float64Type>();
        values.iter().map(|v| v.map(f64::to_bits)).collect()
    }

    fn decimals(values: &[Option<i128>], p: u8, s: i8) -> ArrayRef {
        let array = Decimal128Array::from(values.to_vec());
        Arc::new(array.with_precision_and_scale(p, s).unwrap())
    }

    fn failed_row(result: Result<ArrayRef>) -> usize {
        match result {
            Err(EngineError::Row(RowError { row, .. })) => row,
            other => panic!("thiếu lỗi theo dòng: {other:?}"),
        }
    }

    #[test]
    fn lam_tron_so_thuc_theo_chu_so_thap_phan() {
        let input = doubles(&[Some(2.5), Some(-2.5), Some(-0.0), Some(-0.4), None]);
        let round = |function| {
            let to = DataType::Float64;
            run(function, EvalMode::Ansi, to, vec![input.clone()], Some(0)).unwrap()
        };
        let up = doubles(&[Some(3.0), Some(-3.0), Some(0.0), Some(0.0), None]);
        assert_eq!(bits_of(&round(Function::Round)), bits_of(&up));
        let even = doubles(&[Some(2.0), Some(-2.0), Some(0.0), Some(0.0), None]);
        assert_eq!(bits_of(&round(Function::Bround)), bits_of(&even));

        let input = doubles(&[Some(1.005), Some(f64::INFINITY), Some(1e300)]);
        let to = DataType::Float64;
        let result = run(Function::Round, EvalMode::Legacy, to, vec![input], Some(2)).unwrap();
        let expected = doubles(&[Some(1.01), Some(f64::INFINITY), Some(1e300)]);
        assert_eq!(bits_of(&result), bits_of(&expected));
    }

    #[test]
    fn lam_tron_so_nguyen_quay_vong_hoac_bao_loi() {
        let input: ArrayRef = Arc::new(Int8Array::from(vec![Some(25), Some(127), None]));
        let round = |function, mode| {
            run(
                function,
                mode,
                DataType::Int8,
                vec![input.clone()],
                Some(-1),
            )
        };
        let result = round(Function::Round, EvalMode::Legacy).unwrap();
        let expected = Int8Array::from(vec![Some(30), Some(-126), None]);
        assert_eq!(result.as_primitive::<Int8Type>(), &expected);
        let result = round(Function::Bround, EvalMode::Legacy).unwrap();
        assert_eq!(result.as_primitive::<Int8Type>().value(0), 20);
        assert_eq!(failed_row(round(Function::Round, EvalMode::Ansi)), 1);
    }

    #[test]
    fn lam_tron_decimal() {
        let input = decimals(&[Some(245), Some(-245), None], 5, 2);
        let cases = [
            (Function::Round, [25, -25]),
            (Function::Bround, [24, -24]),
            (Function::RoundCeil, [25, -24]),
            (Function::RoundFloor, [24, -25]),
        ];
        for (function, expected) in cases {
            let to = DataType::Decimal128(5, 1);
            let result = run(function, EvalMode::Legacy, to, vec![input.clone()], Some(1));
            let values: Vec<_> = result
                .unwrap()
                .as_primitive::<Decimal128Type>()
                .iter()
                .collect();
            assert_eq!(values, [Some(expected[0]), Some(expected[1]), None]);
        }
        let to = DataType::Decimal128(4, 0);
        let result = run(Function::Ceil, EvalMode::Ansi, to, vec![input], None).unwrap();
        assert_eq!(result.as_primitive::<Decimal128Type>().value(0), 3);
    }

    #[test]
    fn scale_am_vuot_38_chu_so_thi_bao_loi() {
        let max = 10i128.pow(38) - 1;
        let input = decimals(&[Some(1), Some(max)], 38, 0);
        let to = DataType::Decimal128(38, 0);
        let result = run(Function::Round, EvalMode::Legacy, to, vec![input], Some(-1));
        assert_eq!(failed_row(result), 1);
    }

    #[test]
    fn ceil_double_sang_bigint() {
        let input = doubles(&[Some(-0.5), Some(f64::NAN), Some(1e19)]);
        let ceil = |mode| {
            let to = DataType::Int64;
            run(Function::Ceil, mode, to, vec![input.clone()], None)
        };
        let expected = Int64Array::from(vec![0, 0, i64::MAX]);
        let result = ceil(EvalMode::Legacy).unwrap();
        assert_eq!(result.as_primitive::<Int64Type>(), &expected);
        assert_eq!(failed_row(ceil(EvalMode::Ansi)), 2);
    }

    #[test]
    fn greatest_giu_gia_tri_truoc_khi_bang_nhau() {
        let left = doubles(&[Some(-0.0), Some(f64::NAN), None, None]);
        let right = doubles(&[Some(0.0), Some(f64::INFINITY), Some(1.0), None]);
        for function in [Function::Greatest, Function::Least] {
            let to = DataType::Float64;
            let columns = vec![left.clone(), right.clone()];
            let result = run(function, EvalMode::Legacy, to, columns, None).unwrap();
            let second = if function == Function::Greatest {
                f64::NAN
            } else {
                f64::INFINITY
            };
            let expected = doubles(&[Some(-0.0), Some(second), Some(1.0), None]);
            assert_eq!(bits_of(&result), bits_of(&expected));
        }
        let a: ArrayRef = Arc::new(BinaryArray::from(vec![&b"ab"[..], &b"\xff"[..]]));
        let b: ArrayRef = Arc::new(BinaryArray::from(vec![&b"b"[..], &b"a"[..]]));
        let to = DataType::Binary;
        let result = run(Function::Least, EvalMode::Legacy, to, vec![a, b], None).unwrap();
        let expected = BinaryArray::from(vec![&b"ab"[..], &b"a"[..]]);
        assert_eq!(result.as_binary::<i32>(), &expected);
    }

    #[test]
    fn isnan_va_nanvl() {
        let left = doubles(&[Some(f64::NAN), Some(1.0), None]);
        let right = doubles(&[Some(2.0), Some(3.0), Some(4.0)]);
        let to = DataType::Boolean;
        let result = run(
            Function::IsNan,
            EvalMode::Legacy,
            to,
            vec![left.clone()],
            None,
        );
        let expected = BooleanArray::from(vec![true, false, false]);
        assert_eq!(result.unwrap().as_boolean(), &expected);
        let to = DataType::Float64;
        let result = run(
            Function::Nanvl,
            EvalMode::Legacy,
            to,
            vec![left, right],
            None,
        );
        let expected = doubles(&[Some(2.0), Some(1.0), None]);
        assert_eq!(bits_of(&result.unwrap()), bits_of(&expected));
    }

    #[test]
    fn dich_bit_va_phep_tren_bit() {
        let value = ints(&[Some(-8), Some(1), None]);
        let count = ints(&[Some(1), Some(33), Some(1)]);
        let apply = |function| {
            let columns = vec![value.clone(), count.clone()];
            let result = run(function, EvalMode::Legacy, DataType::Int32, columns, None);
            let array = result.unwrap();
            Vec::from_iter(array.as_primitive::<Int32Type>())
        };
        assert_eq!(apply(Function::ShiftLeft), [Some(-16), Some(2), None]);
        assert_eq!(apply(Function::ShiftRight), [Some(-4), Some(0), None]);
        let unsigned = [Some(0x7FFF_FFFC), Some(0), None];
        assert_eq!(apply(Function::ShiftRightUnsigned), unsigned);
        assert_eq!(apply(Function::BitAnd), [Some(0), Some(1), None]);
        assert_eq!(apply(Function::BitXor), [Some(-7), Some(32), None]);
    }

    #[test]
    fn kieu_khong_ho_tro_bi_tu_choi() {
        let input = ints(&[Some(1)]);
        let to = DataType::Float64;
        let result = run(
            Function::Sqrt,
            EvalMode::Legacy,
            to,
            vec![input.clone()],
            None,
        );
        assert!(result.is_err());
        let to = DataType::Int32;
        let result = run(
            Function::RoundCeil,
            EvalMode::Legacy,
            to,
            vec![input],
            Some(0),
        );
        assert!(result.is_err());
    }
}
