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

//! Số học trên số nguyên và số thực, theo `arithmetic.scala` và `MathUtils` của Spark.
//! Phép trên DECIMAL được chuyển sang `decimal`.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, PrimitiveArray, RecordBatch};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::datatypes::{
    ArrowNativeType, ArrowPrimitiveType, DataType, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type,
};

use super::{compile_child, decimal, evaluate_where, CompileContext, ExprRef, SparkExpr};
use crate::error::{EngineError, Result};
use crate::proto;
use crate::proto::binary_arithmetic::Op as BinaryOp;
use crate::proto::unary_arithmetic::Op as UnaryOp;
use crate::proto::EvalMode;

/// Chạy `$body` với `$t` là kiểu Arrow ứng với `$data_type`.
macro_rules! with_numeric {
    ($data_type:expr, $t:ident => $body:expr) => {
        match $data_type {
            DataType::Int8 => {
                type $t = Int8Type;
                $body
            }
            DataType::Int16 => {
                type $t = Int16Type;
                $body
            }
            DataType::Int32 => {
                type $t = Int32Type;
                $body
            }
            DataType::Int64 => {
                type $t = Int64Type;
                $body
            }
            DataType::Float32 => {
                type $t = Float32Type;
                $body
            }
            DataType::Float64 => {
                type $t = Float64Type;
                $body
            }
            other => Err(EngineError::internal(format!(
                "số học không hỗ trợ kiểu {other}"
            ))),
        }
    };
}

/// Phép tính trên một giá trị theo Java. Cờ trả kèm báo tràn số nguyên, kết quả đã quay vòng.
trait Number: ArrowNativeType {
    fn plus(self, other: Self) -> (Self, bool);
    fn minus(self, other: Self) -> (Self, bool);
    fn times(self, other: Self) -> (Self, bool);
    /// Số chia 0 do người gọi xử lý, ở đây chỉ cần không panic.
    fn quotient(self, other: Self) -> (Self, bool);
    fn modulo(self, other: Self) -> Self;
    fn positive_mod(self, other: Self) -> Self;
    fn negate(self) -> (Self, bool);
    fn absolute(self) -> (Self, bool);
}

// Kiểu rộng là kiểu Java dùng khi tính pmod, byte và short được tính bằng int.
macro_rules! integer_number {
    ($($native:ty => $wide:ty),*) => {$(
        impl Number for $native {
            fn plus(self, other: Self) -> (Self, bool) {
                self.overflowing_add(other)
            }

            fn minus(self, other: Self) -> (Self, bool) {
                self.overflowing_sub(other)
            }

            fn times(self, other: Self) -> (Self, bool) {
                self.overflowing_mul(other)
            }

            fn quotient(self, other: Self) -> (Self, bool) {
                if other == 0 {
                    (0, false)
                } else {
                    self.overflowing_div(other)
                }
            }

            fn modulo(self, other: Self) -> Self {
                if other == 0 {
                    0
                } else {
                    self.wrapping_rem(other)
                }
            }

            fn positive_mod(self, other: Self) -> Self {
                let (a, n) = (self as $wide, other as $wide);
                if n == 0 {
                    return 0;
                }
                let r = a.wrapping_rem(n);
                let result = if n > 0 {
                    r + (n & (r >> (<$wide>::BITS - 1)))
                } else if r >= 0 {
                    r
                } else {
                    r.wrapping_add(n).wrapping_rem(n)
                };
                result as $native
            }

            fn negate(self) -> (Self, bool) {
                self.overflowing_neg()
            }

            fn absolute(self) -> (Self, bool) {
                self.overflowing_abs()
            }
        }
    )*};
}

integer_number!(i8 => i32, i16 => i32, i32 => i32, i64 => i64);

macro_rules! float_number {
    ($($native:ty),*) => {$(
        impl Number for $native {
            fn plus(self, other: Self) -> (Self, bool) {
                (self + other, false)
            }

            fn minus(self, other: Self) -> (Self, bool) {
                (self - other, false)
            }

            fn times(self, other: Self) -> (Self, bool) {
                (self * other, false)
            }

            fn quotient(self, other: Self) -> (Self, bool) {
                (self / other, false)
            }

            fn modulo(self, other: Self) -> Self {
                self % other
            }

            fn positive_mod(self, other: Self) -> Self {
                let r = self % other;
                if r < 0.0 {
                    (r + other) % other
                } else {
                    r
                }
            }

            fn negate(self) -> (Self, bool) {
                (-self, false)
            }

            // Giống Math.abs, xoá bit dấu kể cả với -0.0.
            fn absolute(self) -> (Self, bool) {
                (self.abs(), false)
            }
        }
    )*};
}

float_number!(f32, f64);

/// Dòng có cờ `true` từ `op` là không hợp lệ: `raise` thì trả về dòng đầu tiên, nếu không thì null.
fn apply<T: ArrowPrimitiveType>(
    left: &PrimitiveArray<T>,
    right: &PrimitiveArray<T>,
    raise: bool,
    op: impl Fn(T::Native, T::Native) -> (T::Native, bool),
) -> Result<PrimitiveArray<T>, usize> {
    let (l, r) = (left.values(), right.values());
    let mut nulls = NullBuffer::union(left.nulls(), right.nulls());
    let mut any_bad = false;
    let values: Vec<T::Native> = l
        .iter()
        .zip(r.iter())
        .map(|(&a, &b)| {
            let (value, bad) = op(a, b);
            any_bad |= bad;
            value
        })
        .collect();
    // Cờ có thể đến từ giá trị rác dưới null, nên phải xét lại từng dòng.
    if any_bad {
        let bad = |i: usize| op(l[i], r[i]).1;
        if raise {
            let valid = |i: usize| nulls.as_ref().is_none_or(|n| n.is_valid(i));
            if let Some(row) = (0..values.len()).find(|&i| valid(i) && bad(i)) {
                return Err(row);
            }
        } else {
            let good = NullBuffer::new(BooleanBuffer::collect_bool(values.len(), |i| !bad(i)));
            nulls = NullBuffer::union(nulls.as_ref(), Some(&good));
        }
    }
    Ok(PrimitiveArray::new(values.into(), nulls))
}

fn validity(array: &ArrayRef) -> BooleanBuffer {
    match array.nulls() {
        Some(nulls) => nulls.inner().clone(),
        None => BooleanBuffer::new_set(array.len()),
    }
}

/// Dòng có số chia khác 0, cả hai dấu của số 0 đều là 0.
fn nonzero<T: ArrowPrimitiveType>(array: &ArrayRef) -> BooleanBuffer {
    let values = array.as_primitive::<T>().values();
    BooleanBuffer::collect_bool(values.len(), |i| values[i] != T::Native::default())
}

fn is_integer(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

fn is_float(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float32 | DataType::Float64)
}

fn is_decimal(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Decimal128(_, _))
}

fn eval_mode(mode: i32) -> Result<EvalMode> {
    EvalMode::try_from(mode).map_err(EngineError::internal)
}

fn check_operand(child: &ExprRef, data_type: &DataType) -> Result<()> {
    if child.data_type() == data_type {
        Ok(())
    } else {
        Err(EngineError::internal(format!(
            "toán hạng có kiểu {} thay vì {data_type}",
            child.data_type()
        )))
    }
}

#[derive(Debug)]
struct BinaryExpr {
    id: u32,
    op: BinaryOp,
    mode: EvalMode,
    data_type: DataType,
    left: ExprRef,
    right: ExprRef,
}

pub(super) fn binary(
    id: u32,
    data_type: DataType,
    expr: &proto::BinaryArithmetic,
    context: &CompileContext,
) -> Result<ExprRef> {
    let op = BinaryOp::try_from(expr.op).map_err(EngineError::internal)?;
    let mode = eval_mode(expr.mode)?;
    let left = compile_child(expr.left.as_deref(), context)?;
    let right = compile_child(expr.right.as_deref(), context)?;
    // `div` trên DECIMAL trả về BIGINT nên phải xét cả kiểu của toán hạng.
    if is_decimal(&data_type) || is_decimal(left.data_type()) {
        return decimal::binary(id, data_type, op, mode, left, right);
    }
    let numeric = is_integer(&data_type) || is_float(&data_type);
    let any_mode = mode != EvalMode::Unspecified;
    let no_try = matches!(mode, EvalMode::Legacy | EvalMode::Ansi);
    let supported = match op {
        BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply | BinaryOp::Remainder => {
            any_mode && numeric
        }
        BinaryOp::Divide => any_mode && is_float(&data_type),
        // Bộ phân tích của Spark luôn ép toán hạng hẹp hơn của div lên BIGINT.
        BinaryOp::IntegralDivide => no_try && data_type == DataType::Int64,
        BinaryOp::Pmod => no_try && numeric,
        BinaryOp::Unspecified => false,
    };
    if !supported {
        return Err(EngineError::internal(format!(
            "không hỗ trợ {op:?} kiểu {data_type} ở chế độ {mode:?}"
        )));
    }
    check_operand(&left, &data_type)?;
    check_operand(&right, &data_type)?;
    Ok(Arc::new(BinaryExpr {
        id,
        op,
        mode,
        data_type,
        left,
        right,
    }))
}

impl BinaryExpr {
    fn is_division(&self) -> bool {
        matches!(
            self.op,
            BinaryOp::Divide | BinaryOp::IntegralDivide | BinaryOp::Remainder | BinaryOp::Pmod
        )
    }

    fn compute<T>(&self, left: &ArrayRef, right: &ArrayRef) -> Result<ArrayRef>
    where
        T: ArrowPrimitiveType,
        T::Native: Number,
    {
        let (l, r) = (left.as_primitive::<T>(), right.as_primitive::<T>());
        let ansi = self.mode == EvalMode::Ansi;
        // Tràn ở LEGACY thì giữ kết quả quay vòng.
        let checked = self.mode != EvalMode::Legacy;
        let zero = T::Native::default();
        let result = match self.op {
            BinaryOp::Add => apply(l, r, ansi, |a, b| {
                let (value, overflow) = a.plus(b);
                (value, overflow && checked)
            }),
            BinaryOp::Subtract => apply(l, r, ansi, |a, b| {
                let (value, overflow) = a.minus(b);
                (value, overflow && checked)
            }),
            BinaryOp::Multiply => apply(l, r, ansi, |a, b| {
                let (value, overflow) = a.times(b);
                (value, overflow && checked)
            }),
            BinaryOp::Divide | BinaryOp::IntegralDivide => apply(l, r, ansi, |a, b| {
                let (value, overflow) = a.quotient(b);
                (value, b == zero || (overflow && ansi))
            }),
            BinaryOp::Remainder => apply(l, r, ansi, |a, b| (a.modulo(b), b == zero)),
            BinaryOp::Pmod => apply(l, r, ansi, |a, b| (a.positive_mod(b), b == zero)),
            BinaryOp::Unspecified => return Err(EngineError::internal("phép số học rỗng")),
        };
        match result {
            Ok(array) => Ok(Arc::new(array)),
            Err(row) => Err(EngineError::at_row(self.id, row, &[left, right])),
        }
    }
}

impl SparkExpr for BinaryExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        let own =
            self.mode == EvalMode::Ansi && (self.is_division() || is_integer(&self.data_type));
        own || self.left.can_raise() || self.right.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let (left, right) = if self.is_division() {
            // Spark tính số chia trước. ANSI vẫn tính số bị chia khi số chia là 0.
            let right = self.right.evaluate(batch)?;
            let nonzero = with_numeric!(&self.data_type, T => {
                Ok::<fn(&ArrayRef) -> BooleanBuffer, EngineError>(nonzero::<T>)
            })?;
            let left = evaluate_where(self.left.as_ref(), batch, || {
                let valid = validity(&right);
                if self.mode == EvalMode::Ansi {
                    valid
                } else {
                    &valid & &nonzero(&right)
                }
            })?;
            (left, right)
        } else {
            let left = self.left.evaluate(batch)?;
            let right = evaluate_where(self.right.as_ref(), batch, || validity(&left))?;
            (left, right)
        };
        with_numeric!(&self.data_type, T => self.compute::<T>(&left, &right))
    }
}

#[derive(Debug)]
struct UnaryExpr {
    id: u32,
    op: UnaryOp,
    ansi: bool,
    data_type: DataType,
    child: ExprRef,
}

pub(super) fn unary(
    id: u32,
    data_type: DataType,
    expr: &proto::UnaryArithmetic,
    context: &CompileContext,
) -> Result<ExprRef> {
    let op = UnaryOp::try_from(expr.op).map_err(EngineError::internal)?;
    let mode = eval_mode(expr.mode)?;
    let child = compile_child(expr.child.as_deref(), context)?;
    if is_decimal(&data_type) {
        return decimal::unary(data_type, op, mode, child);
    }
    let supported = op != UnaryOp::Unspecified
        && matches!(mode, EvalMode::Legacy | EvalMode::Ansi)
        && (is_integer(&data_type) || is_float(&data_type));
    if !supported {
        return Err(EngineError::internal(format!(
            "không hỗ trợ {op:?} kiểu {data_type} ở chế độ {mode:?}"
        )));
    }
    check_operand(&child, &data_type)?;
    Ok(Arc::new(UnaryExpr {
        id,
        op,
        ansi: mode == EvalMode::Ansi,
        data_type,
        child,
    }))
}

impl UnaryExpr {
    fn compute<T>(&self, child: &ArrayRef) -> Result<ArrayRef>
    where
        T: ArrowPrimitiveType,
        T::Native: Number,
    {
        let values = child.as_primitive::<T>();
        let ansi = self.ansi;
        // Dùng chung vòng lặp hai ngôi, vế thứ hai bị bỏ qua.
        let result = match self.op {
            UnaryOp::Negate => apply(values, values, ansi, |a, _| {
                let (value, overflow) = a.negate();
                (value, overflow && ansi)
            }),
            UnaryOp::Abs => apply(values, values, ansi, |a, _| {
                let (value, overflow) = a.absolute();
                (value, overflow && ansi)
            }),
            UnaryOp::Unspecified => return Err(EngineError::internal("phép số học rỗng")),
        };
        match result {
            Ok(array) => Ok(Arc::new(array)),
            Err(row) => Err(EngineError::at_row(self.id, row, &[child])),
        }
    }
}

impl SparkExpr for UnaryExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        (self.ansi && is_integer(&self.data_type)) || self.child.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let child = self.child.evaluate(batch)?;
        with_numeric!(&self.data_type, T => self.compute::<T>(&child))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::new_empty_array;
    use arrow::datatypes::{ArrowNativeTypeOp, Field, Schema};

    use super::*;
    use crate::expr::compile;
    use crate::proto::expression::Kind;
    use crate::proto::PrimitiveType;

    use BinaryOp::{Add, Divide, IntegralDivide, Multiply, Pmod, Remainder, Subtract};
    use EvalMode::{Ansi, Legacy, Try};
    use Want::{Over, Zero, N, V};

    const ALL: &[EvalMode] = &[Legacy, Ansi, Try];
    const NO_TRY: &[EvalMode] = &[Legacy, Ansi];

    /// Kết quả mong đợi của một dòng ở mọi chế độ.
    #[derive(Debug, Clone, Copy)]
    enum Want<T> {
        V(T),
        N,
        /// Tràn số, mang theo giá trị quay vòng.
        Over(T),
        /// Chia cho 0.
        Zero,
    }

    /// `None` nghĩa là phải báo lỗi.
    fn expected<T>(want: Want<T>, mode: EvalMode) -> Option<Option<T>> {
        match want {
            V(value) => Some(Some(value)),
            N => Some(None),
            Over(wrapped) if mode == Legacy => Some(Some(wrapped)),
            Over(_) | Zero if mode == Ansi => None,
            Over(_) | Zero => Some(None),
        }
    }

    type Row<T> = (Option<T>, Option<T>, Want<T>);

    fn proto_type(data_type: &DataType) -> proto::DataType {
        let primitive = match data_type {
            DataType::Boolean => PrimitiveType::Boolean,
            DataType::Int8 => PrimitiveType::Byte,
            DataType::Int16 => PrimitiveType::Short,
            DataType::Int32 => PrimitiveType::Int,
            DataType::Int64 => PrimitiveType::Long,
            DataType::Float32 => PrimitiveType::Float,
            _ => PrimitiveType::Double,
        };
        let kind = proto::data_type::Kind::Primitive(primitive.into());
        proto::DataType { kind: Some(kind) }
    }

    fn expression(id: u32, data_type: &DataType, kind: Kind) -> proto::Expression {
        proto::Expression {
            id,
            r#type: Some(proto_type(data_type)),
            kind: Some(kind),
        }
    }

    fn column(index: u32, data_type: &DataType) -> proto::Expression {
        expression(100 + index, data_type, Kind::Column(index))
    }

    fn node(
        id: u32,
        op: BinaryOp,
        mode: EvalMode,
        left: proto::Expression,
        right: proto::Expression,
        data_type: &DataType,
    ) -> proto::Expression {
        let node = proto::BinaryArithmetic {
            op: op.into(),
            mode: mode.into(),
            left: Some(Box::new(left)),
            right: Some(Box::new(right)),
        };
        expression(id, data_type, Kind::BinaryArithmetic(Box::new(node)))
    }

    /// Phép hai ngôi trên cột 0 và cột 1.
    fn simple(op: BinaryOp, mode: EvalMode, data_type: &DataType) -> proto::Expression {
        let (left, right) = (column(0, data_type), column(1, data_type));
        node(1, op, mode, left, right, data_type)
    }

    fn single(op: UnaryOp, mode: EvalMode, data_type: &DataType) -> proto::Expression {
        let node = proto::UnaryArithmetic {
            op: op.into(),
            mode: mode.into(),
            child: Some(Box::new(column(0, data_type))),
        };
        expression(1, data_type, Kind::UnaryArithmetic(Box::new(node)))
    }

    fn compiled(expr: &proto::Expression, columns: &[ArrayRef]) -> (Result<ExprRef>, RecordBatch) {
        let fields: Vec<_> = columns
            .iter()
            .enumerate()
            .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns.to_vec()).unwrap();
        let context = CompileContext {
            input: &schema,
            time_zone: "UTC",
            zone: None,
        };
        (compile(expr, &context), batch)
    }

    fn run(expr: &proto::Expression, columns: &[ArrayRef]) -> Result<ArrayRef> {
        let (expr, batch) = compiled(expr, columns);
        expr.unwrap().evaluate(&batch)
    }

    fn array<T: ArrowPrimitiveType>(values: &[Option<T::Native>]) -> ArrayRef {
        Arc::new(values.iter().copied().collect::<PrimitiveArray<T>>())
    }

    fn ints(values: &[Option<i32>]) -> ArrayRef {
        array::<Int32Type>(values)
    }

    /// So từng bit, riêng các NaN được coi là như nhau.
    fn assert_same<T>(actual: &ArrayRef, expected: &[Option<T::Native>], context: &str)
    where
        T: ArrowPrimitiveType,
        T::Native: ArrowNativeTypeOp,
    {
        let actual: Vec<_> = actual.as_primitive::<T>().iter().collect();
        let nan = |v: T::Native| v.partial_cmp(&v).is_none();
        let same = actual.len() == expected.len()
            && actual.iter().zip(expected).all(|pair| match pair {
                (Some(a), Some(e)) => a.is_eq(*e) || (nan(*a) && nan(*e)),
                (a, e) => a.is_none() && e.is_none(),
            });
        assert!(same, "{context}: được {actual:?}, cần {expected:?}");
    }

    /// Chạy riêng từng dòng, sau đó chạy chung các dòng không lỗi trong một batch.
    fn check<T>(op: BinaryOp, modes: &[EvalMode], rows: &[Row<T::Native>])
    where
        T: ArrowPrimitiveType,
        T::Native: ArrowNativeTypeOp,
    {
        for &mode in modes {
            let expr = simple(op, mode, &T::DATA_TYPE);
            let (mut left, mut right, mut results) = (vec![], vec![], vec![]);
            for &(a, b, want) in rows {
                let columns = [array::<T>(&[a]), array::<T>(&[b])];
                let context = format!("{op:?} {mode:?} {a:?} {b:?}");
                match expected(want, mode) {
                    Some(value) => {
                        let actual = run(&expr, &columns).unwrap();
                        assert_same::<T>(&actual, &[value], &context);
                        left.push(a);
                        right.push(b);
                        results.push(value);
                    }
                    None => {
                        let error = run(&expr, &columns).unwrap_err();
                        let wanted = EngineError::at_row(1, 0, &[&columns[0], &columns[1]]);
                        // So bằng chuỗi để toán hạng NaN vẫn khớp.
                        assert_eq!(format!("{error:?}"), format!("{wanted:?}"), "{context}");
                    }
                }
            }
            let columns = [array::<T>(&left), array::<T>(&right)];
            let actual = run(&expr, &columns).unwrap();
            assert_same::<T>(&actual, &results, &format!("{op:?} {mode:?} cả batch"));
        }
    }

    fn integer_tables<T>(min: T::Native, max: T::Native, pmod_minus_one_min: T::Native)
    where
        T: ArrowPrimitiveType,
        T::Native: ArrowNativeTypeOp + From<i8>,
    {
        let n = |v: i8| T::Native::from(v);
        let s = |v: i8| Some(T::Native::from(v));
        let (zero, one, neg) = (s(0), s(1), s(-1));
        let (lo, hi) = (Some(min), Some(max));
        let nulls = [(None, one, N), (one, None, N), (None, None, N)];

        let add = [
            (hi, one, Over(min)),
            (lo, neg, Over(max)),
            (lo, hi, V(n(-1))),
            (zero, zero, V(n(0))),
        ];
        let subtract = [
            (lo, one, Over(max)),
            (hi, neg, Over(min)),
            (zero, lo, Over(min)),
            (neg, hi, V(min)),
            (neg, lo, V(max)),
        ];
        let multiply = [
            (lo, neg, Over(min)),
            (hi, neg, V(max.neg_wrapping())),
            (hi, s(2), Over(n(-2))),
            (lo, zero, V(n(0))),
            (lo, lo, Over(n(0))),
        ];
        for (op, rows) in [
            (Add, &add[..]),
            (Subtract, &subtract),
            (Multiply, &multiply),
        ] {
            check::<T>(op, ALL, &[rows, &nulls].concat());
        }

        let remainder = [
            (lo, neg, V(n(0))),
            (hi, neg, V(n(0))),
            (s(-7), s(3), V(n(-1))),
            (s(7), s(-3), V(n(1))),
            (lo, hi, V(n(-1))),
            (hi, lo, V(max)),
            (one, zero, Zero),
            (None, zero, N),
        ];
        check::<T>(Remainder, ALL, &[&remainder[..], &nulls].concat());

        let pmod = [
            (s(-7), s(3), V(n(2))),
            (s(7), s(-3), V(n(1))),
            (s(-7), s(-3), V(n(-1))),
            (lo, neg, V(n(0))),
            (neg, lo, V(pmod_minus_one_min)),
            (lo, hi, V(max.sub_wrapping(n(1)))),
            (hi, lo, V(max)),
            (lo, zero, Zero),
            (None, zero, N),
        ];
        check::<T>(Pmod, NO_TRY, &[&pmod[..], &nulls].concat());

        for &mode in NO_TRY {
            let input = [array::<T>(&[hi, zero, neg, None])];
            let negated = [Some(max.neg_wrapping()), zero, one, None];
            let absolute = [hi, zero, one, None];
            for (op, wanted) in [(UnaryOp::Negate, negated), (UnaryOp::Abs, absolute)] {
                let expr = single(op, mode, &T::DATA_TYPE);
                let actual = run(&expr, &input).unwrap();
                assert_same::<T>(&actual, &wanted, "một ngôi");

                let smallest = [array::<T>(&[lo])];
                let result = run(&expr, &smallest);
                if mode == Ansi {
                    let wanted = EngineError::at_row(1, 0, &[&smallest[0]]);
                    assert_eq!(result.unwrap_err(), wanted);
                } else {
                    assert_same::<T>(&result.unwrap(), &[lo], "quay vòng");
                }
            }
        }
    }

    #[test]
    fn so_nguyen_moi_phep_moi_che_do() {
        // Byte và short tính pmod bằng int nên không tràn như int và long.
        integer_tables::<Int8Type>(i8::MIN, i8::MAX, -1);
        integer_tables::<Int16Type>(i16::MIN, i16::MAX, -1);
        integer_tables::<Int32Type>(i32::MIN, i32::MAX, i32::MAX);
        integer_tables::<Int64Type>(i64::MIN, i64::MAX, i64::MAX);
    }

    #[test]
    fn chia_lay_phan_nguyen() {
        let (min, max) = (i64::MIN, i64::MAX);
        let rows = [
            (Some(min), Some(-1), Over(min)),
            (Some(min), Some(1), V(min)),
            (Some(max), Some(-1), V(-max)),
            (Some(7), Some(-2), V(-3)),
            (Some(-7), Some(2), V(-3)),
            (Some(0), Some(-1), V(0)),
            (Some(1), Some(0), Zero),
            (None, Some(0), N),
            (Some(0), None, N),
        ];
        check::<Int64Type>(IntegralDivide, NO_TRY, &rows);
    }

    fn float_tables<T>(max: T::Native)
    where
        T: ArrowPrimitiveType,
        T::Native: ArrowNativeTypeOp + From<f32>,
    {
        let s = |v: f32| Some(T::Native::from(v));
        let v = |x: f32| V(T::Native::from(x));
        let (inf, ninf, nan) = (f32::INFINITY, f32::NEG_INFINITY, f32::NAN);
        let (hi, lo) = (Some(max), Some(max.neg_wrapping()));

        let add = [
            (s(-0.0), s(-0.0), v(-0.0)),
            (s(-0.0), s(0.0), v(0.0)),
            (hi, hi, v(inf)),
            (s(inf), s(ninf), v(nan)),
            (s(nan), s(1.0), v(nan)),
            (None, s(1.0), N),
        ];
        let subtract = [(s(-0.0), s(0.0), v(-0.0)), (lo, hi, v(ninf))];
        let multiply = [(s(0.0), s(-1.0), v(-0.0)), (s(inf), s(0.0), v(nan))];
        let divide = [
            (s(1.0), s(0.0), Zero),
            (s(1.0), s(-0.0), Zero),
            (s(nan), s(0.0), Zero),
            (s(-0.0), s(1.0), v(-0.0)),
            (s(0.0), s(-1.0), v(-0.0)),
            (s(inf), s(inf), v(nan)),
            (s(1.0), s(inf), v(0.0)),
            (s(1.0), s(nan), v(nan)),
            (None, s(0.0), N),
            (s(1.0), None, N),
        ];
        let remainder = [
            (s(-7.0), s(3.0), v(-1.0)),
            (s(7.0), s(-3.0), v(1.0)),
            (s(-6.0), s(3.0), v(-0.0)),
            (s(1.0), s(inf), v(1.0)),
            (s(inf), s(1.0), v(nan)),
            (s(1.0), s(0.0), Zero),
            (s(1.0), s(-0.0), Zero),
        ];
        let pmod = [
            (s(-7.0), s(3.0), v(2.0)),
            (s(-7.0), s(-3.0), v(-1.0)),
            (s(7.0), s(-3.0), v(1.0)),
            (s(-6.0), s(3.0), v(-0.0)),
            (s(-1.0), s(inf), v(nan)),
            (s(1.0), s(inf), v(1.0)),
            (s(-1.0), s(ninf), v(nan)),
            (s(nan), s(1.0), v(nan)),
            (s(1.0), s(-0.0), Zero),
        ];
        check::<T>(Add, ALL, &add);
        check::<T>(Subtract, ALL, &subtract);
        check::<T>(Multiply, ALL, &multiply);
        check::<T>(Divide, ALL, &divide);
        check::<T>(Remainder, ALL, &remainder);
        check::<T>(Pmod, NO_TRY, &pmod);

        let input = [array::<T>(&[s(0.0), s(-0.0), s(ninf), s(nan), None])];
        let negated = [s(-0.0), s(0.0), s(inf), s(nan), None];
        let absolute = [s(0.0), s(0.0), s(inf), s(nan), None];
        for &mode in NO_TRY {
            for (op, wanted) in [(UnaryOp::Negate, negated), (UnaryOp::Abs, absolute)] {
                let actual = run(&single(op, mode, &T::DATA_TYPE), &input).unwrap();
                assert_same::<T>(&actual, &wanted, "một ngôi");
            }
        }
    }

    #[test]
    fn so_thuc_moi_phep_moi_che_do() {
        float_tables::<Float32Type>(f32::MAX);
        float_tables::<Float64Type>(f64::MAX);
    }

    #[test]
    fn gia_tri_rac_duoi_null_khong_gay_loi() {
        // Giá trị dưới null ở dòng đầu sẽ gây tràn hoặc chia cho 0 nếu bị xét tới.
        let masked = |values: Vec<i32>| -> ArrayRef {
            let nulls = NullBuffer::from(vec![false, true]);
            Arc::new(PrimitiveArray::<Int32Type>::new(values.into(), Some(nulls)))
        };
        for (op, garbage, wanted) in [(Add, 1, 9), (Remainder, 0, 0), (Pmod, 0, 0)] {
            let columns = [masked(vec![i32::MAX, 6]), masked(vec![garbage, 3])];
            let actual = run(&simple(op, Ansi, &DataType::Int32), &columns).unwrap();
            assert_same::<Int32Type>(&actual, &[None, Some(wanted)], "rác dưới null");
        }
    }

    #[test]
    fn mang_slice_va_dong_loi_dung_vi_tri() {
        let left = ints(&[Some(i32::MAX), Some(1), None, Some(i32::MAX)]).slice(1, 3);
        let right = ints(&[Some(0), Some(2), Some(1), Some(1)]).slice(1, 3);
        let columns = [left, right];
        let legacy = run(&simple(Add, Legacy, &DataType::Int32), &columns).unwrap();
        assert_same::<Int32Type>(&legacy, &[Some(3), None, Some(i32::MIN)], "slice");
        let error = run(&simple(Add, Ansi, &DataType::Int32), &columns).unwrap_err();
        let wanted = EngineError::at_row(1, 2, &[&columns[0], &columns[1]]);
        assert_eq!(error, wanted);
    }

    #[test]
    fn batch_rong() {
        let columns = [ints(&[]), ints(&[])];
        for op in [Add, Subtract, Multiply, Remainder, Pmod] {
            let actual = run(&simple(op, Ansi, &DataType::Int32), &columns).unwrap();
            assert_eq!(actual.len(), 0);
        }
        let expr = single(UnaryOp::Abs, Ansi, &DataType::Int32);
        assert_eq!(run(&expr, &columns[..1]).unwrap().len(), 0);
    }

    /// Cột cộng với chính nó ở chế độ ANSI, lỗi khi giá trị là lớn nhất.
    fn doubled(id: u32, index: u32) -> proto::Expression {
        let t = DataType::Int32;
        node(id, Add, Ansi, column(index, &t), column(index, &t), &t)
    }

    fn raised(result: Result<ArrayRef>) -> (u32, usize) {
        match result.unwrap_err() {
            EngineError::Row(e) => (e.expression_id, e.row),
            other => panic!("lỗi không mong đợi: {other}"),
        }
    }

    #[test]
    fn ve_khong_can_tinh_thi_khong_bao_loi() {
        let t = DataType::Int32;
        let max = Some(i32::MAX);
        // Cột 0 là vế làm lỗi, cột 1 quyết định có cần tính vế đó hay không.
        let columns = [ints(&[max, max, Some(1)]), ints(&[None, Some(0), Some(3)])];

        let expr = node(1, Remainder, Legacy, doubled(2, 0), column(1, &t), &t);
        let actual = run(&expr, &columns).unwrap();
        assert_same::<Int32Type>(&actual, &[None, None, Some(2)], "số chia null hoặc 0");

        // ANSI vẫn tính số bị chia khi số chia là 0, nên lỗi của nó đến trước.
        let expr = node(1, Remainder, Ansi, doubled(2, 0), column(1, &t), &t);
        assert_eq!(raised(run(&expr, &columns)), (2, 1));

        let columns = [ints(&[max, Some(1)]), ints(&[None, Some(3)])];
        let expr = node(1, Add, Ansi, column(1, &t), doubled(2, 0), &t);
        let actual = run(&expr, &columns).unwrap();
        assert_same::<Int32Type>(&actual, &[None, Some(5)], "vế trái null");
    }

    #[test]
    fn ca_hai_ve_loi_thi_bao_dung_ve_tinh_truoc() {
        let t = DataType::Int32;
        let columns = [ints(&[Some(i32::MAX)]), ints(&[Some(i32::MAX)])];
        let add = node(1, Add, Ansi, doubled(2, 0), doubled(3, 1), &t);
        assert_eq!(raised(run(&add, &columns)), (2, 0));
        let remainder = node(1, Remainder, Ansi, doubled(2, 0), doubled(3, 1), &t);
        assert_eq!(raised(run(&remainder, &columns)), (3, 0));
    }

    #[test]
    fn can_raise_chi_khi_co_the_loi() {
        let can_raise = |expr: proto::Expression, data_type: DataType| {
            let empty = new_empty_array(&data_type);
            let (expr, _) = compiled(&expr, &[Arc::clone(&empty), empty]);
            expr.unwrap().can_raise()
        };
        let (int, double) = (DataType::Int32, DataType::Float64);
        for &mode in ALL {
            let ansi = mode == Ansi;
            assert_eq!(can_raise(simple(Add, mode, &int), int.clone()), ansi);
            assert!(!can_raise(simple(Add, mode, &double), double.clone()));
            assert_eq!(
                can_raise(simple(Divide, mode, &double), double.clone()),
                ansi
            );
            assert_eq!(can_raise(simple(Remainder, mode, &int), int.clone()), ansi);
        }
        for &mode in NO_TRY {
            let integer = single(UnaryOp::Abs, mode, &int);
            assert_eq!(can_raise(integer, int.clone()), mode == Ansi);
            let float = single(UnaryOp::Abs, mode, &double);
            assert!(!can_raise(float, double.clone()));
        }
        let nested = node(1, Add, Legacy, doubled(2, 0), column(1, &int), &int);
        assert!(can_raise(nested, int.clone()));
    }

    #[test]
    fn kieu_hoac_che_do_khong_ho_tro_bi_tu_choi_khi_dung() {
        let rejected = |expr: proto::Expression, data_type: &DataType| {
            let empty = new_empty_array(data_type);
            let (result, _) = compiled(&expr, &[Arc::clone(&empty), empty]);
            matches!(result, Err(EngineError::Internal(_)))
        };
        let binaries = [
            (Divide, Legacy, DataType::Int64),
            (IntegralDivide, Legacy, DataType::Int32),
            (IntegralDivide, Try, DataType::Int64),
            (Pmod, Try, DataType::Int32),
            (Add, Legacy, DataType::Boolean),
            (Add, EvalMode::Unspecified, DataType::Int32),
            (BinaryOp::Unspecified, Legacy, DataType::Int32),
        ];
        for (op, mode, t) in binaries {
            let expr = simple(op, mode, &t);
            assert!(rejected(expr, &t), "{op:?} {mode:?} {t}");
        }
        let t = DataType::Int32;
        for op in [UnaryOp::Negate, UnaryOp::Abs] {
            assert!(rejected(single(op, Try, &t), &t), "{op:?}");
        }
        // Toán hạng khác kiểu kết quả.
        let (left, right) = (column(0, &t), column(1, &t));
        let widened = node(1, Add, Legacy, left, right, &DataType::Int64);
        assert!(rejected(widened, &t));
    }
}
