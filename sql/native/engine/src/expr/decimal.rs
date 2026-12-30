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

//! Số học trên DECIMAL, theo `Decimal.scala` và `arithmetic.scala` của Spark.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Decimal128Array, Int64Array, RecordBatch};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::datatypes::{i256, DataType, Decimal128Type};

use super::logic::validity;
use super::{evaluate_where, ExprRef, SparkExpr};
use crate::error::{EngineError, Result};
use crate::proto::binary_arithmetic::Op as BinaryOp;
use crate::proto::unary_arithmetic::Op as UnaryOp;
use crate::proto::EvalMode;

/// Luỹ thừa của 10 với số mũ từ 0 tới 76, số mũ lớn hơn bị chặn ở 76.
pub(super) fn pow10(exponent: u32) -> i256 {
    let exponent = exponent.min(76);
    let low = exponent.min(38);
    let high = i256::from_i128(10i128.pow(exponent - low));
    i256::from_i128(10i128.pow(low)).wrapping_mul(high)
}

/// Đổi scale, làm tròn HALF_UP khi giảm scale. `None` khi tràn i256.
pub(super) fn rescale_half_up(value: i256, from_scale: i32, to_scale: i32) -> Option<i256> {
    let shift = to_scale.abs_diff(from_scale);
    if to_scale >= from_scale {
        return match value == i256::ZERO {
            true => Some(value),
            false if shift > 76 => None,
            false => value.checked_mul(pow10(shift)),
        };
    }
    if shift <= 76 {
        return div_half_up(value, pow10(shift));
    }
    // 10^77 vượt i256, chỉ còn khả năng làm tròn lên 1 khi bỏ đúng 77 chữ số.
    let half = pow10(76).checked_mul(i256::from_i128(5))?;
    Some(match shift {
        77 if value >= half => i256::ONE,
        77 if value <= half.checked_neg()? => i256::MINUS_ONE,
        _ => i256::ZERO,
    })
}

/// Giá trị dạng i128 nếu trị tuyệt đối nhỏ hơn `10^precision`.
pub(super) fn fit(value: i256, precision: u8) -> Option<i128> {
    value.narrow(limit(precision))
}

/// Cận trên của trị tuyệt đối, là `10^precision`. DECIMAL có tối đa 38 chữ số.
fn limit(precision: u8) -> u128 {
    10u128.pow(u32::from(precision).min(38))
}

/// Số nguyên cho giá trị trung gian: i128 khi chắc chắn đủ chỗ, ngược lại i256.
trait Int: Copy + Ord {
    const ZERO: Self;
    fn widen(value: i128) -> Self;
    fn ten_pow(exponent: u32) -> Option<Self>;
    fn plus(self, other: Self) -> Option<Self>;
    fn minus(self, other: Self) -> Option<Self>;
    fn times(self, other: Self) -> Option<Self>;
    /// Thương cắt về phía 0, `None` khi chia cho 0.
    fn quot(self, other: Self) -> Option<Self>;
    /// Số dư cùng dấu số bị chia, `None` khi chia cho 0.
    fn modulo(self, other: Self) -> Option<Self>;
    fn rescale(self, from_scale: i32, to_scale: i32) -> Option<Self>;
    /// Giá trị dạng i128 nếu trị tuyệt đối nhỏ hơn `limit`.
    fn narrow(self, limit: u128) -> Option<i128>;
}

impl Int for i128 {
    const ZERO: Self = 0;

    fn widen(value: i128) -> Self {
        value
    }

    fn ten_pow(exponent: u32) -> Option<Self> {
        10i128.checked_pow(exponent)
    }

    fn plus(self, other: Self) -> Option<Self> {
        self.checked_add(other)
    }

    fn minus(self, other: Self) -> Option<Self> {
        self.checked_sub(other)
    }

    fn times(self, other: Self) -> Option<Self> {
        self.checked_mul(other)
    }

    fn quot(self, other: Self) -> Option<Self> {
        self.checked_div(other)
    }

    fn modulo(self, other: Self) -> Option<Self> {
        self.checked_rem(other)
    }

    fn rescale(self, from_scale: i32, to_scale: i32) -> Option<Self> {
        match Self::ten_pow(to_scale.abs_diff(from_scale)) {
            Some(factor) if to_scale >= from_scale => self.checked_mul(factor),
            Some(factor) => div_half_up(self, factor),
            // Bỏ từ 39 chữ số thì mọi i128 đều làm tròn về 0.
            None if to_scale < from_scale || self == 0 => Some(0),
            None => None,
        }
    }

    fn narrow(self, limit: u128) -> Option<i128> {
        (self.unsigned_abs() < limit).then_some(self)
    }
}

impl Int for i256 {
    const ZERO: Self = i256::ZERO;

    fn widen(value: i128) -> Self {
        i256::from_i128(value)
    }

    fn ten_pow(exponent: u32) -> Option<Self> {
        (exponent <= 76).then(|| pow10(exponent))
    }

    fn plus(self, other: Self) -> Option<Self> {
        self.checked_add(other)
    }

    fn minus(self, other: Self) -> Option<Self> {
        self.checked_sub(other)
    }

    fn times(self, other: Self) -> Option<Self> {
        self.checked_mul(other)
    }

    fn quot(self, other: Self) -> Option<Self> {
        self.checked_div(other)
    }

    fn modulo(self, other: Self) -> Option<Self> {
        self.checked_rem(other)
    }

    fn rescale(self, from_scale: i32, to_scale: i32) -> Option<Self> {
        rescale_half_up(self, from_scale, to_scale)
    }

    fn narrow(self, limit: u128) -> Option<i128> {
        self.to_i128()?.narrow(limit)
    }
}

/// Thương làm tròn HALF_UP, tức nửa đơn vị thì ra xa số 0. `None` khi chia cho 0.
fn div_half_up<I: Int>(dividend: I, divisor: I) -> Option<I> {
    let quotient = dividend.quot(divisor)?;
    // Nhân ngược rẻ hơn chia lần nữa, và tích không vượt số bị chia nên không tràn.
    let remainder = dividend.minus(quotient.times(divisor)?)?;
    let abs = |v: I| {
        if v < I::ZERO {
            I::ZERO.minus(v)
        } else {
            Some(v)
        }
    };
    let (remainder, magnitude) = (abs(remainder)?, abs(divisor)?);
    // So phần dư với phần còn thiếu, tránh nhân đôi phần dư gây tràn.
    if remainder < magnitude.minus(remainder)? {
        return Some(quotient);
    }
    let away = if (dividend < I::ZERO) == (divisor < I::ZERO) {
        1
    } else {
        -1
    };
    quotient.plus(I::widen(away))
}

/// Cách tính một dòng, quyết định xong lúc dựng biểu thức.
#[derive(Debug, Clone, Copy)]
struct Kernel {
    op: BinaryOp,
    /// Số chữ số 0 thêm vào từng vế trước khi tính.
    left_up: u32,
    right_up: u32,
    /// Scale của giá trị ngay sau phép tính.
    from_scale: i32,
    scale: i32,
    /// `10^precision` của kết quả, tính sẵn vì dòng nào cũng cần.
    limit: u128,
    /// `div` ở ANSI báo lỗi khi thương vượt BIGINT.
    long_checked: bool,
}

impl Kernel {
    fn new(op: BinaryOp, ansi: bool, s1: i32, s2: i32, precision: u8, scale: i32) -> Self {
        let common = s1.max(s2);
        let aligned = (common.abs_diff(s1), common.abs_diff(s2));
        let ((left_up, right_up), from_scale) = match op {
            BinaryOp::Multiply => ((0, 0), s1 + s2),
            BinaryOp::Divide => {
                // Thương ở scale kết quả bằng a * 10^shift / b.
                let shift = scale - s1 + s2;
                let up = shift.unsigned_abs();
                let ups = if shift >= 0 { (up, 0) } else { (0, up) };
                (ups, scale)
            }
            BinaryOp::IntegralDivide => (aligned, 0),
            _ => (aligned, common),
        };
        Self {
            op,
            left_up,
            right_up,
            from_scale,
            scale,
            limit: limit(precision),
            long_checked: ansi && op == BinaryOp::IntegralDivide,
        }
    }

    /// Mọi giá trị trung gian của toán hạng hợp lệ đều nằm trong 38 chữ số.
    fn fits_i128(&self, p1: u8, p2: u8) -> bool {
        let left = u32::from(p1) + self.left_up;
        let right = u32::from(p2) + self.right_up;
        let digits = match self.op {
            BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Pmod => left.max(right) + 1,
            BinaryOp::Multiply => left + right,
            _ => left.max(right),
        };
        let widened = u32::try_from(self.scale - self.from_scale).unwrap_or(0);
        digits + widened <= 38
    }

    /// `None` khi tràn hoặc chia cho 0.
    fn row<I: Int>(&self, a: i128, b: i128, left_factor: I, right_factor: I) -> Option<i128> {
        let a = I::widen(a).times(left_factor)?;
        let b = I::widen(b).times(right_factor)?;
        let value = match self.op {
            // Cộng, trừ và số dư: Spark tính đúng tuyệt đối, nên chỉ làm tròn một lần ở dưới.
            BinaryOp::Add => a.plus(b)?,
            BinaryOp::Subtract => a.minus(b)?,
            // Spark cắt tích còn 39 chữ số, chữ số quyết định HALF_UP chỉ mất khi đã tràn.
            BinaryOp::Multiply => a.times(b)?,
            // Giống `Decimal.div`, chia thẳng ở scale kết quả.
            BinaryOp::Divide => div_half_up(a, b)?,
            BinaryOp::IntegralDivide => a.quot(b)?,
            BinaryOp::Remainder => a.modulo(b)?,
            BinaryOp::Pmod => match a.modulo(b)? {
                r if r < I::ZERO => r.plus(b)?.modulo(b)?,
                r => r,
            },
            BinaryOp::Unspecified => return None,
        };
        let value = if self.from_scale == self.scale {
            value
        } else {
            value.rescale(self.from_scale, self.scale)?
        };
        let value = value.narrow(self.limit)?;
        (!self.long_checked || i64::try_from(value).is_ok()).then_some(value)
    }

    /// Tính cả cột, ghi vị trí các dòng không có kết quả vào `bad`.
    fn run(&self, fast: bool, l: &[i128], r: &[i128], bad: &mut Vec<usize>) -> Vec<i128> {
        let narrow = i128::ten_pow(self.left_up).zip(i128::ten_pow(self.right_up));
        let wide = i256::ten_pow(self.left_up).zip(i256::ten_pow(self.right_up));
        // Phần lớn giá trị thật vừa i128 dù kiểu rộng, chỉ dòng không vừa mới dùng i256.
        let row = |a: i128, b: i128| {
            let quick = narrow.and_then(|(up_a, up_b)| self.row(a, b, up_a, up_b));
            match quick {
                None if !fast => wide.and_then(|(up_a, up_b)| self.row(a, b, up_a, up_b)),
                quick => quick,
            }
        };
        l.iter()
            .zip(r)
            .enumerate()
            .map(|(i, (&a, &b))| {
                row(a, b).unwrap_or_else(|| {
                    bad.push(i);
                    0
                })
            })
            .collect()
    }

    /// Phép `+ - *` có thể tràn hay không, xét ở hai toán hạng có trị tuyệt đối lớn nhất.
    fn may_overflow(&self, p1: u8, p2: u8) -> bool {
        let largest = |p: u8| 10i128.checked_pow(p.into()).map_or(i128::MAX, |v| v - 1);
        let right = match self.op {
            BinaryOp::Subtract => -largest(p2),
            _ => largest(p2),
        };
        i256::ten_pow(self.left_up)
            .zip(i256::ten_pow(self.right_up))
            .and_then(|(l, r)| self.row(largest(p1), right, l, r))
            .is_none()
    }
}

#[derive(Debug)]
struct BinaryExpr {
    id: u32,
    kernel: Kernel,
    ansi: bool,
    /// Kiểu của hai vế bảo đảm i128 luôn đủ chỗ.
    fast: bool,
    can_raise: bool,
    data_type: DataType,
    left: ExprRef,
    right: ExprRef,
}

fn precision_and_scale(data_type: &DataType) -> Result<(u8, i32)> {
    match data_type {
        DataType::Decimal128(p, s) if *s >= 0 => Ok((*p, i32::from(*s))),
        other => Err(EngineError::internal(format!(
            "toán hạng có kiểu {other} thay vì DECIMAL"
        ))),
    }
}

/// Phép hai ngôi có toán hạng DECIMAL. `div` trả về BIGINT, các phép khác trả về DECIMAL.
pub(super) fn binary(
    id: u32,
    data_type: DataType,
    op: BinaryOp,
    mode: EvalMode,
    left: ExprRef,
    right: ExprRef,
) -> Result<ExprRef> {
    let (p1, s1) = precision_and_scale(left.data_type())?;
    let (p2, s2) = precision_and_scale(right.data_type())?;
    let no_try = matches!(mode, EvalMode::Legacy | EvalMode::Ansi);
    let any_mode = mode != EvalMode::Unspecified;
    let (precision, scale) = match (op, &data_type) {
        // Precision của thương trong Spark chỉ bị vượt khi thương quá 38 chữ số.
        (BinaryOp::IntegralDivide, DataType::Int64) if no_try => (38, 0),
        (
            BinaryOp::Add
            | BinaryOp::Subtract
            | BinaryOp::Multiply
            | BinaryOp::Divide
            | BinaryOp::Remainder,
            DataType::Decimal128(p, s),
        ) if any_mode => (*p, i32::from(*s)),
        (BinaryOp::Pmod, DataType::Decimal128(p, s)) if no_try => (*p, i32::from(*s)),
        _ => {
            return Err(EngineError::internal(format!(
                "không hỗ trợ {op:?} kiểu {data_type} ở chế độ {mode:?}"
            )))
        }
    };
    let ansi = mode == EvalMode::Ansi;
    let kernel = Kernel::new(op, ansi, s1, s2, precision, scale);
    let own = ansi
        && match op {
            BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply => kernel.may_overflow(p1, p2),
            // Số chia có thể bằng 0.
            _ => true,
        };
    let can_raise = own || left.can_raise() || right.can_raise();
    Ok(Arc::new(BinaryExpr {
        id,
        kernel,
        ansi,
        fast: kernel.fits_i128(p1, p2),
        can_raise,
        data_type,
        left,
        right,
    }))
}

impl BinaryExpr {
    fn compute(&self, left: &ArrayRef, right: &ArrayRef) -> Result<ArrayRef> {
        let l = left.as_primitive::<Decimal128Type>();
        let r = right.as_primitive::<Decimal128Type>();
        let mut bad = Vec::new();
        let values = self.kernel.run(self.fast, l.values(), r.values(), &mut bad);
        let mut nulls = NullBuffer::union(l.nulls(), r.nulls());
        if !bad.is_empty() {
            if self.ansi {
                // Giá trị rác dưới null không được gây lỗi.
                let valid = |i: usize| nulls.as_ref().is_none_or(|n| n.is_valid(i));
                if let Some(&row) = bad.iter().find(|&&i| valid(i)) {
                    return Err(EngineError::at_row(self.id, row, &[left, right]));
                }
            } else {
                let mut good = vec![true; values.len()];
                for i in bad {
                    good[i] = false;
                }
                nulls = NullBuffer::union(nulls.as_ref(), Some(&NullBuffer::from(good)));
            }
        }
        let result: ArrayRef = if self.kernel.op == BinaryOp::IntegralDivide {
            // LEGACY lấy 64 bit thấp như Spark, ANSI đã kiểm tra khoảng giá trị.
            let longs: Vec<i64> = values.into_iter().map(|v| v as i64).collect();
            Arc::new(Int64Array::new(longs.into(), nulls))
        } else {
            let array = Decimal128Array::new(values.into(), nulls);
            Arc::new(array.with_data_type(self.data_type.clone()))
        };
        Ok(result)
    }
}

impl SparkExpr for BinaryExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let is_division = matches!(
            self.kernel.op,
            BinaryOp::Divide | BinaryOp::IntegralDivide | BinaryOp::Remainder | BinaryOp::Pmod
        );
        let (left, right) = if is_division {
            // Spark tính số chia trước. ANSI vẫn tính số bị chia khi số chia là 0.
            let right = self.right.evaluate(batch)?;
            let left = evaluate_where(self.left.as_ref(), batch, || {
                let valid = validity(right.as_ref());
                if self.ansi {
                    return valid;
                }
                let values = right.as_primitive::<Decimal128Type>().values();
                &valid & &BooleanBuffer::collect_bool(values.len(), |i| values[i] != 0)
            })?;
            (left, right)
        } else {
            let left = self.left.evaluate(batch)?;
            let right = evaluate_where(self.right.as_ref(), batch, || validity(left.as_ref()))?;
            (left, right)
        };
        self.compute(&left, &right)
    }
}

/// Đổi dấu và `abs`, không bao giờ lỗi vì miền giá trị đối xứng.
#[derive(Debug)]
struct UnaryExpr {
    op: UnaryOp,
    data_type: DataType,
    child: ExprRef,
}

pub(super) fn unary(
    data_type: DataType,
    op: UnaryOp,
    mode: EvalMode,
    child: ExprRef,
) -> Result<ExprRef> {
    let supported = op != UnaryOp::Unspecified
        && matches!(mode, EvalMode::Legacy | EvalMode::Ansi)
        && child.data_type() == &data_type;
    if !supported {
        return Err(EngineError::internal(format!(
            "không hỗ trợ {op:?} kiểu {data_type} ở chế độ {mode:?}"
        )));
    }
    Ok(Arc::new(UnaryExpr {
        op,
        data_type,
        child,
    }))
}

impl SparkExpr for UnaryExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.child.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let child = self.child.evaluate(batch)?;
        let values = child.as_primitive::<Decimal128Type>();
        let result: Decimal128Array = match self.op {
            UnaryOp::Negate => values.unary(i128::wrapping_neg),
            UnaryOp::Abs => values.unary(i128::wrapping_abs),
            UnaryOp::Unspecified => return Err(EngineError::internal("phép số học rỗng")),
        };
        Ok(Arc::new(result.with_data_type(self.data_type.clone())))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{new_empty_array, BooleanArray};
    use arrow::compute::filter_record_batch;
    use arrow::datatypes::{Field, Int64Type, Schema};

    use super::super::logic::testing::{batch, col, error_at, guarded, ints};
    use super::*;
    use crate::expr::{compile, CompileContext};
    use crate::proto;
    use crate::proto::expression::Kind;

    use BinaryOp::{Add, Divide, IntegralDivide, Multiply, Pmod, Remainder, Subtract};
    use EvalMode::{Ansi, Legacy, Try};

    type Shape = (u8, i8);

    const TYPES: [Shape; 10] = [
        (1, 0),
        (5, 2),
        (9, 9),
        (18, 0),
        (18, 6),
        (19, 0),
        (20, 10),
        (38, 0),
        (38, 18),
        (38, 38),
    ];

    fn decimal((p, s): Shape) -> DataType {
        DataType::Decimal128(p, s)
    }

    fn proto_type(data_type: &DataType) -> proto::DataType {
        let kind = match data_type {
            DataType::Decimal128(p, s) => proto::data_type::Kind::Decimal(proto::DecimalType {
                precision: u32::from(*p),
                scale: *s as u32,
            }),
            _ => proto::data_type::Kind::Primitive(proto::PrimitiveType::Long.into()),
        };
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
        op: BinaryOp,
        mode: EvalMode,
        left: &DataType,
        right: &DataType,
        result: &DataType,
    ) -> proto::Expression {
        let node = proto::BinaryArithmetic {
            op: op.into(),
            mode: mode.into(),
            left: Some(Box::new(column(0, left))),
            right: Some(Box::new(column(1, right))),
        };
        expression(1, result, Kind::BinaryArithmetic(Box::new(node)))
    }

    fn compiled(expr: &proto::Expression, columns: &[ArrayRef]) -> (Result<ExprRef>, RecordBatch) {
        let fields: Vec<_> = columns
            .iter()
            .enumerate()
            .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let input = RecordBatch::try_new(Arc::clone(&schema), columns.to_vec()).unwrap();
        let context = CompileContext {
            input: &schema,
            time_zone: "UTC",
            zone: None,
        };
        (compile(expr, &context), input)
    }

    fn run(expr: &proto::Expression, columns: &[ArrayRef]) -> Result<ArrayRef> {
        let (expr, input) = compiled(expr, columns);
        expr.unwrap().evaluate(&input)
    }

    fn array(values: &[Option<i128>], (p, s): Shape) -> ArrayRef {
        let array = Decimal128Array::from(values.to_vec());
        Arc::new(array.with_precision_and_scale(p, s).unwrap())
    }

    fn decimals(array: &ArrayRef) -> Vec<Option<i128>> {
        array.as_primitive::<Decimal128Type>().iter().collect()
    }

    fn longs(array: &ArrayRef) -> Vec<Option<i64>> {
        array.as_primitive::<Int64Type>().iter().collect()
    }

    /// Kiểu kết quả theo `resultDecimalType` của Spark.
    fn result_type(op: BinaryOp, left: Shape, right: Shape, loss: bool) -> DataType {
        let (p1, s1) = (i32::from(left.0), i32::from(left.1));
        let (p2, s2) = (i32::from(right.0), i32::from(right.1));
        let scale = s1.max(s2);
        let (mut p, mut s) = match op {
            Add | Subtract => ((p1 - s1).max(p2 - s2) + scale + 1, scale),
            Multiply => (p1 + p2 + 1, s1 + s2),
            Divide => {
                let s = (s1 + p2 + 1).max(6);
                (p1 - s1 + s2 + s, s)
            }
            IntegralDivide => return DataType::Int64,
            _ => ((p1 - s1).min(p2 - s2) + scale, scale),
        };
        if loss {
            if p > 38 {
                s = (38 - (p - s)).max(s.min(6));
                p = 38;
            }
        } else if op == Divide {
            let mut int = (p1 - s1 + s2).min(38);
            let mut dec = (s1 + p2 + 1).clamp(6, 38);
            let diff = int + dec - 38;
            if diff > 0 {
                dec -= diff / 2 + 1;
                int = 38 - dec;
            }
            (p, s) = ((int + dec).min(38), dec);
        } else {
            (p, s) = (p.min(38), s.min(38));
        }
        DataType::Decimal128(p as u8, s as i8)
    }

    /// Cách tính chậm bằng i256, viết độc lập với phần cài đặt.
    fn reference(
        op: BinaryOp,
        (a, b): (i128, i128),
        (s1, s2): (i8, i8),
        result: &DataType,
        ansi: bool,
    ) -> Option<i128> {
        let (s1, s2) = (i32::from(s1), i32::from(s2));
        let ten = |e: i32| i256::from_i128(10).checked_pow(e as u32).unwrap();
        let (precision, scale) = match result {
            DataType::Decimal128(p, s) => (u32::from(*p), i32::from(*s)),
            _ => (38, 0),
        };
        let common = s1.max(s2);
        let (a, b) = (i256::from_i128(a), i256::from_i128(b));
        let x = a.checked_mul(ten(common - s1)).unwrap();
        let y = b.checked_mul(ten(common - s2)).unwrap();
        // Giá trị không scale của kết quả bằng num * 10^shift / den.
        let (mut num, mut den, shift) = match op {
            Add => (x.checked_add(y)?, i256::ONE, scale - common),
            Subtract => (x.checked_sub(y)?, i256::ONE, scale - common),
            Multiply => (a.checked_mul(b)?, i256::ONE, scale - s1 - s2),
            Divide => (a, b, scale - s1 + s2),
            IntegralDivide => (x.checked_div(y)?, i256::ONE, 0),
            Remainder => (x.checked_rem(y)?, i256::ONE, scale - common),
            _ => {
                let mut r = x.checked_rem(y)?;
                if r.is_negative() {
                    r = r.checked_add(y)?.checked_rem(y)?;
                }
                (r, i256::ONE, scale - common)
            }
        };
        if den == i256::ZERO {
            return None;
        }
        if shift >= 0 {
            num = num.checked_mul(ten(shift))?;
        } else {
            den = den.checked_mul(ten(-shift))?;
        }
        let two = i256::from_i128(2);
        let (n, d) = (num.checked_abs()?, den.checked_abs()?);
        let magnitude = n
            .checked_mul(two)?
            .checked_add(d)?
            .checked_div(d.checked_mul(two)?)?;
        let value = magnitude.to_i128()?;
        let negative = num.is_negative() != den.is_negative();
        let value = if negative { -value } else { value };
        let fits = value.unsigned_abs() < 10u128.pow(precision);
        let long = !(ansi && op == IntegralDivide) || i64::try_from(value).is_ok();
        (fits && long).then_some(value)
    }

    /// Các giá trị biên của một kiểu: 0, nhỏ nhất, lớn nhất, nửa đơn vị và sát nửa.
    fn samples((p, s): Shape) -> Vec<Option<i128>> {
        let max = 10i128.pow(p.into()) - 1;
        let one = 10i128.pow(s as u32);
        let half = 5 * 10i128.pow(u32::from(p) - 1);
        let unit = if s > 0 { one / 2 } else { 2 };
        let positive = [
            1,
            4,
            5,
            15,
            unit - 1,
            unit,
            one,
            half - 1,
            half,
            max - 1,
            max,
        ];
        let mut values = vec![None, Some(0)];
        for value in positive {
            if value > 0 && value <= max {
                values.push(Some(value));
                values.push(Some(-value));
            }
        }
        values
    }

    fn check_pair(op: BinaryOp, left: Shape, right: Shape, loss: bool) {
        let result = result_type(op, left, right, loss);
        let (lhs, rhs): (Vec<_>, Vec<_>) = samples(left)
            .into_iter()
            .flat_map(|a| samples(right).into_iter().map(move |b| (a, b)))
            .unzip();
        let columns = [array(&lhs, left), array(&rhs, right)];
        for mode in [Legacy, Ansi] {
            let context = format!("{op:?} {mode:?} {left:?} {right:?} {result}");
            let ansi = mode == Ansi;
            let expected: Vec<_> = lhs
                .iter()
                .zip(&rhs)
                .map(|(&a, &b)| {
                    a.zip(b)
                        .and_then(|pair| reference(op, pair, (left.1, right.1), &result, ansi))
                })
                .collect();
            let expr = node(op, mode, &decimal(left), &decimal(right), &result);
            let (expr, input) = compiled(&expr, &columns);
            let expr = expr.unwrap();
            // ANSI chạy riêng từng dòng lỗi, các dòng còn lại chạy chung.
            let fails: Vec<bool> = (0..lhs.len())
                .map(|i| ansi && lhs[i].is_some() && rhs[i].is_some() && expected[i].is_none())
                .collect();
            for i in (0..fails.len()).filter(|&i| fails[i]) {
                assert!(expr.can_raise(), "{context}");
                let row = input.slice(i, 1);
                let error = expr.evaluate(&row).unwrap_err();
                let wanted = EngineError::at_row(1, 0, &[row.column(0), row.column(1)]);
                assert_eq!(error, wanted, "{context} dòng {i}");
            }
            let keep: BooleanArray = fails.iter().map(|&fail| Some(!fail)).collect();
            let good = filter_record_batch(&input, &keep).unwrap();
            let actual = expr.evaluate(&good).unwrap();
            let expected: Vec<_> = expected
                .iter()
                .zip(&fails)
                .filter(|&(_, &fail)| !fail)
                .map(|(&value, _)| value)
                .collect();
            assert_eq!(actual.data_type(), &result, "{context}");
            if op == IntegralDivide {
                let expected: Vec<_> = expected.iter().map(|v| v.map(|v| v as i64)).collect();
                assert_eq!(longs(&actual), expected, "{context}");
            } else {
                assert_eq!(decimals(&actual), expected, "{context}");
            }
        }
    }

    fn check_all_types(op: BinaryOp) {
        for left in TYPES {
            for right in TYPES {
                for loss in [true, false] {
                    check_pair(op, left, right, loss);
                }
            }
        }
    }

    #[test]
    fn cong_tru_khop_cach_tinh_cham() {
        check_all_types(Add);
        check_all_types(Subtract);
    }

    #[test]
    fn nhan_chia_khop_cach_tinh_cham() {
        check_all_types(Multiply);
        check_all_types(Divide);
    }

    #[test]
    fn chia_nguyen_va_so_du_khop_cach_tinh_cham() {
        check_all_types(IntegralDivide);
        check_all_types(Remainder);
        check_all_types(Pmod);
    }

    /// Chạy một dòng ở chế độ LEGACY.
    fn one(op: BinaryOp, left: (i128, Shape), right: (i128, Shape), result: Shape) -> Option<i128> {
        let (t1, t2) = (decimal(left.1), decimal(right.1));
        let expr = node(op, Legacy, &t1, &t2, &decimal(result));
        let columns = [
            array(&[Some(left.0)], left.1),
            array(&[Some(right.0)], right.1),
        ];
        decimals(&run(&expr, &columns).unwrap())[0]
    }

    #[test]
    fn gia_tri_lay_tu_spark() {
        let int = (10, 0);
        let third = |a| one(Divide, (a, int), (3, int), (21, 11));
        assert_eq!(third(1), Some(33_333_333_333));
        assert_eq!(third(2), Some(66_666_666_667));
        assert_eq!(third(-2), Some(-66_666_666_667));

        let wide = (38, 18);
        let unit = 10i128.pow(18);
        let product = |a| one(Multiply, (a, wide), (unit, wide), (38, 6));
        assert_eq!(product(500_000_000_000), Some(1));
        assert_eq!(product(-500_000_000_000), Some(-1));
        assert_eq!(product(499_999_999_999), Some(0));

        let sum = |a| one(Add, (a, wide), (0, wide), (38, 17));
        assert_eq!((sum(5), sum(-5), sum(4)), (Some(1), Some(-1), Some(0)));

        let whole = (38, 0);
        let big = 10i128.pow(19);
        let product = |b| one(Multiply, (big, whole), (b, whole), whole);
        assert_eq!(product(big), None);
        assert_eq!(product(big - 1), Some(big * (big - 1)));

        let three = |v| (v, (1, 0));
        let seven = (-700, (5, 2));
        assert_eq!(one(Remainder, seven, three(3), (3, 2)), Some(-100));
        assert_eq!(one(Pmod, seven, three(3), (3, 2)), Some(200));
        assert_eq!(one(Pmod, seven, three(-3), (3, 2)), Some(-100));
    }

    #[test]
    fn chia_nguyen_cat_bit_o_legacy_va_bao_loi_o_ansi() {
        let cases = [
            // 2^64 chia 1, lấy 64 bit thấp.
            (1i128 << 64, (20, 0), 1, (1, 0), Some(0)),
            (i128::from(i64::MIN), (19, 0), -1, (1, 0), Some(i64::MIN)),
            // Thương 10^75 vượt precision 38 nên là null chứ không cắt bit.
            (10i128.pow(37), (38, 0), 1, (38, 38), None),
        ];
        for (a, left, b, right, legacy) in cases {
            let columns = [array(&[Some(a)], left), array(&[Some(b)], right)];
            let expr = |mode| {
                let (left, right) = (decimal(left), decimal(right));
                node(IntegralDivide, mode, &left, &right, &DataType::Int64)
            };
            let actual = run(&expr(Legacy), &columns).unwrap();
            assert_eq!(longs(&actual), [legacy], "{a} div {b}");
            let error = run(&expr(Ansi), &columns).unwrap_err();
            let wanted = EngineError::at_row(1, 0, &[&columns[0], &columns[1]]);
            assert_eq!(error, wanted, "{a} div {b}");
        }
    }

    #[test]
    fn null_slice_batch_rong_va_dong_loi_dung_vi_tri() {
        let shape = (5, 2);
        let left = array(&[Some(1), None, Some(100), Some(99_999)], shape).slice(1, 3);
        let right = array(&[Some(1), Some(0), Some(0), Some(1)], shape).slice(1, 3);
        let columns = [left, right];
        let t = decimal(shape);
        let expr = |op, mode| node(op, mode, &t, &t, &t);

        let legacy = run(&expr(Remainder, Legacy), &columns).unwrap();
        assert_eq!(decimals(&legacy), [None, None, Some(0)]);
        // Dòng có số bị chia null không báo chia cho 0.
        let error = run(&expr(Remainder, Ansi), &columns).unwrap_err();
        let wanted = EngineError::at_row(1, 1, &[&columns[0], &columns[1]]);
        assert_eq!(error, wanted);
        let error = run(&expr(Add, Ansi), &columns).unwrap_err();
        let wanted = EngineError::at_row(1, 2, &[&columns[0], &columns[1]]);
        assert_eq!(error, wanted);
        let tried = run(&expr(Add, Try), &columns).unwrap();
        assert_eq!(decimals(&tried), [None, Some(100), None]);

        let empty = [array(&[], shape), array(&[], shape)];
        assert_eq!(run(&expr(Divide, Ansi), &empty).unwrap().len(), 0);
    }

    #[test]
    fn so_bi_chia_chi_tinh_o_dong_can() {
        let t = decimal((5, 2));
        let dividend = array(&[Some(100); 3], (5, 2));
        let divisor = array(&[Some(0), Some(100), None], (5, 2));
        // Cột canh âm ở các dòng có số chia là 0 hoặc null.
        let guard = ints(&[Some(-1), Some(1), Some(-3)]);
        let input = batch(vec![dividend, divisor, guard]);
        let expr = |mode| {
            let left = guarded(0, 2, t.clone());
            binary(1, t.clone(), Remainder, mode, left, col(1, t.clone())).unwrap()
        };
        let actual = expr(Legacy).evaluate(&input).unwrap();
        assert_eq!(decimals(&actual), [None, Some(0), None]);
        assert_eq!(expr(Ansi).evaluate(&input).unwrap_err(), error_at(0, -1));
    }

    #[test]
    fn can_raise_chi_khi_ansi_va_co_the_loi() {
        let can_raise = |op, mode, left: Shape, right: Shape, result: Shape| {
            let (left, right) = (decimal(left), decimal(right));
            let expr = node(op, mode, &left, &right, &decimal(result));
            let columns = [new_empty_array(&left), new_empty_array(&right)];
            compiled(&expr, &columns).0.unwrap().can_raise()
        };
        let (ten, whole, five) = ((10, 0), (38, 0), (5, 2));
        assert!(!can_raise(Add, Ansi, ten, ten, (11, 0)));
        assert!(!can_raise(Subtract, Ansi, ten, ten, (11, 0)));
        assert!(!can_raise(Multiply, Ansi, five, five, (11, 4)));
        assert!(can_raise(Add, Ansi, whole, whole, whole));
        assert!(can_raise(Subtract, Ansi, whole, whole, whole));
        assert!(can_raise(Multiply, Ansi, (20, 0), (20, 0), whole));
        assert!(!can_raise(Add, Legacy, whole, whole, whole));
        assert!(!can_raise(Add, Try, whole, whole, whole));
        assert!(can_raise(Divide, Ansi, five, five, (13, 8)));
        assert!(!can_raise(Divide, Legacy, five, five, (13, 8)));
    }

    #[test]
    fn mot_ngoi_giu_kieu_va_khong_bao_loi() {
        let shape = (38, 18);
        let max = 10i128.pow(38) - 1;
        let input = [array(&[Some(max), Some(-max), Some(0), None], shape)];
        let t = decimal(shape);
        for mode in [Legacy, Ansi] {
            for (op, wanted) in [
                (UnaryOp::Negate, [Some(-max), Some(max), Some(0), None]),
                (UnaryOp::Abs, [Some(max), Some(max), Some(0), None]),
            ] {
                let node = proto::UnaryArithmetic {
                    op: op.into(),
                    mode: mode.into(),
                    child: Some(Box::new(column(0, &t))),
                };
                let expr = expression(1, &t, Kind::UnaryArithmetic(Box::new(node)));
                let (expr, batch) = compiled(&expr, &input);
                let expr = expr.unwrap();
                assert!(!expr.can_raise());
                let actual = expr.evaluate(&batch).unwrap();
                assert_eq!(actual.data_type(), &t);
                assert_eq!(decimals(&actual), wanted, "{op:?} {mode:?}");
            }
        }
    }

    #[test]
    fn che_do_hoac_kieu_khong_ho_tro_bi_tu_choi() {
        let t = decimal((5, 2));
        let columns = [new_empty_array(&t), new_empty_array(&t)];
        let rejected = |op, mode, result: &DataType| {
            let expr = node(op, mode, &t, &t, result);
            matches!(compiled(&expr, &columns).0, Err(EngineError::Internal(_)))
        };
        assert!(rejected(IntegralDivide, Try, &DataType::Int64));
        assert!(rejected(IntegralDivide, Legacy, &t));
        assert!(rejected(Pmod, Try, &t));
        assert!(rejected(Add, EvalMode::Unspecified, &t));
        assert!(rejected(Add, Legacy, &DataType::Int64));
        assert!(rejected(BinaryOp::Unspecified, Legacy, &t));
    }

    #[test]
    fn ham_dung_chung() {
        let number = i256::from_i128;
        assert_eq!(pow10(0), i256::ONE);
        assert_eq!(Some(pow10(76)), number(10).checked_pow(76));
        for (value, rounded) in [(25, 3), (-25, -3), (24, 2), (-24, -2)] {
            assert_eq!(rescale_half_up(number(value), 1, 0), Some(number(rounded)));
        }
        assert_eq!(rescale_half_up(number(7), 0, 2), Some(number(700)));
        assert_eq!(rescale_half_up(number(7), 0, 76), None);
        assert_eq!(rescale_half_up(number(0), 0, 100), Some(number(0)));
        assert_eq!(rescale_half_up(i256::MAX, 77, 0), Some(i256::ONE));
        assert_eq!(rescale_half_up(i256::MIN, 77, 0), Some(i256::MINUS_ONE));
        assert_eq!(rescale_half_up(i256::MAX, 78, 0), Some(i256::ZERO));
        assert_eq!(fit(number(999), 3), Some(999));
        assert_eq!(fit(number(-1000), 3), None);
        assert_eq!(fit(pow10(38), 38), None);
    }
}
