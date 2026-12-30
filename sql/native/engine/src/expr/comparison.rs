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

//! Phép so sánh và `IN` với danh sách hằng số, theo thứ tự của Spark.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Datum, RecordBatch, Scalar};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::compute::kernels::cmp;
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type,
    Int32Type, Int64Type, Int8Type, TimeUnit, TimestampMicrosecondType,
};

use super::logic::{typed_child, validity};
use super::{compile_child, evaluate_where, CompileContext, ExprRef, SparkExpr};
use crate::error::{EngineError, Result};
use crate::proto;
use crate::proto::comparison::Op;
use crate::proto::literal::Value;
use crate::types::{is_nested, literal_array};

fn check_comparable(data_type: &DataType) -> Result<()> {
    match data_type {
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Binary
        | DataType::Date32
        | DataType::Decimal128(_, _)
        | DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(()),
        other => Err(EngineError::internal(format!(
            "không so sánh được kiểu {other}"
        ))),
    }
}

#[derive(Debug)]
struct ComparisonExpr {
    op: Op,
    left: ExprRef,
    right: ExprRef,
    can_raise: bool,
}

impl ComparisonExpr {
    fn new(op: Op, left: ExprRef, right: ExprRef) -> Self {
        let can_raise = left.can_raise() || right.can_raise();
        Self {
            op,
            left,
            right,
            can_raise,
        }
    }
}

pub(super) fn compare(expr: &proto::Comparison, context: &CompileContext) -> Result<ExprRef> {
    let op = Op::try_from(expr.op).map_err(EngineError::internal)?;
    if op == Op::Unspecified {
        return Err(EngineError::internal("phép so sánh rỗng"));
    }
    let left = compile_child(expr.left.as_deref(), context)?;
    if is_nested(left.data_type()) {
        let right = typed_child(expr.right.as_deref(), left.data_type(), context)?;
        return super::nested_compare::comparison(op, left, right);
    }
    check_comparable(left.data_type())?;
    let right = typed_child(expr.right.as_deref(), left.data_type(), context)?;
    Ok(Arc::new(ComparisonExpr::new(op, left, right)))
}

impl SparkExpr for ComparisonExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Boolean
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let is_float = self.left.data_type().is_floating();
        let single = |expr: &ExprRef| {
            let value = expr.single_value().filter(|v| v.is_valid(0));
            value.map(|v| Scalar::new(Arc::clone(v)))
        };
        // So với hằng số thì không cần nhân hằng ra đủ số dòng
        if !is_float && self.left.single_value().is_none() {
            if let Some(right) = single(&self.right) {
                let left = self.left.evaluate(batch)?;
                return Ok(Arc::new(compare_arrow(self.op, &left, &right)?));
            }
        }
        let left = self.left.evaluate(batch)?;
        let right = if self.op == Op::EqualNullSafe {
            self.right.evaluate(batch)?
        } else {
            evaluate_where(self.right.as_ref(), batch, || validity(left.as_ref()))?
        };
        // Kernel của Arrow xếp số thực theo total order nên số thực phải so riêng.
        let result = match left.data_type() {
            DataType::Float32 => compare_floats::<Float32Type>(self.op, &left, &right)?,
            DataType::Float64 => compare_floats::<Float64Type>(self.op, &left, &right)?,
            _ => compare_arrow(self.op, &left, &right)?,
        };
        Ok(Arc::new(result))
    }
}

fn compare_arrow(op: Op, left: &dyn Datum, right: &dyn Datum) -> Result<BooleanArray> {
    Ok(match op {
        Op::Equal => cmp::eq(left, right)?,
        Op::EqualNullSafe => cmp::not_distinct(left, right)?,
        Op::LessThan => cmp::lt(left, right)?,
        Op::LessThanOrEqual => cmp::lt_eq(left, right)?,
        Op::GreaterThan => cmp::gt(left, right)?,
        Op::GreaterThanOrEqual => cmp::gt_eq(left, right)?,
        Op::Unspecified => return Err(EngineError::internal("phép so sánh rỗng")),
    })
}

// NaN bằng NaN và lớn hơn mọi số, còn hai dấu của số 0 bằng nhau sẵn theo IEEE.
fn float_eq(a: f64, b: f64) -> bool {
    a == b || (a.is_nan() && b.is_nan())
}

fn float_lt(a: f64, b: f64) -> bool {
    a < b || (!a.is_nan() && b.is_nan())
}

fn compare_floats<T>(op: Op, left: &ArrayRef, right: &ArrayRef) -> Result<BooleanArray>
where
    T: ArrowPrimitiveType,
    T::Native: Into<f64>,
{
    let (l, r) = (left.as_primitive::<T>(), right.as_primitive::<T>());
    let (a, b) = (l.values(), r.values());
    if a.len() != b.len() {
        return Err(EngineError::internal("hai vế so sánh khác số dòng"));
    }
    let collect = |test: fn(f64, f64) -> bool| {
        BooleanBuffer::collect_bool(a.len(), |i| test(a[i].into(), b[i].into()))
    };
    let values = match op {
        Op::Equal | Op::EqualNullSafe => collect(float_eq),
        Op::LessThan => collect(float_lt),
        Op::LessThanOrEqual => collect(|x, y| !float_lt(y, x)),
        Op::GreaterThan => collect(|x, y| float_lt(y, x)),
        Op::GreaterThanOrEqual => collect(|x, y| !float_lt(x, y)),
        Op::Unspecified => return Err(EngineError::internal("phép so sánh rỗng")),
    };
    if op != Op::EqualNullSafe {
        return Ok(BooleanArray::new(
            values,
            NullBuffer::union(l.nulls(), r.nulls()),
        ));
    }
    if l.null_count() == 0 && r.null_count() == 0 {
        return Ok(BooleanArray::new(values, None));
    }
    let (valid_left, valid_right) = (validity(l), validity(r));
    let both_valid = &(&values & &valid_left) & &valid_right;
    let both_null = &!&valid_left & &!&valid_right;
    Ok(BooleanArray::new(&both_valid | &both_null, None))
}

/// Hằng số khác null của danh sách `IN`.
#[derive(Debug)]
enum Members {
    /// Đã sắp xếp. Số thực lưu bằng bit đã chuẩn hoá.
    Numbers(Vec<i64>),
    Bytes(HashSet<Vec<u8>>),
    /// Giá trị không scale của DECIMAL, đã sắp xếp.
    Decimals(Vec<i128>),
}

/// Khoá để hai số bằng nhau theo Spark có cùng bit.
fn float_key(value: f64) -> i64 {
    let value = if value.is_nan() {
        f64::NAN
    } else if value == 0.0 {
        0.0
    } else {
        value
    };
    value.to_bits() as i64
}

#[derive(Debug)]
struct InExpr {
    value: ExprRef,
    members: Members,
    has_null: bool,
    can_raise: bool,
}

impl InExpr {
    fn new(value: ExprRef, list: &[proto::Literal]) -> Result<Self> {
        let data_type = value.data_type();
        check_comparable(data_type)?;
        if list.is_empty() {
            return Err(EngineError::internal("danh sách IN rỗng"));
        }
        let mut numbers = Vec::new();
        let mut bytes = HashSet::new();
        let mut decimals = Vec::new();
        let is_decimal = matches!(data_type, DataType::Decimal128(_, _));
        let mut has_null = false;
        for literal in list {
            // Kiểm tra hằng số khớp kiểu, DECIMAL còn lấy giá trị từ mảng này.
            let array = literal_array(literal, data_type, 1)?;
            match &literal.value {
                None => has_null = true,
                Some(_) if is_decimal => {
                    decimals.push(array.as_primitive::<Decimal128Type>().value(0));
                }
                Some(Value::Boolean(v)) => numbers.push(i64::from(*v)),
                Some(Value::Integral(v)) => numbers.push(*v),
                Some(Value::Float(v)) => numbers.push(float_key((*v).into())),
                Some(Value::Double(v)) => numbers.push(float_key(*v)),
                Some(Value::Bytes(v)) => {
                    bytes.insert(v.clone());
                }
                Some(Value::Items(_)) => {
                    return Err(EngineError::internal("IN không nhận kiểu lồng nhau"));
                }
            }
        }
        let members = if data_type == &DataType::Binary {
            Members::Bytes(bytes)
        } else if is_decimal {
            decimals.sort_unstable();
            decimals.dedup();
            Members::Decimals(decimals)
        } else {
            numbers.sort_unstable();
            numbers.dedup();
            Members::Numbers(numbers)
        };
        let can_raise = value.can_raise();
        Ok(Self {
            value,
            members,
            has_null,
            can_raise,
        })
    }
}

pub(super) fn in_list(expr: &proto::In, context: &CompileContext) -> Result<ExprRef> {
    let value = compile_child(expr.value.as_deref(), context)?;
    if is_nested(value.data_type()) {
        return super::nested_compare::in_list(value, &expr.list);
    }
    Ok(Arc::new(InExpr::new(value, &expr.list)?))
}

fn search<T: ArrowPrimitiveType>(
    array: &ArrayRef,
    members: &[i64],
    key: impl Fn(T::Native) -> i64,
) -> BooleanBuffer {
    let values = array.as_primitive::<T>().values();
    BooleanBuffer::collect_bool(values.len(), |i| {
        members.binary_search(&key(values[i])).is_ok()
    })
}

impl SparkExpr for InExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Boolean
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let value = self.value.evaluate(batch)?;
        let found = match (&self.members, value.data_type()) {
            (Members::Bytes(set), DataType::Binary) => {
                let array = value.as_binary::<i32>();
                BooleanBuffer::collect_bool(array.len(), |i| set.contains(array.value(i)))
            }
            (Members::Decimals(list), DataType::Decimal128(_, _)) => {
                let values = value.as_primitive::<Decimal128Type>().values();
                BooleanBuffer::collect_bool(values.len(), |i| {
                    list.binary_search(&values[i]).is_ok()
                })
            }
            (Members::Numbers(list), DataType::Boolean) => {
                let array = value.as_boolean();
                BooleanBuffer::collect_bool(array.len(), |i| {
                    list.binary_search(&i64::from(array.value(i))).is_ok()
                })
            }
            (Members::Numbers(list), DataType::Int8) => search::<Int8Type>(&value, list, i64::from),
            (Members::Numbers(list), DataType::Int16) => {
                search::<Int16Type>(&value, list, i64::from)
            }
            (Members::Numbers(list), DataType::Int32) => {
                search::<Int32Type>(&value, list, i64::from)
            }
            (Members::Numbers(list), DataType::Int64) => {
                search::<Int64Type>(&value, list, i64::from)
            }
            (Members::Numbers(list), DataType::Date32) => {
                search::<Date32Type>(&value, list, i64::from)
            }
            (Members::Numbers(list), DataType::Timestamp(TimeUnit::Microsecond, _)) => {
                search::<TimestampMicrosecondType>(&value, list, i64::from)
            }
            (Members::Numbers(list), DataType::Float32) => {
                search::<Float32Type>(&value, list, |v| float_key(v.into()))
            }
            (Members::Numbers(list), DataType::Float64) => {
                search::<Float64Type>(&value, list, float_key)
            }
            (_, other) => {
                return Err(EngineError::internal(format!(
                    "IN không hỗ trợ kiểu {other}"
                )))
            }
        };
        // Danh sách có null thì dòng không khớp thành null.
        let nulls = if self.has_null {
            NullBuffer::union(value.nulls(), Some(&NullBuffer::new(found.clone())))
        } else {
            value.nulls().cloned()
        };
        Ok(Arc::new(BooleanArray::new(found, nulls)))
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering::{self, Equal, Greater, Less};

    use arrow::array::{
        BinaryArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int64Array,
        Int8Array, TimestampMicrosecondArray,
    };

    use super::super::logic::testing::*;
    use super::*;
    use crate::proto::PrimitiveType;

    const T: Option<bool> = Some(true);
    const F: Option<bool> = Some(false);
    const N: Option<bool> = None;

    const OPS: [Op; 6] = [
        Op::Equal,
        Op::EqualNullSafe,
        Op::LessThan,
        Op::LessThanOrEqual,
        Op::GreaterThan,
        Op::GreaterThanOrEqual,
    ];

    fn holds(op: Op, order: Ordering) -> bool {
        match op {
            Op::Equal | Op::EqualNullSafe => order == Equal,
            Op::LessThan => order == Less,
            Op::LessThanOrEqual => order != Greater,
            Op::GreaterThan => order == Greater,
            Op::GreaterThanOrEqual => order != Less,
            Op::Unspecified => false,
        }
    }

    fn run(expr: &dyn SparkExpr, input: &RecordBatch) -> BooleanArray {
        expr.evaluate(input).unwrap().as_boolean().clone()
    }

    /// Chạy cả sáu phép trên hai cột không null, gồm cả bản slice và batch rỗng.
    fn check(left: ArrayRef, right: ArrayRef, orders: &[Ordering]) {
        let data_type = left.data_type().clone();
        let input = batch(vec![left, right]);
        for op in OPS {
            let (left, right) = (col(0, data_type.clone()), col(1, data_type.clone()));
            let expr = ComparisonExpr::new(op, left, right);
            let expected: BooleanArray = orders.iter().map(|&o| Some(holds(op, o))).collect();
            assert_eq!(run(&expr, &input), expected, "{op:?} {data_type}");
            let length = orders.len() - 1;
            let sliced = run(&expr, &input.slice(1, length));
            assert_eq!(
                sliced,
                expected.slice(1, length),
                "{op:?} {data_type} slice"
            );
            assert_eq!(run(&expr, &input.slice(0, 0)).len(), 0);
        }
    }

    const NAN: f64 = f64::NAN;
    const INF: f64 = f64::INFINITY;

    const FLOATS: [(f64, f64, Ordering); 12] = [
        (NAN, NAN, Equal),
        (-NAN, NAN, Equal),
        (NAN, INF, Greater),
        (-NAN, INF, Greater),
        (INF, NAN, Less),
        (-INF, -NAN, Less),
        (-0.0, 0.0, Equal),
        (0.0, -0.0, Equal),
        (-INF, INF, Less),
        (INF, INF, Equal),
        (-INF, -INF, Equal),
        (2.0, 1.0, Greater),
    ];

    #[test]
    fn so_thuc_nan_am_khong_va_vo_cung() {
        let orders = FLOATS.map(|row| row.2);
        check(
            Arc::new(Float64Array::from(FLOATS.map(|row| row.0).to_vec())),
            Arc::new(Float64Array::from(FLOATS.map(|row| row.1).to_vec())),
            &orders,
        );
        check(
            Arc::new(Float32Array::from(FLOATS.map(|row| row.0 as f32).to_vec())),
            Arc::new(Float32Array::from(FLOATS.map(|row| row.1 as f32).to_vec())),
            &orders,
        );
    }

    #[test]
    fn cac_kieu_con_lai() {
        let orders = [Less, Equal, Greater];
        check(
            bools(&[F, T, T]),
            bools(&[T, T, F]),
            &[Less, Equal, Greater],
        );
        check(
            Arc::new(Int8Array::from(vec![i8::MIN, 0, i8::MAX])),
            Arc::new(Int8Array::from(vec![i8::MAX, 0, i8::MIN])),
            &orders,
        );
        check(
            Arc::new(Int64Array::from(vec![-1, i64::MAX, 1])),
            Arc::new(Int64Array::from(vec![0, i64::MAX, i64::MIN])),
            &orders,
        );
        check(
            Arc::new(Date32Array::from(vec![-1, 5, 7])),
            Arc::new(Date32Array::from(vec![0, 5, 6])),
            &orders,
        );
        let time = |values: Vec<i64>| -> ArrayRef {
            Arc::new(TimestampMicrosecondArray::from(values).with_timezone("Asia/Ho_Chi_Minh"))
        };
        check(time(vec![-1, 5, 7]), time(vec![0, 5, 6]), &orders);
        // Byte so không dấu, chuỗi là tiền tố thì nhỏ hơn.
        let binary =
            |values: [&[u8]; 4]| -> ArrayRef { Arc::new(BinaryArray::from_iter_values(values)) };
        check(
            binary([b"ab", &[0x7f], &[0xff, 0x00], b""]),
            binary([b"abc", &[0x80], &[0xff, 0x00], b""]),
            &[Less, Less, Equal, Equal],
        );
    }

    #[test]
    fn null_safe_va_bang_thuong_tren_bang_3x3() {
        let left = [T, T, T, F, F, F, N, N, N];
        let right = [T, F, N, T, F, N, T, F, N];
        let safe = [T, F, F, F, T, F, F, F, T];
        let plain = [T, F, N, F, T, N, N, N, N];
        let floats = |values: [Option<bool>; 9]| -> ArrayRef {
            let numbers = values.map(|v| v.map(|b| if b { NAN } else { -0.0 }));
            Arc::new(Float64Array::from(numbers.to_vec()))
        };
        for (columns, data_type) in [
            ([bools(&left), bools(&right)], DataType::Boolean),
            ([floats(left), floats(right)], DataType::Float64),
        ] {
            let input = batch(columns.to_vec());
            for (op, expected) in [(Op::EqualNullSafe, safe), (Op::Equal, plain)] {
                let expr =
                    ComparisonExpr::new(op, col(0, data_type.clone()), col(1, data_type.clone()));
                let expected = BooleanArray::from(expected.to_vec());
                assert_eq!(run(&expr, &input), expected, "{op:?} {data_type}");
                assert_eq!(run(&expr, &input.slice(2, 6)), expected.slice(2, 6));
            }
        }
    }

    #[test]
    fn ve_phai_chi_tinh_khi_ve_trai_khac_null() {
        let left = ints(&[None, Some(1), Some(2)]);
        let right = ints(&[Some(1), Some(1), Some(1)]);
        let skip = ints(&[Some(-1), Some(1), Some(1)]);
        let fail = ints(&[Some(-1), Some(1), Some(-3)]);
        let input = batch(vec![left, right, skip, fail]);
        let expr = |op, guard| {
            let right = guarded(1, guard, DataType::Int32);
            ComparisonExpr::new(op, col(0, DataType::Int32), right)
        };
        assert_eq!(
            run(&expr(Op::Equal, 2), &input),
            BooleanArray::from(vec![N, T, F])
        );
        let error = expr(Op::Equal, 3).evaluate(&input).unwrap_err();
        assert_eq!(error, error_at(2, -3));
        // Phép so sánh bằng an toàn với null tính vế phải ở mọi dòng.
        let error = expr(Op::EqualNullSafe, 2).evaluate(&input).unwrap_err();
        assert_eq!(error, error_at(0, -1));
    }

    fn literals(values: &[Option<Value>]) -> Vec<proto::Literal> {
        values
            .iter()
            .map(|value| proto::Literal {
                value: value.clone(),
            })
            .collect()
    }

    fn check_in(column: ArrayRef, list: &[Option<Value>], expected: &[Option<bool>]) {
        let data_type = column.data_type().clone();
        let expr = InExpr::new(col(0, data_type.clone()), &literals(list)).unwrap();
        let input = batch(vec![column]);
        let expected = BooleanArray::from(expected.to_vec());
        assert_eq!(run(&expr, &input), expected, "{data_type} {list:?}");
        let length = expected.len() - 1;
        assert_eq!(
            run(&expr, &input.slice(1, length)),
            expected.slice(1, length)
        );
        assert_eq!(run(&expr, &input.slice(0, 0)).len(), 0);
    }

    #[test]
    fn in_co_null() {
        let column = || ints(&[Some(1), Some(2), None, Some(300)]);
        let int = |v| Some(Value::Integral(v));
        check_in(column(), &[int(300), int(1), int(1)], &[T, F, N, T]);
        check_in(column(), &[int(300), None, int(1)], &[T, N, N, T]);
        check_in(column(), &[None], &[N, N, N, N]);
    }

    #[test]
    fn in_so_thuc_voi_nan_va_so_khong() {
        let column: ArrayRef = Arc::new(Float64Array::from(vec![-NAN, -0.0, 1.0, INF]));
        let double = |v| Some(Value::Double(v));
        check_in(
            Arc::clone(&column),
            &[double(NAN), double(0.0)],
            &[T, T, F, F],
        );
        check_in(column, &[double(-0.0), None], &[N, T, N, N]);
        let column: ArrayRef = Arc::new(Float32Array::from(vec![f32::NAN, 0.0, -1.0]));
        let float = |v| Some(Value::Float(v));
        check_in(column, &[float(-f32::NAN), float(-0.0)], &[T, T, F]);
    }

    #[test]
    fn in_chuoi_va_boolean() {
        let column: ArrayRef = Arc::new(BinaryArray::from(vec![
            Some(b"a".as_slice()),
            Some(&[0xff][..]),
            Some(b"".as_slice()),
            None,
        ]));
        let bytes = |v: &[u8]| Some(Value::Bytes(v.to_vec()));
        check_in(column, &[bytes(&[0xff]), bytes(b"")], &[F, T, T, N]);
        let column = bools(&[T, F, N]);
        check_in(column, &[Some(Value::Boolean(false))], &[F, T, N]);
    }

    #[test]
    fn so_sanh_va_in_voi_decimal() {
        let decimal = |values: Vec<Option<i128>>| -> ArrayRef {
            let array = Decimal128Array::from(values);
            Arc::new(array.with_precision_and_scale(38, 18).unwrap())
        };
        let max = 10i128.pow(38) - 1;
        check(
            decimal(vec![Some(-max), Some(0), Some(max)]),
            decimal(vec![Some(max), Some(0), Some(-max)]),
            &[Less, Equal, Greater],
        );
        let column = decimal(vec![Some(-1), Some(max), Some(2), None]);
        let bytes = |v: i128| Some(Value::Bytes(v.to_be_bytes().to_vec()));
        let list = [bytes(max), bytes(-1), bytes(-1)];
        check_in(Arc::clone(&column), &list, &[T, T, F, N]);
        check_in(column, &[bytes(2), None], &[N, N, T, N]);
    }

    #[test]
    fn danh_sach_in_rong_hoac_sai_kieu_bi_tu_choi() {
        let value = || col(0, DataType::Int8);
        assert!(InExpr::new(value(), &[]).is_err());
        for wrong in [Value::Integral(300), Value::Double(1.0)] {
            assert!(InExpr::new(value(), &literals(&[Some(wrong)])).is_err());
        }
        let unsupported = col(0, DataType::Utf8);
        assert!(InExpr::new(unsupported, &literals(&[None])).is_err());
    }

    #[test]
    fn hai_ve_khac_kieu_bi_tu_choi() {
        let int = literal_expr(PrimitiveType::Int, Value::Integral(1));
        let long = literal_expr(PrimitiveType::Long, Value::Integral(1));
        let expr = proto::Comparison {
            op: Op::Equal.into(),
            left: Some(Box::new(int)),
            right: Some(Box::new(long)),
        };
        with_context(|context| assert!(compare(&expr, context).is_err()));
    }

    #[test]
    fn so_voi_hang_so_giong_so_voi_cot() {
        let bytes = |v: &str| Some(Value::Bytes(v.as_bytes().to_vec()));
        let text = [Some("a"), None, Some("b"), Some(""), Some("bb")];
        let text: ArrayRef = Arc::new(BinaryArray::from_iter(text.map(|v| v.map(str::as_bytes))));
        let numbers: ArrayRef = Arc::new(Int64Array::from(vec![Some(-1), None, Some(7), Some(9)]));
        let doubles = vec![Some(f64::NAN), None, Some(-0.0), Some(1.5)];
        let doubles: ArrayRef = Arc::new(Float64Array::from(doubles));
        let cases = [
            (&text, vec![bytes("b"), bytes(""), None]),
            (&numbers, vec![Some(Value::Integral(7)), None]),
            (
                &doubles,
                vec![
                    Some(Value::Double(0.0)),
                    Some(Value::Double(f64::NAN)),
                    None,
                ],
            ),
        ];
        for (column, values) in cases {
            let data_type = column.data_type();
            for value in values {
                let value = proto::Literal { value };
                let repeated = literal_array(&value, data_type, column.len()).unwrap();
                let input = batch(vec![Arc::clone(column), repeated]);
                let constant = || super::super::literal(&value, data_type.clone()).unwrap();
                let (left, right) = (|| col(0, data_type.clone()), || col(1, data_type.clone()));
                for op in OPS {
                    let expected = run(&ComparisonExpr::new(op, left(), right()), &input);
                    let actual = run(&ComparisonExpr::new(op, left(), constant()), &input);
                    assert_eq!(actual, expected, "{op:?} {value:?}");
                    let expected = run(&ComparisonExpr::new(op, right(), left()), &input);
                    let actual = run(&ComparisonExpr::new(op, constant(), left()), &input);
                    assert_eq!(actual, expected, "đảo vế {op:?} {value:?}");
                }
            }
        }
    }
}
