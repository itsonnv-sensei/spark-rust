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

//! `AND`, `OR` theo logic ba trị, `NOT`, `IS NULL` và `IS NOT NULL`.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch};
use arrow::buffer::BooleanBuffer;
use arrow::compute::{and_kleene, is_not_null, is_null, not, or_kleene};
use arrow::datatypes::DataType;

use super::{compile_child, evaluate_where, CompileContext, ExprRef, SparkExpr};
use crate::error::{EngineError, Result};
use crate::proto;
use crate::proto::logical::Op as LogicalOp;
use crate::proto::unary_predicate::Op as UnaryOp;

/// Dựng biểu thức con bắt buộc và kiểm tra kiểu của nó.
pub(super) fn typed_child(
    expr: Option<&proto::Expression>,
    data_type: &DataType,
    context: &CompileContext,
) -> Result<ExprRef> {
    let child = compile_child(expr, context)?;
    if child.data_type() != data_type {
        return Err(EngineError::internal(format!(
            "biểu thức con có kiểu {} thay vì {data_type}",
            child.data_type()
        )));
    }
    Ok(child)
}

/// Các dòng khác null của mảng.
pub(super) fn validity(array: &dyn Array) -> BooleanBuffer {
    match array.nulls() {
        Some(nulls) => nulls.inner().clone(),
        None => BooleanBuffer::new_set(array.len()),
    }
}

#[derive(Debug)]
struct LogicalExpr {
    op: LogicalOp,
    left: ExprRef,
    right: ExprRef,
    // Tính sẵn để chuỗi dài không phải duyệt lại cả cây ở mỗi tầng.
    can_raise: bool,
}

impl LogicalExpr {
    fn new(op: LogicalOp, left: ExprRef, right: ExprRef) -> Self {
        let can_raise = left.can_raise() || right.can_raise();
        Self {
            op,
            left,
            right,
            can_raise,
        }
    }
}

pub(super) fn logical(expr: &proto::Logical, context: &CompileContext) -> Result<ExprRef> {
    let op = LogicalOp::try_from(expr.op).map_err(EngineError::internal)?;
    if op == LogicalOp::Unspecified {
        return Err(EngineError::internal("phép logic rỗng"));
    }
    let left = typed_child(expr.left.as_deref(), &DataType::Boolean, context)?;
    let right = typed_child(expr.right.as_deref(), &DataType::Boolean, context)?;
    Ok(Arc::new(LogicalExpr::new(op, left, right)))
}

impl SparkExpr for LogicalExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Boolean
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let left_array = self.left.evaluate(batch)?;
        let left = left_array.as_boolean();
        let and = self.op == LogicalOp::And;
        // Vế trái đã quyết định mọi dòng thì không cần vế phải.
        let undecided = if and {
            left.has_true()
        } else {
            left.has_false()
        };
        if !undecided && left.null_count() == 0 {
            return Ok(left_array);
        }
        let right = evaluate_where(self.right.as_ref(), batch, || {
            let pass = if and {
                left.values().clone()
            } else {
                !left.values()
            };
            match left.nulls() {
                Some(nulls) => &pass | &!nulls.inner(),
                None => pass,
            }
        })?;
        // Ở dòng không cần, vế trái tự quyết định kết quả nên giá trị vế phải không ảnh hưởng.
        let result = if and {
            and_kleene(left, right.as_boolean())?
        } else {
            or_kleene(left, right.as_boolean())?
        };
        Ok(Arc::new(result))
    }
}

#[derive(Debug)]
struct UnaryPredicateExpr {
    op: UnaryOp,
    child: ExprRef,
    can_raise: bool,
}

impl UnaryPredicateExpr {
    fn new(op: UnaryOp, child: ExprRef) -> Self {
        let can_raise = child.can_raise();
        Self {
            op,
            child,
            can_raise,
        }
    }
}

pub(super) fn unary_predicate(
    expr: &proto::UnaryPredicate,
    context: &CompileContext,
) -> Result<ExprRef> {
    let op = UnaryOp::try_from(expr.op).map_err(EngineError::internal)?;
    let child = match op {
        UnaryOp::Not => typed_child(expr.child.as_deref(), &DataType::Boolean, context)?,
        UnaryOp::IsNull | UnaryOp::IsNotNull => compile_child(expr.child.as_deref(), context)?,
        UnaryOp::Unspecified => return Err(EngineError::internal("vị từ một ngôi rỗng")),
    };
    Ok(Arc::new(UnaryPredicateExpr::new(op, child)))
}

impl SparkExpr for UnaryPredicateExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Boolean
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let child = self.child.evaluate(batch)?;
        let result: BooleanArray = match self.op {
            UnaryOp::Not => not(child.as_boolean())?,
            UnaryOp::IsNull => is_null(child.as_ref())?,
            UnaryOp::IsNotNull => is_not_null(child.as_ref())?,
            UnaryOp::Unspecified => return Err(EngineError::internal("vị từ một ngôi rỗng")),
        };
        Ok(Arc::new(result))
    }
}

/// Đồ dùng chung cho test của so sánh, logic và điều kiện.
#[cfg(test)]
pub(super) mod testing {
    use std::sync::Arc;

    use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int32Array, RecordBatch};
    use arrow::datatypes::{DataType, Int32Type, Schema, SchemaRef};

    use crate::error::{EngineError, Result, RowError};
    use crate::expr::{CompileContext, ExprRef, SparkExpr};
    use crate::proto;
    use crate::proto::literal::Value;

    /// Trả về cột `column`. Khi có `guard`, báo lỗi ở dòng cuối cùng mà cột `guard` âm.
    #[derive(Debug)]
    struct Probe {
        column: usize,
        guard: Option<usize>,
        data_type: DataType,
    }

    impl SparkExpr for Probe {
        fn data_type(&self) -> &DataType {
            &self.data_type
        }

        fn can_raise(&self) -> bool {
            self.guard.is_some()
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            if let Some(index) = self.guard {
                let guard = batch.column(index);
                let values = guard.as_primitive::<Int32Type>();
                let negative = |i: usize| values.is_valid(i) && values.value(i) < 0;
                if let Some(row) = (0..values.len()).rev().find(|&i| negative(i)) {
                    return Err(EngineError::at_row(7, row, &[guard]));
                }
            }
            Ok(Arc::clone(batch.column(self.column)))
        }
    }

    pub fn col(column: usize, data_type: DataType) -> ExprRef {
        Arc::new(Probe {
            column,
            guard: None,
            data_type,
        })
    }

    pub fn guarded(column: usize, guard: usize, data_type: DataType) -> ExprRef {
        Arc::new(Probe {
            column,
            guard: Some(guard),
            data_type,
        })
    }

    pub fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
        let named = columns
            .into_iter()
            .enumerate()
            .map(|(i, column)| (format!("c{i}"), column, true));
        RecordBatch::try_from_iter_with_nullable(named).unwrap()
    }

    pub fn bools(values: &[Option<bool>]) -> ArrayRef {
        Arc::new(BooleanArray::from(values.to_vec()))
    }

    pub fn ints(values: &[Option<i32>]) -> ArrayRef {
        Arc::new(Int32Array::from(values.to_vec()))
    }

    /// Lỗi mà `guarded` báo ở dòng `row` với giá trị canh `value`.
    pub fn error_at(row: usize, value: i32) -> EngineError {
        let operands = vec![proto::Literal {
            value: Some(Value::Integral(value.into())),
        }];
        EngineError::Row(RowError {
            row,
            expression_id: 7,
            operands,
        })
    }

    pub fn literal_expr(primitive: proto::PrimitiveType, value: Value) -> proto::Expression {
        let kind = proto::data_type::Kind::Primitive(primitive.into());
        proto::Expression {
            id: 1,
            r#type: Some(proto::DataType { kind: Some(kind) }),
            kind: Some(proto::expression::Kind::Literal(proto::Literal {
                value: Some(value),
            })),
        }
    }

    pub fn with_context<T>(run: impl FnOnce(&CompileContext) -> T) -> T {
        let input: SchemaRef = Arc::new(Schema::empty());
        run(&CompileContext {
            input: &input,
            time_zone: "UTC",
            zone: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::Decimal128Array;

    use super::testing::*;
    use super::*;
    use crate::proto::literal::Value;
    use crate::proto::PrimitiveType;

    const T: Option<bool> = Some(true);
    const F: Option<bool> = Some(false);
    const N: Option<bool> = None;

    /// Mỗi dòng gồm vế trái, vế phải, kết quả AND, kết quả OR.
    const TRUTH: [[Option<bool>; 4]; 9] = [
        [T, T, T, T],
        [T, F, F, T],
        [T, N, N, T],
        [F, T, F, T],
        [F, F, F, F],
        [F, N, F, N],
        [N, T, N, T],
        [N, F, F, N],
        [N, N, N, N],
    ];

    fn truth_column(index: usize) -> ArrayRef {
        bools(&TRUTH.map(|row| row[index]))
    }

    fn run(expr: &dyn SparkExpr, input: &RecordBatch) -> BooleanArray {
        expr.evaluate(input).unwrap().as_boolean().clone()
    }

    #[test]
    fn bang_chan_tri_and_or() {
        let guard = ints(&[Some(1); 9]);
        let input = batch(vec![truth_column(0), truth_column(1), guard]);
        for (op, expected) in [(LogicalOp::And, 2), (LogicalOp::Or, 3)] {
            // Cả hai đường: vế phải không thể lỗi và có thể lỗi.
            let rights = [col(1, DataType::Boolean), guarded(1, 2, DataType::Boolean)];
            for right in rights {
                let expr = LogicalExpr::new(op, col(0, DataType::Boolean), right);
                let wanted = truth_column(expected);
                assert_eq!(&run(&expr, &input), wanted.as_boolean(), "{op:?}");
                let sliced = run(&expr, &input.slice(2, 5));
                assert_eq!(&sliced, wanted.slice(2, 5).as_boolean(), "{op:?} slice");
                assert_eq!(run(&expr, &input.slice(0, 0)).len(), 0);
            }
        }
    }

    #[test]
    fn ve_phai_chi_tinh_o_dong_can() {
        // Cột canh âm đúng ở các dòng mà vế trái đã quyết định kết quả.
        for (op, decided) in [(LogicalOp::And, false), (LogicalOp::Or, true)] {
            let left = bools(&[Some(decided), Some(!decided), N, Some(decided)]);
            let right = bools(&[T, F, T, F]);
            let skip = ints(&[Some(-1), Some(1), Some(1), Some(-4)]);
            let fail = ints(&[Some(-1), Some(1), Some(-3), Some(-4)]);
            let input = batch(vec![left, right, skip, fail]);
            let expr = |guard| {
                let right = guarded(1, guard, DataType::Boolean);
                LogicalExpr::new(op, col(0, DataType::Boolean), right)
            };
            assert!(expr(2).evaluate(&input).is_ok(), "{op:?}");
            let error = expr(3).evaluate(&input).unwrap_err();
            assert_eq!(error, error_at(2, -3), "{op:?}");
        }
    }

    #[test]
    fn ve_trai_quyet_dinh_het_thi_bo_qua_ve_phai() {
        for (op, decided) in [(LogicalOp::And, false), (LogicalOp::Or, true)] {
            let left = bools(&[Some(decided); 2]);
            let guard = ints(&[Some(-1), Some(-2)]);
            let input = batch(vec![left, bools(&[T, F]), guard]);
            let right = guarded(1, 2, DataType::Boolean);
            let expr = LogicalExpr::new(op, col(0, DataType::Boolean), right);
            assert!(expr.can_raise());
            assert_eq!(
                run(&expr, &input),
                BooleanArray::from(vec![decided; 2]),
                "{op:?}"
            );
        }
    }

    #[test]
    fn not_is_null_is_not_null() {
        let input = batch(vec![bools(&[T, T, F, N, T])]).slice(1, 3);
        let cases = [
            (UnaryOp::Not, [F, T, N]),
            (UnaryOp::IsNull, [F, F, T]),
            (UnaryOp::IsNotNull, [T, T, F]),
        ];
        for (op, expected) in cases {
            let expr = UnaryPredicateExpr::new(op, col(0, DataType::Boolean));
            assert_eq!(
                run(&expr, &input),
                BooleanArray::from(expected.to_vec()),
                "{op:?}"
            );
            assert_eq!(run(&expr, &input.slice(0, 0)).len(), 0);
        }
    }

    #[test]
    fn is_null_voi_decimal() {
        let array = Decimal128Array::from(vec![Some(1), None]);
        let array = array.with_precision_and_scale(38, 38).unwrap();
        let input = batch(vec![Arc::new(array)]);
        for (op, expected) in [(UnaryOp::IsNull, [F, T]), (UnaryOp::IsNotNull, [T, F])] {
            let expr = UnaryPredicateExpr::new(op, col(0, DataType::Decimal128(38, 38)));
            let expected = BooleanArray::from(expected.to_vec());
            assert_eq!(run(&expr, &input), expected, "{op:?}");
        }
    }

    #[test]
    fn toan_hang_khong_phai_boolean_bi_tu_choi() {
        let int = literal_expr(PrimitiveType::Int, Value::Integral(1));
        let logical_expr = proto::Logical {
            op: LogicalOp::And.into(),
            left: Some(Box::new(int.clone())),
            right: Some(Box::new(int.clone())),
        };
        let not_expr = proto::UnaryPredicate {
            op: UnaryOp::Not.into(),
            child: Some(Box::new(int)),
        };
        with_context(|context| {
            assert!(logical(&logical_expr, context).is_err());
            assert!(unary_predicate(&not_expr, context).is_err());
        });
    }
}
