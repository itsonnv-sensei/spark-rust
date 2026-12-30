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

//! `COALESCE`, `IF` và `CASE`. Mỗi phần chỉ tính ở những dòng Spark cũng tính.

use std::sync::Arc;

use arrow::array::{new_null_array, Array, ArrayRef, AsArray, RecordBatch};
use arrow::buffer::BooleanBuffer;
use arrow::compute::interleave;
use arrow::datatypes::DataType;

use super::logic::{typed_child, validity};
use super::{evaluate_where, CompileContext, ExprRef, SparkExpr};
use crate::error::{EngineError, Result};
use crate::proto;

/// Ghép kết quả từ nhiều mảng nguồn, mỗi dòng lấy đúng một nguồn ở cùng vị trí.
struct Merge {
    sources: Vec<ArrayRef>,
    chosen: Vec<(usize, usize)>,
    /// Các dòng chưa có nguồn.
    remaining: BooleanBuffer,
}

impl Merge {
    fn new(rows: usize) -> Self {
        Self {
            sources: Vec::new(),
            chosen: vec![(0, 0); rows],
            remaining: BooleanBuffer::new_set(rows),
        }
    }

    fn done(&self) -> bool {
        self.remaining.count_set_bits() == 0
    }

    /// Các dòng trong `rows` lấy giá trị từ `values`.
    fn assign(&mut self, rows: &BooleanBuffer, values: ArrayRef) {
        if rows.count_set_bits() == 0 {
            return;
        }
        let source = self.sources.len();
        for row in rows.set_indices() {
            self.chosen[row] = (source, row);
        }
        self.sources.push(values);
        self.remaining = &self.remaining & &!rows;
    }

    /// Các dòng trong `rows` cùng lấy giá trị duy nhất của `value`.
    fn assign_single(&mut self, rows: &BooleanBuffer, value: &ArrayRef) {
        if rows.count_set_bits() == 0 {
            return;
        }
        let source = self.sources.len();
        for row in rows.set_indices() {
            self.chosen[row] = (source, 0);
        }
        self.sources.push(Arc::clone(value));
        self.remaining = &self.remaining & &!rows;
    }

    /// Tính `expr` cho các dòng trong `rows`.
    fn assign_expr(
        &mut self,
        rows: &BooleanBuffer,
        expr: &dyn SparkExpr,
        batch: &RecordBatch,
    ) -> Result<()> {
        match expr.single_value() {
            Some(value) => self.assign_single(rows, value),
            None => self.assign(rows, evaluate_where(expr, batch, || rows.clone())?),
        }
        Ok(())
    }

    /// Dòng không có nguồn nhận null.
    fn finish(mut self, data_type: &DataType) -> Result<ArrayRef> {
        let rows = self.chosen.len();
        let unassigned = !self.done();
        match self.sources.as_slice() {
            [] => return Ok(new_null_array(data_type, rows)),
            // Một nguồn phủ mọi dòng thì không cần chép, trừ khi đó là một giá trị duy nhất.
            [only] if !unassigned && only.len() == rows => return Ok(Arc::clone(only)),
            _ => {}
        }
        if unassigned {
            let null = self.sources.len();
            for row in self.remaining.set_indices() {
                self.chosen[row] = (null, 0);
            }
            self.sources.push(new_null_array(data_type, 1));
        }
        let sources: Vec<&dyn Array> = self.sources.iter().map(|a| a.as_ref()).collect();
        Ok(interleave(&sources, &self.chosen)?)
    }
}

#[derive(Debug)]
struct CoalesceExpr {
    data_type: DataType,
    children: Vec<ExprRef>,
    can_raise: bool,
}

impl CoalesceExpr {
    fn new(data_type: DataType, children: Vec<ExprRef>) -> Self {
        let can_raise = children.iter().any(|c| c.can_raise());
        Self {
            data_type,
            children,
            can_raise,
        }
    }
}

pub(super) fn coalesce(
    data_type: DataType,
    expr: &proto::Coalesce,
    context: &CompileContext,
) -> Result<ExprRef> {
    if expr.children.is_empty() {
        return Err(EngineError::internal("COALESCE không có biểu thức con"));
    }
    let children = expr
        .children
        .iter()
        .map(|child| typed_child(Some(child), &data_type, context))
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(CoalesceExpr::new(data_type, children)))
}

impl SparkExpr for CoalesceExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let mut merge = Merge::new(batch.num_rows());
        for child in &self.children {
            if merge.done() {
                break;
            }
            if let Some(value) = child.single_value() {
                if value.is_valid(0) {
                    let rows = merge.remaining.clone();
                    merge.assign_single(&rows, value);
                }
                continue;
            }
            let values = evaluate_where(child.as_ref(), batch, || merge.remaining.clone())?;
            let rows = &merge.remaining & &validity(values.as_ref());
            merge.assign(&rows, values);
        }
        merge.finish(&self.data_type)
    }
}

#[derive(Debug)]
struct CaseExpr {
    data_type: DataType,
    /// Từng cặp điều kiện và giá trị.
    branches: Vec<(ExprRef, ExprRef)>,
    otherwise: Option<ExprRef>,
    can_raise: bool,
}

impl CaseExpr {
    fn new(
        data_type: DataType,
        branches: Vec<(ExprRef, ExprRef)>,
        otherwise: Option<ExprRef>,
    ) -> Self {
        let can_raise = branches
            .iter()
            .any(|(condition, value)| condition.can_raise() || value.can_raise())
            || otherwise.as_ref().is_some_and(|e| e.can_raise());
        Self {
            data_type,
            branches,
            otherwise,
            can_raise,
        }
    }
}

pub(super) fn case_when(
    data_type: DataType,
    expr: &proto::CaseWhen,
    context: &CompileContext,
) -> Result<ExprRef> {
    if expr.branches.is_empty() {
        return Err(EngineError::internal("CASE không có nhánh"));
    }
    let branches = expr
        .branches
        .iter()
        .map(|branch| {
            let condition = typed_child(branch.condition.as_ref(), &DataType::Boolean, context)?;
            let value = typed_child(branch.value.as_ref(), &data_type, context)?;
            Ok::<_, EngineError>((condition, value))
        })
        .collect::<Result<Vec<_>>>()?;
    let otherwise = expr
        .otherwise
        .as_deref()
        .map(|e| typed_child(Some(e), &data_type, context))
        .transpose()?;
    Ok(Arc::new(CaseExpr::new(data_type, branches, otherwise)))
}

impl SparkExpr for CaseExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let mut merge = Merge::new(batch.num_rows());
        for (condition, value) in &self.branches {
            if merge.done() {
                break;
            }
            let condition = evaluate_where(condition.as_ref(), batch, || merge.remaining.clone())?;
            let condition = condition.as_boolean();
            // Điều kiện null coi như không khớp.
            let mut matched = &merge.remaining & condition.values();
            if let Some(nulls) = condition.nulls() {
                matched = &matched & nulls.inner();
            }
            if matched.count_set_bits() == 0 {
                continue;
            }
            merge.assign_expr(&matched, value.as_ref(), batch)?;
        }
        if let Some(otherwise) = &self.otherwise {
            if !merge.done() {
                let rows = merge.remaining.clone();
                merge.assign_expr(&rows, otherwise.as_ref(), batch)?;
            }
        }
        merge.finish(&self.data_type)
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Decimal128Array, TimestampMicrosecondArray};

    use super::super::logic::testing::*;
    use super::*;
    use crate::proto::literal::Value;
    use crate::proto::PrimitiveType;

    const T: Option<bool> = Some(true);
    const F: Option<bool> = Some(false);
    const N: Option<bool> = None;

    const INT: DataType = DataType::Int32;

    fn when(column: usize) -> ExprRef {
        col(column, DataType::Boolean)
    }

    fn assert_result(expr: &dyn SparkExpr, input: &RecordBatch, expected: ArrayRef) {
        let actual = expr.evaluate(input).unwrap();
        assert_eq!(actual.data_type(), expected.data_type());
        assert_eq!(&actual, &expected);
    }

    #[test]
    fn case_lay_nhanh_khop_dau_tien() {
        let input = batch(vec![
            bools(&[T, F, N, F, F]),
            bools(&[T, T, T, F, N]),
            ints(&[Some(1), Some(2), Some(3), Some(4), Some(5)]),
            ints(&[Some(10), None, Some(30), Some(40), Some(50)]),
            ints(&[Some(100), Some(200), Some(300), Some(400), None]),
        ]);
        let branches = || vec![(when(0), col(2, INT)), (when(1), col(3, INT))];
        let expr = CaseExpr::new(INT, branches(), Some(col(4, INT)));
        let expected = [Some(1), None, Some(30), Some(400), None];
        assert_result(&expr, &input, ints(&expected));
        assert_result(&expr, &input.slice(1, 3), ints(&expected[1..4]));
        assert_result(&expr, &input.slice(0, 0), ints(&[]));

        let expr = CaseExpr::new(INT, branches(), None);
        let expected = [Some(1), None, Some(30), None, None];
        assert_result(&expr, &input, ints(&expected));
    }

    #[test]
    fn case_khong_nhanh_nao_khop_thi_null() {
        let input = batch(vec![bools(&[F, N]), ints(&[Some(1), Some(2)])]);
        let expr = CaseExpr::new(INT, vec![(when(0), col(1, INT))], None);
        assert_result(&expr, &input, ints(&[None, None]));
    }

    #[test]
    fn case_chi_bao_loi_o_dong_duoc_chon() {
        let input = batch(vec![
            bools(&[T, F, N, F]),
            ints(&[Some(1), Some(2), Some(3), Some(4)]),
            // Cột 2 âm ở dòng khớp nhánh đầu, cột 3 âm ở các dòng còn lại.
            ints(&[Some(-1), Some(1), Some(1), Some(1)]),
            ints(&[Some(1), Some(-2), Some(-3), Some(-4)]),
        ]);
        let value = |guard| guarded(1, guard, INT);
        let case = |first, last| CaseExpr::new(INT, vec![(when(0), first)], Some(last));

        let expected = ints(&[Some(1), Some(2), Some(3), Some(4)]);
        assert_result(&case(value(3), value(2)), &input, expected);
        let error = case(value(2), col(1, INT)).evaluate(&input).unwrap_err();
        assert_eq!(error, error_at(0, -1));
        let error = case(col(1, INT), value(3)).evaluate(&input).unwrap_err();
        assert_eq!(error, error_at(3, -4));
    }

    #[test]
    fn dieu_kien_sau_chi_tinh_o_dong_chua_khop() {
        let input = batch(vec![
            bools(&[T, F, F]),
            bools(&[F, T, F]),
            ints(&[Some(1), Some(2), Some(3)]),
            ints(&[Some(-1), Some(1), Some(1)]),
            ints(&[Some(-1), Some(1), Some(-3)]),
        ]);
        let case = |guard| {
            let condition = guarded(1, guard, DataType::Boolean);
            let branches = vec![(when(0), col(2, INT)), (condition, col(2, INT))];
            CaseExpr::new(INT, branches, None)
        };
        assert_result(&case(3), &input, ints(&[Some(1), Some(2), None]));
        assert_eq!(case(4).evaluate(&input).unwrap_err(), error_at(2, -3));
    }

    #[test]
    fn coalesce_lay_gia_tri_khac_null_dau_tien() {
        let input = batch(vec![
            ints(&[Some(1), None, None, None]),
            ints(&[Some(9), Some(2), None, None]),
            ints(&[Some(9), Some(9), Some(3), None]),
        ]);
        let expr = CoalesceExpr::new(INT, vec![col(0, INT), col(1, INT), col(2, INT)]);
        let expected = [Some(1), Some(2), Some(3), None];
        assert_result(&expr, &input, ints(&expected));
        assert_result(&expr, &input.slice(1, 2), ints(&expected[1..3]));
        assert_result(&expr, &input.slice(0, 0), ints(&[]));
    }

    #[test]
    fn coalesce_chi_bao_loi_o_dong_can() {
        let input = batch(vec![
            ints(&[Some(1), None, None]),
            ints(&[Some(7), Some(8), Some(9)]),
            ints(&[Some(-1), Some(1), Some(1)]),
            ints(&[Some(-1), Some(1), Some(-3)]),
        ]);
        let expr = |guard| CoalesceExpr::new(INT, vec![col(0, INT), guarded(1, guard, INT)]);
        assert_result(&expr(2), &input, ints(&[Some(1), Some(8), Some(9)]));
        assert_eq!(expr(3).evaluate(&input).unwrap_err(), error_at(2, -3));
        // Không còn dòng null thì vế sau không được tính.
        let expr = CoalesceExpr::new(INT, vec![col(1, INT), guarded(0, 3, INT)]);
        assert!(expr.evaluate(&input).is_ok());
    }

    #[test]
    fn giu_nguyen_precision_scale_va_mui_gio() {
        let decimal = |values: Vec<Option<i128>>| -> ArrayRef {
            let array = Decimal128Array::from(values);
            Arc::new(array.with_precision_and_scale(20, 4).unwrap())
        };
        let time = |values: Vec<Option<i64>>| -> ArrayRef {
            Arc::new(TimestampMicrosecondArray::from(values).with_timezone("Asia/Ho_Chi_Minh"))
        };
        let cases = [
            [
                decimal(vec![Some(1), None, None]),
                decimal(vec![Some(2), Some(3), None]),
                decimal(vec![Some(1), Some(3), None]),
            ],
            [
                time(vec![Some(1), None, None]),
                time(vec![Some(2), Some(3), None]),
                time(vec![Some(1), Some(3), None]),
            ],
        ];
        for [first, second, expected] in cases {
            let data_type = first.data_type().clone();
            let input = batch(vec![first, second]);
            let children = vec![col(0, data_type.clone()), col(1, data_type.clone())];
            let expr = CoalesceExpr::new(data_type, children);
            assert_result(&expr, &input, expected);
        }
    }

    #[test]
    fn case_voi_decimal_giu_precision_scale() {
        let decimal = |values: Vec<Option<i128>>| -> ArrayRef {
            let array = Decimal128Array::from(values);
            Arc::new(array.with_precision_and_scale(38, 18).unwrap())
        };
        let data_type = DataType::Decimal128(38, 18);
        let input = batch(vec![
            bools(&[T, F, N]),
            decimal(vec![Some(1), Some(2), Some(3)]),
            decimal(vec![Some(4), Some(5), None]),
        ]);
        let branches = vec![(when(0), col(1, data_type.clone()))];
        let otherwise = Some(col(2, data_type.clone()));
        let expr = CaseExpr::new(data_type.clone(), branches.clone(), otherwise);
        assert_result(&expr, &input, decimal(vec![Some(1), Some(5), None]));
        // Không có ELSE thì dòng không khớp là null cùng kiểu.
        let expr = CaseExpr::new(data_type, branches, None);
        assert_result(&expr, &input, decimal(vec![Some(1), None, None]));
    }

    #[test]
    fn sai_kieu_bi_tu_choi_khi_dung() {
        let int = || literal_expr(PrimitiveType::Int, Value::Integral(1));
        let flag = || literal_expr(PrimitiveType::Boolean, Value::Boolean(true));
        let case = |condition, value| proto::CaseWhen {
            branches: vec![proto::case_when::Branch {
                condition: Some(condition),
                value: Some(value),
            }],
            otherwise: None,
        };
        let children = proto::Coalesce {
            children: vec![int()],
        };
        with_context(|context| {
            assert!(case_when(INT, &case(flag(), int()), context).is_ok());
            assert!(case_when(INT, &case(int(), int()), context).is_err());
            assert!(case_when(INT, &case(flag(), flag()), context).is_err());
            assert!(coalesce(DataType::Int64, &children, context).is_err());
        });
    }

    #[test]
    fn nhanh_la_hang_so() {
        let constant = |value: Option<i64>| {
            let value = proto::Literal {
                value: value.map(Value::Integral),
            };
            super::super::literal(&value, INT).unwrap()
        };
        let input = batch(vec![
            bools(&[T, F, N, T]),
            ints(&[Some(1), None, Some(3), None]),
        ]);
        let case = |first, last| CaseExpr::new(INT, vec![(when(0), first)], last);
        let expr = case(constant(Some(7)), Some(constant(Some(8))));
        assert_result(&expr, &input, ints(&[Some(7), Some(8), Some(8), Some(7)]));
        let expr = case(constant(Some(7)), Some(col(1, INT)));
        assert_result(&expr, &input, ints(&[Some(7), None, Some(3), Some(7)]));
        let expr = case(constant(None), Some(constant(Some(8))));
        assert_result(&expr, &input, ints(&[None, Some(8), Some(8), None]));
        // Một hằng phủ mọi dòng vẫn phải trả đủ số dòng
        let all = batch(vec![bools(&[T, T, T]), ints(&[None, None, None])]);
        let expected = ints(&[Some(7), Some(7), Some(7)]);
        assert_result(&case(constant(Some(7)), None), &all, expected);

        let children = vec![constant(None), col(1, INT), constant(Some(9)), col(1, INT)];
        let expr = CoalesceExpr::new(INT, children);
        assert_result(&expr, &input, ints(&[Some(1), Some(9), Some(3), Some(9)]));
        let expr = CoalesceExpr::new(INT, vec![constant(Some(9)), col(1, INT)]);
        assert_result(&expr, &input, ints(&[Some(9); 4]));
        let expr = CoalesceExpr::new(INT, vec![constant(None), constant(None)]);
        assert_result(&expr, &input, ints(&[None; 4]));
    }
}
