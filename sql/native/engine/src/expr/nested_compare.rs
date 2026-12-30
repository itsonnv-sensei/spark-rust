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

//! So sánh, sắp xếp và lấy lớn nhất, nhỏ nhất trên ARRAY và STRUCT theo thứ tự của Spark.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::mem::size_of;
use std::sync::Arc;

use arrow::array::{new_null_array, Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::compute::{concat, take, SortOptions};
use arrow::datatypes::DataType;
use arrow::row::{OwnedRow, Row, RowConverter, Rows, SortField};

use super::keys::{normalize_floats, KeyEncoder};
use super::logic::validity;
use super::{evaluate_where, ExprRef, SparkExpr};
use crate::error::{EngineError, Result};
use crate::proto;
use crate::proto::comparison::Op;
use crate::types::{is_nested, literal_array};

/// Phép so sánh hai vế cùng kiểu ARRAY hoặc STRUCT. Báo lỗi nếu kiểu chứa MAP.
pub fn comparison(op: Op, left: ExprRef, right: ExprRef) -> Result<ExprRef> {
    if op == Op::Unspecified || left.data_type() != right.data_type() {
        return Err(EngineError::internal("phép so sánh lồng nhau không hợp lệ"));
    }
    let encoder = KeyEncoder::new(left.data_type())?;
    let can_raise = left.can_raise() || right.can_raise();
    Ok(Arc::new(NestedComparisonExpr {
        op,
        left,
        right,
        encoder,
        can_raise,
    }))
}

#[derive(Debug)]
struct NestedComparisonExpr {
    op: Op,
    left: ExprRef,
    right: ExprRef,
    encoder: KeyEncoder,
    can_raise: bool,
}

impl SparkExpr for NestedComparisonExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Boolean
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let left = self.left.evaluate(batch)?;
        let null_safe = self.op == Op::EqualNullSafe;
        // Spark chỉ tính vế phải khi vế trái khác null, trừ phép bằng an toàn với null
        let right = if null_safe {
            self.right.evaluate(batch)?
        } else {
            evaluate_where(self.right.as_ref(), batch, || validity(left.as_ref()))?
        };
        if left.len() != right.len() {
            return Err(EngineError::internal("hai vế so sánh khác số dòng"));
        }
        let (a, b) = (self.encoder.encode(&left)?, self.encoder.encode(&right)?);
        let test: fn(Ordering) -> bool = match self.op {
            Op::Equal | Op::EqualNullSafe => Ordering::is_eq,
            Op::LessThan => Ordering::is_lt,
            Op::LessThanOrEqual => Ordering::is_le,
            Op::GreaterThan => Ordering::is_gt,
            Op::GreaterThanOrEqual => Ordering::is_ge,
            Op::Unspecified => return Err(EngineError::internal("phép so sánh rỗng")),
        };
        let values = BooleanBuffer::collect_bool(left.len(), |i| {
            // Chỉ phép bằng an toàn với null mới cần xét null ở đây
            if null_safe && (left.is_null(i) || right.is_null(i)) {
                left.is_null(i) && right.is_null(i)
            } else {
                test(a.row(i).cmp(&b.row(i)))
            }
        });
        let nulls = if null_safe {
            None
        } else {
            NullBuffer::union(left.nulls(), right.nulls())
        };
        Ok(Arc::new(BooleanArray::new(values, nulls)))
    }
}

/// `IN` với danh sách hằng ARRAY hoặc STRUCT. Null bên trong giá trị được coi là bằng nhau.
pub fn in_list(value: ExprRef, list: &[proto::Literal]) -> Result<ExprRef> {
    if list.is_empty() {
        return Err(EngineError::internal("danh sách IN rỗng"));
    }
    let data_type = value.data_type();
    let encoder = KeyEncoder::new(data_type)?;
    let mut members = HashSet::new();
    let mut has_null = false;
    for literal in list {
        if literal.value.is_none() {
            has_null = true;
            continue;
        }
        let row = encoder.encode(&literal_array(literal, data_type, 1)?)?;
        members.insert(row.row(0).data().to_vec());
    }
    let can_raise = value.can_raise();
    Ok(Arc::new(NestedInExpr {
        value,
        encoder,
        members,
        has_null,
        can_raise,
    }))
}

#[derive(Debug)]
struct NestedInExpr {
    value: ExprRef,
    encoder: KeyEncoder,
    /// Byte của các hằng khác null.
    members: HashSet<Vec<u8>>,
    has_null: bool,
    can_raise: bool,
}

impl SparkExpr for NestedInExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Boolean
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let value = self.value.evaluate(batch)?;
        let rows = self.encoder.encode(&value)?;
        let found =
            BooleanBuffer::collect_bool(value.len(), |i| self.members.contains(rows.row(i).data()));
        // Danh sách có null thì dòng không khớp thành null
        let nulls = if self.has_null {
            NullBuffer::union(value.nulls(), Some(&NullBuffer::new(found.clone())))
        } else {
            value.nulls().cloned()
        };
        Ok(Arc::new(BooleanArray::new(found, nulls)))
    }
}

/// Cách một khoá sắp xếp đi vào bộ đổi byte.
#[derive(Debug, Clone, Copy)]
enum KeyColumn {
    Flat,
    /// `flag` có giá trị khi cần cột cờ riêng để đặt null ngoài cùng, chứa `nulls_first`.
    Nested {
        flag: Option<bool>,
    },
}

/// Đổi các khoá sắp xếp, kể cả ARRAY và STRUCT, thành byte có thứ tự của Spark.
#[derive(Debug)]
pub struct KeyRows {
    converter: RowConverter,
    columns: Vec<KeyColumn>,
}

impl KeyRows {
    pub fn new(keys: &[(DataType, SortOptions)]) -> Result<Self> {
        let mut fields = Vec::with_capacity(keys.len());
        let mut columns = Vec::with_capacity(keys.len());
        for (data_type, options) in keys {
            let mut options = *options;
            let column = if is_nested(data_type) {
                // Arrow chỉ khớp Spark khi nulls_first khác descending, còn lại cần thêm cột cờ
                let split = options.nulls_first == options.descending;
                let flag = split.then_some(options.nulls_first);
                if split {
                    fields.push(SortField::new(DataType::Boolean));
                    options.nulls_first = !options.descending;
                }
                KeyColumn::Nested { flag }
            } else {
                KeyColumn::Flat
            };
            fields.push(SortField::new_with_options(data_type.clone(), options));
            columns.push(column);
        }
        if !RowConverter::supports_fields(&fields) {
            return Err(EngineError::internal(
                "có khoá mang kiểu không xếp thứ tự được",
            ));
        }
        Ok(Self {
            converter: RowConverter::new(fields)?,
            columns,
        })
    }

    /// Khoá số thực phẳng do người gọi chuẩn hoá, khoá lồng nhau được chuẩn hoá ở đây.
    pub fn convert_columns(&self, arrays: &[ArrayRef]) -> Result<Rows> {
        if arrays.len() != self.columns.len() {
            return Err(EngineError::internal("số cột khoá không khớp"));
        }
        let mut inputs = Vec::with_capacity(arrays.len());
        for (array, column) in arrays.iter().zip(&self.columns) {
            let KeyColumn::Nested { flag } = *column else {
                inputs.push(Arc::clone(array));
                continue;
            };
            if let Some(nulls_first) = flag {
                // false đứng trước, nên null đứng đầu thì cờ là khác null
                let flags =
                    BooleanBuffer::collect_bool(array.len(), |i| array.is_valid(i) == nulls_first);
                inputs.push(Arc::new(BooleanArray::new(flags, None)) as ArrayRef);
            }
            inputs.push(normalize_floats(array)?);
        }
        Ok(self.converter.convert_columns(&inputs)?)
    }

    pub fn empty_rows(&self, rows: usize, bytes: usize) -> Rows {
        self.converter.empty_rows(rows, bytes)
    }
}

/// Cột và dòng thắng của `greatest`, `least`. Bỏ qua null, bằng nhau thì giữ cột đứng trước.
pub fn choose(arrays: &[ArrayRef], greatest: bool) -> Result<Vec<(usize, usize)>> {
    let Some(first) = arrays.first() else {
        return Err(EngineError::internal("greatest và least cần đối số"));
    };
    let encoder = KeyEncoder::new(first.data_type())?;
    let encoded = arrays
        .iter()
        .map(|array| encoder.encode(array))
        .collect::<Result<Vec<_>>>()?;
    let chosen = (0..first.len()).map(|row| {
        let mut best: Option<usize> = None;
        for (index, array) in arrays.iter().enumerate() {
            if array.is_null(row) {
                continue;
            }
            let value = encoded[index].row(row);
            if best.is_none_or(|i| wins(value, encoded[i].row(row), greatest)) {
                best = Some(index);
            }
        }
        // Cả dòng null thì lấy cột đầu, vốn cũng null
        (best.unwrap_or(0), row)
    });
    Ok(chosen.collect())
}

/// Chỉ thắng khi lớn hơn hẳn hoặc nhỏ hơn hẳn giá trị đang giữ.
fn wins(value: Row, current: Row, greatest: bool) -> bool {
    if greatest {
        value > current
    } else {
        value < current
    }
}

#[derive(Debug)]
struct Best {
    key: OwnedRow,
    /// Bản chép một dòng, để không giữ cả batch đầu vào.
    value: ArrayRef,
}

impl Best {
    fn bytes(&self) -> usize {
        self.key.row().data().len() + self.value.get_array_memory_size()
    }
}

/// Vùng đệm MIN và MAX trên ARRAY và STRUCT của mọi nhóm.
#[derive(Debug)]
pub struct NestedExtreme {
    encoder: KeyEncoder,
    data_type: DataType,
    greatest: bool,
    best: Vec<Option<Best>>,
    bytes: usize,
}

impl NestedExtreme {
    pub fn new(data_type: &DataType, greatest: bool) -> Result<Self> {
        Ok(Self {
            encoder: KeyEncoder::new(data_type)?,
            data_type: data_type.clone(),
            greatest,
            best: Vec::new(),
            bytes: 0,
        })
    }

    pub fn resize_groups(&mut self, groups: usize) {
        self.best.resize_with(groups, || None);
    }

    /// `ids` là nhóm của từng dòng, None khi mọi dòng thuộc nhóm 0.
    pub fn accept(&mut self, values: &ArrayRef, ids: Option<&[usize]>, rows: usize) -> Result<()> {
        let encoded = self.encoder.encode(values)?;
        // Tìm dòng thắng của từng nhóm trước, mỗi nhóm chỉ phải chép một lần
        let mut winners: HashMap<usize, usize> = HashMap::new();
        for row in (0..rows).filter(|&row| values.is_valid(row)) {
            let group = ids.map_or(0, |ids| ids[row]);
            let current = match winners.get(&group) {
                Some(&winner) => Some(encoded.row(winner)),
                None => self.best[group].as_ref().map(|best| best.key.row()),
            };
            if current.is_none_or(|current| wins(encoded.row(row), current, self.greatest)) {
                winners.insert(group, row);
            }
        }
        for (group, row) in winners {
            let index = u32::try_from(row).map_err(EngineError::internal)?;
            let best = Best {
                key: encoded.row(row).owned(),
                value: take(values.as_ref(), &UInt32Array::from(vec![index]), None)?,
            };
            self.bytes += best.bytes();
            if let Some(old) = self.best[group].replace(best) {
                self.bytes = self.bytes.saturating_sub(old.bytes());
            }
        }
        Ok(())
    }

    /// Giá trị của mọi nhóm, nhóm không có giá trị là null. Vùng đệm trở thành rỗng.
    pub fn take_result(&mut self) -> Result<ArrayRef> {
        let best = std::mem::take(&mut self.best);
        self.bytes = 0;
        if best.is_empty() {
            return Ok(new_null_array(&self.data_type, 0));
        }
        let null = new_null_array(&self.data_type, 1);
        let parts: Vec<&dyn Array> = best
            .iter()
            .map(|best| best.as_ref().map_or(null.as_ref(), |b| b.value.as_ref()))
            .collect();
        Ok(concat(&parts)?)
    }

    pub fn memory(&self) -> usize {
        self.bytes + self.best.capacity() * size_of::<Option<Best>>()
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{AsArray, Float64Array, Int32Array, ListArray, StructArray};
    use arrow::datatypes::{Float64Type, Int32Type};

    use super::super::logic::testing::*;
    use super::*;
    use crate::proto::literal::{Items, Value};
    use crate::types::{list_type, relabel_array, struct_type};

    type Ints = Option<Vec<Option<i32>>>;

    fn lists(values: Vec<Ints>) -> ArrayRef {
        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(values));
        relabel_array(&list, &list_type(DataType::Int32)).unwrap()
    }

    fn some(values: &[i32]) -> Ints {
        Some(values.iter().map(|&v| Some(v)).collect())
    }

    fn run(expr: ExprRef, input: &RecordBatch) -> BooleanArray {
        expr.evaluate(input).unwrap().as_boolean().clone()
    }

    // Thứ tự theo PhysicalArrayType.interpretedOrdering trong PhysicalDataType.scala
    #[test]
    fn so_sanh_mang_theo_thu_tu_cua_spark() {
        let left = lists(vec![
            some(&[1, 2]),
            some(&[1]),
            Some(vec![None]),
            some(&[]),
            Some(vec![Some(1), None]),
            some(&[2]),
            None,
            None,
        ]);
        let right = lists(vec![
            some(&[1, 3]),
            some(&[1, 0]),
            some(&[0]),
            Some(vec![None]),
            Some(vec![Some(1), None]),
            some(&[1, 9]),
            some(&[1]),
            None,
        ]);
        let data_type = left.data_type().clone();
        let input = batch(vec![left, right]);
        let evaluate = |op| {
            let (left, right) = (col(0, data_type.clone()), col(1, data_type.clone()));
            run(comparison(op, left, right).unwrap(), &input)
        };
        let (t, f, n) = (Some(true), Some(false), None);
        let less = BooleanArray::from(vec![t, t, t, t, f, f, n, n]);
        assert_eq!(evaluate(Op::LessThan), less);
        let greater = BooleanArray::from(vec![f, f, f, f, f, t, n, n]);
        assert_eq!(evaluate(Op::GreaterThan), greater);
        let equal = BooleanArray::from(vec![f, f, f, f, t, f, n, n]);
        assert_eq!(evaluate(Op::Equal), equal);
        let safe = BooleanArray::from(vec![f, f, f, f, t, f, f, t]);
        assert_eq!(evaluate(Op::EqualNullSafe), safe);
    }

    // SQLOrderingUtil.compareDoubles: NaN lớn nhất, hai số 0 bằng nhau
    #[test]
    fn so_thuc_ben_trong_duoc_chuan_hoa() {
        let numbers = |values: [f64; 3]| -> ArrayRef {
            let data_type = struct_type(vec![DataType::Float64]);
            let DataType::Struct(fields) = data_type else {
                unreachable!()
            };
            let column: ArrayRef = Arc::new(Float64Array::from(values.to_vec()));
            Arc::new(StructArray::try_new(fields, vec![column], None).unwrap())
        };
        let left = numbers([-0.0, -f64::NAN, f64::NAN]);
        let right = numbers([0.0, f64::NAN, f64::INFINITY]);
        let data_type = left.data_type().clone();
        let input = batch(vec![left, right]);
        let expr =
            |op| comparison(op, col(0, data_type.clone()), col(1, data_type.clone())).unwrap();
        assert_eq!(
            run(expr(Op::Equal), &input),
            BooleanArray::from(vec![true, true, false])
        );
        assert_eq!(
            run(expr(Op::GreaterThan), &input),
            BooleanArray::from(vec![false, false, true])
        );
    }

    // ordering.scala: Descending đảo dấu kết quả so, NullOrdering chỉ áp cho null ngoài cùng
    #[test]
    fn bon_cach_sap_xep_mang() {
        let array = lists(vec![None, Some(vec![None]), some(&[1]), some(&[2])]);
        let cases = [
            (false, true, [0, 1, 2, 3]),
            (false, false, [1, 2, 3, 0]),
            (true, true, [0, 3, 2, 1]),
            (true, false, [3, 2, 1, 0]),
        ];
        for (descending, nulls_first, expected) in cases {
            let options = SortOptions {
                descending,
                nulls_first,
            };
            let keys = KeyRows::new(&[(array.data_type().clone(), options)]).unwrap();
            let rows = keys.convert_columns(&[Arc::clone(&array)]).unwrap();
            let mut order = [0, 1, 2, 3];
            order.sort_by(|&a, &b| rows.row(a).cmp(&rows.row(b)));
            assert_eq!(order, expected, "{options:?}");
        }
    }

    // InterpretedOrdering so khoá sau khi khoá trước bằng nhau, kể cả khi cùng null
    #[test]
    fn khoa_sau_khoa_long_nhau_van_duoc_so() {
        let array = lists(vec![None, None, some(&[1]), some(&[1])]);
        let second: ArrayRef = Arc::new(Int32Array::from(vec![2, 1, 2, 1]));
        let last = SortOptions {
            descending: false,
            nulls_first: false,
        };
        let types = [
            (array.data_type().clone(), last),
            (DataType::Int32, SortOptions::default()),
        ];
        let rows = KeyRows::new(&types)
            .unwrap()
            .convert_columns(&[array, second])
            .unwrap();
        let mut order = [0, 1, 2, 3];
        order.sort_by(|&a, &b| rows.row(a).cmp(&rows.row(b)));
        assert_eq!(order, [3, 2, 1, 0]);
    }

    fn items(values: &[Option<i64>]) -> proto::Literal {
        let values = values.iter().map(|v| proto::Literal {
            value: v.map(Value::Integral),
        });
        proto::Literal {
            value: Some(Value::Items(Items {
                values: values.collect(),
            })),
        }
    }

    // In.eval trong predicates.scala
    #[test]
    fn in_voi_mang() {
        let array = lists(vec![
            Some(vec![Some(1), None]),
            some(&[1]),
            some(&[2]),
            None,
        ]);
        let data_type = array.data_type().clone();
        let input = batch(vec![array]);
        let (t, f, n) = (Some(true), Some(false), None);
        let list = [items(&[Some(1), None]), items(&[Some(2)])];
        let expr = in_list(col(0, data_type.clone()), &list).unwrap();
        assert_eq!(run(expr, &input), BooleanArray::from(vec![t, f, t, n]));
        let list = [items(&[Some(2)]), proto::Literal { value: None }];
        let expr = in_list(col(0, data_type.clone()), &list).unwrap();
        assert_eq!(run(expr, &input), BooleanArray::from(vec![n, n, t, n]));
        assert!(in_list(col(0, data_type), &[]).is_err());
    }

    // Greatest và Least trong arithmetic.scala bỏ qua null và chỉ đổi khi hơn hẳn
    #[test]
    fn greatest_va_least_bo_qua_null() {
        let first = lists(vec![some(&[1]), None, some(&[3]), None]);
        let second = lists(vec![some(&[2]), some(&[1]), some(&[3]), None]);
        let arrays = [first, second];
        assert_eq!(
            choose(&arrays, true).unwrap(),
            vec![(1, 0), (1, 1), (0, 2), (0, 3)]
        );
        assert_eq!(
            choose(&arrays, false).unwrap(),
            vec![(0, 0), (1, 1), (0, 2), (0, 3)]
        );
    }

    // Max.updateExpressions là greatest của vùng đệm và giá trị mới
    #[test]
    fn min_max_theo_nhom_qua_nhieu_batch() {
        let data_type = list_type(DataType::Int32);
        for (greatest, expected) in [
            (true, vec![some(&[9]), some(&[2, 0]), None]),
            (false, vec![Some(vec![None]), some(&[2]), None]),
        ] {
            let mut extreme = NestedExtreme::new(&data_type, greatest).unwrap();
            extreme.resize_groups(3);
            let values = lists(vec![some(&[5]), some(&[2]), None]);
            extreme.accept(&values, Some(&[0, 1, 2]), 3).unwrap();
            let values = lists(vec![Some(vec![None]), some(&[9]), some(&[2, 0])]);
            extreme.accept(&values, Some(&[0, 0, 1]), 3).unwrap();
            assert!(extreme.memory() > 0);
            let result = extreme.take_result().unwrap();
            assert_eq!(result.as_ref(), lists(expected).as_ref());
            assert_eq!(extreme.take_result().unwrap().len(), 0);
        }
    }

    // Greatest giữ giá trị đứng trước khi so bằng, nên bit của -0.0 còn nguyên
    #[test]
    fn min_max_giu_bit_cua_gia_tri_den_truoc() {
        let rows = [-0.0, 0.0].map(|v| Some(vec![Some(v)]));
        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(rows));
        let values = relabel_array(&list, &list_type(DataType::Float64)).unwrap();
        let mut extreme = NestedExtreme::new(values.data_type(), true).unwrap();
        extreme.resize_groups(1);
        extreme.accept(&values, None, 2).unwrap();
        let result = extreme.take_result().unwrap();
        let first = result.as_list::<i32>().value(0);
        let first = first.as_primitive::<Float64Type>().value(0);
        assert_eq!(first.to_bits(), (-0.0_f64).to_bits());
    }
}
