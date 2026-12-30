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

//! Biểu thức của Spark tính theo cột.
//!
//! Spark tính từng dòng và bỏ qua phần không cần, còn ở đây tính cả cột một lượt. Hai hàm
//! [`evaluate_where`] và [`evaluate_prefix`] giữ cho lỗi xuất hiện đúng dòng và đúng lúc như Spark,
//! theo mục 5 và 6 của `HO_TRO.md`.

mod arithmetic;
mod cast;
mod comparison;
mod conditional;
mod decimal;
mod decimal_cast;
mod function;
mod hll_result;
mod hll_tables;
mod host_call;
pub mod keys;
mod lambda;
mod logic;
pub mod nested_compare;
mod position;
mod string_cast;
mod string_time;
mod time_zone;
mod timestamp_cast;
pub(crate) mod variant;

use std::fmt::Debug;
use std::sync::{Arc, Mutex};

use arrow::array::{new_null_array, ArrayRef, BooleanArray, RecordBatch, UInt32Array};
use arrow::buffer::BooleanBuffer;
use arrow::compute::{filter_record_batch, take};
use arrow::datatypes::{DataType, SchemaRef};

use crate::error::{EngineError, Result, RowError};
use crate::proto;
use crate::types::{is_nested, literal_array, repeat, to_arrow_type};

pub(crate) use function::java_text;
pub(crate) use function::{add_interval, add_months, json_tuple, JsonLines};
pub(crate) use function::{Collation, CsvRows, DateTimePattern, JsonRows};
pub(crate) use position::XorShift;
pub(crate) use position::{uses_position, Positions};
pub(crate) use string_cast::{java_decimal, java_parse_double, java_parse_float};
pub(crate) use time_zone::TimeZone;

/// Một biểu thức đã sẵn sàng để tính.
pub trait SparkExpr: Debug + Send + Sync {
    fn data_type(&self) -> &DataType;

    /// Biểu thức này hoặc con của nó có thể báo lỗi ở một dòng nào đó hay không.
    fn can_raise(&self) -> bool;

    /// Trả về mảng có đúng `batch.num_rows()` phần tử. Khi nhiều dòng lỗi, được báo dòng bất kỳ.
    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef>;

    /// Mảng một dòng khi biểu thức là hằng ARRAY, MAP hoặc STRUCT.
    fn constant(&self) -> Option<&ArrayRef> {
        None
    }

    /// Mảng một dòng khi biểu thức là hằng số bất kỳ, để khỏi nhân ra đủ số dòng.
    fn single_value(&self) -> Option<&ArrayRef> {
        self.constant()
    }
}

pub type ExprRef = Arc<dyn SparkExpr>;

/// Thông tin chung khi dựng biểu thức.
pub struct CompileContext<'a> {
    pub input: &'a SchemaRef,
    pub time_zone: &'a str,
    /// Quy tắc đổi giờ của múi giờ trên, chỉ có khi kế hoạch cần.
    pub(crate) zone: Option<&'a Arc<TimeZone>>,
}

/// Dựng biểu thức từ protobuf.
pub fn compile(expr: &proto::Expression, context: &CompileContext) -> Result<ExprRef> {
    use proto::expression::Kind;
    let data_type = to_arrow_type(expr.r#type.as_ref(), context.time_zone)?;
    let kind = expr
        .kind
        .as_ref()
        .ok_or_else(|| EngineError::internal(format!("biểu thức {} rỗng", expr.id)))?;
    let result_type = data_type.clone();
    let compiled = match kind {
        Kind::Column(index) => column(*index, data_type, context),
        Kind::Literal(value) => literal(value, data_type),
        Kind::BinaryArithmetic(e) => arithmetic::binary(expr.id, data_type, e, context),
        Kind::UnaryArithmetic(e) => arithmetic::unary(expr.id, data_type, e, context),
        Kind::Comparison(e) => comparison::compare(e, context),
        Kind::In(e) => comparison::in_list(e, context),
        Kind::Logical(e) => logic::logical(e, context),
        Kind::UnaryPredicate(e) => logic::unary_predicate(e, context),
        Kind::Coalesce(e) => conditional::coalesce(data_type, e, context),
        Kind::CaseWhen(e) => conditional::case_when(data_type, e, context),
        Kind::Cast(e) => cast::cast(expr.id, data_type, e, context),
        Kind::ScalarFunction(e) => function::compile(expr.id, data_type, e, context),
        Kind::HigherOrder(e) => lambda::compile(data_type, e, context),
        Kind::BufferResult(e) => compile_child(e.buffer.as_deref(), context)
            .and_then(|buffer| crate::exec::buffer_result(data_type, e, buffer, context.time_zone)),
        Kind::HllEstimate(e) => hll_result::hll_estimate(data_type, e, context),
        Kind::HostCall(e) => host_call::host_call(expr.id, data_type, e, context),
    }?;
    if compiled.data_type() != &result_type {
        return Err(EngineError::internal(format!(
            "biểu thức {} có kiểu {} nhưng kế hoạch ghi {result_type}",
            expr.id,
            compiled.data_type()
        )));
    }
    Ok(compiled)
}

/// Dựng một biểu thức con bắt buộc phải có.
fn compile_child(expr: Option<&proto::Expression>, context: &CompileContext) -> Result<ExprRef> {
    let expr = expr.ok_or_else(|| EngineError::internal("biểu thức thiếu biểu thức con"))?;
    compile(expr, context)
}

#[derive(Debug)]
struct ColumnExpr {
    index: usize,
    data_type: DataType,
}

fn column(index: u32, data_type: DataType, context: &CompileContext) -> Result<ExprRef> {
    let index = index as usize;
    match context.input.fields().get(index) {
        Some(field) if field.data_type() == &data_type => {
            Ok(Arc::new(ColumnExpr { index, data_type }))
        }
        Some(field) => Err(EngineError::internal(format!(
            "cột {index} có kiểu {} nhưng kế hoạch ghi {data_type}",
            field.data_type()
        ))),
        None => Err(EngineError::internal(format!(
            "không có cột {index} trong đầu vào"
        ))),
    }
}

impl SparkExpr for ColumnExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        false
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        Ok(Arc::clone(batch.column(self.index)))
    }
}

/// Byte tối đa của mảng hằng số được giữ lại cho batch sau.
const LITERAL_CACHE_BYTES: usize = 1 << 20;

#[derive(Debug)]
struct LiteralExpr {
    literal: proto::Literal,
    row: ArrayRef,
    /// Mảng dài nhất đã dựng, batch sau chỉ cần cắt ra.
    repeated: Mutex<ArrayRef>,
}

fn literal(literal: &proto::Literal, data_type: DataType) -> Result<ExprRef> {
    // Kiểm tra ngay lúc dựng để lỗi kế hoạch không lộ ra giữa chừng.
    let row = literal_array(literal, &data_type, 1)?;
    if is_nested(&data_type) {
        return Ok(Arc::new(NestedLiteralExpr { row }));
    }
    Ok(Arc::new(LiteralExpr {
        literal: literal.clone(),
        repeated: Mutex::new(Arc::clone(&row)),
        row,
    }))
}

impl SparkExpr for LiteralExpr {
    fn data_type(&self) -> &DataType {
        self.row.data_type()
    }

    fn can_raise(&self) -> bool {
        false
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let rows = batch.num_rows();
        // Khoá chỉ hỏng khi luồng khác panic, mảng bên trong vẫn nguyên vẹn
        let mut repeated = self.repeated.lock().unwrap_or_else(|e| e.into_inner());
        if repeated.len() < rows {
            let array = literal_array(&self.literal, self.data_type(), rows)?;
            if array.get_buffer_memory_size() > LITERAL_CACHE_BYTES {
                return Ok(array);
            }
            *repeated = array;
        }
        Ok(repeated.slice(0, rows))
    }

    fn single_value(&self) -> Option<&ArrayRef> {
        Some(&self.row)
    }
}

/// Hằng lồng nhau được dựng một lần rồi lặp lại cho từng batch.
#[derive(Debug)]
struct NestedLiteralExpr {
    row: ArrayRef,
}

impl SparkExpr for NestedLiteralExpr {
    fn data_type(&self) -> &DataType {
        self.row.data_type()
    }

    fn can_raise(&self) -> bool {
        false
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        repeat(&self.row, batch.num_rows())
    }

    fn constant(&self) -> Option<&ArrayRef> {
        Some(&self.row)
    }
}

/// Tính `expr` chỉ ở những dòng Spark cũng tính, các dòng còn lại nhận null.
///
/// Biểu thức không thể báo lỗi thì tính cả batch. Giá trị ở dòng không cần có thể khác
/// null, người gọi phải bỏ qua.
pub fn evaluate_where(
    expr: &dyn SparkExpr,
    batch: &RecordBatch,
    needed: impl FnOnce() -> BooleanBuffer,
) -> Result<ArrayRef> {
    if !expr.can_raise() {
        return expr.evaluate(batch);
    }
    let needed = needed();
    match needed.count_set_bits() {
        0 => return Ok(new_null_array(expr.data_type(), batch.num_rows())),
        n if n == batch.num_rows() => return expr.evaluate(batch),
        _ => {}
    }
    let selected = filter_record_batch(batch, &BooleanArray::new(needed.clone(), None))?;
    let values = expr.evaluate(&selected).map_err(|e| match e {
        // Đổi vị trí trong batch đã lọc về vị trí trong batch gốc.
        EngineError::Row(error) => match needed.set_indices().nth(error.row) {
            Some(row) => EngineError::Row(RowError { row, ..error }),
            None => EngineError::internal(format!("dòng lỗi {} nằm ngoài batch", error.row)),
        },
        other => other,
    })?;
    let mut next = 0;
    let positions: UInt32Array = needed
        .iter()
        .map(|is_needed| {
            is_needed.then(|| {
                next += 1;
                next - 1
            })
        })
        .collect();
    Ok(take(values.as_ref(), &positions, None)?)
}

/// Kết quả tính một batch có thể chứa dòng lỗi.
#[derive(Debug)]
pub struct Prefix<T> {
    /// Kết quả của mọi dòng trước dòng lỗi, hoặc của cả batch nếu không có lỗi.
    pub value: T,
    /// Lỗi phải báo ở lần đọc kế tiếp, sau khi đã trả `value` ra ngoài.
    pub error: Option<EngineError>,
}

/// Chạy `evaluate` trên batch và tìm dòng lỗi đầu tiên, để các dòng trước nó vẫn được trả ra.
pub fn evaluate_prefix<T>(
    batch: &RecordBatch,
    evaluate: impl Fn(&RecordBatch) -> Result<T>,
) -> Result<Prefix<T>> {
    let mut failed = batch.num_rows();
    loop {
        match evaluate(&batch.slice(0, failed)) {
            Ok(value) if failed == batch.num_rows() => return Ok(Prefix { value, error: None }),
            Ok(value) => {
                // Tính riêng dòng lỗi để lấy lỗi đầu tiên theo thứ tự biểu thức.
                return match evaluate(&batch.slice(failed, 1)) {
                    // Đổi về vị trí trong cả batch.
                    Err(EngineError::Row(e)) => Ok(Prefix {
                        value,
                        error: Some(EngineError::Row(RowError { row: failed, ..e })),
                    }),
                    Err(error) => Ok(Prefix {
                        value,
                        error: Some(error),
                    }),
                    Ok(_) => Err(EngineError::internal(format!(
                        "dòng {failed} lỗi khi tính cả batch nhưng không lỗi khi tính riêng"
                    ))),
                };
            }
            // Vị trí phải giảm dần, nếu không vòng lặp sẽ không dừng.
            Err(EngineError::Row(e)) if e.row < failed => failed = e.row,
            Err(EngineError::Row(e)) => {
                return Err(EngineError::internal(format!(
                    "dòng lỗi {} nằm ngoài batch",
                    e.row
                )));
            }
            Err(other) => return Err(other),
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, AsArray, Int32Array, RecordBatchOptions};
    use arrow::datatypes::{Field, Int32Type, Schema};

    use super::*;
    use crate::proto::literal::Value;

    /// Trả về chính cột đầu vào và báo lỗi ở dòng cuối cùng có giá trị âm.
    #[derive(Debug)]
    struct FailOnNegative;

    impl SparkExpr for FailOnNegative {
        fn data_type(&self) -> &DataType {
            &DataType::Int32
        }

        fn can_raise(&self) -> bool {
            true
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            let column = batch.column(0);
            let values = column.as_primitive::<Int32Type>();
            match (0..values.len())
                .rev()
                .find(|&i| values.is_valid(i) && values.value(i) < 0)
            {
                Some(row) => Err(EngineError::at_row(7, row, &[column])),
                None => Ok(Arc::clone(column)),
            }
        }
    }

    fn batch(values: Vec<Option<i32>>) -> RecordBatch {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, true)]);
        let column: ArrayRef = Arc::new(Int32Array::from(values));
        RecordBatch::try_new(Arc::new(schema), vec![column]).unwrap()
    }

    fn error_at(row: usize, value: i64) -> EngineError {
        let operands = vec![proto::Literal {
            value: Some(Value::Integral(value)),
        }];
        EngineError::Row(RowError {
            row,
            expression_id: 7,
            operands,
        })
    }

    #[test]
    fn dong_khong_can_thi_khong_bao_loi() {
        let input = batch(vec![Some(1), Some(-2), None, Some(4)]);
        let needed = || BooleanBuffer::from(vec![true, false, true, true]);
        let result = evaluate_where(&FailOnNegative, &input, needed).unwrap();
        let expected = Int32Array::from(vec![Some(1), None, None, Some(4)]);
        assert_eq!(result.as_primitive::<Int32Type>(), &expected);
    }

    #[test]
    fn dong_loi_duoc_doi_ve_vi_tri_goc() {
        let input = batch(vec![Some(-1), Some(2), Some(3), Some(-4)]);
        let needed = || BooleanBuffer::from(vec![false, true, false, true]);
        let error = evaluate_where(&FailOnNegative, &input, needed).unwrap_err();
        assert_eq!(error, error_at(3, -4));
    }

    #[test]
    fn khong_dong_nao_can_thi_tra_ve_toan_null() {
        let input = batch(vec![Some(-1), Some(-2)]);
        let result =
            evaluate_where(&FailOnNegative, &input, || BooleanBuffer::new_unset(2)).unwrap();
        assert_eq!((result.len(), result.null_count()), (2, 2));
    }

    #[test]
    fn cac_dong_truoc_dong_loi_dau_tien_van_duoc_tra_ra() {
        let input = batch(vec![Some(1), None, Some(-3), Some(4), Some(-5)]);
        let prefix = evaluate_prefix(&input, |b| FailOnNegative.evaluate(b)).unwrap();
        assert_eq!(prefix.value.len(), 2);
        assert_eq!(prefix.error, Some(error_at(2, -3)));
    }

    #[test]
    fn dong_dau_tien_loi_thi_phan_truoc_rong() {
        let prefix = evaluate_prefix(&batch(vec![Some(-1)]), |b| FailOnNegative.evaluate(b));
        let prefix = prefix.unwrap();
        assert_eq!(
            (prefix.value.len(), prefix.error),
            (0, Some(error_at(0, -1)))
        );
    }

    #[test]
    fn hang_so_tren_batch_khong_cot_van_du_so_dong() {
        let schema: SchemaRef = Arc::new(Schema::empty());
        let options = RecordBatchOptions::new().with_row_count(Some(5));
        let input = RecordBatch::try_new_with_options(Arc::clone(&schema), vec![], &options);
        let int = proto::data_type::Kind::Primitive(proto::PrimitiveType::Int.into());
        let expr = proto::Expression {
            id: 1,
            r#type: Some(proto::DataType { kind: Some(int) }),
            kind: Some(proto::expression::Kind::Literal(proto::Literal {
                value: Some(Value::Integral(9)),
            })),
        };
        let context = CompileContext {
            input: &schema,
            time_zone: "UTC",
            zone: None,
        };
        let result = compile(&expr, &context)
            .unwrap()
            .evaluate(&input.unwrap())
            .unwrap();
        assert_eq!(
            result.as_primitive::<Int32Type>(),
            &Int32Array::from(vec![9; 5])
        );
    }

    #[test]
    fn cot_sai_kieu_hoac_sai_vi_tri_bi_tu_choi_khi_dung() {
        let schema = batch(vec![]).schema();
        let context = CompileContext {
            input: &schema,
            time_zone: "UTC",
            zone: None,
        };
        assert!(column(0, DataType::Int32, &context).is_ok());
        assert!(column(0, DataType::Int64, &context).is_err());
        assert!(column(1, DataType::Int32, &context).is_err());
    }

    #[test]
    fn hang_so_dung_lai_mang_cua_batch_truoc() {
        let value = proto::Literal {
            value: Some(Value::Integral(5)),
        };
        let expr = literal(&value, DataType::Int32).unwrap();
        let input = |rows| {
            let options = RecordBatchOptions::new().with_row_count(Some(rows));
            let schema = Arc::new(Schema::empty());
            RecordBatch::try_new_with_options(schema, vec![], &options).unwrap()
        };
        for rows in [3, 0, 8, 2, 8] {
            let array = expr.evaluate(&input(rows)).unwrap();
            assert_eq!(array.as_primitive::<Int32Type>().values(), &vec![5; rows]);
        }
        assert_eq!(expr.single_value().unwrap().len(), 1);
    }
}
