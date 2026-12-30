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

//! Hàm vô hướng của Spark, chia nhóm theo số hiệu trong `engine.proto`.

mod access;
mod array;
mod array_set;
mod binary_text;
mod bitmap;
mod bits;
mod bloom;
mod calendar;
mod calendar_interval;
mod char_varchar;
mod collation;
mod collation_array;
mod collation_more;
mod crypto;
mod csv_struct;
mod csv_text;
mod csv_write;
mod date;
mod datetime_more;
mod encoding;
mod format;
mod hash3;
mod histogram_result;
mod initcap;
mod instr;
mod interval;
mod json;
mod json_fast;
mod json_parse;
mod json_path;
mod json_record;
mod json_sql;
mod json_struct;
mod json_write;
mod map;
mod map_key;
mod math;
mod math_more;
mod misc;
mod misc_more;
mod nested_cast;
mod normalize;
mod number_format;
mod quantile_result;
mod raise_error;
mod regex;
mod schema_text;
mod sequence;
mod split;
mod string;
mod string_more;
mod text_extra;
mod text_more;
mod time;
mod time_format;
mod time_pattern;
mod time_text;
mod timestamp;
mod timestamp_nanos;
mod top_by;
mod transcendental;
mod trim_array;
mod url;
mod variant_call;
mod variant_cast;
mod variant_more;
mod vector;
mod vector_result;
mod xml_from;
mod xml_path;
mod xml_reader;
mod xml_write;

pub(crate) use collation::Collation;
pub(crate) use csv_text::CsvRows;
pub(crate) use encoding::java_text;
pub(crate) use interval::add_interval;
pub(crate) use json::java_double;
pub(crate) use json_parse::json_tuple;
pub(crate) use json_record::JsonLines;
pub(crate) use json_write::JsonRows;
pub(crate) use json_write::{java_float, write_string as write_json_string};
pub(crate) use nested_cast::cast as cast_nested;
pub(crate) use time_format::DateTimePattern;
pub(crate) use timestamp::add_months;

use std::fmt::Debug;
use std::sync::Arc;

use arrow::array::{new_null_array, Array, ArrayRef, BooleanArray, RecordBatch};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::compute::nullif;
use arrow::datatypes::DataType;
use arrow::error::ArrowError;

use super::{evaluate_where, CompileContext, ExprRef, SparkExpr, TimeZone};
use crate::error::{EngineError, Result};
use crate::proto::expression::Kind;
use crate::proto::scalar_function::Function;
use crate::proto::{self, EvalMode};

/// Một lời gọi hàm, các đối số đã dựng xong.
struct Call {
    id: u32,
    data_type: DataType,
    function: Function,
    mode: EvalMode,
    args: Vec<ExprRef>,
    /// Giá trị của đối số là hằng, để kernel chuẩn bị trước một lần.
    constants: Vec<Option<proto::Literal>>,
    escape: String,
    /// Chỉ có khi kế hoạch cần múi giờ của phiên.
    zone: Option<Arc<TimeZone>>,
    unit: String,
    seed: i64,
    count: i32,
    pattern: String,
    index: i32,
}

pub(super) fn compile(
    id: u32,
    data_type: DataType,
    node: &proto::ScalarFunction,
    context: &CompileContext,
) -> Result<ExprRef> {
    let call = Call {
        id,
        data_type,
        function: Function::try_from(node.function).map_err(EngineError::internal)?,
        mode: EvalMode::try_from(node.mode).map_err(EngineError::internal)?,
        args: node
            .args
            .iter()
            .map(|arg| super::compile(arg, context))
            .collect::<Result<_>>()?,
        constants: node
            .args
            .iter()
            .map(|arg| match &arg.kind {
                Some(Kind::Literal(literal)) => Some(literal.clone()),
                _ => None,
            })
            .collect(),
        escape: node.escape.clone(),
        zone: context.zone.cloned(),
        unit: node.unit.clone(),
        seed: node.seed,
        count: node.count,
        pattern: node.pattern.clone(),
        index: node.index,
    };
    match node.function {
        1020..=1025 => binary_text::compile(call),
        1026 => math::compile(call),
        1027..=1028 => math_more::compile(call),
        1030..=1036 => bitmap::compile(call),
        1040..=1044 => vector::compile(call),
        23..=41 => string_more::compile(call),
        1..=99 => string::compile(call),
        100..=199 => math::compile(call),
        200..=299 => date::compile(call),
        320..=322 => time_format::compile(call),
        330..=349 => interval::compile(call),
        350..=369 => time::compile(call),
        300..=399 => timestamp::compile(call),
        430..=434 => regex::compile(call),
        400..=499 => misc::compile(call),
        500 => json::compile(call),
        900..=919 => json_parse::compile(call),
        920 => json_write::compile(call, &node.zones),
        950..=959 => char_varchar::compile(call),
        930..=931 => number_format::compile(call),
        932 => text_extra::compile(call),
        933 => nested_cast::compile(call),
        960..=974 => datetime_more::compile(call),
        975..=976 => time_format::compile(call),
        977..=984 => time_text::compile(call, &node.zones),
        985..=999 => sequence::compile_shift(call),
        940 => csv_write::compile(call),
        501..=512 => encoding::compile(call),
        520..=549 => text_more::compile(call),
        513..=599 => format::compile(call),
        600..=619 => calendar::compile(call, &node.zones),
        620..=649 => bits::compile(call),
        700..=719 => access::compile(call),
        720..=749 => map::compile(call),
        750..=764 | 770 => array::compile(call),
        765..=769 => array_set::compile(call),
        850..=852 => split::compile(call),
        853 => sequence::compile(call),
        1005 => histogram_result::compile(call),
        1000 => quantile_result::compile(call),
        660..=689 => transcendental::compile(call),
        650..=699 => crate::expr::position::compile(
            call.function,
            call.data_type,
            call.seed,
            &call.constants,
            context.input,
        ),
        1050 => initcap::compile(call),
        1051 => instr::compile(call),
        1052 => trim_array::compile(call),
        1053..=1054 => hash3::compile(call),
        1055..=1056 => json_sql::compile(call),
        1114..=1119 => variant_more::compile(call),
        1100..=1129 => variant_call::compile(call, &node.zones),
        1130..=1149 => variant_cast::compile(call),
        1150..=1179 => calendar_interval::compile(call),
        1180..=1229 => timestamp_nanos::compile(call, &node.zones),
        1230 => top_by::compile(call),
        1240..=1243 => json_path::compile(call),
        1244 => vector_result::compile(call),
        1270 => url::compile(call),
        1350 => bloom::compile(call),
        1360 => json_struct::compile(call, &node.zones),
        1361 => csv_struct::compile(call),
        1370 => raise_error::compile(call),
        1440 => xml_from::compile(call, &node.zones),
        1441 => xml_write::compile(call, &node.zones),
        1442 => xml_path::compile(call),
        1390 => map_key::compile(call),
        1410 => schema_text::compile(call),
        1411 => normalize::compile(call),
        1371..=1379 => collation_more::compile(call),
        1380..=1389 => collation_array::compile(call),
        1274..=1277 => crypto::compile(call),
        1271..=1273 | 1278..=1279 => misc_more::compile(call, &node.zones),
        1330..=1349 => collation::compile(call),
        _ => Err(call.unsupported()),
    }
}

impl Call {
    fn arg_types(&self) -> Vec<&DataType> {
        self.args.iter().map(|arg| arg.data_type()).collect()
    }

    /// Lỗi khi số đối số, kiểu hoặc chế độ không nằm trong hợp đồng.
    fn unsupported(&self) -> EngineError {
        EngineError::internal(format!(
            "không hỗ trợ hàm {:?} với {:?} trả về {} ở chế độ {:?}",
            self.function,
            self.arg_types(),
            self.data_type,
            self.mode
        ))
    }

    /// Dựng hàm trả null khi có đối số null. `raises` là bản thân hàm có thể báo lỗi.
    fn null_intolerant(self, raises: bool, kernel: impl Kernel + 'static) -> ExprRef {
        Arc::new(NullIntolerantExpr {
            can_raise: raises || self.args.iter().any(|arg| arg.can_raise()),
            id: self.id,
            data_type: self.data_type,
            args: self.args,
            kernel: Box::new(kernel),
        })
    }
}

/// Phần tính của một hàm trả null khi có đối số null.
trait Kernel: Debug + Send + Sync {
    /// Dòng null trong `nulls` có đối số null: không được gây lỗi ở đó, kết quả sẽ bị che.
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError>;
}

#[derive(Debug)]
enum KernelError {
    /// Dòng này phải báo lỗi của Spark. Nhiều dòng lỗi thì báo dòng nào cũng được.
    Row(usize),
    Engine(EngineError),
    /// Có dòng mà Rust không chắc cho cùng kết quả, nên JVM tính cả batch bằng biểu thức gốc.
    Host,
}

impl KernelError {
    /// Lỗi ở hàm không có đường báo lỗi theo dòng.
    fn unexpected(self, name: &str) -> EngineError {
        match self {
            Self::Engine(error) => error,
            Self::Row(row) => EngineError::internal(format!("{name} lỗi ở dòng {row}")),
            Self::Host => EngineError::internal(format!("{name} không nhờ JVM tính được")),
        }
    }
}

impl From<EngineError> for KernelError {
    fn from(error: EngineError) -> Self {
        Self::Engine(error)
    }
}

impl From<ArrowError> for KernelError {
    fn from(error: ArrowError) -> Self {
        Self::Engine(error.into())
    }
}

#[derive(Debug)]
struct NullIntolerantExpr {
    id: u32,
    data_type: DataType,
    args: Vec<ExprRef>,
    can_raise: bool,
    kernel: Box<dyn Kernel>,
}

impl SparkExpr for NullIntolerantExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let rows = batch.num_rows();
        let mut nulls: Option<NullBuffer> = None;
        let mut args: Vec<ArrayRef> = Vec::with_capacity(self.args.len());
        for arg in &self.args {
            // Spark tính từ trái sang và dừng ở đối số null đầu tiên.
            let array = evaluate_where(arg.as_ref(), batch, || match &nulls {
                Some(nulls) => nulls.inner().clone(),
                None => BooleanBuffer::new_set(rows),
            })?;
            nulls = NullBuffer::union(nulls.as_ref(), array.nulls());
            args.push(array);
        }
        if nulls.as_ref().is_some_and(|n| n.null_count() == rows) {
            return Ok(new_null_array(&self.data_type, rows));
        }
        let result = match self.kernel.evaluate(&args, nulls.as_ref()) {
            Ok(result) => result,
            Err(KernelError::Host) => {
                crate::ffi::evaluate_on_host(self.id, &args, rows, &self.data_type)?
            }
            Err(KernelError::Row(row)) => {
                let operands = args.iter().collect::<Vec<_>>();
                return Err(EngineError::at_row(self.id, row, &operands));
            }
            Err(KernelError::Engine(error)) => return Err(error),
        };
        if result.len() != rows || result.data_type() != &self.data_type {
            return Err(EngineError::internal(format!(
                "hàm trả {} dòng kiểu {} thay vì {rows} dòng kiểu {}",
                result.len(),
                result.data_type(),
                self.data_type
            )));
        }
        match nulls {
            Some(nulls) if nulls.null_count() > 0 => {
                Ok(nullif(&result, &BooleanArray::new(!nulls.inner(), None))?)
            }
            _ => Ok(result),
        }
    }
}
