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

//! CAST giữa BOOLEAN, số và từ BOOLEAN, số nguyên, DATE sang STRING, theo `Cast.scala` của Spark.
//! Nguồn STRING được chuyển sang `string_cast` và `string_time`, cặp có DECIMAL sang
//! `decimal_cast`.

use std::fmt::Display;
use std::io::{self, Write};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, BooleanArray, PrimitiveArray, RecordBatch,
};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type,
};

use super::{
    compile_child, decimal_cast, string_cast, string_time, timestamp_cast, CompileContext, ExprRef,
    SparkExpr,
};
use crate::error::{EngineError, Result};
use crate::proto;
use crate::proto::EvalMode;

/// Chạy `$body` với `$t` là kiểu Arrow của số nguyên `$data_type`.
macro_rules! with_integer {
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
            other => Err(EngineError::internal(format!(
                "CAST cần kiểu số nguyên, không phải {other}"
            ))),
        }
    };
}

/// Như `with_integer`, thêm hai kiểu số thực.
macro_rules! with_numeric {
    ($data_type:expr, $t:ident => $body:expr) => {
        match $data_type {
            DataType::Float32 => {
                type $t = Float32Type;
                $body
            }
            DataType::Float64 => {
                type $t = Float64Type;
                $body
            }
            other => with_integer!(other, $t => $body),
        }
    };
}

/// Đổi một số theo Java. Giá trị là kết quả của LEGACY, cờ báo ANSI và TRY không chấp nhận nó.
trait CastTo<T>: Copy {
    fn convert(self) -> (T, bool);
}

macro_rules! from_integer {
    (@narrow $source:ty => $($target:ty),*) => {$(
        #[allow(clippy::unnecessary_cast)]
        impl CastTo<$target> for $source {
            fn convert(self) -> ($target, bool) {
                let value = self as $target;
                (value, value as $source != self)
            }
        }
    )*};
    ($($source:ty),*) => {$(
        from_integer!(@narrow $source => i8, i16, i32, i64);
    )*};
}

// Java đổi số thực sang byte và short qua int, nên `via` là kiểu bão hoà trước khi cắt bit.
macro_rules! from_fraction {
    (@to $source:ty => $($target:ty => $via:ty),*) => {$(
        #[allow(clippy::unnecessary_cast)]
        impl CastTo<$target> for $source {
            fn convert(self) -> ($target, bool) {
                // Biên của BIGINT đổi sang double thành 2^63 như Spark, nên đúng 2^63 vẫn hợp lệ.
                let wide = self as f64;
                let fits = wide.floor() <= <$target>::MAX as f64
                    && wide.ceil() >= <$target>::MIN as f64;
                ((self as $via) as $target, !fits)
            }
        }
    )*};
    ($($source:ty),*) => {$(
        from_fraction!(@to $source => i8 => i32, i16 => i32, i32 => i32, i64 => i64);
    )*};
}

// Sang số thực không bao giờ lỗi: làm tròn một lần về số chẵn, quá lớn thì thành vô cùng.
macro_rules! into_fraction {
    ($($source:ty),*) => {$(
        #[allow(clippy::unnecessary_cast)]
        impl CastTo<f32> for $source {
            fn convert(self) -> (f32, bool) {
                (self as f32, false)
            }
        }

        #[allow(clippy::unnecessary_cast)]
        impl CastTo<f64> for $source {
            fn convert(self) -> (f64, bool) {
                (self as f64, false)
            }
        }
    )*};
}

from_integer!(i8, i16, i32, i64);
from_fraction!(f32, f64);
into_fraction!(i8, i16, i32, i64, f32, f64);

fn is_integer(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

fn is_float(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float32 | DataType::Float64)
}

#[derive(Debug)]
struct CastExpr {
    id: u32,
    mode: EvalMode,
    data_type: DataType,
    child: ExprRef,
}

pub(super) fn cast(
    id: u32,
    data_type: DataType,
    expr: &proto::Cast,
    context: &CompileContext,
) -> Result<ExprRef> {
    let mode = EvalMode::try_from(expr.mode).map_err(EngineError::internal)?;
    let child = compile_child(expr.child.as_deref(), context)?;
    cast_child(id, data_type, mode, child, context.zone.cloned())
}

/// CAST của một biểu thức đã dựng, dùng cả cho phần tử của kiểu lồng nhau.
pub(crate) fn cast_child(
    id: u32,
    data_type: DataType,
    mode: EvalMode,
    child: ExprRef,
    zone: Option<std::sync::Arc<super::TimeZone>>,
) -> Result<ExprRef> {
    if crate::types::is_nested(child.data_type()) && crate::types::is_nested(&data_type) {
        return super::function::cast_nested(id, data_type, mode, child, zone);
    }
    let from = child.data_type();
    if from == &DataType::Binary {
        if matches!(data_type, DataType::Timestamp(..)) {
            let lookup = crate::ffi::host::time_zone;
            return string_time::cast(id, data_type, mode, child, zone, lookup);
        }
        return string_cast::cast(id, data_type, mode, child);
    }
    if matches!(from, DataType::Timestamp(..)) || matches!(data_type, DataType::Timestamp(..)) {
        return timestamp_cast::cast(id, data_type, mode, child, zone);
    }
    if matches!(from, DataType::Decimal128(..)) || matches!(data_type, DataType::Decimal128(..)) {
        return decimal_cast::cast(id, data_type, mode, child);
    }
    let number = is_integer(&data_type) || is_float(&data_type);
    let scalar = number || data_type == DataType::Boolean;
    let supported = mode != EvalMode::Unspecified
        && from != &data_type
        && match from {
            DataType::Boolean => scalar || data_type == DataType::Binary,
            DataType::Date32 => data_type == DataType::Binary,
            t if is_integer(t) => scalar || data_type == DataType::Binary,
            t if is_float(t) => scalar,
            _ => false,
        };
    if !supported {
        return Err(EngineError::internal(format!(
            "không hỗ trợ CAST {from} sang {data_type} ở chế độ {mode:?}"
        )));
    }
    Ok(Arc::new(CastExpr {
        id,
        mode,
        data_type,
        child,
    }))
}

impl CastExpr {
    fn numbers<S, T>(&self, child: &ArrayRef) -> Result<ArrayRef>
    where
        S: ArrowPrimitiveType,
        T: ArrowPrimitiveType,
        S::Native: CastTo<T::Native>,
    {
        let source = child.as_primitive::<S>();
        let input = source.values();
        let mut any_bad = false;
        let values: Vec<T::Native> = input
            .iter()
            .map(|&v| {
                let (value, bad) = v.convert();
                any_bad |= bad;
                value
            })
            .collect();
        let mut nulls = source.nulls().cloned();
        // Cờ có thể đến từ giá trị rác dưới null, nên phải xét lại từng dòng.
        if any_bad {
            let bad = |i: usize| input[i].convert().1;
            match self.mode {
                EvalMode::Ansi => {
                    let first = (0..values.len()).find(|&i| source.is_valid(i) && bad(i));
                    if let Some(row) = first {
                        return Err(EngineError::at_row(self.id, row, &[child]));
                    }
                }
                EvalMode::Try => {
                    let good = BooleanBuffer::collect_bool(values.len(), |i| !bad(i));
                    nulls = NullBuffer::union(nulls.as_ref(), Some(&NullBuffer::new(good)));
                }
                EvalMode::Legacy | EvalMode::Unspecified => {}
            }
        }
        Ok(Arc::new(PrimitiveArray::<T>::new(values.into(), nulls)))
    }
}

fn from_boolean<T>(child: &ArrayRef) -> Result<ArrayRef>
where
    T: ArrowPrimitiveType,
    T::Native: From<bool>,
{
    let source = child.as_boolean();
    let values: Vec<T::Native> = source.values().iter().map(T::Native::from).collect();
    let nulls = source.nulls().cloned();
    Ok(Arc::new(PrimitiveArray::<T>::new(values.into(), nulls)))
}

/// Khác 0 là true: NaN thành true, cả hai dấu của số 0 thành false.
fn to_boolean<S: ArrowPrimitiveType>(child: &ArrayRef) -> Result<ArrayRef> {
    let source = child.as_primitive::<S>();
    let input = source.values();
    let zero = S::Native::default();
    let values = BooleanBuffer::collect_bool(input.len(), |i| input[i] != zero);
    Ok(Arc::new(BooleanArray::new(values, source.nulls().cloned())))
}

/// Ghi thẳng từng giá trị vào bộ đệm của mảng kết quả.
pub(super) fn strings<V>(
    values: impl ExactSizeIterator<Item = Option<V>>,
    width: usize,
    write: impl Fn(&mut BinaryBuilder, V) -> io::Result<()>,
) -> Result<ArrayRef> {
    let rows = values.len();
    let mut builder = BinaryBuilder::with_capacity(rows, rows.saturating_mul(width));
    for value in values {
        match value {
            Some(value) => {
                write(&mut builder, value).map_err(EngineError::internal)?;
                // Chốt phần vừa ghi thành một phần tử.
                builder.append_value(b"");
            }
            None => builder.append_null(),
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn integer_strings<S>(child: &ArrayRef) -> Result<ArrayRef>
where
    S: ArrowPrimitiveType,
    S::Native: Display,
{
    let values = child.as_primitive::<S>().iter();
    strings(values, 8, |out, v| write!(out, "{v}"))
}

/// Năm, tháng, ngày theo lịch Gregorian kéo dài, với `days` tính từ 1970-01-01.
fn civil_date(days: i32) -> (i64, i64, i64) {
    // Dời mốc về 0000-03-01 để ngày nhuận nằm cuối năm, mỗi chu kỳ 400 năm có 146097 ngày.
    let shifted = i64::from(days) + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let march_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * march_month + 2) / 5 + 1;
    let month = if march_month < 10 {
        march_month + 3
    } else {
        march_month - 9
    };
    let year = era * 400 + year_of_era + i64::from(month <= 2);
    (year, month, day)
}

/// Giống mẫu `uuuu-MM-dd` của Java: năm ít nhất 4 chữ số, có dấu trừ khi âm, dấu cộng khi quá 9999.
pub(super) fn write_date(out: &mut impl Write, days: i32) -> io::Result<()> {
    let (year, month, day) = civil_date(days);
    let sign = match year {
        ..=-1 => "-",
        0..=9999 => "",
        _ => "+",
    };
    let year = year.unsigned_abs();
    write!(out, "{sign}{year:04}-{month:02}-{day:02}")
}

impl SparkExpr for CastExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        let (from, to) = (self.child.data_type(), &self.data_type);
        let narrowing = is_integer(from) && from.primitive_width() > to.primitive_width();
        let own = self.mode == EvalMode::Ansi && is_integer(to) && (narrowing || is_float(from));
        own || self.child.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let child = self.child.evaluate(batch)?;
        match (self.child.data_type(), &self.data_type) {
            (DataType::Boolean, DataType::Binary) => {
                strings(child.as_boolean().iter(), 5, |out, v| {
                    out.write_all(if v { b"true" } else { b"false" })
                })
            }
            (DataType::Date32, DataType::Binary) => {
                strings(child.as_primitive::<Date32Type>().iter(), 10, write_date)
            }
            (from, DataType::Binary) => with_integer!(from, S => integer_strings::<S>(&child)),
            (DataType::Boolean, to) => with_numeric!(to, T => from_boolean::<T>(&child)),
            (from, DataType::Boolean) => with_numeric!(from, S => to_boolean::<S>(&child)),
            (from, to) => with_numeric!(from, S => {
                with_numeric!(to, T => self.numbers::<S, T>(&child))
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{new_empty_array, BinaryArray, Date32Array, Int32Array};
    use arrow::datatypes::{ArrowNativeTypeOp, Field, Schema};

    use super::*;
    use crate::proto::expression::Kind;
    use crate::proto::PrimitiveType;

    use EvalMode::{Ansi, Legacy, Try};

    const ALL: [EvalMode; 3] = [Legacy, Ansi, Try];

    fn proto_type(data_type: &DataType) -> proto::DataType {
        let primitive = match data_type {
            DataType::Boolean => PrimitiveType::Boolean,
            DataType::Int8 => PrimitiveType::Byte,
            DataType::Int16 => PrimitiveType::Short,
            DataType::Int32 => PrimitiveType::Int,
            DataType::Int64 => PrimitiveType::Long,
            DataType::Float32 => PrimitiveType::Float,
            DataType::Float64 => PrimitiveType::Double,
            DataType::Date32 => PrimitiveType::Date,
            _ => PrimitiveType::String,
        };
        let kind = proto::data_type::Kind::Primitive(primitive.into());
        proto::DataType { kind: Some(kind) }
    }

    fn column(data_type: &DataType) -> proto::Expression {
        proto::Expression {
            id: 100,
            r#type: Some(proto_type(data_type)),
            kind: Some(Kind::Column(0)),
        }
    }

    fn node(mode: EvalMode, child: proto::Expression) -> proto::Cast {
        proto::Cast {
            mode: mode.into(),
            child: Some(Box::new(child)),
        }
    }

    /// Dựng biểu thức trên cột duy nhất `input`.
    fn compiled(
        expr: &proto::Cast,
        input: &ArrayRef,
        to: &DataType,
    ) -> (Result<ExprRef>, RecordBatch) {
        let field = Field::new("c0", input.data_type().clone(), true);
        let schema = Arc::new(Schema::new(vec![field]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(input)]).unwrap();
        let context = CompileContext {
            input: &schema,
            time_zone: "UTC",
            zone: None,
        };
        (cast(7, to.clone(), expr, &context), batch)
    }

    fn run(mode: EvalMode, input: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
        let expr = node(mode, column(input.data_type()));
        let (expr, batch) = compiled(&expr, input, to);
        expr.unwrap().evaluate(&batch)
    }

    fn array<T: ArrowPrimitiveType>(values: &[Option<T::Native>]) -> ArrayRef {
        Arc::new(values.iter().copied().collect::<PrimitiveArray<T>>())
    }

    fn booleans(values: &[Option<bool>]) -> ArrayRef {
        Arc::new(BooleanArray::from(values.to_vec()))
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

    /// So bằng chuỗi để toán hạng NaN vẫn khớp.
    fn assert_row_error(result: Result<ArrayRef>, input: &ArrayRef, row: usize) {
        let wanted = EngineError::at_row(7, row, &[input]);
        assert_eq!(format!("{:?}", result.unwrap_err()), format!("{wanted:?}"));
    }

    /// Mỗi dòng gồm đầu vào, kết quả LEGACY và cờ tràn.
    fn check<S, T>(rows: &[(S::Native, T::Native, bool)])
    where
        S: ArrowPrimitiveType,
        T: ArrowPrimitiveType,
        T::Native: ArrowNativeTypeOp,
    {
        let to = T::DATA_TYPE;
        let context = format!("{} sang {to}", S::DATA_TYPE);
        let mut inputs: Vec<_> = rows.iter().map(|r| Some(r.0)).collect();
        inputs.push(None);
        let input = array::<S>(&inputs);

        let mut legacy: Vec<_> = rows.iter().map(|r| Some(r.1)).collect();
        legacy.push(None);
        let mut tried: Vec<_> = rows.iter().map(|r| (!r.2).then_some(r.1)).collect();
        tried.push(None);
        assert_same::<T>(&run(Legacy, &input, &to).unwrap(), &legacy, &context);
        assert_same::<T>(&run(Try, &input, &to).unwrap(), &tried, &context);

        match rows.iter().position(|r| r.2) {
            Some(row) => assert_row_error(run(Ansi, &input, &to), &input, row),
            None => assert_same::<T>(&run(Ansi, &input, &to).unwrap(), &legacy, &context),
        }
        for &(value, wanted, over) in rows {
            let single = array::<S>(&[Some(value)]);
            let result = run(Ansi, &single, &to);
            if over {
                assert_row_error(result, &single, 0);
            } else {
                assert_same::<T>(&result.unwrap(), &[Some(wanted)], &context);
            }
        }
    }

    #[test]
    fn so_nguyen_sang_so_nguyen_hep_hon() {
        check::<Int16Type, Int8Type>(&[
            (127, 127, false),
            (128, -128, true),
            (-128, -128, false),
            (-129, 127, true),
        ]);
        check::<Int32Type, Int8Type>(&[(256, 0, true), (i32::MAX, -1, true)]);
        check::<Int32Type, Int16Type>(&[
            (32_767, 32_767, false),
            (32_768, -32_768, true),
            (-32_768, -32_768, false),
            (-32_769, 32_767, true),
        ]);
        check::<Int64Type, Int8Type>(&[
            (127, 127, false),
            (128, -128, true),
            (i64::MIN, 0, true),
            (i64::MAX, -1, true),
        ]);
        check::<Int64Type, Int16Type>(&[(-32_768, -32_768, false), (65_536, 0, true)]);
        check::<Int64Type, Int32Type>(&[
            (2_147_483_647, i32::MAX, false),
            (2_147_483_648, i32::MIN, true),
            (-2_147_483_648, i32::MIN, false),
            (-2_147_483_649, i32::MAX, true),
        ]);
    }

    #[test]
    fn so_nguyen_sang_so_nguyen_rong_hon() {
        check::<Int8Type, Int16Type>(&[(i8::MIN, -128, false), (i8::MAX, 127, false)]);
        check::<Int8Type, Int32Type>(&[(-1, -1, false)]);
        check::<Int8Type, Int64Type>(&[(i8::MIN, -128, false)]);
        check::<Int16Type, Int32Type>(&[(i16::MIN, -32_768, false)]);
        check::<Int16Type, Int64Type>(&[(i16::MAX, 32_767, false)]);
        check::<Int32Type, Int64Type>(&[(i32::MIN, -2_147_483_648, false)]);
    }

    /// Giá trị sát biên của TINYINT và SMALLINT, dùng chung cho FLOAT và DOUBLE.
    fn fraction_to_small<S>()
    where
        S: ArrowPrimitiveType,
        S::Native: From<f32>,
    {
        let f = S::Native::from;
        check::<S, Int8Type>(&[
            (f(127.0), 127, false),
            (f(127.5), 127, false),
            (f(127.9), 127, false),
            (f(128.0), -128, true),
            (f(-128.0), -128, false),
            (f(-128.5), -128, false),
            (f(-129.0), 127, true),
            (f(-0.0), 0, false),
            (f(f32::NAN), 0, true),
            (f(f32::INFINITY), -1, true),
            (f(f32::NEG_INFINITY), 0, true),
        ]);
        check::<S, Int16Type>(&[
            (f(32_767.0), 32_767, false),
            (f(32_767.5), 32_767, false),
            (f(32_768.0), -32_768, true),
            (f(-32_768.0), -32_768, false),
            (f(-32_768.5), -32_768, false),
            (f(-32_769.0), 32_767, true),
            (f(f32::NAN), 0, true),
        ]);
    }

    #[test]
    fn so_thuc_sang_tinyint_va_smallint() {
        fraction_to_small::<Float32Type>();
        fraction_to_small::<Float64Type>();
    }

    #[test]
    fn double_sang_int_va_bigint() {
        check::<Float64Type, Int32Type>(&[
            (2_147_483_647.0, i32::MAX, false),
            (2_147_483_647.5, i32::MAX, false),
            (2_147_483_648.0, i32::MAX, true),
            (-2_147_483_648.0, i32::MIN, false),
            (-2_147_483_648.5, i32::MIN, false),
            (-2_147_483_649.0, i32::MIN, true),
            (f64::NAN, 0, true),
            (f64::INFINITY, i32::MAX, true),
            (-0.0, 0, false),
            (-1.9, -1, false),
        ]);
        // 2^63, khoảng cách giữa hai double liền kề ở đây là 2048 phía trên và 1024 phía dưới.
        let limit = -(i64::MIN as f64);
        check::<Float64Type, Int64Type>(&[
            (limit - 1024.0, i64::MAX - 1023, false),
            (limit, i64::MAX, false),
            (limit + 2048.0, i64::MAX, true),
            (-limit, i64::MIN, false),
            (-limit - 2048.0, i64::MIN, true),
            (f64::NAN, 0, true),
            (f64::NEG_INFINITY, i64::MIN, true),
        ]);
    }

    #[test]
    fn float_sang_int_va_bigint() {
        let int_limit = -(i32::MIN as f32);
        check::<Float32Type, Int32Type>(&[
            (int_limit - 128.0, i32::MAX - 127, false),
            (int_limit, i32::MAX, true),
            (-int_limit, i32::MIN, false),
            (-int_limit - 256.0, i32::MIN, true),
            (f32::NAN, 0, true),
        ]);
        let limit = -(i64::MIN as f32);
        let step = (1_u64 << 40) as f32;
        check::<Float32Type, Int64Type>(&[
            (limit, i64::MAX, false),
            (limit + step, i64::MAX, true),
            (-limit, i64::MIN, false),
            (-limit - step, i64::MIN, true),
            (f32::INFINITY, i64::MAX, true),
        ]);
    }

    #[test]
    fn sang_so_thuc_lam_tron_nhu_java() {
        check::<Int8Type, Float32Type>(&[(i8::MIN, -128.0, false)]);
        check::<Int16Type, Float64Type>(&[(i16::MAX, 32_767.0, false)]);
        check::<Int32Type, Float32Type>(&[(16_777_217, 16_777_216.0, false)]);
        check::<Int32Type, Float64Type>(&[(i32::MIN, -2_147_483_648.0, false)]);
        // 2^62 + 2^38 + 1 chỉ làm tròn lên khi đổi thẳng, đi qua double sẽ ra 2^62.
        let once = (1_i64 << 62) + (1 << 38) + 1;
        let rounded = ((1_i64 << 62) + (1 << 39)) as f32;
        check::<Int64Type, Float32Type>(&[
            (once, rounded, false),
            (i64::MAX, -(i64::MIN as f32), false),
        ]);
        check::<Int64Type, Float64Type>(&[(9_007_199_254_740_993, 9_007_199_254_740_992.0, false)]);
        check::<Float64Type, Float32Type>(&[
            (0.1, 0.1, false),
            (-0.0, -0.0, false),
            (1e39, f32::INFINITY, false),
            (-f64::MAX, f32::NEG_INFINITY, false),
            (f64::NAN, f32::NAN, false),
        ]);
        check::<Float32Type, Float64Type>(&[
            (0.1, 0.10000000149011612, false),
            (-0.0, -0.0, false),
            (f32::NEG_INFINITY, f64::NEG_INFINITY, false),
            (f32::NAN, f64::NAN, false),
        ]);
    }

    fn boolean_pair<T>()
    where
        T: ArrowPrimitiveType,
        T::Native: ArrowNativeTypeOp + From<bool>,
    {
        let (zero, one) = (T::Native::from(false), T::Native::from(true));
        let flags = booleans(&[Some(true), Some(false), None]);
        let numbers = array::<T>(&[Some(one), Some(zero), None]);
        for mode in ALL {
            let actual = run(mode, &flags, &T::DATA_TYPE).unwrap();
            assert_same::<T>(&actual, &[Some(one), Some(zero), None], "từ boolean");
            let actual = run(mode, &numbers, &DataType::Boolean).unwrap();
            assert_eq!(actual.as_ref(), flags.as_ref(), "{}", T::DATA_TYPE);
        }
    }

    #[test]
    fn boolean_di_va_ve_voi_moi_kieu_so() {
        boolean_pair::<Int8Type>();
        boolean_pair::<Int16Type>();
        boolean_pair::<Int32Type>();
        boolean_pair::<Int64Type>();
        boolean_pair::<Float32Type>();
        boolean_pair::<Float64Type>();
    }

    #[test]
    fn khac_khong_la_true() {
        let floats = array::<Float64Type>(&[
            Some(f64::NAN),
            Some(-0.0),
            Some(f64::NEG_INFINITY),
            Some(f64::MIN_POSITIVE),
        ]);
        let wanted = booleans(&[Some(true), Some(false), Some(true), Some(true)]);
        let actual = run(Ansi, &floats, &DataType::Boolean).unwrap();
        assert_eq!(actual.as_ref(), wanted.as_ref());

        let longs = array::<Int64Type>(&[Some(i64::MIN), Some(-1)]);
        let actual = run(Legacy, &longs, &DataType::Boolean).unwrap();
        assert_eq!(actual.as_ref(), booleans(&[Some(true); 2]).as_ref());
    }

    fn assert_strings(input: ArrayRef, expected: &[Option<&str>]) {
        let expected: BinaryArray = expected.iter().map(|v| v.map(str::as_bytes)).collect();
        for mode in ALL {
            let actual = run(mode, &input, &DataType::Binary).unwrap();
            assert_eq!(actual.as_binary::<i32>(), &expected);
        }
    }

    #[test]
    fn sang_chuoi() {
        assert_strings(
            booleans(&[Some(true), None, Some(false)]),
            &[Some("true"), None, Some("false")],
        );
        assert_strings(
            array::<Int8Type>(&[Some(i8::MIN), Some(0), None]),
            &[Some("-128"), Some("0"), None],
        );
        assert_strings(array::<Int16Type>(&[Some(i16::MAX)]), &[Some("32767")]);
        assert_strings(
            array::<Int32Type>(&[Some(i32::MIN)]),
            &[Some("-2147483648")],
        );
        assert_strings(
            array::<Int64Type>(&[Some(i64::MIN), Some(i64::MAX)]),
            &[Some("-9223372036854775808"), Some("9223372036854775807")],
        );
    }

    #[test]
    fn ngay_sang_chuoi() {
        let rows = [
            (0, "1970-01-01"),
            (-1, "1969-12-31"),
            (-719_162, "0001-01-01"),
            (-719_163, "0000-12-31"),
            (-719_528, "0000-01-01"),
            (-719_893, "-0001-01-01"),
            (-4_371_953, "-10000-01-01"),
            (-141_438, "1582-10-04"),
            (11_016, "2000-02-29"),
            (2_932_896, "9999-12-31"),
            (2_932_897, "+10000-01-01"),
            (i32::MIN, "-5877641-06-23"),
            (i32::MAX, "+5881580-07-11"),
        ];
        let days: Date32Array = rows.iter().map(|r| Some(r.0)).chain([None]).collect();
        let expected: Vec<_> = rows.iter().map(|r| Some(r.1)).chain([None]).collect();
        assert_strings(Arc::new(days), &expected);
    }

    #[test]
    fn gia_tri_rac_duoi_null_khong_gay_loi() {
        let nulls = NullBuffer::from(vec![false, true]);
        let input: ArrayRef = Arc::new(PrimitiveArray::<Float64Type>::new(
            vec![f64::NAN, 5.0].into(),
            Some(nulls),
        ));
        for mode in ALL {
            let actual = run(mode, &input, &DataType::Int32).unwrap();
            assert_same::<Int32Type>(&actual, &[None, Some(5)], "rác dưới null");
        }
    }

    #[test]
    fn mang_slice_va_batch_rong() {
        let input = array::<Int32Type>(&[Some(1000), Some(1), None, Some(300)]).slice(1, 3);
        let actual = run(Legacy, &input, &DataType::Int8).unwrap();
        assert_same::<Int8Type>(&actual, &[Some(1), None, Some(44)], "slice");
        assert_row_error(run(Ansi, &input, &DataType::Int8), &input, 2);
        assert_strings(input, &[Some("1"), None, Some("300")]);

        let flags = booleans(&[Some(true), Some(false), None]).slice(1, 2);
        let actual = run(Ansi, &flags, &DataType::Int32).unwrap();
        assert_eq!(
            actual.as_primitive::<Int32Type>(),
            &Int32Array::from(vec![Some(0), None])
        );

        let pairs = [
            (DataType::Int64, DataType::Int8),
            (DataType::Float64, DataType::Boolean),
            (DataType::Boolean, DataType::Float32),
            (DataType::Date32, DataType::Binary),
        ];
        for (from, to) in pairs {
            let actual = run(Ansi, &new_empty_array(&from), &to).unwrap();
            assert_eq!((actual.len(), actual.data_type()), (0, &to));
        }
    }

    fn can_raise(mode: EvalMode, from: DataType, to: DataType) -> bool {
        let input = new_empty_array(&from);
        let (expr, _) = compiled(&node(mode, column(&from)), &input, &to);
        expr.unwrap().can_raise()
    }

    #[test]
    fn can_raise_chi_khi_co_the_tran() {
        use DataType::{Boolean, Float32, Float64, Int32, Int64, Int8};

        for mode in ALL {
            let ansi = mode == Ansi;
            assert_eq!(can_raise(mode, Int64, Int32), ansi);
            assert_eq!(can_raise(mode, Float32, Int64), ansi);
            assert_eq!(can_raise(mode, Float64, Int8), ansi);
            let safe = [
                (Int8, Int64),
                (Int64, Float32),
                (Float64, Float32),
                (Float64, Boolean),
                (Boolean, Int8),
                (Int64, DataType::Binary),
            ];
            for (from, to) in safe {
                assert!(!can_raise(mode, from, to));
            }
        }
        // Con có thể lỗi thì cha cũng vậy.
        let inner = proto::Expression {
            id: 2,
            r#type: Some(proto_type(&Int8)),
            kind: Some(Kind::Cast(Box::new(node(Ansi, column(&Int32))))),
        };
        let (expr, _) = compiled(&node(Legacy, inner), &new_empty_array(&Int32), &Int64);
        assert!(expr.unwrap().can_raise());
    }

    #[test]
    fn cap_kieu_hoac_che_do_khong_ho_tro_bi_tu_choi_khi_dung() {
        use DataType::{Binary, Boolean, Date32, Float32, Float64, Int32};

        let pairs = [
            (Legacy, Float32, Binary),
            (Legacy, Float64, Date32),
            (Legacy, Date32, Int32),
            (Legacy, Date32, Boolean),
            (Legacy, Int32, Date32),
            (Legacy, Binary, Binary),
            (Legacy, Int32, Int32),
            (Legacy, Boolean, Boolean),
            (EvalMode::Unspecified, Int32, Float64),
        ];
        for (mode, from, to) in pairs {
            let input = new_empty_array(&from);
            let (result, _) = compiled(&node(mode, column(&from)), &input, &to);
            let rejected = matches!(result, Err(EngineError::Internal(_)));
            assert!(rejected, "{mode:?} {from} sang {to}");
        }
    }
}
