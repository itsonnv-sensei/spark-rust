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

//! Biểu thức phụ trợ do bộ tối ưu của Spark tự chèn, `split_part` và `width_bucket`.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, BooleanArray, Decimal128Array, Int64Array, RecordBatch,
};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Decimal128Type, Float32Type, Float64Type, Int64Type};

use super::string_more::java_chars;
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::{evaluate_where, ExprRef, SparkExpr};
use crate::proto::literal::Value;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let ansi = match call.mode {
        EvalMode::Ansi => true,
        EvalMode::Legacy => false,
        _ => return Err(call.unsupported()),
    };
    // Chỉ MakeDecimal có chế độ ANSI
    if ansi && call.function != Function::MakeDecimal {
        return Err(call.unsupported());
    }
    if call.function == Function::AtLeastNNonNulls {
        return at_least(call);
    }
    let kernel = match (call.function, call.arg_types().as_slice(), &call.data_type) {
        (Function::NormalizeNanAndZero, [DataType::Float32], DataType::Float32) => {
            MiscKernel::NormalizeFloat
        }
        (Function::NormalizeNanAndZero, [DataType::Float64], DataType::Float64) => {
            MiscKernel::NormalizeDouble
        }
        (Function::UnscaledValue, [DataType::Decimal128(p, _)], DataType::Int64) if *p <= 18 => {
            MiscKernel::UnscaledValue
        }
        (Function::MakeDecimal, [DataType::Int64], DataType::Decimal128(p, s)) if *s >= 0 => {
            MiscKernel::MakeDecimal {
                precision: *p,
                scale: *s,
                ansi,
            }
        }
        (Function::SplitPart, [DataType::Binary, DataType::Binary, DataType::Int32], to)
            if *to == DataType::Binary =>
        {
            MiscKernel::SplitPart {
                part: part_number(&call)?,
            }
        }
        (
            Function::WidthBucket,
            [DataType::Float64, DataType::Float64, DataType::Float64, DataType::Int64],
            DataType::Int64,
        ) => MiscKernel::WidthBucket,
        // INTERVAL và TIME là số nguyên, Spark đổi sang DOUBLE rồi tính
        (Function::WidthBucket, [a, b, c, DataType::Int64], DataType::Int64)
            if a == b && b == c && matches!(**a, DataType::Int32 | DataType::Int64) =>
        {
            MiscKernel::WidthBucket
        }
        _ => return Err(call.unsupported()),
    };
    let raises = ansi && matches!(kernel, MiscKernel::MakeDecimal { .. });
    Ok(call.null_intolerant(raises, kernel))
}

/// Số thứ tự phần cần lấy, phải là hằng khác 0.
fn part_number(call: &Call) -> Result<i32> {
    match call
        .constants
        .get(2)
        .and_then(|c| c.as_ref()?.value.as_ref())
    {
        Some(Value::Integral(part)) if *part != 0 => {
            i32::try_from(*part).map_err(EngineError::internal)
        }
        _ => Err(call.unsupported()),
    }
}

#[derive(Debug, Clone, Copy)]
enum MiscKernel {
    NormalizeFloat,
    NormalizeDouble,
    UnscaledValue,
    MakeDecimal {
        precision: u8,
        scale: i8,
        ansi: bool,
    },
    SplitPart {
        part: i32,
    },
    WidthBucket,
}

impl Kernel for MiscKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        _nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let first = args
            .first()
            .ok_or_else(|| EngineError::internal("hàm thiếu đối số"))?;
        match *self {
            Self::NormalizeFloat => {
                let values = first.as_primitive::<Float32Type>();
                // NaN chuẩn của Java, còn -0.0 đổi thành 0.0
                Ok(Arc::new(values.unary::<_, Float32Type>(|v| {
                    if v.is_nan() {
                        f32::from_bits(0x7fc0_0000)
                    } else if v == 0.0 {
                        0.0
                    } else {
                        v
                    }
                })))
            }
            Self::NormalizeDouble => {
                let values = first.as_primitive::<Float64Type>();
                Ok(Arc::new(values.unary::<_, Float64Type>(|v| {
                    if v.is_nan() {
                        f64::from_bits(0x7ff8_0000_0000_0000)
                    } else if v == 0.0 {
                        0.0
                    } else {
                        v
                    }
                })))
            }
            Self::UnscaledValue => unscaled_value(first),
            Self::MakeDecimal {
                precision,
                scale,
                ansi,
            } => make_decimal(first, precision, scale, ansi),
            Self::SplitPart { part } => split_part(args, part),
            Self::WidthBucket => width_bucket(args),
        }
    }
}

fn unscaled_value(input: &ArrayRef) -> std::result::Result<ArrayRef, KernelError> {
    let values = input.as_primitive::<Decimal128Type>();
    let unscaled = (0..values.len())
        .map(|row| {
            if values.is_null(row) {
                return Ok(0);
            }
            i64::try_from(values.value(row)).map_err(EngineError::internal)
        })
        .collect::<Result<Vec<i64>>>()?;
    Ok(Arc::new(Int64Array::new(
        unscaled.into(),
        values.nulls().cloned(),
    )))
}

fn make_decimal(
    input: &ArrayRef,
    precision: u8,
    scale: i8,
    ansi: bool,
) -> std::result::Result<ArrayRef, KernelError> {
    let values = input.as_primitive::<Int64Type>();
    // Từ 19 chữ số trở lên thì mọi BIGINT đều vừa
    let limit = (precision < 19).then(|| 10u64.pow(precision.into()));
    let mut result = Vec::with_capacity(values.len());
    for (row, value) in values.iter().enumerate() {
        let fits = value.filter(|v| limit.is_none_or(|limit| v.unsigned_abs() < limit));
        if ansi && value.is_some() && fits.is_none() {
            return Err(KernelError::Row(row));
        }
        result.push(fits.map(i128::from));
    }
    let array = Decimal128Array::from(result).with_precision_and_scale(precision, scale)?;
    Ok(Arc::new(array))
}

/// Vị trí byte của các lần khớp không chồng nhau, giống `UTF8String.splitSQL`.
pub(super) fn find_delimiters(s: &[u8], delim: &[u8], out: &mut Vec<(usize, usize)>) {
    out.clear();
    if delim.is_empty() {
        return;
    }
    let plain = std::str::from_utf8(delim).is_ok_and(|d| !d.contains(char::REPLACEMENT_CHARACTER));
    if plain {
        let mut from = 0;
        while let Some(found) = s[from..].windows(delim.len()).position(|w| w == delim) {
            let start = from + found;
            from = start + delim.len();
            out.push((start, from));
        }
        return;
    }
    // Java so trên chuỗi đã giải mã, nên byte sai của hai bên đều thành U+FFFD và khớp nhau
    let pattern: Vec<char> = java_chars(delim).map(|(c, _)| c).collect();
    let mut chars = Vec::new();
    let mut offsets = vec![0];
    let mut end = 0;
    for (c, unit) in java_chars(s) {
        end += unit.len();
        chars.push(c);
        offsets.push(end);
    }
    let mut i = 0;
    while i + pattern.len() <= chars.len() {
        if chars[i..].starts_with(&pattern) {
            out.push((offsets[i], offsets[i + pattern.len()]));
            i += pattern.len();
        } else {
            i += 1;
        }
    }
}

fn split_part(args: &[ArrayRef], part: i32) -> std::result::Result<ArrayRef, KernelError> {
    let [strings, delimiters, _] = args else {
        return Err(EngineError::internal("split_part cần ba đối số").into());
    };
    let strings = strings.as_binary::<i32>();
    let delimiters = delimiters.as_binary::<i32>();
    let mut builder = BinaryBuilder::with_capacity(strings.len(), strings.value_data().len());
    let mut matches = Vec::new();
    for (s, delim) in strings.iter().zip(delimiters.iter()) {
        let (Some(s), Some(delim)) = (s, delim) else {
            builder.append_null();
            continue;
        };
        find_delimiters(s, delim, &mut matches);
        // Số phần luôn là số lần khớp cộng một
        let wanted = part.unsigned_abs() as usize;
        let index = if wanted > matches.len() + 1 {
            None
        } else if part > 0 {
            Some(wanted - 1)
        } else {
            Some(matches.len() + 1 - wanted)
        };
        match index {
            None => builder.append_value(b""),
            Some(index) => {
                let start = match index.checked_sub(1) {
                    Some(previous) => matches[previous].1,
                    None => 0,
                };
                let end = matches.get(index).map_or(s.len(), |m| m.0);
                builder.append_value(&s[start..end]);
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// `WidthBucket.computeBucketNumber`, giữ đúng thứ tự các phép tính số thực.
fn bucket(value: f64, min: f64, max: f64, buckets: i64) -> Option<i64> {
    if buckets <= 0
        || buckets == i64::MAX
        || value.is_nan()
        || min == max
        || !min.is_finite()
        || !max.is_finite()
    {
        return None;
    }
    let lower = min.min(max);
    let upper = min.max(max);
    let (below, above, distance) = if min < max {
        (value < lower, value >= upper, value - lower)
    } else {
        (value > upper, value <= lower, upper - value)
    };
    Some(if below {
        0
    } else if above {
        buckets + 1
    } else {
        // Ép kiểu bão hoà như Java, phép cộng quay vòng như Java
        ((buckets as f64 * distance / (upper - lower)) as i64).wrapping_add(1)
    })
}

fn width_bucket(args: &[ArrayRef]) -> std::result::Result<ArrayRef, KernelError> {
    let [value, min, max, buckets] = args else {
        return Err(EngineError::internal("width_bucket cần bốn đối số").into());
    };
    let value = cast(value, &DataType::Float64)?;
    let min = cast(min, &DataType::Float64)?;
    let max = cast(max, &DataType::Float64)?;
    let value = value.as_primitive::<Float64Type>();
    let min = min.as_primitive::<Float64Type>();
    let max = max.as_primitive::<Float64Type>();
    let buckets = buckets.as_primitive::<Int64Type>();
    let result: Int64Array = (0..value.len())
        .map(|row| {
            bucket(
                value.value(row),
                min.value(row),
                max.value(row),
                buckets.value(row),
            )
        })
        .collect();
    Ok(Arc::new(result))
}

fn at_least(call: Call) -> Result<ExprRef> {
    if call.data_type != DataType::Boolean {
        return Err(call.unsupported());
    }
    Ok(Arc::new(AtLeastNNonNullsExpr {
        // Số cần âm hoặc bằng 0 thì mọi dòng đều đúng
        needed: u32::try_from(call.count).unwrap_or(0),
        can_raise: call.args.iter().any(|arg| arg.can_raise()),
        data_type: call.data_type,
        args: call.args,
    }))
}

#[derive(Debug)]
struct AtLeastNNonNullsExpr {
    needed: u32,
    can_raise: bool,
    data_type: DataType,
    args: Vec<ExprRef>,
}

impl SparkExpr for AtLeastNNonNullsExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let rows = batch.num_rows();
        let mut counts = vec![0u32; rows];
        for arg in &self.args {
            // Spark không tính các con còn lại ở dòng đã đủ số cần
            let open = BooleanBuffer::collect_bool(rows, |row| counts[row] < self.needed);
            if open.count_set_bits() == 0 {
                break;
            }
            let array = evaluate_where(arg.as_ref(), batch, || open)?;
            let nulls = array.logical_nulls();
            for (row, count) in counts.iter_mut().enumerate() {
                if *count >= self.needed || nulls.as_ref().is_some_and(|n| n.is_null(row)) {
                    continue;
                }
                let is_nan = match array.data_type() {
                    DataType::Float32 => array.as_primitive::<Float32Type>().value(row).is_nan(),
                    DataType::Float64 => array.as_primitive::<Float64Type>().value(row).is_nan(),
                    _ => false,
                };
                if !is_nan {
                    *count += 1;
                }
            }
        }
        let result = BooleanBuffer::collect_bool(rows, |row| counts[row] >= self.needed);
        Ok(Arc::new(BooleanArray::new(result, None)))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, Float64Array};

    use super::*;
    use crate::error::RowError;
    use crate::expr::logic::testing::{batch, col, ints};
    use crate::proto;

    fn run(
        function: Function,
        mode: EvalMode,
        to: DataType,
        columns: Vec<ArrayRef>,
        part: Option<i32>,
        count: i32,
    ) -> Result<ArrayRef> {
        let mut columns = columns;
        let mut constants = vec![None; columns.len()];
        if let Some(part) = part {
            columns.push(ints(&vec![Some(part); columns[0].len()]));
            constants.push(Some(proto::Literal {
                value: Some(Value::Integral(part.into())),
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
            count,
            pattern: String::new(),
            index: 0,
        };
        compile(call)?.evaluate(&batch(columns))
    }

    fn doubles(values: &[Option<f64>]) -> ArrayRef {
        Arc::new(Float64Array::from(values.to_vec()))
    }

    fn binary(values: &[Option<&[u8]>]) -> ArrayRef {
        Arc::new(BinaryArray::from(values.to_vec()))
    }

    #[test]
    fn chuan_hoa_nan_va_so_khong_am() {
        let nan = f64::from_bits(0xfff8_0000_0000_0001);
        let input = doubles(&[Some(nan), Some(-0.0), Some(-1.5), None]);
        let function = Function::NormalizeNanAndZero;
        let to = DataType::Float64;
        let result = run(function, EvalMode::Legacy, to, vec![input], None, 0).unwrap();
        let values = result.as_primitive::<Float64Type>();
        assert_eq!(values.value(0).to_bits(), 0x7ff8_0000_0000_0000);
        assert_eq!(values.value(1).to_bits(), 0);
        assert_eq!(values.value(2), -1.5);
        assert!(values.is_null(3));
    }

    #[test]
    fn tao_decimal_vuot_precision() {
        let input: ArrayRef = Arc::new(Int64Array::from(vec![Some(999), None, Some(-1000)]));
        let to = DataType::Decimal128(3, 1);
        let run_mode = |mode| {
            let function = Function::MakeDecimal;
            run(function, mode, to.clone(), vec![input.clone()], None, 0)
        };
        let result = run_mode(EvalMode::Legacy).unwrap();
        let values = result.as_primitive::<Decimal128Type>();
        assert_eq!(values.value(0), 999);
        assert!(values.is_null(1) && values.is_null(2));
        assert!(matches!(
            run_mode(EvalMode::Ansi),
            Err(EngineError::Row(RowError { row: 2, .. }))
        ));
    }

    #[test]
    fn tach_phan_theo_chuoi_ngan_cach() {
        let strings = binary(&[Some(b"a,b,"), Some(b""), Some(b"x\xffy"), Some(b"abc")]);
        let delimiters = binary(&[Some(b","), Some(b","), Some(b"\xfe"), Some(b"")]);
        let split = |part| {
            let columns = vec![strings.clone(), delimiters.clone()];
            let to = DataType::Binary;
            let function = Function::SplitPart;
            run(function, EvalMode::Legacy, to, columns, Some(part), 0).unwrap()
        };
        let first = binary(&[Some(b"a"), Some(b""), Some(b"x"), Some(b"abc")]);
        assert_eq!(&split(1), &first);
        let last = binary(&[Some(b""), Some(b""), Some(b"y"), Some(b"abc")]);
        assert_eq!(&split(-1), &last);
        let outside = binary(&[Some(b""), Some(b""), Some(b""), Some(b"")]);
        assert_eq!(&split(i32::MIN), &outside);
    }

    #[test]
    fn dem_gia_tri_khac_null_va_khac_nan() {
        let a = doubles(&[Some(1.0), Some(f64::NAN), None]);
        let b = doubles(&[None, Some(2.0), None]);
        let check = |count| {
            let columns = vec![a.clone(), b.clone()];
            let function = Function::AtLeastNNonNulls;
            let to = DataType::Boolean;
            let result = run(function, EvalMode::Legacy, to, columns, None, count).unwrap();
            result.as_boolean().values().iter().collect::<Vec<_>>()
        };
        assert_eq!(check(1), vec![true, true, false]);
        assert_eq!(check(2), vec![false, false, false]);
        assert_eq!(check(-1), vec![true, true, true]);
    }

    #[test]
    fn chia_khoang_hai_chieu() {
        assert_eq!(bucket(5.3, 0.2, 10.6, 5), Some(3));
        assert_eq!(bucket(-2.1, 1.3, 3.4, 3), Some(0));
        assert_eq!(bucket(8.1, 0.0, 5.7, 4), Some(5));
        assert_eq!(bucket(-0.9, 5.2, 0.5, 2), Some(3));
        assert_eq!(bucket(1.0, 2.0, 2.0, 3), None);
        assert_eq!(bucket(f64::NAN, 0.0, 1.0, 3), None);
    }
}
