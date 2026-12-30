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

//! `split`, `split` của SQL và `concat_ws` nhận mảng, theo `UTF8String` của Spark.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, ListArray, RecordBatch};
use arrow::buffer::{Buffer, NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, FieldRef, Int32Type};

use super::misc::find_delimiters;
use super::regex::Splitter;
use super::string::{data_len, num_chars, width};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::{ExprRef, SparkExpr};
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;
use crate::types::MAX_RESULT_BYTES;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Int32};

    if call.mode != EvalMode::Legacy {
        return Err(call.unsupported());
    }
    if call.function == Function::ConcatWsArray {
        return concat_ws(call);
    }
    let field = match &call.data_type {
        DataType::List(field) if field.data_type() == &Binary => Arc::clone(field),
        _ => return Err(call.unsupported()),
    };
    let op = match (call.function, call.arg_types().as_slice()) {
        // Mẫu rỗng tách từng ký tự, mẫu khác đã được JVM viết lại và không khớp chuỗi rỗng.
        (Function::Split, [Binary, Int32]) if call.pattern.is_empty() => SplitOp::Chars,
        (Function::Split, [Binary, Int32]) => SplitOp::Regex(Splitter::new(&call.pattern)?),
        (Function::SplitSql, [Binary, Binary]) => SplitOp::Plain,
        _ => return Err(call.unsupported()),
    };
    Ok(call.null_intolerant(false, SplitKernel { field, op }))
}

/// Các phần đã tách của mọi dòng, giữ tổng kích thước dưới mức cho phép.
struct Parts {
    bytes: Vec<u8>,
    ends: Vec<i32>,
    rows: Vec<i32>,
}

impl Parts {
    fn new(rows: usize, capacity: usize) -> Self {
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0);
        Self {
            bytes: Vec::with_capacity(capacity.min(MAX_RESULT_BYTES)),
            ends: vec![0],
            rows: offsets,
        }
    }

    fn push(&mut self, part: &[u8]) -> Result<()> {
        let offsets = 4 * self.ends.len() as u64;
        if (self.bytes.len() + part.len()) as u64 + offsets > MAX_RESULT_BYTES as u64 {
            return Err(EngineError::BatchTooLarge);
        }
        self.bytes.extend_from_slice(part);
        // Đã chặn ở MAX_RESULT_BYTES nên vừa i32
        self.ends.push(self.bytes.len() as i32);
        Ok(())
    }

    fn end_row(&mut self) {
        self.rows.push((self.ends.len() - 1) as i32);
    }

    fn finish(self, field: FieldRef) -> Result<ArrayRef> {
        let offsets = OffsetBuffer::new(self.ends.into());
        let values = BinaryArray::try_new(offsets, Buffer::from_vec(self.bytes), None)?;
        let rows = OffsetBuffer::new(self.rows.into());
        Ok(Arc::new(ListArray::try_new(
            field,
            rows,
            Arc::new(values),
            None,
        )?))
    }
}

/// Mẫu rỗng: mỗi ký tự một phần, phần cuối cùng giữ trọn chỗ còn lại.
fn split_chars(s: &[u8], limit: i32, parts: &mut Parts) -> Result<()> {
    let chars = num_chars(s);
    let wanted = usize::try_from(limit)
        .ok()
        .filter(|&limit| limit > 0 && limit <= chars)
        .unwrap_or(chars);
    let mut rest = s;
    for _ in 1..wanted {
        let Some(&lead) = rest.first() else {
            break;
        };
        let (head, tail) = rest.split_at(width(lead).min(rest.len()));
        parts.push(head)?;
        rest = tail;
    }
    parts.push(rest)
}

#[derive(Debug)]
enum SplitOp {
    Chars,
    Regex(Splitter),
    /// Dấu ngăn cách là chuỗi thường, không giới hạn số phần.
    Plain,
}

#[derive(Debug)]
struct SplitKernel {
    field: FieldRef,
    op: SplitOp,
}

impl Kernel for SplitKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let [input, second] = args else {
            return Err(EngineError::internal("split cần hai đối số").into());
        };
        let input = input.as_binary::<i32>();
        let mut parts = Parts::new(input.len(), data_len(input));
        let valid = |row| !nulls.is_some_and(|nulls| nulls.is_null(row));
        match &self.op {
            SplitOp::Chars => {
                let limits = second.as_primitive::<Int32Type>();
                for row in 0..input.len() {
                    if valid(row) {
                        split_chars(input.value(row), limits.value(row), &mut parts)?;
                    }
                    parts.end_row();
                }
            }
            SplitOp::Regex(splitter) => {
                let limits = second.as_primitive::<Int32Type>();
                let mut locations = splitter.locations();
                for row in 0..input.len() {
                    if valid(row) {
                        let (s, limit) = (input.value(row), limits.value(row));
                        splitter.split(&mut locations, s, limit, |part| parts.push(part))?;
                    }
                    parts.end_row();
                }
            }
            SplitOp::Plain => {
                let delimiters = second.as_binary::<i32>();
                let mut found = Vec::new();
                for row in 0..input.len() {
                    if valid(row) {
                        let s = input.value(row);
                        find_delimiters(s, delimiters.value(row), &mut found);
                        let mut last = 0;
                        for &(start, end) in &found {
                            parts.push(&s[last..start])?;
                            last = end;
                        }
                        parts.push(&s[last..])?;
                    }
                    parts.end_row();
                }
            }
        }
        Ok(parts.finish(Arc::clone(&self.field))?)
    }
}

fn concat_ws(call: Call) -> Result<ExprRef> {
    let is_text = |t: &DataType| match t {
        DataType::Binary => true,
        DataType::List(field) => field.data_type() == &DataType::Binary,
        _ => false,
    };
    let valid = match call.arg_types().split_first() {
        Some((DataType::Binary, rest)) => rest.iter().all(|t| is_text(t)),
        _ => false,
    };
    if !valid || call.data_type != DataType::Binary {
        return Err(call.unsupported());
    }
    Ok(Arc::new(ConcatWsArrayExpr {
        can_raise: call.args.iter().any(|arg| arg.can_raise()),
        args: call.args,
    }))
}

/// Một đối số của CONCAT_WS sau dấu phân cách.
enum Input<'a> {
    Text(&'a BinaryArray),
    List(&'a ListArray, &'a BinaryArray),
}

impl<'a> Input<'a> {
    fn new(array: &'a ArrayRef) -> Result<Self> {
        let invalid = || EngineError::internal("CONCAT_WS nhận đối số sai kiểu");
        if let Some(text) = array.as_binary_opt::<i32>() {
            return Ok(Self::Text(text));
        }
        let list = array.as_list_opt::<i32>().ok_or_else(invalid)?;
        let values = list.values().as_binary_opt::<i32>().ok_or_else(invalid)?;
        Ok(Self::List(list, values))
    }

    /// Đưa ra các chuỗi khác null của một dòng, mảng null thì không có chuỗi nào.
    fn visit(&self, row: usize, mut emit: impl FnMut(&'a [u8])) {
        match *self {
            Self::Text(text) if text.is_valid(row) => emit(text.value(row)),
            Self::List(list, values) if list.is_valid(row) => {
                let offsets = list.value_offsets();
                for i in offsets[row] as usize..offsets[row + 1] as usize {
                    if values.is_valid(i) {
                        emit(values.value(i));
                    }
                }
            }
            _ => {}
        }
    }
}

/// CONCAT_WS có mảng: bỏ qua mọi giá trị null, chỉ null khi dấu phân cách null.
#[derive(Debug)]
struct ConcatWsArrayExpr {
    args: Vec<ExprRef>,
    can_raise: bool,
}

impl SparkExpr for ConcatWsArrayExpr {
    fn data_type(&self) -> &DataType {
        &DataType::Binary
    }

    fn can_raise(&self) -> bool {
        self.can_raise
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        // Spark tính mọi đối số, kể cả khi dấu phân cách null.
        let arrays = self
            .args
            .iter()
            .map(|arg| arg.evaluate(batch))
            .collect::<Result<Vec<_>>>()?;
        let (separators, rest) = arrays
            .split_first()
            .ok_or_else(|| EngineError::internal("CONCAT_WS thiếu dấu phân cách"))?;
        let separators = separators.as_binary::<i32>();
        let inputs = rest.iter().map(Input::new).collect::<Result<Vec<_>>>()?;
        let mut builder = BinaryBuilder::with_capacity(batch.num_rows(), 0);
        let mut value = Vec::new();
        for row in 0..batch.num_rows() {
            if separators.is_null(row) {
                builder.append_null();
                continue;
            }
            let separator = separators.value(row);
            let (mut bytes, mut count) = (0u64, 0u64);
            for input in &inputs {
                input.visit(row, |part| {
                    bytes += part.len() as u64;
                    count += 1;
                });
            }
            // Tính trước kích thước vì dấu phân cách dài nhân với số phần tử có thể rất lớn
            let needed = bytes + separator.len() as u64 * count.saturating_sub(1);
            if builder.values_slice().len() as u64 + needed > MAX_RESULT_BYTES as u64 {
                return Err(EngineError::BatchTooLarge);
            }
            value.clear();
            let mut first = true;
            for input in &inputs {
                input.visit(row, |part| {
                    if !first {
                        value.extend_from_slice(separator);
                    }
                    first = false;
                    value.extend_from_slice(part);
                });
            }
            builder.append_value(&value);
        }
        Ok(Arc::new(builder.finish()))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int32Array, ListBuilder};

    use super::*;
    use crate::expr::logic::testing::{batch, col, ints};
    use crate::types::list_type;

    fn call(function: Function, data_type: DataType, columns: &[ArrayRef], pattern: &str) -> Call {
        let args = columns
            .iter()
            .enumerate()
            .map(|(i, c)| col(i, c.data_type().clone()))
            .collect();
        Call {
            id: 1,
            data_type,
            function,
            mode: EvalMode::Legacy,
            args,
            constants: vec![None; columns.len()],
            escape: String::new(),
            zone: None,
            unit: String::new(),
            seed: 0,
            count: 0,
            pattern: pattern.to_string(),
            index: 0,
        }
    }

    fn binary(values: &[Option<&[u8]>]) -> ArrayRef {
        Arc::new(BinaryArray::from(values.to_vec()))
    }

    fn lists(rows: &[Option<Vec<Option<&str>>>]) -> ArrayRef {
        let mut builder = ListBuilder::new(BinaryBuilder::new());
        for row in rows {
            match row {
                Some(items) => {
                    for item in items {
                        builder.values().append_option(item.map(str::as_bytes));
                    }
                    builder.append(true);
                }
                None => builder.append(false),
            }
        }
        Arc::new(builder.finish())
    }

    /// Mỗi dòng thành danh sách chuỗi, dòng null thành None.
    fn read(array: &ArrayRef) -> Vec<Option<Vec<String>>> {
        let list = array.as_list::<i32>();
        (0..list.len())
            .map(|row| {
                list.is_valid(row).then(|| {
                    let values = list.value(row);
                    let values = values.as_binary::<i32>().iter().flatten();
                    values
                        .map(|v| String::from_utf8_lossy(v).into_owned())
                        .collect()
                })
            })
            .collect()
    }

    fn row(items: &[&str]) -> Option<Vec<String>> {
        Some(items.iter().map(|s| s.to_string()).collect())
    }

    fn split(pattern: &str, input: &[Option<&[u8]>], limit: i32) -> Vec<Option<Vec<String>>> {
        let columns = vec![binary(input), ints(&vec![Some(limit); input.len()])];
        let to = list_type(DataType::Binary);
        let call = call(Function::Split, to, &columns, pattern);
        read(&compile(call).unwrap().evaluate(&batch(columns)).unwrap())
    }

    #[test]
    fn tach_theo_mau_voi_gioi_han_duong_khong_va_am() {
        let input: [Option<&[u8]>; 3] = [Some(b",a,b,,"), Some(b""), None];
        let all = vec![row(&["", "a", "b", "", ""]), row(&[""]), None];
        assert_eq!(split(r"\x{2c}", &input, -1), all);
        assert_eq!(split(r"\x{2c}", &input, 0), all);
        assert_eq!(
            split(r"\x{2c}", &input, 2),
            vec![row(&["", "a,b,,"]), row(&[""]), None]
        );
        assert_eq!(
            split(r"\x{2c}", &input, 1),
            vec![row(&[",a,b,,"]), row(&[""]), None]
        );
    }

    #[test]
    fn mau_rong_tach_tung_ky_tu() {
        let input: [Option<&[u8]>; 3] = [Some("aé😀".as_bytes()), Some(b""), None];
        let all = vec![row(&["a", "é", "😀"]), row(&[""]), None];
        assert_eq!(split("", &input, -1), all);
        assert_eq!(split("", &input, 0), all);
        assert_eq!(split("", &input, 9), all);
        assert_eq!(
            split("", &input, 2),
            vec![row(&["a", "é😀"]), row(&[""]), None]
        );
    }

    #[test]
    fn mang_vao_bi_slice() {
        let input = binary(&[Some(b"x"), Some(b"ab"), None, Some(b"c")]).slice(1, 3);
        let limits: ArrayRef = Arc::new(Int32Array::from(vec![-1; 3]));
        let columns = vec![input, limits];
        let to = list_type(DataType::Binary);
        let call = call(Function::Split, to, &columns, "");
        let result = compile(call).unwrap().evaluate(&batch(columns)).unwrap();
        assert_eq!(read(&result), vec![row(&["a", "b"]), None, row(&["c"])]);
    }

    #[test]
    fn tach_theo_chuoi_thuong() {
        let columns = vec![
            binary(&[
                Some(b"a.b."),
                Some(b""),
                Some(b"abc"),
                Some(b"x\xffy"),
                None,
            ]),
            binary(&[Some(b"."), Some(b"."), Some(b""), Some(b"\xfe"), Some(b".")]),
        ];
        let to = list_type(DataType::Binary);
        let call = call(Function::SplitSql, to, &columns, "");
        let result = compile(call).unwrap().evaluate(&batch(columns)).unwrap();
        let expected = vec![
            row(&["a", "b", ""]),
            row(&[""]),
            row(&["abc"]),
            row(&["x", "y"]),
            None,
        ];
        assert_eq!(read(&result), expected);
    }

    #[test]
    fn concat_ws_bo_qua_null_trong_mang() {
        let columns = vec![
            binary(&[Some(b","), Some(b","), None, Some(b"-"), Some(b",")]),
            lists(&[
                Some(vec![Some("a"), None, Some("")]),
                None,
                Some(vec![Some("x")]),
                Some(vec![]),
                Some(vec![None]),
            ]),
            binary(&[Some(b"b"), None, Some(b"y"), None, None]),
        ];
        let call = call(Function::ConcatWsArray, DataType::Binary, &columns, "");
        let expr = compile(call).unwrap();
        let input = batch(columns);
        let expected = binary(&[Some(b"a,,b"), Some(b""), None, Some(b""), Some(b"")]);
        assert_eq!(&expr.evaluate(&input).unwrap(), &expected);
        let sliced = expr.evaluate(&input.slice(1, 3)).unwrap();
        assert_eq!(&sliced, &expected.slice(1, 3));
        assert_eq!(expr.evaluate(&input.slice(0, 0)).unwrap().len(), 0);
    }

    #[test]
    fn concat_ws_qua_lon_thi_bao_batch_qua_lon() {
        let separator = vec![b'x'; 1 << 20];
        let columns = vec![
            binary(&[Some(&separator)]),
            lists(&[Some(vec![Some(""); 300])]),
        ];
        let call = call(Function::ConcatWsArray, DataType::Binary, &columns, "");
        let result = compile(call).unwrap().evaluate(&batch(columns));
        assert_eq!(result.unwrap_err(), EngineError::BatchTooLarge);
    }

    #[test]
    fn doi_so_sai_bi_tu_choi() {
        let columns = vec![binary(&[Some(b"a")]), ints(&[Some(1)])];
        let to = list_type(DataType::Binary);
        let mut wrong_mode = call(Function::Split, to.clone(), &columns, "");
        wrong_mode.mode = EvalMode::Ansi;
        assert!(compile(wrong_mode).is_err());
        assert!(compile(call(Function::SplitSql, to, &columns, "")).is_err());
        let concat = call(Function::ConcatWsArray, DataType::Binary, &columns, "");
        assert!(compile(concat).is_err());
    }
}
