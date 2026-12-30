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

//! Hàm ARRAY trên chuỗi có collation LCASE, RTRIM: so theo khoá collation, trả chuỗi gốc.

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Int64Array, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::DataType;

use super::array::{build, element, Input, Lists, Picker, Run};
use super::collation::Collation;
use super::{Call, ExprRef, KernelError};
use crate::error::{EngineError, Result};
use crate::proto::scalar_function::Function;
use crate::types::{list_type, range_bytes, MAX_RESULT_BYTES};

/// Tên collation mà JVM ghi vào `unit`, vị trí là tham số hằng của kernel.
const NAMES: [&str; 3] = ["LCASE", "LCASE_RTRIM", "BINARY_RTRIM"];

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let picked = match NAMES.iter().position(|name| *name == call.unit) {
        Some(0) => kernel::<0>(&call),
        Some(1) => kernel::<1>(&call),
        Some(2) => kernel::<2>(&call),
        _ => None,
    };
    let Some((gates, run)) = picked else {
        return Err(call.unsupported());
    };
    Ok(build(call, gates, false, run))
}

/// Phần tính và số đối số chặn null. Phần tử của mọi ARRAY phải là chuỗi.
fn kernel<const CODE: usize>(call: &Call) -> Option<(usize, Run)> {
    let types = call.arg_types();
    let text = |t: &&DataType| element(t) == Some(&DataType::Binary);
    let result = &call.data_type;
    let string = *result == DataType::Binary;
    let picked: (usize, Run) = match (call.function, types.as_slice()) {
        (Function::CollationArrayContains, [a, v])
            if text(a) && **v == DataType::Binary && *result == DataType::Boolean =>
        {
            (2, contains::<CODE>)
        }
        (Function::CollationArrayPosition, [a, v])
            if text(a) && **v == DataType::Binary && *result == DataType::Int64 =>
        {
            (2, position::<CODE>)
        }
        (Function::CollationArrayMin, [a]) if text(a) && string => (1, min::<CODE>),
        (Function::CollationArrayMax, [a]) if text(a) && string => (1, max::<CODE>),
        (Function::CollationSortArray, [a]) if text(a) && *a == result && call.count != 0 => {
            (1, ascending::<CODE>)
        }
        (Function::CollationSortArray, [a]) if text(a) && *a == result => (1, descending::<CODE>),
        (Function::CollationArrayRemove, [a, v])
            if text(a) && *a == result && **v == DataType::Binary =>
        {
            (2, remove::<CODE>)
        }
        // ARRAY_DISTINCT có một đối số, ARRAY_UNION có hai
        (Function::CollationArrayUnique, [a]) if text(a) && *a == result => (1, unique::<CODE>),
        (Function::CollationArrayUnique, [a, b]) if text(a) && *a == result && a == b => {
            (2, unique::<CODE>)
        }
        (Function::CollationArrayIntersect, [a, b]) if text(a) && *a == result && a == b => {
            (2, intersect::<CODE>)
        }
        (Function::CollationArrayExcept, [a, b]) if text(a) && *a == result && a == b => {
            (2, except::<CODE>)
        }
        (Function::CollationArraysOverlap, [a, b])
            if text(a) && a == b && *result == DataType::Boolean =>
        {
            (2, overlap::<CODE>)
        }
        _ => return None,
    };
    Some(picked)
}

fn named(code: usize) -> Result<Collation> {
    NAMES
        .get(code)
        .and_then(|name| Collation::parse(name))
        .ok_or_else(|| EngineError::internal("collation không nhận"))
}

fn strings(array: &ArrayRef) -> Result<&BinaryArray> {
    array
        .as_binary_opt::<i32>()
        .ok_or_else(|| EngineError::internal("đối số không phải chuỗi"))
}

/// Một đối số ARRAY cùng khoá collation của các phần tử, None là phần tử null.
struct Side<'a> {
    list: Lists<'a>,
    keys: Vec<Option<Cow<'a, [u8]>>>,
    /// Vị trí trong mảng phần tử của khoá đầu tiên.
    base: usize,
}

impl Side<'_> {
    fn key(&self, index: usize) -> Option<&[u8]> {
        self.keys[index - self.base].as_deref()
    }
}

fn side<'a>(input: &'a Input, arg: usize, collation: Collation) -> Result<Side<'a>> {
    let list = input.list(arg)?;
    let values = strings(list.values())?;
    // Các dòng nằm liền nhau, còn hằng thì mọi dòng cùng một khoảng
    let (base, end) = match input.rows {
        0 => (0, 0),
        rows => (list.range(0).start, list.range(rows - 1).end),
    };
    let keys = (base..end)
        .map(|i| values.is_valid(i).then(|| collation.key(values.value(i))))
        .collect();
    Ok(Side { list, keys, base })
}

/// Đối số thứ hai là giá trị cần tìm, trả khoá của nó ở từng dòng.
fn wanted<'a>(input: &'a Input, collation: Collation) -> Result<impl Fn(usize) -> Cow<'a, [u8]>> {
    let operand = &input.args[1];
    let values = strings(&operand.array)?;
    Ok(move |row| collation.key(values.value(operand.at(row))))
}

/// Ba trạng thái: true nếu tìm thấy, null nếu không thấy mà mảng có null, còn lại false.
fn contains<const CODE: usize>(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let collation = named(CODE)?;
    let side = side(input, 0, collation)?;
    let wanted = wanted(input, collation)?;
    let result: BooleanArray = (0..input.rows)
        .map(|row| {
            if !input.valid(row) {
                return None;
            }
            let wanted = wanted(row);
            let mut has_null = false;
            for i in side.list.range(row) {
                match side.key(i) {
                    Some(key) if key == wanted.as_ref() => return Some(true),
                    Some(_) => {}
                    None => has_null = true,
                }
            }
            (!has_null).then_some(false)
        })
        .collect();
    Ok(Arc::new(result))
}

/// Vị trí đầu tiên tính từ 1, 0 nếu không có.
fn position<const CODE: usize>(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let collation = named(CODE)?;
    let side = side(input, 0, collation)?;
    let wanted = wanted(input, collation)?;
    let result = (0..input.rows).map(|row| {
        if !input.valid(row) {
            return 0;
        }
        let wanted = wanted(row);
        let mut range = side.list.range(row);
        let start = range.start;
        range
            .find(|&i| side.key(i) == Some(wanted.as_ref()))
            .map_or(0, |i| (i - start) as i64 + 1)
    });
    Ok(Arc::new(Int64Array::from_iter_values(result)))
}

/// Bỏ qua null. Các giá trị bằng nhau thì giữ giá trị gặp trước, như `reassignIfGreater`.
fn extreme(
    input: &Input,
    collation: Collation,
    greatest: bool,
) -> std::result::Result<ArrayRef, KernelError> {
    let side = side(input, 0, collation)?;
    let values = side.list.values();
    let mut bytes = 0usize;
    let mut picks: Vec<Option<u32>> = Vec::with_capacity(input.rows);
    for row in 0..input.rows {
        let mut best: Option<(&[u8], usize)> = None;
        if input.valid(row) {
            for i in side.list.range(row) {
                let Some(key) = side.key(i) else { continue };
                let better =
                    best.is_none_or(|(old, _)| if greatest { key > old } else { key < old });
                if better {
                    best = Some((key, i));
                }
            }
        }
        let best = best.map(|(_, i)| i);
        if let Some(i) = best {
            bytes = bytes.saturating_add(range_bytes(values.as_ref(), i, 1));
        }
        if bytes > MAX_RESULT_BYTES {
            return Err(EngineError::BatchTooLarge.into());
        }
        // Chỉ số phần tử của ARRAY Arrow luôn vừa i32
        picks.push(best.map(|i| i as u32));
    }
    Ok(take(values.as_ref(), &UInt32Array::from(picks), None)?)
}

fn min<const CODE: usize>(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    extreme(input, named(CODE)?, false)
}

fn max<const CODE: usize>(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    extreme(input, named(CODE)?, true)
}

/// Dựng ARRAY chuỗi kết quả, `pick` thêm phần tử của từng dòng hợp lệ. Nguồn i là đối số i.
fn collect(
    input: &Input,
    sides: &[Side],
    mut pick: impl FnMut(&mut Picker, usize) -> Result<()>,
) -> std::result::Result<ArrayRef, KernelError> {
    let sources = sides.iter().map(|s| Arc::clone(s.list.values())).collect();
    let mut picker = Picker::new(sources, &DataType::Binary);
    for row in 0..input.rows {
        if input.valid(row) {
            pick(&mut picker, row)?;
        }
        picker.end_row(input.valid(row));
    }
    Ok(picker.finish(&list_type(DataType::Binary))?)
}

/// `SortArray`: sắp ổn định, null đứng đầu khi tăng dần và đứng cuối khi giảm dần.
fn sort(
    input: &Input,
    collation: Collation,
    ascending: bool,
) -> std::result::Result<ArrayRef, KernelError> {
    let sides = [side(input, 0, collation)?];
    collect(input, &sides, |picker, row| {
        let side = &sides[0];
        let mut order: Vec<usize> = side.list.range(row).collect();
        if ascending {
            order.sort_by(|&a, &b| side.key(a).cmp(&side.key(b)));
        } else {
            order.sort_by(|&a, &b| side.key(b).cmp(&side.key(a)));
        }
        order.into_iter().try_for_each(|i| picker.push(0, i))
    })
}

fn ascending<const CODE: usize>(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    sort(input, named(CODE)?, true)
}

fn descending<const CODE: usize>(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    sort(input, named(CODE)?, false)
}

/// Bỏ các phần tử bằng giá trị cần xoá, giữ nguyên phần tử null.
fn remove<const CODE: usize>(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let collation = named(CODE)?;
    let sides = [side(input, 0, collation)?];
    let wanted = wanted(input, collation)?;
    collect(input, &sides, |picker, row| {
        let wanted = wanted(row);
        let side = &sides[0];
        side.list
            .range(row)
            .filter(|&i| side.key(i) != Some(wanted.as_ref()))
            .try_for_each(|i| picker.push(0, i))
    })
}

fn sides<'a>(input: &'a Input, collation: Collation) -> Result<Vec<Side<'a>>> {
    (0..input.args.len())
        .map(|arg| side(input, arg, collation))
        .collect()
}

/// Distinct và union: giữ lần đầu của mỗi giá trị qua các đối số, null cũng chỉ giữ một.
fn unique<const CODE: usize>(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let sides = sides(input, named(CODE)?)?;
    collect(input, &sides, |picker, row| {
        let mut seen: HashSet<Option<&[u8]>> = HashSet::new();
        for (source, side) in sides.iter().enumerate() {
            for i in side.list.range(row) {
                if seen.insert(side.key(i)) {
                    picker.push(source, i)?;
                }
            }
        }
        Ok(())
    })
}

/// Thứ tự theo mảng trái. Một mảng rỗng thì kết quả rỗng.
fn intersect<const CODE: usize>(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let sides = sides(input, named(CODE)?)?;
    collect(input, &sides, |picker, row| {
        let (left, right) = (&sides[0], &sides[1]);
        let other: HashSet<Option<&[u8]>> = right.list.range(row).map(|i| right.key(i)).collect();
        let mut taken: HashSet<Option<&[u8]>> = HashSet::new();
        for i in left.list.range(row) {
            let key = left.key(i);
            if other.contains(&key) && taken.insert(key) {
                picker.push(0, i)?;
            }
        }
        Ok(())
    })
}

fn except<const CODE: usize>(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let sides = sides(input, named(CODE)?)?;
    collect(input, &sides, |picker, row| {
        let (left, right) = (&sides[0], &sides[1]);
        // Tập loại trừ gồm mảng phải và các giá trị đã lấy
        let mut excluded: HashSet<Option<&[u8]>> =
            right.list.range(row).map(|i| right.key(i)).collect();
        for i in left.list.range(row) {
            if excluded.insert(left.key(i)) {
                picker.push(0, i)?;
            }
        }
        Ok(())
    })
}

/// Một mảng rỗng thì false. Không có giá trị chung mà có null thì null.
fn overlap<const CODE: usize>(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let sides = sides(input, named(CODE)?)?;
    let (left, right) = (&sides[0], &sides[1]);
    let result: BooleanArray = (0..input.rows)
        .map(|row| {
            if !input.valid(row) {
                return None;
            }
            let (a, b) = (left.list.range(row), right.list.range(row));
            if a.is_empty() || b.is_empty() {
                return Some(false);
            }
            let mut has_null = false;
            let mut seen: HashSet<&[u8]> = HashSet::new();
            for i in a {
                match left.key(i) {
                    Some(key) => {
                        seen.insert(key);
                    }
                    None => has_null = true,
                }
            }
            for i in b {
                match right.key(i) {
                    Some(key) if seen.contains(key) => return Some(true),
                    Some(_) => {}
                    None => has_null = true,
                }
            }
            (!has_null).then_some(false)
        })
        .collect();
    Ok(Arc::new(result))
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::Int64Type;

    use super::super::array::testing::{call, inputs, list};
    use super::*;

    type Row<'a> = Option<&'a [Option<&'a str>]>;

    fn arrays(rows: &[Row]) -> ArrayRef {
        let values: Vec<Option<&[u8]>> = rows
            .iter()
            .flatten()
            .flat_map(|row| row.iter().map(|s| s.map(str::as_bytes)))
            .collect();
        let lengths: Vec<_> = rows.iter().map(|row| row.map(<[_]>::len)).collect();
        list(Arc::new(BinaryArray::from(values)), &lengths)
    }

    fn texts(values: &[Option<&str>]) -> ArrayRef {
        let values: Vec<_> = values.iter().map(|s| s.map(str::as_bytes)).collect();
        Arc::new(BinaryArray::from(values))
    }

    fn run(
        function: Function,
        collation: &str,
        result: DataType,
        args: &[ArrayRef],
        count: i32,
    ) -> ArrayRef {
        let (batch, args) = inputs(args);
        let mut call = call(function, result, args, count, 0);
        call.unit = collation.to_owned();
        compile(call).unwrap().evaluate(&batch).unwrap()
    }

    fn check(function: Function, args: &[ArrayRef], expected: &[Row]) {
        let result = list_type(DataType::Binary);
        let out = run(function, "LCASE", result, args, 1);
        assert_eq!(out.as_ref(), arrays(expected).as_ref(), "{function:?}");
    }

    // ArrayDistinct, ArrayUnion, ArrayIntersect, ArrayExcept: nhánh so bằng ordering.equiv
    #[test]
    fn tap_hop_giu_chuoi_gap_truoc() {
        let left = arrays(&[Some(&[
            Some("b"),
            Some("A"),
            None,
            Some("a"),
            Some("B"),
            None,
        ])]);
        let right = arrays(&[Some(&[Some("a"), Some("C"), Some("c")])]);
        check(
            Function::CollationArrayUnique,
            std::slice::from_ref(&left),
            &[Some(&[Some("b"), Some("A"), None])],
        );
        let args = [left, right];
        check(
            Function::CollationArrayUnique,
            &args,
            &[Some(&[Some("b"), Some("A"), None, Some("C")])],
        );
        check(
            Function::CollationArrayIntersect,
            &args,
            &[Some(&[Some("A")])],
        );
        check(
            Function::CollationArrayExcept,
            &args,
            &[Some(&[Some("b"), None])],
        );
    }

    // SortArray, ArrayRemove trên collationKey: phần tử bằng nhau giữ thứ tự gốc
    #[test]
    fn sap_va_xoa() {
        let rows = arrays(&[Some(&[Some("b"), None, Some("B"), Some("a")]), None]);
        check(
            Function::CollationSortArray,
            std::slice::from_ref(&rows),
            &[Some(&[None, Some("a"), Some("b"), Some("B")]), None],
        );
        let result = list_type(DataType::Binary);
        let args = std::slice::from_ref(&rows);
        let out = run(Function::CollationSortArray, "LCASE", result, args, 0);
        let expected = arrays(&[Some(&[Some("b"), Some("B"), Some("a"), None]), None]);
        assert_eq!(out.as_ref(), expected.as_ref());
        check(
            Function::CollationArrayRemove,
            &[rows, texts(&[Some("B"), Some("a")])],
            &[Some(&[None, Some("a")]), None],
        );
    }

    // ArrayContains, ArrayPosition, ArraysOverlap
    #[test]
    fn tim_va_giao_nhau() {
        let rows = arrays(&[
            Some(&[Some("x"), Some("Ab ")]),
            Some(&[Some("x"), None]),
            Some(&[]),
        ]);
        let args = [rows.clone(), texts(&[Some("aB"), Some("y"), Some("y")])];
        let found = run(
            Function::CollationArrayContains,
            "LCASE_RTRIM",
            DataType::Boolean,
            &args,
            0,
        );
        let expected = BooleanArray::from(vec![Some(true), None, Some(false)]);
        assert_eq!(found.as_boolean(), &expected);
        let at = run(
            Function::CollationArrayPosition,
            "LCASE_RTRIM",
            DataType::Int64,
            &args,
            0,
        );
        let expected = Int64Array::from(vec![2, 0, 0]);
        assert_eq!(at.as_primitive::<Int64Type>(), &expected);

        let other = arrays(&[Some(&[Some("X")]), Some(&[Some("z")]), Some(&[None])]);
        let out = run(
            Function::CollationArraysOverlap,
            "LCASE",
            DataType::Boolean,
            &[rows, other],
            0,
        );
        let expected = BooleanArray::from(vec![Some(true), None, Some(false)]);
        assert_eq!(out.as_boolean(), &expected);
    }

    // ArrayMin, ArrayMax: chỉ thay khi nhỏ hơn hoặc lớn hơn hẳn
    #[test]
    fn min_max_giu_chuoi_gap_truoc() {
        let rows = arrays(&[Some(&[None, Some("B"), Some("a"), Some("A"), Some("b")])]);
        let args = std::slice::from_ref(&rows);
        let low = run(
            Function::CollationArrayMin,
            "LCASE",
            DataType::Binary,
            args,
            0,
        );
        assert_eq!(low.as_ref(), texts(&[Some("a")]).as_ref());
        let high = run(
            Function::CollationArrayMax,
            "LCASE",
            DataType::Binary,
            args,
            0,
        );
        assert_eq!(high.as_ref(), texts(&[Some("B")]).as_ref());
    }
}
