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

//! Phép tập hợp trên ARRAY: NaN bằng NaN, -0.0 bằng 0.0, giữ thứ tự xuất hiện đầu tiên.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray};
use arrow::datatypes::DataType;

use super::array::{build, element, Input, Keys, Lists, Picker, Run};
use super::{Call, ExprRef, KernelError};
use crate::error::Result;
use crate::expr::keys::{normalize_floats, KeyEncoder};
use crate::proto::scalar_function::Function;
use crate::types::list_type;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let types: Vec<&DataType> = call.arg_types();
    let same = |t: &&DataType| *t == &call.data_type && element(t).is_some();
    let run: Run = match (call.function, types.as_slice()) {
        (Function::ArrayDistinct, [a]) if same(a) => unique,
        (Function::ArrayUnion, [a, b]) if same(a) && same(b) => unique,
        (Function::ArrayIntersect, [a, b]) if same(a) && same(b) => intersect,
        (Function::ArrayExcept, [a, b]) if same(a) && same(b) => except,
        (Function::ArraysOverlap, [a, b])
            if a == b && element(a).is_some() && call.data_type == DataType::Boolean =>
        {
            overlap
        }
        _ => return Err(call.unsupported()),
    };
    let gates = types.len();
    Ok(build(call, gates, false, run))
}

/// Phần tử đã chuẩn hoá của một đối số, cùng khoá so sánh của chúng.
struct Side<'a> {
    list: Lists<'a>,
    values: ArrayRef,
    keys: Keys,
}

fn sides<'a>(input: &'a Input) -> Result<Vec<Side<'a>>> {
    let encoder = KeyEncoder::new(input.list(0)?.values().data_type())?;
    (0..input.args.len())
        .map(|arg| {
            let list = input.list(arg)?;
            let values = normalize_floats(list.values())?;
            let keys = list.keys(&encoder, &values)?;
            Ok(Side { list, values, keys })
        })
        .collect()
}

/// Dựng mảng kết quả, `pick` thêm phần tử của từng dòng hợp lệ. Nguồn i là đối số i.
fn collect(
    input: &Input,
    sides: &[Side],
    pick: impl Fn(&mut Picker, usize) -> Result<()>,
) -> std::result::Result<ArrayRef, KernelError> {
    let element = sides[0].values.data_type();
    let sources = sides.iter().map(|s| Arc::clone(&s.values)).collect();
    let mut picker = Picker::new(sources, element);
    for row in 0..input.rows {
        if input.valid(row) {
            pick(&mut picker, row)?;
        }
        picker.end_row(input.valid(row));
    }
    Ok(picker.finish(&list_type(element.clone()))?)
}

/// Distinct và union: giữ lần đầu của mỗi giá trị qua các đối số, null cũng chỉ giữ một.
fn unique(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let sides = sides(input)?;
    collect(input, &sides, |picker, row| {
        let mut seen: HashSet<&[u8]> = HashSet::new();
        for (source, side) in sides.iter().enumerate() {
            for i in side.list.range(row) {
                if seen.insert(side.keys.of(i)) {
                    picker.push(source, i)?;
                }
            }
        }
        Ok(())
    })
}

fn keys_of<'a>(side: &'a Side, row: usize) -> HashSet<&'a [u8]> {
    side.list.range(row).map(|i| side.keys.of(i)).collect()
}

/// Thứ tự theo mảng trái.
fn intersect(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let sides = sides(input)?;
    collect(input, &sides, |picker, row| {
        let (left, right) = (&sides[0], keys_of(&sides[1], row));
        let mut taken: HashSet<&[u8]> = HashSet::new();
        for i in left.list.range(row) {
            let key = left.keys.of(i);
            if right.contains(key) && taken.insert(key) {
                picker.push(0, i)?;
            }
        }
        Ok(())
    })
}

fn except(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let sides = sides(input)?;
    collect(input, &sides, |picker, row| {
        // Tập loại trừ gồm mảng phải và các giá trị đã lấy.
        let mut excluded = keys_of(&sides[1], row);
        let left = &sides[0];
        for i in left.list.range(row) {
            if excluded.insert(left.keys.of(i)) {
                picker.push(0, i)?;
            }
        }
        Ok(())
    })
}

/// Một mảng rỗng thì false. Không có giá trị chung mà có null thì null.
fn overlap(input: &Input) -> std::result::Result<ArrayRef, KernelError> {
    let sides = sides(input)?;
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
                if left.values.is_null(i) {
                    has_null = true;
                } else {
                    seen.insert(left.keys.of(i));
                }
            }
            for i in b {
                if right.values.is_null(i) {
                    has_null = true;
                } else if seen.contains(right.keys.of(i)) {
                    return Some(true);
                }
            }
            (!has_null).then_some(false)
        })
        .collect();
    Ok(Arc::new(result))
}

#[cfg(test)]
mod tests {
    use arrow::array::AsArray;

    use super::super::array::testing::*;
    use super::*;

    const NAN: f64 = f64::NAN;

    fn pair() -> [ArrayRef; 2] {
        let left = ints(&[
            Some(&[Some(9)]),
            Some(&[Some(3), None, Some(1), Some(3), None]),
            Some(&[]),
            None,
            Some(&[Some(2), None]),
        ]);
        let right = ints(&[
            Some(&[Some(9)]),
            Some(&[Some(1), Some(4), Some(4)]),
            Some(&[None]),
            Some(&[]),
            Some(&[Some(5)]),
        ]);
        [left.slice(1, 4), right.slice(1, 4)]
    }

    fn check(function: Function, args: &[ArrayRef], expected: ArrayRef) {
        let out = run(function, list_type(DataType::Int32), args, 0, 0).unwrap();
        assert_eq!(out.as_ref(), expected.as_ref(), "{function:?}");
    }

    #[test]
    fn distinct_union_intersect_except() {
        let [left, right] = pair();
        check(
            Function::ArrayDistinct,
            std::slice::from_ref(&left),
            ints(&[
                Some(&[Some(3), None, Some(1)]),
                Some(&[]),
                None,
                Some(&[Some(2), None]),
            ]),
        );
        let args = [left, right];
        check(
            Function::ArrayUnion,
            &args,
            ints(&[
                Some(&[Some(3), None, Some(1), Some(4)]),
                Some(&[None]),
                None,
                Some(&[Some(2), None, Some(5)]),
            ]),
        );
        check(
            Function::ArrayIntersect,
            &args,
            ints(&[Some(&[Some(1)]), Some(&[]), None, Some(&[])]),
        );
        check(
            Function::ArrayExcept,
            &args,
            ints(&[
                Some(&[Some(3), None]),
                Some(&[]),
                None,
                Some(&[Some(2), None]),
            ]),
        );
    }

    #[test]
    fn so_thuc_duoc_chuan_hoa_trong_ket_qua() {
        let rows = doubles(&[Some(&[Some(-0.0), Some(0.0), Some(-NAN), Some(NAN)])]);
        let data_type = list_type(DataType::Float64);
        let out = run(Function::ArrayDistinct, data_type, &[rows], 0, 0).unwrap();
        let canonical = 0x7ff8_0000_0000_0000u64;
        assert_eq!(bits(&out, 0), [0.0f64.to_bits(), canonical]);
    }

    #[test]
    fn mang_long_nhau_so_theo_gia_tri() {
        let inner = doubles(&[Some(&[Some(-0.0)]), Some(&[Some(0.0)]), None]);
        let outer = list(inner, &[Some(3)]);
        let data_type = outer.data_type().clone();
        let out = run(Function::ArrayDistinct, data_type, &[outer], 0, 0).unwrap();
        let values = out.as_list::<i32>().value(0);
        assert_eq!(values.len(), 2);
        assert!(values.is_null(1));
    }

    #[test]
    fn arrays_overlap_ba_trang_thai() {
        let [left, right] = pair();
        let args = [left, right];
        let out = run(Function::ArraysOverlap, DataType::Boolean, &args, 0, 0).unwrap();
        let expected = BooleanArray::from(vec![Some(true), Some(false), None, None]);
        assert_eq!(out.as_boolean(), &expected);

        let args = [
            doubles(&[Some(&[Some(-0.0)]), Some(&[Some(NAN)])]),
            doubles(&[Some(&[Some(0.0)]), Some(&[Some(-NAN)])]),
        ];
        let out = run(Function::ArraysOverlap, DataType::Boolean, &args, 0, 0).unwrap();
        assert_eq!(out.as_boolean(), &BooleanArray::from(vec![true, true]));
    }
}
