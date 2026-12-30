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

//! `WITHIN GROUP (ORDER BY ...)` khi vùng đệm giữ STRUCT gồm giá trị rồi tới các khoá sắp.

use std::cmp::Ordering;

use arrow::datatypes::DataType;

use super::percentile::{order, scalar, Scalar};
use super::unsafe_format::read_row;
use crate::error::{EngineError, Result};

fn corrupt() -> EngineError {
    EngineError::internal("phần tử kèm khoá sắp không đúng định dạng")
}

/// Kiểu của giá trị được trả ra. Không có khoá sắp thì phần tử chính là giá trị.
pub(super) fn element_type(value_type: &DataType, keys: usize) -> Result<DataType> {
    if keys == 0 {
        return Ok(value_type.clone());
    }
    match value_type {
        DataType::Struct(fields) if fields.len() == keys + 1 => Ok(fields[0].data_type().clone()),
        _ => Err(corrupt()),
    }
}

/// So một khoá như `InterpretedOrdering`: null theo nulls_first, giảm dần chỉ đảo giá trị.
fn compare_key(
    left: &Option<Scalar>,
    right: &Option<Scalar>,
    (descending, nulls_first): (bool, bool),
) -> Ordering {
    let null_side = if nulls_first {
        Ordering::Less
    } else {
        Ordering::Greater
    };
    match (left, right) {
        (Some(a), Some(b)) if descending => order(b, a),
        (Some(a), Some(b)) => order(a, b),
        (None, None) => Ordering::Equal,
        (None, Some(_)) => null_side,
        (Some(_), None) => null_side.reverse(),
    }
}

/// Sắp ổn định theo các khoá rồi thay mỗi phần tử bằng nội dung trường giá trị.
/// `keys` là (giảm dần, null đứng đầu) của từng khoá.
pub(super) fn sort_values(
    items: &mut [Option<&[u8]>],
    value_type: &DataType,
    keys: &[(bool, bool)],
) -> Result<()> {
    let DataType::Struct(fields) = value_type else {
        return Err(corrupt());
    };
    let types: Vec<&DataType> = fields.iter().map(|f| f.data_type()).collect();
    if types.len() != keys.len() + 1 {
        return Err(corrupt());
    }
    let mut rows = Vec::with_capacity(items.len());
    for item in items.iter() {
        let row = read_row(item.ok_or_else(corrupt)?, &types)?;
        let sort = row[1..]
            .iter()
            .zip(&types[1..])
            .map(|(value, data_type)| value.map(|b| scalar(data_type, b)).transpose())
            .collect::<Result<Vec<_>>>()?;
        rows.push((sort, row[0]));
    }
    // sort_by ổn định nên khoá bằng nhau giữ thứ tự đến như java.util.Arrays.sort
    rows.sort_by(|a, b| {
        a.0.iter()
            .zip(&b.0)
            .zip(keys)
            .map(|((left, right), &key)| compare_key(left, right, key))
            .find(|found| found.is_ne())
            .unwrap_or(Ordering::Equal)
    });
    for (slot, (_, value)) in items.iter_mut().zip(rows) {
        *slot = value;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::unsafe_format::write_row;
    use super::*;
    use crate::types::struct_type;

    fn row(name: Option<&[u8]>, key: Option<i32>) -> Vec<u8> {
        let key = key.map(i32::to_le_bytes);
        let mut out = Vec::new();
        let items = [name, key.as_ref().map(|k| &k[..])];
        write_row(
            &[&DataType::Binary, &DataType::Int32],
            items.into_iter(),
            &mut out,
        )
        .unwrap();
        out
    }

    fn sorted(rows: &[Vec<u8>], key: (bool, bool)) -> Vec<Option<Vec<u8>>> {
        let data_type = struct_type(vec![DataType::Binary, DataType::Int32]);
        let mut items: Vec<_> = rows.iter().map(|r| Some(r.as_slice())).collect();
        sort_values(&mut items, &data_type, &[key]).unwrap();
        items.into_iter().map(|v| v.map(<[u8]>::to_vec)).collect()
    }

    fn names(values: &[&str]) -> Vec<Option<Vec<u8>>> {
        values.iter().map(|v| Some(v.as_bytes().to_vec())).collect()
    }

    // Ví dụ trong ExpressionDescription của CollectList trong collect.scala
    #[test]
    fn sap_theo_khoa_khac_gia_tri() {
        let rows = [
            row(Some(b"b"), Some(2)),
            row(Some(b"c"), Some(3)),
            row(Some(b"a"), Some(1)),
        ];
        assert_eq!(sorted(&rows, (false, true)), names(&["a", "b", "c"]));
        assert_eq!(sorted(&rows, (true, false)), names(&["c", "b", "a"]));
    }

    // InterpretedOrdering: null theo nulls_first, khoá bằng nhau giữ thứ tự đến
    #[test]
    fn null_va_khoa_bang_nhau() {
        let rows = [
            row(Some(b"x"), Some(1)),
            row(None, None),
            row(Some(b"y"), Some(1)),
        ];
        let x = Some(b"x".to_vec());
        let y = Some(b"y".to_vec());
        assert_eq!(
            sorted(&rows, (false, true)),
            vec![None, x.clone(), y.clone()]
        );
        assert_eq!(sorted(&rows, (true, false)), vec![x, y, None]);
    }
}
