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

//! Engine thực thi SQL của Spark viết bằng Rust, chạy trên Arrow và DataFusion.
//! Bỏ qua row group nhờ thống kê theo mục 10.3 của `HO_TRO.md`. Không chắc chắn thì giữ lại.

use arrow::datatypes::DataType;
use parquet::basic::{ColumnOrder, SortOrder};
use parquet::file::statistics::Statistics;

use crate::proto::column_predicate::Op;
use crate::proto::literal::Value;
use crate::proto::ColumnPredicate;

/// Trả về false chỉ khi chắc chắn không dòng nào của row group thoả điều kiện.
pub(super) fn may_match(
    predicate: &ColumnPredicate,
    data_type: &DataType,
    statistics: Option<&Statistics>,
    order: Option<ColumnOrder>,
    rows: u64,
) -> bool {
    let (domain, expected) = match data_type {
        DataType::Int8 => (Some((i8::MIN.into(), i8::MAX.into())), SortOrder::SIGNED),
        DataType::Int16 => (Some((i16::MIN.into(), i16::MAX.into())), SortOrder::SIGNED),
        DataType::Int32 | DataType::Date32 => {
            (Some((i32::MIN.into(), i32::MAX.into())), SortOrder::SIGNED)
        }
        DataType::Int64 => (Some((i64::MIN, i64::MAX)), SortOrder::SIGNED),
        DataType::Binary => (None, SortOrder::UNSIGNED),
        _ => return true,
    };
    let (Some(statistics), Ok(op)) = (statistics, Op::try_from(predicate.op)) else {
        return true;
    };
    if op == Op::Unspecified {
        return true;
    }
    // Mọi giá trị null thì không điều kiện nào đúng.
    if rows > 0 && statistics.null_count_opt() == Some(rows) {
        return false;
    }
    if op == Op::IsNotNull
        || statistics.is_min_max_deprecated()
        || order != Some(ColumnOrder::TYPE_DEFINED_ORDER(expected))
    {
        return true;
    }
    match domain {
        Some(domain) => integral_may_match(op, &predicate.values, statistics, domain),
        None => bytes_may_match(op, &predicate.values, statistics),
    }
}

fn integral_may_match(
    op: Op,
    values: &[crate::proto::Literal],
    statistics: &Statistics,
    (lowest, highest): (i64, i64),
) -> bool {
    let (min, max) = match statistics {
        Statistics::Int32(s) => (
            s.min_opt().map(|&v| i64::from(v)),
            s.max_opt().map(|&v| i64::from(v)),
        ),
        Statistics::Int64(s) => (s.min_opt().copied(), s.max_opt().copied()),
        _ => return true,
    };
    let values: Option<Vec<i64>> = values
        .iter()
        .map(|literal| match literal.value {
            Some(Value::Integral(v)) => Some(v),
            _ => None,
        })
        .collect();
    match (min, max, values) {
        // Giá trị ngoài miền của kiểu cột bị cắt bit khi đọc nên min, max không còn đúng.
        (Some(min), Some(max), Some(values)) if min >= lowest && max <= highest => {
            range_may_match(op, min, max, &values)
        }
        _ => true,
    }
}

fn bytes_may_match(op: Op, values: &[crate::proto::Literal], statistics: &Statistics) -> bool {
    // Giá trị bị cắt ngắn vẫn là cận hợp lệ: min chỉ nhỏ đi, max chỉ lớn lên.
    if !matches!(statistics, Statistics::ByteArray(_)) {
        return true;
    }
    let values: Option<Vec<&[u8]>> = values
        .iter()
        .map(|literal| match &literal.value {
            Some(Value::Bytes(v)) => Some(v.as_slice()),
            _ => None,
        })
        .collect();
    match (
        statistics.min_bytes_opt(),
        statistics.max_bytes_opt(),
        values,
    ) {
        (Some(min), Some(max), Some(values)) => range_may_match(op, min, max, &values),
        _ => true,
    }
}

/// Đoạn [min, max] có thể chứa giá trị thoả phép so sánh hay không.
fn range_may_match<T: Ord + Copy>(op: Op, min: T, max: T, values: &[T]) -> bool {
    let Some(&first) = values.first() else {
        return true;
    };
    if min > max {
        return true;
    }
    match op {
        Op::Equal | Op::In => values.iter().any(|v| (min..=max).contains(v)),
        Op::LessThan => min < first,
        Op::LessThanOrEqual => min <= first,
        Op::GreaterThan => max > first,
        Op::GreaterThanOrEqual => max >= first,
        Op::IsNotNull | Op::Unspecified => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn so_sanh_voi_doan_min_max() {
        let check = |op, value| range_may_match(op, 10, 20, &[value]);
        assert!(check(Op::Equal, 10) && check(Op::Equal, 20));
        assert!(!check(Op::Equal, 9) && !check(Op::Equal, 21));
        assert!(!check(Op::LessThan, 10) && check(Op::LessThanOrEqual, 10));
        assert!(!check(Op::GreaterThan, 20) && check(Op::GreaterThanOrEqual, 20));
        assert!(range_may_match(Op::In, 10, 20, &[1, 15]));
        assert!(!range_may_match(Op::In, 10, 20, &[1, 25]));
        assert!(range_may_match::<i64>(Op::In, 10, 20, &[]));
    }

    #[test]
    fn thong_ke_khong_dang_tin_thi_giu() {
        let predicate = ColumnPredicate {
            column: 0,
            op: Op::Equal.into(),
            values: vec![crate::proto::Literal {
                value: Some(Value::Integral(100)),
            }],
        };
        let signed = Some(ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED));
        let check = |statistics: &Statistics, order| {
            may_match(&predicate, &DataType::Int32, Some(statistics), order, 5)
        };
        let good = Statistics::int32(Some(1), Some(2), None, Some(0), false);
        assert!(!check(&good, signed));
        assert!(check(&good, None));
        assert!(check(&good, Some(ColumnOrder::UNDEFINED)));
        let deprecated = Statistics::int32(Some(1), Some(2), None, Some(0), true);
        assert!(check(&deprecated, signed));
        let all_null = Statistics::int32(None, None, None, Some(5), false);
        assert!(!check(&all_null, None));
        let unknown = Statistics::int32(None, None, None, None, false);
        assert!(check(&unknown, signed));
    }
}
