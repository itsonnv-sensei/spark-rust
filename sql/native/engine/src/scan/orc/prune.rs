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

//! Bỏ qua stripe và row group nhờ thống kê. Không chắc chắn thì giữ lại.

use std::cmp::Ordering;

use super::proto::ColumnStatistics;
use super::OrcKind;
use crate::proto::column_predicate::Op;
use crate::proto::literal::Value;

/// Ngày 1582-10-15, từ đây hai loại lịch trùng nhau.
pub(crate) const CUTOVER_DAY: i64 = -141_427;
/// Các ngày 1582-10-05 tới 1582-10-14 không có trong lịch lai.
const GAP_FIRST_DAY: i64 = -141_437;
/// Ngày 0001-01-01.
const FIRST_DAY: i64 = -719_162;

/// Ngày trong khoảng [min, max] đọc ra giống Spark mà không phải đổi lịch.
pub(crate) fn safe_dates(min: i64, max: i64, proleptic: bool) -> bool {
    if proleptic {
        min >= FIRST_DAY && !(min < CUTOVER_DAY && max >= GAP_FIRST_DAY)
    } else {
        min >= CUTOVER_DAY
    }
}

/// So một cột ORC với hằng số. Các điều kiện của một lần đọc nối với nhau bằng AND.
#[derive(Debug, Clone)]
pub(crate) struct Condition {
    /// Số thứ tự cột ORC.
    pub column: u32,
    pub kind: OrcKind,
    pub op: Op,
    pub values: Vec<Value>,
}

impl Condition {
    /// false chỉ khi chắc chắn không dòng nào có thống kê này thoả điều kiện.
    pub(crate) fn may_match(&self, proleptic: bool, statistics: Option<&ColumnStatistics>) -> bool {
        let Some(statistics) = statistics else {
            return true;
        };
        if self.op == Op::Unspecified {
            return true;
        }
        // Không có giá trị khác null thì không điều kiện nào đúng
        if statistics.number_of_values == Some(0) {
            return false;
        }
        if self.op == Op::IsNotNull {
            return true;
        }
        match self.kind {
            OrcKind::Byte | OrcKind::Short | OrcKind::Int | OrcKind::Long => {
                let range = statistics
                    .int_statistics
                    .as_ref()
                    .and_then(|s| s.minimum.zip(s.maximum));
                self.within(range, integral)
            }
            OrcKind::Date => {
                let range = statistics
                    .date_statistics
                    .as_ref()
                    .and_then(|s| s.minimum.zip(s.maximum))
                    .map(|(min, max)| (i64::from(min), i64::from(max)))
                    .filter(|&(min, max)| safe_dates(min, max, proleptic));
                self.within(range, integral)
            }
            OrcKind::String => {
                // Chỉ dùng min và max đầy đủ, không dùng cận đã bị cắt ngắn
                let range = statistics
                    .string_statistics
                    .as_ref()
                    .and_then(|s| s.minimum.as_deref().zip(s.maximum.as_deref()));
                match range {
                    Some((min, max)) => self.text_may_match(min, max),
                    None => true,
                }
            }
            OrcKind::Float | OrcKind::Double => {
                let range = statistics
                    .double_statistics
                    .as_ref()
                    .filter(|s| s.sum.is_some_and(f64::is_finite))
                    .and_then(|s| s.minimum.zip(s.maximum))
                    .filter(|(min, max)| !min.is_nan() && !max.is_nan());
                let values: Option<Vec<f64>> = self.values.iter().map(plain_number).collect();
                match (range, values) {
                    (Some((min, max)), Some(values)) => {
                        let order = |a: f64, b: f64| a.total_cmp(&b);
                        range_may_match(self.op, min, max, &values)
                            && java_may_match(self.op, min, max, &values, order)
                    }
                    _ => true,
                }
            }
            _ => true,
        }
    }

    /// Bỏ khi so theo byte hoặc theo thứ tự UTF-16 của ORC Java thấy không dòng nào khớp.
    fn text_may_match(&self, min: &[u8], max: &[u8]) -> bool {
        let (Ok(low), Ok(high)) = (std::str::from_utf8(min), std::str::from_utf8(max)) else {
            return true;
        };
        let texts: Option<Vec<&str>> = self
            .values
            .iter()
            .map(|value| match value {
                Value::Bytes(bytes) => std::str::from_utf8(bytes).ok(),
                _ => None,
            })
            .collect();
        let Some(texts) = texts else {
            return true;
        };
        // Thống kê có ký tự thay thế là đã mất byte gốc nên không so theo byte được
        let lossy = low.contains('\u{FFFD}') || high.contains('\u{FFFD}');
        let bytes: Vec<&[u8]> = texts.iter().map(|text| text.as_bytes()).collect();
        let order = |a: &str, b: &str| a.encode_utf16().cmp(b.encode_utf16());
        (lossy || range_may_match(self.op, min, max, &bytes))
            && java_may_match(self.op, low, high, &texts, order)
    }

    /// Hằng số khác kiểu với cột thì coi như có thể khớp.
    fn within<'a, T: PartialOrd + Copy>(
        &'a self,
        range: Option<(T, T)>,
        constant: impl Fn(&'a Value) -> Option<T>,
    ) -> bool {
        let values: Option<Vec<T>> = self.values.iter().map(constant).collect();
        match (range, values) {
            (Some((min, max)), Some(values)) => range_may_match(self.op, min, max, &values),
            _ => true,
        }
    }
}

/// `compareToRange` của ORC Java: xét min trước rồi mới tới max theo `compareTo`.
fn java_may_match<T: Copy>(
    op: Op,
    min: T,
    max: T,
    values: &[T],
    compare: impl Fn(T, T) -> Ordering,
) -> bool {
    values.is_empty()
        || values.iter().any(|&value| {
            let low = compare(value, min);
            let high = compare(value, max);
            match op {
                Op::Equal | Op::In => low.is_eq() || (low.is_gt() && !high.is_gt()),
                Op::LessThan => low.is_gt(),
                Op::LessThanOrEqual => low.is_ge(),
                // Phủ định của nhỏ hơn hoặc bằng, bỏ khi hằng số bằng hoặc vượt max
                Op::GreaterThan => !low.is_gt() || high.is_lt(),
                // Phủ định của nhỏ hơn, bỏ khi hằng số vượt max
                Op::GreaterThanOrEqual => !low.is_gt() || !high.is_gt(),
                Op::IsNotNull | Op::Unspecified => true,
            }
        })
}

/// Hằng số thực so được như ORC, không nhận NaN và -0.0.
fn plain_number(value: &Value) -> Option<f64> {
    let number = match value {
        Value::Double(number) => *number,
        Value::Float(number) => f64::from(*number),
        _ => return None,
    };
    let negative_zero = number == 0.0 && number.is_sign_negative();
    (!number.is_nan() && !negative_zero).then_some(number)
}

fn integral(value: &Value) -> Option<i64> {
    match value {
        Value::Integral(number) => Some(*number),
        _ => None,
    }
}

/// Đoạn [min, max] có thể chứa giá trị thoả phép so sánh hay không.
fn range_may_match<T: PartialOrd + Copy>(op: Op, min: T, max: T, values: &[T]) -> bool {
    let Some(&first) = values.first() else {
        return true;
    };
    if min > max {
        return true;
    }
    match op {
        Op::Equal | Op::In => values.iter().any(|value| (min..=max).contains(value)),
        Op::LessThan => min < first,
        Op::LessThanOrEqual => min <= first,
        Op::GreaterThan => max > first,
        Op::GreaterThanOrEqual => max >= first,
        Op::IsNotNull | Op::Unspecified => true,
    }
}

#[cfg(test)]
mod tests {
    use super::super::proto::{
        DateStatistics, DoubleStatistics, IntegerStatistics, StringStatistics,
    };
    use super::*;

    fn condition(kind: OrcKind, op: Op, values: Vec<Value>) -> Condition {
        Condition {
            column: 1,
            kind,
            op,
            values,
        }
    }

    fn statistics() -> ColumnStatistics {
        ColumnStatistics {
            number_of_values: Some(3),
            ..Default::default()
        }
    }

    #[test]
    fn so_nguyen_theo_min_max() {
        let stats = ColumnStatistics {
            int_statistics: Some(IntegerStatistics {
                minimum: Some(10),
                maximum: Some(20),
                sum: None,
            }),
            ..statistics()
        };
        let check = |op, values: &[i64]| {
            let values = values.iter().map(|&v| Value::Integral(v)).collect();
            condition(OrcKind::Long, op, values).may_match(true, Some(&stats))
        };
        assert!(check(Op::Equal, &[10]) && check(Op::Equal, &[20]));
        assert!(!check(Op::Equal, &[9]) && !check(Op::Equal, &[21]));
        assert!(!check(Op::LessThan, &[10]) && check(Op::LessThanOrEqual, &[10]));
        assert!(!check(Op::GreaterThan, &[20]) && check(Op::GreaterThanOrEqual, &[20]));
        assert!(check(Op::In, &[1, 15]) && !check(Op::In, &[1, 25]));
        assert!(check(Op::IsNotNull, &[]) && check(Op::Unspecified, &[99]));
        // Hằng số khác kiểu và file không có thống kê thì giữ
        let text = vec![Value::Bytes(b"a".to_vec())];
        assert!(condition(OrcKind::Long, Op::Equal, text).may_match(true, Some(&stats)));
        let wanted = condition(OrcKind::Long, Op::Equal, vec![Value::Integral(99)]);
        assert!(wanted.may_match(true, None));
        let empty = ColumnStatistics {
            number_of_values: Some(0),
            ..Default::default()
        };
        assert!(!condition(OrcKind::Long, Op::IsNotNull, vec![]).may_match(true, Some(&empty)));
    }

    // Cận bị cắt ngắn ghi ở lower_bound và upper_bound, như `StringColumnStatistics` của ORC.
    #[test]
    fn chuoi_chi_dung_can_day_du() {
        let stats = |minimum: Option<&str>, maximum: Option<&str>| ColumnStatistics {
            string_statistics: Some(StringStatistics {
                minimum: minimum.map(|v| v.as_bytes().to_vec()),
                maximum: maximum.map(|v| v.as_bytes().to_vec()),
                ..Default::default()
            }),
            ..statistics()
        };
        let check = |value: &str, stats: &ColumnStatistics| {
            let values = vec![Value::Bytes(value.as_bytes().to_vec())];
            condition(OrcKind::String, Op::Equal, values).may_match(true, Some(stats))
        };
        let both = stats(Some("b"), Some("d"));
        assert!(check("c", &both) && !check("e", &both) && !check("a", &both));
        assert!(check("z", &stats(Some("b"), None)));
    }

    // NaN làm tổng thành NaN, khi đó bộ lọc ORC không đáng tin.
    #[test]
    fn so_thuc_co_nan_thi_giu() {
        let stats = |sum| ColumnStatistics {
            double_statistics: Some(DoubleStatistics {
                minimum: Some(0.0),
                maximum: Some(3.0),
                sum: Some(sum),
            }),
            ..statistics()
        };
        let check = |op, value, sum| {
            let values = vec![Value::Double(value)];
            condition(OrcKind::Double, op, values).may_match(true, Some(&stats(sum)))
        };
        assert!(!check(Op::GreaterThan, 5.0, 4.0));
        assert!(check(Op::GreaterThan, 5.0, f64::NAN));
        assert!(check(Op::LessThan, f64::NAN, 4.0));
        assert!(check(Op::Equal, -0.0, 4.0));
    }

    /// Mốc 1582-10-15 theo `RebaseDateTime`.
    #[test]
    fn ngay_co_can_spark() {
        assert!(safe_dates(CUTOVER_DAY, 0, false));
        assert!(!safe_dates(CUTOVER_DAY - 1, 0, false));
        assert!(safe_dates(FIRST_DAY, GAP_FIRST_DAY - 1, true));
        assert!(!safe_dates(GAP_FIRST_DAY, CUTOVER_DAY, true));

        let stats = ColumnStatistics {
            date_statistics: Some(DateStatistics {
                minimum: Some(-200_000),
                maximum: Some(-199_000),
            }),
            ..statistics()
        };
        let wanted = condition(OrcKind::Date, Op::Equal, vec![Value::Integral(0)]);
        // File lịch lai có ngày cổ thì không so được với hằng số lịch mới
        assert!(wanted.may_match(false, Some(&stats)));
        assert!(!wanted.may_match(true, Some(&stats)));
    }
}
