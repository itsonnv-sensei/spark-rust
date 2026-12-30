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

//! Thống kê cột theo đúng cách `ColumnStatisticsImpl` của ORC gộp và ghi.

use crate::scan::orc::proto as orc;

/// Chuỗi dài hơn mức này chỉ ghi cận, như MAX_BYTES_RECORDED của ORC.
const MAX_STRING: usize = 1024;
/// Giá trị tuyệt đối của DECIMAL phải nhỏ hơn 10^38.
const DECIMAL_BOUND: u128 = 10_u128.pow(38);

type Range<T> = Option<(T, T)>;

#[derive(Debug, Clone)]
pub(super) enum Detail {
    /// STRUCT không có thống kê riêng.
    Plain,
    Boolean {
        trues: u64,
    },
    Integer {
        range: Range<i64>,
        sum: Option<i64>,
    },
    Double {
        range: Range<f64>,
        sum: f64,
    },
    Text {
        range: Range<Vec<u8>>,
        sum: i64,
    },
    Binary {
        sum: i64,
    },
    Decimal {
        range: Range<i128>,
        sum: Option<i128>,
        scale: u32,
    },
    Date {
        range: Range<i32>,
    },
    /// Cận là micro giây của giờ địa phương tính như UTC.
    Timestamp {
        range: Range<i64>,
    },
    /// Số phần tử của ARRAY và MAP.
    Collection {
        range: Range<u64>,
        total: u64,
    },
}

#[derive(Debug, Clone)]
pub(super) struct Stats {
    pub count: u64,
    pub has_null: bool,
    pub detail: Detail,
}

/// Mở rộng khoảng. So sánh với NaN luôn sai nên giữ đúng thứ tự cập nhật của ORC.
fn widen<T: PartialOrd + Copy>(range: &mut Range<T>, low: T, high: T) {
    match range {
        None => *range = Some((low, high)),
        Some((min, max)) => {
            if low < *min {
                *min = low;
            }
            if high > *max {
                *max = high;
            }
        }
    }
}

fn widen_bytes(range: &mut Range<Vec<u8>>, low: &[u8], high: &[u8]) {
    match range {
        None => *range = Some((low.to_vec(), high.to_vec())),
        Some((min, max)) => {
            if low < min.as_slice() {
                *min = low.to_vec();
            }
            if high > max.as_slice() {
                *max = high.to_vec();
            }
        }
    }
}

fn decimal_add(sum: Option<i128>, value: i128) -> Option<i128> {
    sum.and_then(|sum| sum.checked_add(value))
        .filter(|sum| sum.unsigned_abs() < DECIMAL_BOUND)
}

/// Chuỗi thập phân bỏ số 0 cuối như HiveDecimal.toString.
fn decimal_text(value: i128, scale: u32) -> String {
    let scale = scale as usize;
    let mut digits = value.unsigned_abs().to_string();
    if scale > 0 {
        if digits.len() <= scale {
            digits.insert_str(0, &"0".repeat(scale + 1 - digits.len()));
        }
        digits.insert(digits.len() - scale, '.');
        let kept = digits.trim_end_matches('0').trim_end_matches('.').len();
        digits.truncate(kept);
    }
    if value < 0 {
        digits.insert(0, '-');
    }
    digits
}

/// Phần đầu không quá MAX_STRING byte, cắt ở ranh giới ký tự UTF-8.
fn lower_bound(value: &[u8]) -> Vec<u8> {
    let mut end = MAX_STRING.min(value.len());
    while end > 0 && end < value.len() && value[end] & 0xc0 == 0x80 {
        end -= 1;
    }
    value[..end].to_vec()
}

/// Chuỗi ngắn lớn hơn mọi chuỗi bắt đầu bằng phần đầu của value.
fn upper_bound(value: &[u8]) -> Vec<u8> {
    let mut prefix = lower_bound(value);
    if let Ok(text) = std::str::from_utf8(&prefix) {
        let mut chars: Vec<char> = text.chars().collect();
        while let Some(last) = chars.pop() {
            // Bỏ qua vùng surrogate
            let next = match u32::from(last) {
                0xd7ff => Some('\u{e000}'),
                code => char::from_u32(code + 1),
            };
            if let Some(next) = next {
                chars.push(next);
                return chars.into_iter().collect::<String>().into_bytes();
            }
        }
    }
    // Byte không phải UTF-8 thì tăng theo byte, thứ tự vẫn đúng
    while let Some(last) = prefix.pop() {
        if last < u8::MAX {
            prefix.push(last + 1);
            return prefix;
        }
    }
    value.to_vec()
}

impl Stats {
    pub fn new(detail: Detail) -> Self {
        Self {
            count: 0,
            has_null: false,
            detail,
        }
    }

    pub fn boolean(&mut self, value: bool) {
        if let Detail::Boolean { trues } = &mut self.detail {
            *trues += u64::from(value);
        }
    }

    pub fn integer(&mut self, value: i64) {
        match &mut self.detail {
            Detail::Integer { range, sum } => {
                widen(range, value, value);
                *sum = sum.and_then(|sum| sum.checked_add(value));
            }
            Detail::Date { range } => {
                if let Ok(day) = i32::try_from(value) {
                    widen(range, day, day);
                }
            }
            Detail::Timestamp { range } => widen(range, value, value),
            _ => {}
        }
    }

    pub fn double(&mut self, value: f64) {
        if let Detail::Double { range, sum } = &mut self.detail {
            widen(range, value, value);
            *sum += value;
        }
    }

    pub fn bytes(&mut self, value: &[u8]) {
        match &mut self.detail {
            Detail::Text { range, sum } => {
                widen_bytes(range, value, value);
                *sum = sum.saturating_add(value.len() as i64);
            }
            Detail::Binary { sum } => *sum = sum.saturating_add(value.len() as i64),
            _ => {}
        }
    }

    pub fn decimal(&mut self, value: i128) {
        if let Detail::Decimal { range, sum, .. } = &mut self.detail {
            widen(range, value, value);
            *sum = decimal_add(*sum, value);
        }
    }

    pub fn collection(&mut self, length: u64) {
        if let Detail::Collection { range, total } = &mut self.detail {
            widen(range, length, length);
            *total = total.saturating_add(length);
        }
    }

    /// Gộp thống kê của mục chỉ mục vào stripe, của stripe vào file.
    pub fn merge(&mut self, other: &Stats) {
        self.count += other.count;
        self.has_null |= other.has_null;
        use Detail as D;
        match (&mut self.detail, &other.detail) {
            (D::Boolean { trues }, D::Boolean { trues: more }) => *trues += more,
            (D::Integer { range, sum }, D::Integer { range: r, sum: s }) => {
                if let Some((low, high)) = *r {
                    widen(range, low, high);
                }
                *sum = sum.zip(*s).and_then(|(a, b)| a.checked_add(b));
            }
            (D::Double { range, sum }, D::Double { range: r, sum: s }) => {
                if let Some((low, high)) = *r {
                    widen(range, low, high);
                }
                *sum += s;
            }
            (D::Text { range, sum }, D::Text { range: r, sum: s }) => {
                if let Some((low, high)) = r {
                    widen_bytes(range, low, high);
                }
                *sum = sum.saturating_add(*s);
            }
            (D::Binary { sum }, D::Binary { sum: s }) => *sum = sum.saturating_add(*s),
            (
                D::Decimal { range, sum, .. },
                D::Decimal {
                    range: r, sum: s, ..
                },
            ) => {
                if let Some((low, high)) = *r {
                    widen(range, low, high);
                }
                *sum = s.and_then(|s| decimal_add(*sum, s));
            }
            (D::Date { range }, D::Date { range: Some(r) }) => widen(range, r.0, r.1),
            (D::Timestamp { range }, D::Timestamp { range: Some(r) }) => widen(range, r.0, r.1),
            (D::Collection { range, total }, D::Collection { range: r, total: t }) => {
                if let Some((low, high)) = *r {
                    widen(range, low, high);
                }
                *total = total.saturating_add(*t);
            }
            _ => {}
        }
    }

    /// Message của từng kiểu luôn có mặt để bộ đọc nhận đúng loại thống kê.
    pub fn to_proto(&self) -> orc::ColumnStatistics {
        let mut out = orc::ColumnStatistics {
            number_of_values: Some(self.count),
            has_null: Some(self.has_null),
            ..Default::default()
        };
        match &self.detail {
            Detail::Plain => {}
            Detail::Boolean { trues } => {
                out.bucket_statistics = Some(orc::BucketStatistics {
                    count: vec![*trues],
                });
            }
            Detail::Integer { range, sum } => {
                out.int_statistics = Some(orc::IntegerStatistics {
                    minimum: range.map(|r| r.0),
                    maximum: range.map(|r| r.1),
                    sum: *sum,
                });
            }
            Detail::Double { range, sum } => {
                out.double_statistics = Some(orc::DoubleStatistics {
                    minimum: range.map(|r| r.0),
                    maximum: range.map(|r| r.1),
                    sum: Some(*sum),
                });
            }
            Detail::Text { range, sum } => {
                let mut text = orc::StringStatistics {
                    sum: Some(*sum),
                    ..Default::default()
                };
                if let Some((min, max)) = range {
                    if min.len() > MAX_STRING {
                        text.lower_bound = Some(lower_bound(min));
                    } else {
                        text.minimum = Some(min.clone());
                    }
                    if max.len() > MAX_STRING {
                        text.upper_bound = Some(upper_bound(max));
                    } else {
                        text.maximum = Some(max.clone());
                    }
                }
                out.string_statistics = Some(text);
            }
            Detail::Binary { sum } => {
                out.binary_statistics = Some(orc::BinaryStatistics { sum: Some(*sum) });
            }
            Detail::Decimal { range, sum, scale } => {
                out.decimal_statistics = Some(orc::DecimalStatistics {
                    minimum: range.map(|r| decimal_text(r.0, *scale)),
                    maximum: range.map(|r| decimal_text(r.1, *scale)),
                    sum: sum.map(|sum| decimal_text(sum, *scale)),
                });
            }
            Detail::Date { range } => {
                out.date_statistics = Some(orc::DateStatistics {
                    minimum: range.map(|r| r.0),
                    maximum: range.map(|r| r.1),
                });
            }
            Detail::Timestamp { range } => {
                let utc = |micros: i64| micros.div_euclid(1000);
                // ORC ghi phần nano dưới mili giây cộng thêm 1
                let nanos = |micros: i64| micros.rem_euclid(1000) as i32 * 1000 + 1;
                out.timestamp_statistics = Some(orc::TimestampStatistics {
                    minimum: None,
                    maximum: None,
                    minimum_utc: range.map(|r| utc(r.0)),
                    maximum_utc: range.map(|r| utc(r.1)),
                    minimum_nanos: range.map(|r| nanos(r.0)),
                    maximum_nanos: range.map(|r| nanos(r.1)),
                });
            }
            Detail::Collection { range, total } => {
                out.collection_statistics = Some(orc::CollectionStatistics {
                    min_children: range.map(|r| r.0),
                    max_children: range.map(|r| r.1),
                    total_children: Some(*total),
                });
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_bo_so_khong_cuoi() {
        // HiveDecimal.toString bỏ số 0 thừa sau dấu chấm
        assert_eq!(decimal_text(1500, 3), "1.5");
        assert_eq!(decimal_text(-5, 2), "-0.05");
        assert_eq!(decimal_text(0, 4), "0");
        assert_eq!(decimal_text(1200, 0), "1200");
    }

    #[test]
    fn chuoi_dai_chi_ghi_can() {
        // StringStatisticsImpl cắt ở ranh giới ký tự rồi tăng ký tự cuối cho cận trên
        let value = "é".repeat(600).into_bytes();
        assert_eq!(lower_bound(&value).len(), 1024);
        let upper = upper_bound(&value);
        assert_eq!(upper, format!("{}ê", "é".repeat(511)).into_bytes());
        assert!(upper > value);
    }

    #[test]
    fn nan_giu_thu_tu_cap_nhat_cua_orc() {
        // DoubleStatisticsImpl so bằng < và > nên NaN đến sau bị bỏ qua
        let mut stats = Stats::new(Detail::Double {
            range: None,
            sum: 0.0,
        });
        for value in [1.0, f64::NAN, -2.0] {
            stats.double(value);
        }
        let double = stats.to_proto().double_statistics.unwrap();
        assert_eq!((double.minimum, double.maximum), (Some(-2.0), Some(1.0)));
    }
}
