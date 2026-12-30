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

//! Đổi ngày giờ sang lịch lai Julian và Gregorian như `RebaseDateTime` mà Spark dùng khi ghi ORC.

use crate::error::{EngineError, Result};
use crate::expr::TimeZone;
use crate::proto;

/// Số giây của 2015-01-01 00:00, gốc thời gian của TIMESTAMP trong ORC.
const ORC_EPOCH: i64 = 1_420_070_400;
/// 1582-10-15, ngày đầu của lịch Gregorian trong lịch lai.
const GREGORIAN_START: i64 = -141_427;
/// 1582-10-05, ngày đầu không có trong lịch lai.
const GAP_START: i64 = -141_437;
const SECOND: i64 = 1_000_000;
const DAY: i64 = 86_400 * SECOND;
/// Số ngày lệch của lịch Julian ở mốc đầu trong bảng của Spark, là 0001-01-01.
const FIRST_SHIFT: i64 = -2;

#[derive(Debug)]
pub(super) struct HybridCalendar {
    zone: TimeZone,
    /// Giây UTC của 2015-01-01 00:00 theo múi giờ JVM.
    base: i64,
    /// Mốc và độ lệch micro giây trong bảng của Spark, rỗng khi múi giờ không đổi giờ.
    switches: Vec<i64>,
    diffs: Vec<i64>,
}

/// Số ngày phải cộng để cùng năm tháng ngày trong lịch lai. Ngày không tồn tại dời tới 15/10.
fn day_shift(day: i64) -> i64 {
    if day >= GREGORIAN_START {
        return 0;
    }
    if day >= GAP_START {
        return GREGORIAN_START - day;
    }
    // Năm tính từ tháng ba nên ngày nhuận nằm cuối năm
    let shifted = day + 719_468;
    let of_era = shifted.rem_euclid(146_097);
    let year_of_era = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
    let year = shifted.div_euclid(146_097) * 400 + year_of_era;
    year.div_euclid(100) - year.div_euclid(400) - 2
}

/// `RebaseDateTime.rebaseGregorianToJulianDays`.
pub(super) fn hybrid_day(day: i64) -> i64 {
    day + day_shift(day)
}

impl HybridCalendar {
    pub(super) fn new(write: &proto::OrcWrite) -> Result<Self> {
        let zone = match &write.zone {
            Some(rules) => TimeZone::new(rules)?,
            None => TimeZone::utc(),
        };
        let (switches, diffs) = (write.rebase_switches.clone(), write.rebase_diffs.clone());
        if switches.len() != diffs.len() || switches.windows(2).any(|w| w[0] >= w[1]) {
            return Err(EngineError::internal(
                "bảng đổi lịch của OrcWrite không hợp lệ",
            ));
        }
        Ok(Self {
            base: zone.local_to_utc(ORC_EPOCH),
            zone,
            switches,
            diffs,
        })
    }

    pub(super) fn base(&self) -> i64 {
        self.base
    }

    /// Micro giây đem ghi và giờ địa phương tính như UTC để làm thống kê.
    pub(super) fn timestamp(&self, micros: i64) -> (i64, i64) {
        let offset = self.zone.offset_at(micros.div_euclid(SECOND)) * SECOND;
        let local = micros.saturating_add(offset);
        let shift = day_shift(local.div_euclid(DAY)) * DAY;
        let wall = local.saturating_add(shift);
        let hybrid = match self.switches.first() {
            None => micros.saturating_add(shift),
            // Trước công nguyên thì ngoài phần ngày chỉ còn độ lệch giữa hai thư viện múi giờ
            Some(&first) if micros < first => {
                micros.saturating_add(shift + self.diffs[0] - FIRST_SHIFT * DAY)
            }
            Some(_) => {
                let index = self.switches.partition_point(|&at| at <= micros) - 1;
                micros + self.diffs[index]
            }
        };
        // ORC cắt giây về 0 nên giá trị dưới một giây trước 1970 đọc lại thành sau 1970
        if (-999..0).contains(&hybrid.div_euclid(1000)) {
            (hybrid + SECOND, wall + SECOND)
        } else {
            (hybrid, wall)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Bảng gregJulianDiffs và gregJulianDiffSwitchDay của RebaseDateTime.
    #[test]
    fn ngay_dung_bang_cua_spark() {
        let switches = [
            -719_162, -682_944, -646_420, -609_896, -536_847, -500_323, -463_799, -390_750,
            -354_226, -317_702, -244_653, -208_129, -171_605, -141_436, -141_435, -141_434,
            -141_433, -141_432, -141_431, -141_430, -141_429, -141_428, -141_427,
        ];
        let diffs = [
            -2, -1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0,
        ];
        for (index, (&at, &diff)) in switches.iter().zip(&diffs).enumerate() {
            assert_eq!(day_shift(at), diff, "ngày {at}");
            if let Some(next) = switches.get(index + 1) {
                assert_eq!(day_shift(next - 1), diff, "ngày {}", next - 1);
            }
        }
        // Trước công nguyên, lần đổi gần nhất là ngày 1 tháng 3 năm -100
        assert_eq!((day_shift(-755_994), day_shift(-755_993)), (-3, -2));
    }

    fn calendar(offsets: Vec<i32>, transitions: Vec<i64>, table: &[(i64, i64)]) -> HybridCalendar {
        HybridCalendar::new(&proto::OrcWrite {
            zone: Some(proto::TimeZoneRules {
                transitions,
                offsets,
                repeats: false,
            }),
            rebase_switches: table.iter().map(|entry| entry.0).collect(),
            rebase_diffs: table.iter().map(|entry| entry.1).collect(),
            ..Default::default()
        })
        .unwrap()
    }

    #[test]
    fn thoi_diem_theo_mui_gio() {
        let fixed = calendar(vec![25_200], vec![], &[]);
        assert_eq!(fixed.base(), ORC_EPOCH - 25_200);
        assert_eq!(fixed.timestamp(5), (5, 25_200 * SECOND + 5));
        // 1582-10-05 00:00 giờ địa phương thành 1582-10-15 00:00
        let gap = GAP_START * DAY - 25_200 * SECOND;
        assert_eq!(fixed.timestamp(gap).1, GREGORIAN_START * DAY);

        // Ở mốc trong bảng thì cộng đúng độ lệch, trước mốc đầu thì giữ phần lệch múi giờ
        let first = -719_162 * DAY - 25_600 * SECOND;
        let lag = 100 * SECOND;
        let table = [
            (first, -2 * DAY + lag),
            (-2_000 * DAY, lag),
            (-1_000 * DAY, 0),
        ];
        let moved = calendar(vec![25_600, 25_200], vec![-1_000 * 86_400], &table);
        assert_eq!(moved.timestamp(first).0, first - 2 * DAY + lag);
        assert_eq!(moved.timestamp(first - 1).0, first - 1 - 2 * DAY + lag);
        assert_eq!(moved.timestamp(-1_500 * DAY).0, -1_500 * DAY + lag);
        assert_eq!(moved.timestamp(7), (7, 25_200 * SECOND + 7));
    }

    #[test]
    fn duoi_mot_giay_truoc_1970() {
        let utc = calendar(vec![0], vec![], &[]);
        assert_eq!(utc.timestamp(-1).0, 999_999);
        assert_eq!(utc.timestamp(-999_000).0, 1_000);
        assert_eq!(utc.timestamp(-999_001).0, -999_001);
    }
}
