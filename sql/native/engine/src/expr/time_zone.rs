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

//! Múi giờ dựng từ quy tắc mà JVM lấy trong `java.time.zone.ZoneRules`.

use std::sync::atomic::{AtomicUsize, Ordering};

use crate::error::{EngineError, Result};
use crate::proto;

/// Số giây của chu kỳ 400 năm, sau đó lịch và quy tắc đổi giờ lặp lại.
const CYCLE: i64 = 146_097 * 86_400;

/// Java giới hạn chênh lệch trong khoảng cộng trừ 18 giờ.
const MAX_OFFSET: u32 = 18 * 3600;

const SECONDS_PER_DAY: i64 = 86_400;

#[derive(Debug)]
pub(crate) struct TimeZone {
    /// Giây UTC của từng lần đổi.
    transitions: Vec<i64>,
    /// Mốc giờ địa phương mà từ đó dùng chênh lệch mới, ở cả khoảng trống lẫn khoảng lặp.
    local: Vec<i64>,
    /// Luôn nhiều hơn số lần đổi đúng một phần tử.
    offsets: Vec<i64>,
    repeats: bool,
    /// Khoảng tìm được ở lần trước theo giờ UTC, vì các dòng liền nhau thường cùng khoảng.
    last_utc: AtomicUsize,
    /// Như `last_utc` nhưng theo giờ địa phương.
    last_local: AtomicUsize,
}

impl TimeZone {
    pub(crate) fn new(rules: &proto::TimeZoneRules) -> Result<Self> {
        let count = rules.transitions.len();
        if rules.offsets.len() != count + 1 {
            return Err(EngineError::internal(format!(
                "múi giờ có {count} lần đổi nhưng {} chênh lệch",
                rules.offsets.len()
            )));
        }
        if rules.transitions.windows(2).any(|w| w[0] >= w[1]) {
            return Err(EngineError::internal("các lần đổi giờ không tăng dần"));
        }
        if rules.offsets.iter().any(|o| o.unsigned_abs() > MAX_OFFSET) {
            return Err(EngineError::internal("chênh lệch múi giờ vượt 18 giờ"));
        }
        let offsets: Vec<i64> = rules.offsets.iter().map(|&o| i64::from(o)).collect();
        // Chênh lệch không đổi thì bỏ hết mốc để khỏi phải tìm.
        if offsets.windows(2).all(|w| w[0] == w[1]) {
            return Ok(Self::build(vec![], vec![], offsets[..1].to_vec(), false));
        }
        let local = rules
            .transitions
            .iter()
            .zip(offsets.windows(2))
            .map(|(&at, w)| at.saturating_add(w[0].max(w[1])))
            .collect();
        let transitions = rules.transitions.clone();
        Ok(Self::build(transitions, local, offsets, rules.repeats))
    }

    /// Múi giờ UTC, dùng cho TIMESTAMP_NTZ.
    pub(crate) fn utc() -> Self {
        Self::build(vec![], vec![], vec![0], false)
    }

    fn build(transitions: Vec<i64>, local: Vec<i64>, offsets: Vec<i64>, repeats: bool) -> Self {
        Self {
            transitions,
            local,
            offsets,
            repeats,
            last_utc: AtomicUsize::new(0),
            last_local: AtomicUsize::new(0),
        }
    }

    /// Số mốc không lớn hơn `x`, kèm giá trị của `x` sau khi lùi theo chu kỳ.
    fn find(&self, points: &[i64], cache: &AtomicUsize, x: i64) -> (usize, i64) {
        let x = match points.last() {
            Some(&last) if self.repeats && x > last => {
                // Đưa về khoảng một chu kỳ kết thúc ở mốc cuối, không phép nào tràn.
                let back = (last.rem_euclid(CYCLE) - x.rem_euclid(CYCLE)).rem_euclid(CYCLE);
                last.saturating_sub(back)
            }
            _ => x,
        };
        let cached = cache.load(Ordering::Relaxed);
        let after = cached == 0 || points.get(cached - 1).is_some_and(|&p| p <= x);
        if after && points.get(cached).is_none_or(|&p| x < p) {
            return (cached, x);
        }
        let index = points.partition_point(|&p| p <= x);
        cache.store(index, Ordering::Relaxed);
        (index, x)
    }

    fn offset(&self, index: usize) -> i64 {
        self.offsets.get(index).copied().unwrap_or_default()
    }

    /// Chênh lệch giây so với UTC tại một thời điểm UTC.
    pub(crate) fn offset_at(&self, utc_seconds: i64) -> i64 {
        if self.transitions.is_empty() {
            return self.offset(0);
        }
        let (index, _) = self.find(&self.transitions, &self.last_utc, utc_seconds);
        self.offset(index)
    }

    /// Như LocalDateTime.atZone: giờ không tồn tại thì dời tới, giờ lặp lại thì lấy lần đầu.
    pub(crate) fn local_to_utc(&self, local_seconds: i64) -> i64 {
        let index = if self.local.is_empty() {
            0
        } else {
            self.find(&self.local, &self.last_local, local_seconds).0
        };
        local_seconds.saturating_sub(self.offset(index))
    }

    /// Như LocalDate.atStartOfDay(zone), đếm từ 1970-01-01.
    pub(crate) fn start_of_day(&self, days: i64) -> i64 {
        let midnight = days.saturating_mul(SECONDS_PER_DAY);
        if self.local.is_empty() {
            return midnight.saturating_sub(self.offset(0));
        }
        let (index, reduced) = self.find(&self.local, &self.last_local, midnight);
        let before = self.offset(index);
        // Nửa đêm rơi vào khoảng trống thì ngày bắt đầu đúng lúc đổi giờ.
        match self.transitions.get(index) {
            Some(&at) if reduced >= at.saturating_add(before) => {
                at.saturating_add(midnight.saturating_sub(reduced))
            }
            _ => midnight.saturating_sub(before),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn zone(transitions: &[i64], offsets: &[i32], repeats: bool) -> TimeZone {
        TimeZone::new(&proto::TimeZoneRules {
            transitions: transitions.to_vec(),
            offsets: offsets.to_vec(),
            repeats,
        })
        .unwrap()
    }

    #[test]
    fn khoang_trong_va_khoang_lap_nhu_java() {
        // New York năm 2021.
        let (spring, autumn) = (1_615_705_200, 1_636_264_800);
        let zone = zone(&[spring, autumn], &[-18_000, -14_400, -18_000], false);
        assert_eq!(zone.offset_at(spring - 1), -18_000);
        assert_eq!(zone.offset_at(spring), -14_400);
        assert_eq!(zone.offset_at(autumn), -18_000);
        // 02:30 ngày 14/3 không tồn tại nên thành 03:30.
        assert_eq!(zone.local_to_utc(1_615_689_000), 1_615_707_000);
        // 01:30 ngày 7/11 có hai lần, lấy lần đầu.
        assert_eq!(zone.local_to_utc(1_636_248_600), 1_636_263_000);
        assert_eq!(zone.start_of_day(18_700), 1_615_698_000);
    }

    #[test]
    fn nua_dem_trong_khoang_trong_thi_lay_luc_doi_gio() {
        let zone = zone(&[-1800], &[0, 3600], false);
        assert_eq!(zone.start_of_day(0), -1800);
        assert_eq!(zone.local_to_utc(0), 0);
        assert_eq!(zone.start_of_day(1), 82_800);
    }

    #[test]
    fn sau_lan_doi_cuoi_lap_lai_theo_chu_ky() {
        let zone = zone(&[0, 100, CYCLE, CYCLE + 100], &[0, 3600, 0, 3600, 0], true);
        assert_eq!(zone.offset_at(2 * CYCLE + 50), 3600);
        assert_eq!(zone.offset_at(5 * CYCLE + 200), 0);
        // Giá trị biên không được tràn.
        for x in [i64::MIN, i64::MAX] {
            zone.offset_at(x);
            zone.local_to_utc(x);
            zone.start_of_day(x);
        }
    }

    #[test]
    fn quy_tac_sai_bi_tu_choi() {
        let rules = proto::TimeZoneRules {
            transitions: vec![1],
            offsets: vec![0],
            repeats: false,
        };
        assert!(TimeZone::new(&rules).is_err());
        assert_eq!(TimeZone::utc().local_to_utc(5), 5);
    }
}
