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

//! Đổi ngày giờ từ lịch lai của Java sang lịch Gregorian khi đọc file,
//! theo `RebaseDateTime` và `DataSourceUtils.getRebaseSpec` của Spark.

use std::sync::Arc;

use crate::proto;

/// `julianGregDiffSwitchDay`, mốc đầu là ngày 0001-01-01 theo lịch Julian.
const DAY_SWITCHES: [i32; 14] = [
    -719_164, -682_945, -646_420, -609_895, -536_845, -500_320, -463_795, -390_745, -354_220,
    -317_695, -244_645, -208_120, -171_595, -141_427,
];
/// `julianGregDiffs`, số ngày cộng thêm kể từ mốc cùng vị trí.
const DAY_DIFFS: [i32; 14] = [2, 1, 0, -1, -2, -3, -4, -5, -6, -7, -8, -9, -10, 0];
/// `lastSwitchJulianDay`, từ ngày này hai lịch trùng nhau.
const LAST_SWITCH_DAY: i32 = -141_427;

/// Đứng đầu lý do từ chối file khi cần bảng múi giờ, theo sau là múi giờ ghi trong file.
pub(crate) const ZONE_REQUEST: &str = "rebase-zone:";
/// Lỗi giải mã của giá trị không đổi được lịch.
pub(crate) const REFUSED: &str = "ngày giờ không đổi được lịch";
/// Lỗi giải mã khi chưa có bảng múi giờ.
pub(crate) const NEEDS_TABLE: &str = "cần bảng múi giờ để đổi lịch";

/// Ngày theo lịch lai sang Gregorian. None khi trước bảng, Spark tính bằng `Calendar` của Java.
fn julian_to_gregorian_days(days: i32) -> Option<i32> {
    let index = DAY_SWITCHES
        .partition_point(|&switch| switch <= days)
        .checked_sub(1)?;
    days.checked_add(*DAY_DIFFS.get(index)?)
}

/// `RebaseDateTime.RebaseInfo` của một múi giờ, tính bằng micro giây.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Table {
    switches: Vec<i64>,
    diffs: Vec<i64>,
}

impl Table {
    /// None khi bảng rỗng, lệch độ dài hoặc mốc không tăng dần.
    fn new(switches: &[i64], diffs: &[i64]) -> Option<Self> {
        let valid = !switches.is_empty()
            && switches.len() == diffs.len()
            && switches.is_sorted_by(|a, b| a < b);
        valid.then(|| Self {
            switches: switches.to_vec(),
            diffs: diffs.to_vec(),
        })
    }

    /// None khi trước mốc đầu, Spark tính bằng `Calendar` của Java.
    fn rebase(&self, micros: i64) -> Option<i64> {
        let index = self
            .switches
            .partition_point(|&switch| switch <= micros)
            .checked_sub(1)?;
        micros.checked_add(*self.diffs.get(index)?)
    }
}

/// Cách đổi giá trị của một loại cột khi đọc.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Rebase {
    /// Giữ nguyên.
    Corrected,
    /// Giá trị trước mốc là mơ hồ, Spark ném lỗi nên để Spark đọc.
    Exception,
    /// Đổi từ lịch lai. Bảng múi giờ chỉ cần khi có thời điểm trước mốc.
    Legacy(Option<Arc<Table>>),
}

impl Rebase {
    /// Ngày đọc từ file. None khi phải để Spark đọc.
    pub(crate) fn days(&self, days: i32) -> Option<i32> {
        match self {
            Self::Corrected => Some(days),
            Self::Exception => (days >= LAST_SWITCH_DAY).then_some(days),
            Self::Legacy(_) => julian_to_gregorian_days(days),
        }
    }

    /// Thời điểm tính bằng micro giây, `last_switch` là `lastSwitchJulianTs` của Spark.
    pub(crate) fn micros(&self, micros: i64, last_switch: i64) -> Option<i64> {
        match self {
            Self::Corrected => Some(micros),
            _ if micros >= last_switch => Some(micros),
            Self::Exception => None,
            Self::Legacy(table) => table.as_ref()?.rebase(micros),
        }
    }

    /// Thiếu bảng múi giờ nên thử lại được sau khi JVM gửi bảng.
    pub(crate) fn needs_table(&self, micros: i64, last_switch: i64) -> bool {
        matches!(self, Self::Legacy(None)) && micros < last_switch
    }
}

/// Phần metadata của một file quyết định lịch.
#[derive(Debug, Default)]
pub(crate) struct FileCalendar<'a> {
    /// `org.apache.spark.version`.
    pub version: Option<&'a str>,
    /// Có khoá `org.apache.spark.legacyDateTime`.
    pub legacy_datetime: bool,
    /// Có khoá `org.apache.spark.legacyINT96`.
    pub legacy_int96: bool,
    /// `org.apache.spark.timeZone`.
    pub zone: Option<&'a str>,
}

/// Cách đổi lịch của một file, như hai `RebaseSpec` của Spark.
#[derive(Debug)]
pub(crate) struct Rules {
    pub datetime: Rebase,
    pub int96: Rebase,
    /// `lastSwitchJulianTs`.
    pub last_switch: i64,
}

impl Rules {
    /// None khi chế độ cấu hình hoặc múi giờ ghi trong file không hiểu được.
    pub(crate) fn new(read: &proto::RebaseRead, file: &FileCalendar) -> Option<Self> {
        // Spark coi múi giờ rỗng là GMT, khác hẳn trường hợp không ghi
        if file.zone == Some("") {
            return None;
        }
        let table = read
            .table
            .as_ref()
            .filter(|table| file.zone.is_none_or(|zone| zone == table.zone))
            .and_then(|table| Table::new(&table.switches, &table.diffs))
            .map(Arc::new);
        let rebase = |minimum: &str, legacy: bool, configured: i32| -> Option<Rebase> {
            let mode = match file.version {
                // So phiên bản theo thứ tự chuỗi như Spark
                Some(version) if version < minimum || legacy => proto::RebaseMode::Legacy,
                Some(_) => proto::RebaseMode::Corrected,
                None => proto::RebaseMode::try_from(configured).ok()?,
            };
            match mode {
                proto::RebaseMode::Corrected => Some(Rebase::Corrected),
                proto::RebaseMode::Exception => Some(Rebase::Exception),
                proto::RebaseMode::Legacy => Some(Rebase::Legacy(table.clone())),
                proto::RebaseMode::Unspecified => None,
            }
        };
        Some(Self {
            datetime: rebase("3.0.0", file.legacy_datetime, read.datetime_mode)?,
            int96: rebase("3.1.0", file.legacy_int96, read.int96_mode)?,
            last_switch: read.last_switch_micros,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Ví dụ ở `localRebaseJulianToGregorianDays` và các năm nhuận của `RebaseDateTimeSuite`.
    #[test]
    fn doi_ngay_theo_bang_cua_spark() {
        let legacy = Rebase::Legacy(None);
        for (julian, gregorian) in [
            // 0001-01-01
            (-719_164, -719_162),
            // 1000-02-29 và 1000-03-01 cùng thành 1000-03-01
            (-354_221, -354_226),
            (-354_220, -354_226),
            // 1582-01-01, 1582-10-04 và 1582-10-15
            (-141_704, -141_714),
            (-141_428, -141_438),
            (-141_427, -141_427),
            // 1900-01-01
            (-25_567, -25_567),
        ] {
            assert_eq!(legacy.days(julian), Some(gregorian), "{julian}");
        }
        assert_eq!(legacy.days(-719_165), None);
        assert_eq!(Rebase::Exception.days(-141_428), None);
        assert_eq!(Rebase::Exception.days(-141_427), Some(-141_427));
        assert_eq!(Rebase::Corrected.days(-719_165), Some(-719_165));
    }

    /// Ví dụ ở `rebaseJulianToGregorianMicros`: 1582-01-01 00:00:00.123456 tại Los Angeles.
    #[test]
    fn doi_thoi_diem_theo_bang_mui_gio() {
        let switches = [-13_000_000_000_000_000, -12_000_000_000_000_000];
        let table = Table::new(&switches, &[-864_422_000_000, 0]).map(Arc::new);
        let legacy = Rebase::Legacy(table);
        let last = -2_000_000_000_000_000;
        assert_eq!(
            legacy.micros(-12_243_196_799_876_544, last),
            Some(-12_244_061_221_876_544)
        );
        // Trước mốc đầu của bảng thì để Spark
        assert_eq!(legacy.micros(-13_000_000_000_000_001, last), None);
        let later = -11_000_000_000_000_000;
        assert_eq!(legacy.micros(later, last), Some(later));

        let empty = Rebase::Legacy(None);
        assert_eq!(empty.micros(last, last), Some(last));
        assert_eq!(empty.micros(last - 1, last), None);
        assert!(empty.needs_table(last - 1, last));
        assert!(!legacy.needs_table(last - 1, last));
        assert_eq!(Rebase::Exception.micros(last - 1, last), None);
        assert_eq!(Rebase::Corrected.micros(i64::MIN, last), Some(i64::MIN));
    }

    #[test]
    fn bang_sai_bi_bo() {
        assert!(Table::new(&[], &[]).is_none());
        assert!(Table::new(&[1, 1], &[0, 0]).is_none());
        assert!(Table::new(&[2, 1], &[0, 0]).is_none());
        assert!(Table::new(&[1], &[0, 0]).is_none());
    }

    /// `DataSourceUtils.getRebaseSpec`: file của Spark tự quyết, file khác theo cấu hình.
    #[test]
    fn chon_che_do_theo_metadata() {
        let read = proto::RebaseRead {
            datetime_mode: proto::RebaseMode::Exception.into(),
            int96_mode: proto::RebaseMode::Legacy.into(),
            last_switch_micros: 0,
            table: None,
        };
        let rules = |version: Option<&'static str>, legacy_datetime: bool| {
            let file = FileCalendar {
                version,
                legacy_datetime,
                ..Default::default()
            };
            Rules::new(&read, &file).map(|rules| (rules.datetime, rules.int96))
        };
        let (fixed, legacy) = (Rebase::Corrected, Rebase::Legacy(None));
        let both = |a: &Rebase, b: &Rebase| Some((a.clone(), b.clone()));
        assert_eq!(rules(Some("2.4.8"), false), both(&legacy, &legacy));
        assert_eq!(rules(Some("3.0.3"), false), both(&fixed, &legacy));
        assert_eq!(rules(Some("5.0.0"), false), both(&fixed, &fixed));
        assert_eq!(rules(Some("5.0.0"), true), both(&legacy, &fixed));
        assert_eq!(rules(None, false), both(&Rebase::Exception, &legacy));
    }

    /// Bảng gửi cho múi giờ khác với file thì không dùng.
    #[test]
    fn bang_phai_dung_mui_gio_cua_file() {
        let read = proto::RebaseRead {
            datetime_mode: proto::RebaseMode::Legacy.into(),
            int96_mode: proto::RebaseMode::Legacy.into(),
            last_switch_micros: 0,
            table: Some(proto::RebaseTable {
                zone: "UTC".to_string(),
                switches: vec![0],
                diffs: vec![0],
            }),
        };
        let datetime = |zone: Option<&'static str>| {
            let file = FileCalendar {
                zone,
                ..Default::default()
            };
            Rules::new(&read, &file).map(|rules| rules.datetime)
        };
        assert!(matches!(datetime(None), Some(Rebase::Legacy(Some(_)))));
        assert!(matches!(
            datetime(Some("UTC")),
            Some(Rebase::Legacy(Some(_)))
        ));
        assert_eq!(
            datetime(Some("Asia/Ho_Chi_Minh")),
            Some(Rebase::Legacy(None))
        );
        assert_eq!(datetime(Some("")), None);
    }
}
