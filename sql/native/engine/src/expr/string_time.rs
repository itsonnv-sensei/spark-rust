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

//! CAST từ STRING sang TIMESTAMP và TIMESTAMP_NTZ, theo `SparkDateTimeUtils.parseTimestampString`.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{Array, ArrayRef, AsArray, PrimitiveBuilder, RecordBatch};
use arrow::datatypes::{DataType, TimeUnit, TimestampMicrosecondType};

use super::time_zone::TimeZone;
use super::{ExprRef, SparkExpr};
use crate::error::{EngineError, Result};
use crate::proto::EvalMode;

const MICROS: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;

/// Hỏi JVM một tên múi giờ, `None` khi Java không nhận tên đó.
pub(super) type ZoneLookup = fn(&str) -> Result<Option<Arc<TimeZone>>>;

#[derive(Debug)]
struct StringTimestampExpr {
    id: u32,
    mode: EvalMode,
    data_type: DataType,
    child: ExprRef,
    /// Múi giờ của phiên, `None` khi kết quả là TIMESTAMP_NTZ.
    zone: Option<Arc<TimeZone>>,
    lookup: ZoneLookup,
}

pub(super) fn cast(
    id: u32,
    to: DataType,
    mode: EvalMode,
    child: ExprRef,
    zone: Option<Arc<TimeZone>>,
    lookup: ZoneLookup,
) -> Result<ExprRef> {
    let zoned = match &to {
        DataType::Timestamp(TimeUnit::Microsecond, tz) => Some(tz.is_some()),
        _ => None,
    };
    let zone = match zoned {
        Some(true) => zone,
        _ => None,
    };
    let supported = mode != EvalMode::Unspecified
        && child.data_type() == &DataType::Binary
        && zoned.is_some_and(|zoned| zoned == zone.is_some());
    if !supported {
        return Err(EngineError::internal(format!(
            "không hỗ trợ CAST {} sang {to} ở chế độ {mode:?}",
            child.data_type()
        )));
    }
    Ok(Arc::new(StringTimestampExpr {
        id,
        mode,
        data_type: to,
        child,
        zone,
        lookup,
    }))
}

/// Các phần đọc được từ chuỗi, chưa kiểm tra ngày giờ có tồn tại.
struct Fields<'a> {
    /// Năm, tháng, ngày, giờ, phút, giây, micro giây.
    segments: [i64; 8],
    /// Phần múi giờ còn nguyên khoảng trắng.
    zone: Option<&'a [u8]>,
    just_time: bool,
}

/// Số chữ số được phép của từng phần.
fn valid_digits(segment: usize, digits: usize) -> bool {
    match segment {
        0 => (4..=6).contains(&digits),
        6 => true,
        7 => digits <= 2,
        _ => (1..=2).contains(&digits),
    }
}

/// Phần đang đọc dở.
#[derive(Default)]
struct Segment {
    index: usize,
    value: i64,
    digits: usize,
}

impl Segment {
    /// Ghi phần hiện tại và chuyển tới phần `next`. `None` khi số chữ số sai.
    fn close(&mut self, segments: &mut [i64; 8], next: usize) -> Option<()> {
        if !valid_digits(self.index, self.digits) {
            return None;
        }
        let mut value = self.value;
        // Phần lẻ giây thiếu chữ số thì bù số 0 bên phải.
        if self.index == 6 {
            for _ in self.digits..6 {
                value *= 10;
            }
        }
        *segments.get_mut(self.index)? = value;
        *self = Segment {
            index: next,
            ..Segment::default()
        };
        Some(())
    }
}

/// Byte mà Spark coi là khoảng trắng hoặc ký tự điều khiển ở hai đầu chuỗi.
fn blank(byte: u8) -> bool {
    byte <= b' ' || byte == 0x7F
}

fn split(text: &[u8]) -> Option<Fields<'_>> {
    let mut j = text.iter().position(|&b| !blank(b))?;
    let end = text.iter().rposition(|&b| !blank(b))? + 1;
    let mut segments = [1, 1, 1, 0, 0, 0, 0, 0];
    let mut current = Segment::default();
    let mut zone = None;
    let mut just_time = false;
    let negative = match text.get(j) {
        Some(b'-') => Some(true),
        Some(b'+') => Some(false),
        _ => None,
    };
    j += usize::from(negative.is_some());
    while j < end {
        let byte = *text.get(j)?;
        if byte.is_ascii_digit() {
            // Chữ số thứ bảy trở đi của phần lẻ giây bị bỏ.
            if current.index != 6 || current.digits < 6 {
                let digit = i64::from(byte - b'0');
                current.value = current.value.saturating_mul(10).saturating_add(digit);
            }
            current.digits += 1;
        } else if j == 0 && byte == b'T' {
            just_time = true;
            current.index = 3;
        } else {
            match (current.index, byte) {
                (index @ (0 | 1), b'-') => current.close(&mut segments, index + 1)?,
                (0, b':') if negative.is_none() => {
                    just_time = true;
                    current.index = 3;
                    current.close(&mut segments, 4)?;
                }
                (2, b' ' | b'T') => current.close(&mut segments, 3)?,
                (index @ (3 | 4), b':') => current.close(&mut segments, index + 1)?,
                (5, b'.') => current.close(&mut segments, 6)?,
                (5 | 6, _) => {
                    current.close(&mut segments, 7)?;
                    zone = text.get(j..end);
                    break;
                }
                _ => return None,
            }
        }
        j += 1;
    }
    let last = current.index;
    current.close(&mut segments, last)?;
    if negative == Some(true) {
        segments[0] = -segments[0];
    }
    Some(Fields {
        segments,
        zone,
        just_time,
    })
}

/// Số ngày từ 1970-01-01 theo lịch Gregorian kéo dài, `None` khi ngày không tồn tại.
pub(super) fn epoch_day(year: i64, month: i64, day: i64) -> Option<i64> {
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let length = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => 28 + i64::from(leap),
        _ => return None,
    };
    if !(1..=length).contains(&day) {
        return None;
    }
    // Năm bắt đầu từ tháng 3 để ngày nhuận nằm cuối năm.
    let march_year = year - i64::from(month <= 2);
    let era = march_year.div_euclid(400);
    let year_of_era = march_year.rem_euclid(400);
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    Some(era * 146_097 + day_of_era - 719_468)
}

/// Số giây trong ngày, `None` khi giờ, phút hoặc giây ngoài khoảng.
pub(super) fn second_of_day(hour: i64, minute: i64, second: i64) -> Option<i64> {
    let valid = (0..24).contains(&hour) && (0..60).contains(&minute) && (0..60).contains(&second);
    valid.then(|| hour * 3600 + minute * 60 + second)
}

/// Múi giờ ghi trong chuỗi.
enum Zone {
    /// Chênh lệch cố định tính bằng giây.
    Fixed(i64),
    Region(Arc<TimeZone>),
}

impl Zone {
    fn to_utc(&self, local: i64) -> i64 {
        match self {
            Self::Fixed(offset) => local - offset,
            Self::Region(zone) => zone.local_to_utc(local),
        }
    }

    fn offset_at(&self, utc: i64) -> i64 {
        match self {
            Self::Fixed(offset) => *offset,
            Self::Region(zone) => zone.offset_at(utc),
        }
    }
}

/// Như `ZoneOffset.of` với chuỗi bắt đầu bằng dấu, trả số giây.
fn parse_offset(id: &[u8]) -> Option<i64> {
    let (&sign, body) = id.split_first()?;
    let sign = match sign {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let number = |pair: &[u8]| match pair {
        [a, b] if a.is_ascii_digit() && b.is_ascii_digit() => {
            Some(i64::from(a - b'0') * 10 + i64::from(b - b'0'))
        }
        _ => None,
    };
    let (hours, minutes, seconds) = match body {
        [h] if h.is_ascii_digit() => (i64::from(h - b'0'), 0, 0),
        [a, b] => (number(&[*a, *b])?, 0, 0),
        [a, b, c, d] => (number(&[*a, *b])?, number(&[*c, *d])?, 0),
        [a, b, b':', c, d] => (number(&[*a, *b])?, number(&[*c, *d])?, 0),
        [a, b, c, d, e, f] => (number(&[*a, *b])?, number(&[*c, *d])?, number(&[*e, *f])?),
        [a, b, b':', c, d, b':', e, f] => {
            (number(&[*a, *b])?, number(&[*c, *d])?, number(&[*e, *f])?)
        }
        _ => return None,
    };
    let total = hours * 3600 + minutes * 60 + seconds;
    (minutes < 60 && seconds < 60 && total <= 18 * 3600).then_some(sign * total)
}

/// Hai phép thay `singleHourTz` và `singleMinuteTz` của `getZoneId`.
fn normalize(id: &str) -> String {
    let mut bytes = id.as_bytes().to_vec();
    let sign = |b: u8| b == b'+' || b == b'-';
    let single_hour = bytes
        .windows(3)
        .position(|w| matches!(w, [s, h, b':'] if sign(*s) && h.is_ascii_digit()));
    if let Some(at) = single_hour {
        bytes.insert(at + 1, b'0');
    }
    if let [.., s, a, b, b':', m] = bytes[..] {
        if sign(s) && a.is_ascii_digit() && b.is_ascii_digit() && m.is_ascii_digit() {
            bytes.insert(bytes.len() - 1, b'0');
        }
    }
    // Chỉ chèn chữ số ASCII nên chuỗi vẫn hợp lệ.
    String::from_utf8(bytes).unwrap_or_else(|_| id.to_owned())
}

/// Tra múi giờ, nhớ tên vừa hỏi để không gọi JVM liên tục.
struct ZoneResolver {
    lookup: ZoneLookup,
    last: Option<(String, Option<Arc<TimeZone>>)>,
}

impl ZoneResolver {
    /// `None` khi Java không nhận chuỗi này.
    fn resolve(&mut self, text: &[u8]) -> Result<Option<Zone>> {
        // Byte ngoài ASCII không thể nằm trong tên múi giờ hợp lệ.
        let Ok(text) = std::str::from_utf8(text) else {
            return Ok(None);
        };
        if !text.is_ascii() {
            return Ok(None);
        }
        let id = normalize(text.trim_matches(|c: char| c <= ' '));
        if id == "Z" {
            return Ok(Some(Zone::Fixed(0)));
        }
        if id.len() <= 1 || id.starts_with(['+', '-']) {
            return Ok(parse_offset(id.as_bytes()).map(Zone::Fixed));
        }
        let rest = ["UTC", "GMT", "UT"]
            .iter()
            .find_map(|prefix| id.strip_prefix(prefix));
        match rest {
            Some("") => return Ok(Some(Zone::Fixed(0))),
            Some(rest) if rest.starts_with(['+', '-']) => {
                return Ok(parse_offset(rest.as_bytes()).map(Zone::Fixed));
            }
            _ => {}
        }
        let region = id.starts_with(|c: char| c.is_ascii_alphabetic())
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"~/._+-".contains(&b));
        if !region {
            return Ok(None);
        }
        let zone = match &self.last {
            Some((name, zone)) if *name == id => zone.clone(),
            _ => {
                let zone = (self.lookup)(&id)?;
                self.last = Some((id, zone.clone()));
                zone
            }
        };
        Ok(zone.map(Zone::Region))
    }
}

/// Đổi một chuỗi sang micro giây, `None` khi chuỗi không hợp lệ hoặc tràn.
/// `session` là `None` khi đích là TIMESTAMP_NTZ.
fn parse(
    text: &[u8],
    session: Option<&Zone>,
    now: i64,
    resolver: &mut ZoneResolver,
) -> Result<Option<i64>> {
    let Some(fields) = split(text) else {
        return Ok(None);
    };
    // Tên múi giờ sai làm hỏng cả chuỗi, kể cả khi đích bỏ qua múi giờ.
    let written = match fields.zone {
        Some(text) => match resolver.resolve(text)? {
            Some(zone) => Some(zone),
            None => return Ok(None),
        },
        None => None,
    };
    let [year, month, day, hour, minute, second, micros, _] = fields.segments;
    let Some(time) = second_of_day(hour, minute, second) else {
        return Ok(None);
    };
    let zone = session.map(|session| written.as_ref().unwrap_or(session));
    let days = if fields.just_time {
        // TIMESTAMP_NTZ không nhận chuỗi chỉ có giờ.
        zone.map(|zone| (now + zone.offset_at(now)).div_euclid(SECONDS_PER_DAY))
    } else {
        epoch_day(year, month, day)
    };
    let Some(days) = days else {
        return Ok(None);
    };
    let local = days * SECONDS_PER_DAY + time;
    let seconds = zone.map_or(local, |zone| zone.to_utc(local));
    let value = i128::from(seconds) * i128::from(MICROS) + i128::from(micros);
    Ok(i64::try_from(value).ok())
}

impl SparkExpr for StringTimestampExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        self.mode == EvalMode::Ansi || self.child.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let child = self.child.evaluate(batch)?;
        let input = child.as_binary::<i32>();
        let session = self.zone.clone().map(Zone::Region);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(EngineError::internal)?;
        let now = i64::try_from(now.as_secs()).map_err(EngineError::internal)?;
        let mut resolver = ZoneResolver {
            lookup: self.lookup,
            last: None,
        };
        let mut builder = PrimitiveBuilder::<TimestampMicrosecondType>::with_capacity(input.len());
        for (row, text) in input.iter().enumerate() {
            let Some(text) = text else {
                builder.append_null();
                continue;
            };
            match parse(text, session.as_ref(), now, &mut resolver)? {
                Some(value) => builder.append_value(value),
                None if self.mode == EvalMode::Ansi => {
                    return Err(EngineError::at_row(self.id, row, &[&child]));
                }
                None => builder.append_null(),
            }
        }
        Ok(Arc::new(
            builder.finish().with_data_type(self.data_type.clone()),
        ))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::BinaryArray;

    use super::*;
    use crate::expr::ColumnExpr;
    use crate::proto;

    /// 2020-01-02 03:04:05 tính như giờ UTC.
    const BASE: i64 = 1_577_934_245;

    fn lookup(name: &str) -> Result<Option<Arc<TimeZone>>> {
        if name != "Asia/Ho_Chi_Minh" {
            return Ok(None);
        }
        let rules = proto::TimeZoneRules {
            transitions: vec![],
            offsets: vec![25_200],
            repeats: false,
        };
        Ok(Some(Arc::new(TimeZone::new(&rules)?)))
    }

    fn run(mode: EvalMode, zoned: bool, values: &[&[u8]]) -> Result<Vec<Option<i64>>> {
        let array: ArrayRef = Arc::new(BinaryArray::from_vec(values.to_vec()));
        let batch = RecordBatch::try_from_iter([("c", array)])?;
        let child = Arc::new(ColumnExpr {
            index: 0,
            data_type: DataType::Binary,
        });
        let tz = zoned.then(|| "UTC".into());
        let to = DataType::Timestamp(TimeUnit::Microsecond, tz);
        let zone = Some(Arc::new(TimeZone::utc()));
        let result = cast(1, to, mode, child, zone, lookup)?.evaluate(&batch)?;
        Ok(result
            .as_primitive::<TimestampMicrosecondType>()
            .iter()
            .collect())
    }

    #[test]
    fn mui_gio_trong_chuoi() {
        let at = |offset: i64| Some((BASE - offset) * MICROS);
        let cases: [(&[u8], Option<i64>); 12] = [
            (b" 2020-01-02 03:04:05 ", at(0)),
            (b"2020-01-02T03:04:05Z", at(0)),
            (b"2020-01-02 03:04:05+07:00", at(25_200)),
            (b"2020-01-02 03:04:05 +7:00", at(25_200)),
            (b"2020-01-02 03:04:05+07:3", at(25_380)),
            (b"2020-01-02 03:04:05 UTC+7", at(25_200)),
            (b"2020-01-02 03:04:05GMT-0130", at(-5400)),
            (b"2020-01-02 03:04:05 Asia/Ho_Chi_Minh", at(25_200)),
            (b"2020-01-02 03:04:05 asia/ho_chi_minh", None),
            (b"2020-01-02 03:04:05+19:00", None),
            (b"2020-01-02 03:04:05 z", None),
            (b"2020-01-02 03:04:05\xff", None),
        ];
        for (text, expected) in cases {
            assert_eq!(run(EvalMode::Legacy, true, &[text]).unwrap(), [expected]);
        }
    }

    #[test]
    fn cac_dang_thieu_va_sai() {
        let values: [&[u8]; 7] = [
            b"2020-01-02 03:04:05.1234567899",
            b"2020",
            b"+002020-1-2 3:4:5.1",
            b"2021-02-29",
            b"2020-01-02 24:00:00",
            b"2020-01-02T",
            b"+300000-01-01",
        ];
        let year = 1_577_836_800 * MICROS;
        let expected = [
            Some(BASE * MICROS + 123_456),
            Some(year),
            Some(BASE * MICROS + 100_000),
            None,
            None,
            None,
            None,
        ];
        assert_eq!(run(EvalMode::Legacy, true, &values).unwrap(), expected);
    }

    #[test]
    fn ntz_bo_mui_gio_va_ansi_bao_loi() {
        let values: [&[u8]; 2] = [b"2020-01-02 03:04:05+07:00", b"03:04:05"];
        let result = run(EvalMode::Try, false, &values).unwrap();
        assert_eq!(result, [Some(BASE * MICROS), None]);
        let error = run(EvalMode::Ansi, false, &values).unwrap_err();
        assert!(matches!(error, EngineError::Row(e) if e.row == 1));
    }
}
