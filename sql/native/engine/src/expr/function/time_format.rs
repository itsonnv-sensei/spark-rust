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

//! Đọc và viết thời gian theo mẫu như `DateTimeFormatter`. Tập mẫu khớp `TimeFormatSerde`.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, Int16Array, Int64Array, PrimitiveBuilder, RecordBatch,
    StructArray, TimestampMicrosecondArray,
};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Date32Type, Int64Type, TimeUnit, TimestampMicrosecondType};

use super::time_pattern::{run_length, Failure, Offset, Parts, Pattern, MONTHS, SECONDS_PER_DAY};
use super::{Call, Kernel, KernelError};
use crate::error::{EngineError, Result};
use crate::expr::string_time::epoch_day;
use crate::expr::{ExprRef, SparkExpr, TimeZone};
use crate::proto::literal::Value;
use crate::proto::scalar_function::Function;
use crate::proto::EvalMode;
use crate::types::struct_type;

const MICROS: i64 = 1_000_000;
const NANOS: i64 = 1_000_000_000;

const WEEKDAYS: [&str; 7] = [
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
];
const QUARTERS: [&str; 4] = ["1st quarter", "2nd quarter", "3rd quarter", "4th quarter"];

/// Mẫu của dateFormat, timestampFormat khi đọc JSON và CSV.
#[derive(Debug)]
pub(crate) struct DateTimePattern(Pattern);

impl DateTimePattern {
    pub(crate) fn new(pattern: &[u8]) -> Option<Self> {
        Pattern::new(pattern).map(Self)
    }

    /// Số ngày từ 1970-01-01, None khi chuỗi không khớp.
    pub(crate) fn date(&self, text: &[u8]) -> Option<i64> {
        let parts = self.0.read(text).ok()?;
        i32::try_from(parts.local.div_euclid(SECONDS_PER_DAY))
            .ok()
            .map(i64::from)
    }

    /// Micro giây từ 1970, `zone` là None cho TIMESTAMP_NTZ.
    pub(crate) fn timestamp(&self, zone: Option<&TimeZone>, text: &[u8]) -> Option<i64> {
        let parts = self.0.read(text).ok()?;
        // Bản NTZ của CSV và JSON báo lỗi khi chuỗi có múi giờ nên để Spark đọc.
        if zone.is_none() && parts.offset.is_some() {
            return None;
        }
        instant(&parts, zone, false).map(|(micros, _)| micros)
    }
}

/// Mẫu đọc TIME, chỉ gồm trường giờ, phút, giây và phần lẻ.
#[derive(Debug)]
pub(super) struct TimePattern(Pattern);

impl TimePattern {
    pub(super) fn new(pattern: &[u8]) -> Option<Self> {
        Pattern::new(pattern)
            .filter(Pattern::is_plain_time)
            .map(Self)
    }

    /// Số nano giây trong ngày, `None` khi chuỗi không khớp.
    pub(super) fn parse(&self, text: &[u8]) -> Option<i64> {
        let parts = self.0.read(text).ok()?;
        Some(parts.local * NANOS + parts.nanos)
    }
}

/// Micro giây và nano dưới micro của giờ đã đọc, `None` khi tràn số. `zone` là None cho NTZ.
fn instant(parts: &Parts, zone: Option<&TimeZone>, nanos: bool) -> Option<(i64, i16)> {
    let seconds = match (zone, parts.offset) {
        (None, _) => parts.local,
        (Some(_), Some(offset)) => parts.local - offset,
        (Some(zone), None) => zone.local_to_utc(parts.local),
    };
    let fraction = parts.nanos / 1_000;
    let micros = if zone.is_some() && !nanos {
        // Java nhân trước rồi mới cộng phần micro giây.
        seconds.checked_mul(MICROS)?.checked_add(fraction)?
    } else {
        let micros = i128::from(seconds) * i128::from(MICROS) + i128::from(fraction);
        i64::try_from(micros).ok()?
    };
    Some((micros, i16::try_from(parts.nanos % 1_000).ok()?))
}

/// Kiểu kết quả của phép đọc chuỗi.
#[derive(Debug)]
enum Output {
    /// TIMESTAMP hoặc TIMESTAMP_NTZ.
    Micros(DataType),
    /// `unix_timestamp` trả số giây.
    Seconds,
    /// TIMESTAMP nano giây với số chữ số lẻ từ 7 tới 9.
    Nanos(u32),
}

/// `to_timestamp` và `unix_timestamp` trên chuỗi.
#[derive(Debug)]
struct ParseKernel {
    pattern: Pattern,
    /// None khi kết quả không có múi giờ.
    zone: Option<Arc<TimeZone>>,
    ansi: bool,
    /// Chính sách EXCEPTION khi không báo lỗi: dòng hỏng phải để JVM thử bộ đọc cũ.
    retry: bool,
    output: Output,
}

impl ParseKernel {
    fn value(
        &self,
        row: usize,
        text: &[u8],
    ) -> std::result::Result<Option<(i64, i16)>, KernelError> {
        let parts = match self.pattern.read(text) {
            Ok(parts) => parts,
            Err(Failure::Unsure) => return Err(KernelError::Host),
            Err(Failure::Invalid) if self.retry => return Err(KernelError::Host),
            Err(Failure::Invalid) if !self.ansi => return Ok(None),
            Err(Failure::Invalid) => return Err(KernelError::Row(row)),
        };
        let nanos = matches!(self.output, Output::Nanos(_));
        // Tràn số là lỗi ở cả hai chế độ.
        instant(&parts, self.zone.as_deref(), nanos)
            .map(Some)
            .ok_or(KernelError::Row(row))
    }
}

/// STRUCT mà JVM khai cho timestamp nano giây, gồm micro giây và nano dưới micro.
fn nanos_type() -> DataType {
    struct_type(vec![DataType::Int64, DataType::Int16])
}

/// Cột STRUCT nano giây, phần nano cắt theo số chữ số lẻ.
fn nanos_array(
    values: &[Option<(i64, i16)>],
    precision: u32,
) -> std::result::Result<ArrayRef, KernelError> {
    let step: i16 = match precision {
        7 => 100,
        8 => 10,
        _ => 1,
    };
    let DataType::Struct(fields) = nanos_type() else {
        return Err(EngineError::internal("kết quả nano giây phải là STRUCT").into());
    };
    let micros: Vec<i64> = values.iter().map(|v| v.map_or(0, |v| v.0)).collect();
    let nanos: Vec<i16> = values
        .iter()
        .map(|v| v.map_or(0, |v| v.1 - v.1 % step))
        .collect();
    let valid: Vec<bool> = values.iter().map(Option::is_some).collect();
    let children: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(micros)),
        Arc::new(Int16Array::from(nanos)),
    ];
    let array = StructArray::try_new(fields, children, Some(NullBuffer::from(valid)))?;
    Ok(Arc::new(array))
}

impl Kernel for ParseKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        _nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("hàm thiếu đối số"))?
            .as_binary::<i32>();
        let values = input
            .iter()
            .enumerate()
            .map(|(row, text)| text.map_or(Ok(None), |text| self.value(row, text)))
            .collect::<std::result::Result<Vec<_>, KernelError>>()?;
        let micros = values.iter().map(|v| v.map(|v| v.0));
        Ok(match &self.output {
            Output::Micros(data_type) => {
                let array: TimestampMicrosecondArray = micros.collect();
                Arc::new(array.with_data_type(data_type.clone()))
            }
            Output::Seconds => {
                // Chia bỏ phần lẻ về phía 0 như Java.
                let array: Int64Array = micros.map(|v| v.map(|v| v / MICROS)).collect();
                Arc::new(array)
            }
            Output::Nanos(precision) => nanos_array(&values, *precision)?,
        })
    }
}

/// `unix_timestamp` trên DATE, TIMESTAMP, TIMESTAMP_NTZ. Spark không tính đối số định dạng.
#[derive(Debug)]
struct EpochSeconds {
    id: u32,
    input: ExprRef,
    /// Chỉ tính khi báo lỗi, để gửi đủ giá trị các con về JVM.
    format: ExprRef,
    /// Chỉ có khi đầu vào là DATE.
    zone: Option<Arc<TimeZone>>,
}

impl SparkExpr for EpochSeconds {
    fn data_type(&self) -> &DataType {
        &DataType::Int64
    }

    fn can_raise(&self) -> bool {
        self.zone.is_some() || self.input.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let input = self.input.evaluate(batch)?;
        let mut builder = PrimitiveBuilder::<Int64Type>::with_capacity(input.len());
        let Some(zone) = &self.zone else {
            // Chia bỏ phần lẻ về phía 0 như Java.
            for value in input.as_primitive::<TimestampMicrosecondType>() {
                builder.append_option(value.map(|v| v / MICROS));
            }
            return Ok(Arc::new(builder.finish()));
        };
        for (row, days) in input.as_primitive::<Date32Type>().iter().enumerate() {
            let Some(days) = days else {
                builder.append_null();
                continue;
            };
            let seconds = zone.start_of_day(i64::from(days));
            if seconds.checked_mul(MICROS).is_none() {
                let format = self.format.evaluate(batch)?;
                return Err(EngineError::at_row(self.id, row, &[&input, &format]));
            }
            builder.append_value(seconds);
        }
        Ok(Arc::new(builder.finish()))
    }
}

/// Trường số khi viết.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Part {
    Month,
    Day,
    DayOfYear,
    Quarter,
    /// H, từ 0 tới 23.
    Hour,
    /// k, từ 1 tới 24.
    ClockHour,
    /// h, từ 1 tới 12.
    HalfClockHour,
    /// K, từ 0 tới 11.
    HalfHour,
    Minute,
    Second,
}

/// Phần của mẫu dùng để viết.
#[derive(Debug, Clone, PartialEq)]
enum Piece {
    Text(Vec<u8>),
    /// Từ bốn chữ y trở lên thì năm vượt độ rộng có dấu cộng.
    Year {
        min: usize,
        plus: bool,
    },
    /// Mẫu yy lấy hai chữ số cuối.
    ShortYear,
    Number {
        part: Part,
        min: usize,
    },
    /// Số chữ số của phần lẻ giây.
    Fraction(usize),
    MonthName {
        full: bool,
    },
    DayName {
        full: bool,
    },
    /// QQQ và QQQQ.
    QuarterName {
        full: bool,
    },
    HalfDay,
    /// Độ lệch dạng số của các chữ X, x, Z.
    Offset(Offset),
    /// Độ lệch dạng GMT của O, OOOO và ZZZZ.
    LocalOffset {
        full: bool,
    },
}

impl Piece {
    /// Số byte dài nhất mà phần này viết ra.
    fn width(&self) -> usize {
        match self {
            Self::Text(text) => text.len(),
            Self::Year { .. } => 7,
            Self::ShortYear | Self::HalfDay => 2,
            Self::Number { min, .. } => (*min).max(3),
            Self::Fraction(digits) => *digits,
            Self::MonthName { .. } | Self::DayName { .. } | Self::Offset(_) => 9,
            Self::QuarterName { .. } => 11,
            Self::LocalOffset { .. } => 12,
        }
    }

    fn needs_date(&self) -> bool {
        match self {
            Self::Year { .. } | Self::ShortYear => true,
            Self::MonthName { .. } | Self::DayName { .. } | Self::QuarterName { .. } => true,
            Self::Number { part, .. } => matches!(
                part,
                Part::Month | Part::Day | Part::DayOfYear | Part::Quarter
            ),
            Self::Text(_) | Self::Fraction(_) | Self::HalfDay => false,
            Self::Offset(_) | Self::LocalOffset { .. } => false,
        }
    }
}

/// Trường ứng với một cụm chữ cái giống nhau, `None` khi để Spark.
fn piece(letter: u8, count: usize) -> Option<Piece> {
    let number = |part, max| (count <= max).then_some(Piece::Number { part, min: count });
    match (letter, count) {
        (b'y', 2) => Some(Piece::ShortYear),
        (b'y', 1 | 3) => Some(Piece::Year {
            min: count,
            plus: false,
        }),
        (b'y', 4..=6) => Some(Piece::Year {
            min: count,
            plus: true,
        }),
        (b'M', 3 | 4) => Some(Piece::MonthName { full: count == 4 }),
        (b'M' | b'L', _) => number(Part::Month, 2),
        (b'Q', 3 | 4) => Some(Piece::QuarterName { full: count == 4 }),
        (b'Q' | b'q', _) => number(Part::Quarter, 2),
        (b'd', _) => number(Part::Day, 2),
        (b'D', _) => number(Part::DayOfYear, 3),
        (b'H', _) => number(Part::Hour, 2),
        (b'k', _) => number(Part::ClockHour, 2),
        (b'h', _) => number(Part::HalfClockHour, 2),
        (b'K', _) => number(Part::HalfHour, 2),
        (b'm', _) => number(Part::Minute, 2),
        (b's', _) => number(Part::Second, 2),
        (b'S', 1..=9) => Some(Piece::Fraction(count)),
        (b'E', 1..=4) => Some(Piece::DayName { full: count == 4 }),
        (b'a', 1) => Some(Piece::HalfDay),
        _ => None,
    }
}

/// Độ lệch múi giờ của các chữ X, x, Z, O.
fn zone_piece(letter: u8, count: usize) -> Option<Piece> {
    match (letter, count) {
        (b'O', 1) => Some(Piece::LocalOffset { full: false }),
        (b'O' | b'Z', 4) => Some(Piece::LocalOffset { full: true }),
        _ => Offset::new(letter, count).map(Piece::Offset),
    }
}

/// Đoạn nháy đơn mở tại `at`, trả chữ bên trong và vị trí sau nó.
fn quoted(pattern: &[u8], at: usize) -> Option<(Vec<u8>, usize)> {
    let mut text = Vec::new();
    let mut next = at + 1;
    loop {
        let byte = *pattern.get(next)?;
        next += 1;
        if byte != b'\'' {
            text.push(byte);
        } else if pattern.get(next) == Some(&b'\'') {
            text.push(b'\'');
            next += 1;
        } else {
            break;
        }
    }
    // Hai nháy liền nhau là một dấu nháy.
    if next == at + 2 {
        text.push(b'\'');
    }
    Some((text, next))
}

/// Dựng mẫu viết như `appendPattern`. Chữ múi giờ và ngoặc vuông chỉ nhận khi có `zone`.
fn compile_writer(pattern: &[u8], zone: Option<&str>) -> Option<Vec<Piece>> {
    let mut pieces = Vec::new();
    let mut depth = 0_usize;
    let mut at = 0;
    while let Some(&first) = pattern.get(at) {
        if first == b'\'' {
            let (text, next) = quoted(pattern, at)?;
            pieces.push(Piece::Text(text));
            at = next;
        } else if first.is_ascii_alphabetic() {
            let length = run_length(pattern, at);
            let found = match (first, length, zone) {
                (b'V', 2, Some(id)) if !id.is_empty() => Piece::Text(id.as_bytes().to_vec()),
                (b'X' | b'x' | b'Z' | b'O', _, Some(_)) => zone_piece(first, length)?,
                _ => piece(first, length)?,
            };
            pieces.push(found);
            at += length;
        } else if zone.is_some() && first == b'[' {
            // Mọi trường của một thời điểm đều có nên đoạn tuỳ chọn luôn được viết.
            depth += 1;
            at += 1;
        } else if zone.is_some() && first == b']' {
            depth = depth.checked_sub(1)?;
            at += 1;
        } else if b"[]{}#".contains(&first) {
            return None;
        } else {
            pieces.push(Piece::Text(vec![first]));
            at += 1;
        }
    }
    (!pieces.is_empty()).then_some(pieces)
}

/// Mẫu viết DATE, TIMESTAMP đã dựng sẵn cho CSV.
#[derive(Debug, Clone)]
pub(super) struct WritePattern(Vec<Piece>);

impl WritePattern {
    pub(super) fn new(pattern: &[u8]) -> Option<Self> {
        compile_writer(pattern, None).map(Self)
    }

    pub(super) fn write(&self, out: &mut Vec<u8>, local_seconds: i64, nanos: i64) {
        let time = local_of(local_seconds, nanos, 0);
        for piece in &self.0 {
            write_piece(out, piece, &time);
        }
    }
}

/// Một thời điểm theo giờ địa phương.
struct Local {
    /// Ngày tính từ 1970-01-01, TIME không có ngày.
    days: i64,
    /// Năm, tháng, ngày của `days`.
    date: (i64, i64, i64),
    /// Giây trong ngày.
    second: i64,
    nanos: i64,
    /// Độ lệch so với UTC tính bằng giây.
    offset: i64,
}

/// Ghi số không âm, đệm số 0 cho đủ `min` chữ số.
fn write_number(out: &mut Vec<u8>, value: u64, min: usize) {
    let mut digits = [b'0'; 20];
    let mut at = digits.len();
    let mut rest = value;
    while rest > 0 {
        at -= 1;
        digits[at] = b'0' + (rest % 10) as u8;
        rest /= 10;
    }
    let start = at.min(digits.len().saturating_sub(min));
    out.extend_from_slice(&digits[start..]);
}

/// Thêm phần phút hoặc giây hai chữ số của độ lệch.
fn write_part(out: &mut Vec<u8>, value: u64, colon: bool) {
    if colon {
        out.push(b':');
    }
    write_number(out, value, 2);
}

/// Giờ, phút, giây của độ lệch không kể dấu.
fn offset_fields(total: i64) -> (u64, u64, u64) {
    let absolute = total.unsigned_abs();
    (absolute / 3600 % 100, absolute / 60 % 60, absolute % 60)
}

/// Độ lệch dạng số như `OffsetIdPrinterParser`.
fn write_offset(out: &mut Vec<u8>, total: i64, offset: &Offset) {
    let (hours, minutes, seconds) = offset_fields(total);
    let start = out.len();
    out.push(if total < 0 { b'-' } else { b'+' });
    write_number(out, hours, 2);
    let mut shown = hours;
    if !offset.short || minutes > 0 {
        write_part(out, minutes, offset.colon);
        shown += minutes;
        if offset.seconds && seconds > 0 {
            write_part(out, seconds, offset.colon);
            shown += seconds;
        }
    }
    // Mọi phần in ra đều bằng 0 thì thay bằng chữ dành cho độ lệch 0.
    if shown == 0 {
        out.truncate(start);
        out.extend_from_slice(offset.zero.as_bytes());
    }
}

/// Độ lệch dạng GMT như `LocalizedOffsetIdPrinterParser` với `Locale.US`.
fn write_local_offset(out: &mut Vec<u8>, total: i64, full: bool) {
    out.extend_from_slice(b"GMT");
    if total == 0 {
        return;
    }
    let (hours, minutes, seconds) = offset_fields(total);
    out.push(if total < 0 { b'-' } else { b'+' });
    write_number(out, hours, if full { 2 } else { 1 });
    if full || minutes > 0 || seconds > 0 {
        write_part(out, minutes, true);
    }
    if seconds > 0 {
        write_part(out, seconds, true);
    }
}

fn write_piece(out: &mut Vec<u8>, piece: &Piece, time: &Local) {
    let (year, month, day) = time.date;
    let hour = time.second / 3600;
    let quarter = (month - 1) / 3 + 1;
    match piece {
        Piece::Text(text) => out.extend_from_slice(text),
        Piece::Year { min, plus } => {
            // Độ rộng tối đa là sáu nên luỹ thừa không tràn.
            let limit = 10_u64.pow(u32::try_from(*min).unwrap_or(6).min(6));
            if year < 0 {
                out.push(b'-');
            } else if *plus && year.unsigned_abs() >= limit {
                out.push(b'+');
            }
            write_number(out, year.unsigned_abs(), *min);
        }
        Piece::ShortYear => write_number(out, year.unsigned_abs() % 100, 2),
        Piece::Number { part, min } => {
            let value = match part {
                Part::Month => month,
                Part::Day => day,
                Part::DayOfYear => time.days - epoch_day(year, 1, 1).unwrap_or(time.days) + 1,
                Part::Quarter => quarter,
                Part::Hour => hour,
                Part::ClockHour => (hour + 23) % 24 + 1,
                Part::HalfClockHour => (hour + 11) % 12 + 1,
                Part::HalfHour => hour % 12,
                Part::Minute => time.second / 60 % 60,
                Part::Second => time.second % 60,
            };
            // Mọi thành phần đều không âm
            write_number(out, value.unsigned_abs(), *min);
        }
        Piece::Fraction(digits) => {
            let shift = 9_usize.saturating_sub(*digits);
            let value = time.nanos / 10_i64.pow(u32::try_from(shift).unwrap_or(0));
            write_number(out, value.unsigned_abs(), *digits);
        }
        Piece::MonthName { full } => {
            let name = usize::try_from(month - 1)
                .ok()
                .and_then(|i| MONTHS.get(i))
                .copied()
                .unwrap_or_default();
            write_name(out, name, *full);
        }
        Piece::DayName { full } => {
            // 1970-01-01 là thứ Năm, chỉ số 0 là thứ Hai.
            let name = usize::try_from((time.days + 3).rem_euclid(7))
                .ok()
                .and_then(|i| WEEKDAYS.get(i))
                .copied()
                .unwrap_or_default();
            write_name(out, name, *full);
        }
        Piece::QuarterName { full: true } => {
            let name = usize::try_from(quarter - 1)
                .ok()
                .and_then(|i| QUARTERS.get(i))
                .copied()
                .unwrap_or_default();
            out.extend_from_slice(name.as_bytes());
        }
        Piece::QuarterName { full: false } => {
            out.push(b'Q');
            write_number(out, quarter.unsigned_abs(), 1);
        }
        Piece::HalfDay => out.extend_from_slice(if hour < 12 { b"AM" } else { b"PM" }),
        Piece::Offset(offset) => write_offset(out, time.offset, offset),
        Piece::LocalOffset { full } => write_local_offset(out, time.offset, *full),
    }
}

/// Tên ngắn theo `Locale.US` là ba chữ đầu.
fn write_name(out: &mut Vec<u8>, name: &str, full: bool) {
    let length = if full { name.len() } else { name.len().min(3) };
    out.extend_from_slice(name.as_bytes().get(..length).unwrap_or_default());
}

/// Viết mọi dòng không null. `time` đổi giá trị của cột thành giờ địa phương.
fn write_rows(
    values: &[i64],
    nulls: Option<&NullBuffer>,
    pieces: &[Piece],
    time: impl Fn(i64) -> Local,
) -> std::result::Result<ArrayRef, KernelError> {
    let width: usize = pieces.iter().map(Piece::width).sum();
    let size = values
        .len()
        .checked_mul(width)
        .filter(|&bytes| i32::try_from(bytes).is_ok())
        .ok_or(EngineError::BatchTooLarge)?;
    let mut builder = BinaryBuilder::with_capacity(values.len(), size);
    let mut text = Vec::with_capacity(width);
    for (row, &value) in values.iter().enumerate() {
        if nulls.is_some_and(|nulls| nulls.is_null(row)) {
            builder.append_null();
            continue;
        }
        let local = time(value);
        text.clear();
        for piece in pieces {
            write_piece(&mut text, piece, &local);
        }
        builder.append_value(&text);
    }
    Ok(Arc::new(builder.finish()))
}

/// Năm, tháng, ngày theo lịch Gregorian kéo dài, với `days` tính từ 1970-01-01.
fn civil_date(days: i64) -> (i64, i64, i64) {
    // Dời mốc về 0000-03-01 để ngày nhuận nằm cuối năm, mỗi chu kỳ 400 năm có 146097 ngày.
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let march_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * march_month + 2) / 5 + 1;
    let month = if march_month < 10 {
        march_month + 3
    } else {
        march_month - 9
    };
    let year = era * 400 + year_of_era + i64::from(month <= 2);
    (year, month, day)
}

fn local_of(seconds: i64, nanos: i64, offset: i64) -> Local {
    let days = seconds.div_euclid(SECONDS_PER_DAY);
    Local {
        days,
        date: civil_date(days),
        second: seconds.rem_euclid(SECONDS_PER_DAY),
        nanos,
        offset,
    }
}

/// Đơn vị của cột cần viết.
#[derive(Debug, Clone, Copy)]
enum Source {
    /// `from_unixtime`, số giây.
    Seconds,
    /// `date_format` trên TIMESTAMP.
    Micros,
    /// `date_format` trên TIME, số nano giây trong ngày.
    TimeNanos,
}

#[derive(Debug)]
struct FormatKernel {
    pieces: Vec<Piece>,
    source: Source,
    zone: Arc<TimeZone>,
}

impl Kernel for FormatKernel {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let input = args
            .first()
            .ok_or_else(|| EngineError::internal("hàm thiếu đối số"))?;
        let zone = &self.zone;
        let local = |utc: i64, nanos: i64| {
            let offset = zone.offset_at(utc);
            local_of(utc + offset, nanos, offset)
        };
        match self.source {
            Source::Micros => {
                let values = input.as_primitive::<TimestampMicrosecondType>().values();
                write_rows(values, nulls, &self.pieces, |micros| {
                    let nanos = micros.rem_euclid(MICROS) * 1_000;
                    local(micros.div_euclid(MICROS), nanos)
                })
            }
            Source::Seconds => {
                let values = input.as_primitive::<Int64Type>().values();
                write_rows(values, nulls, &self.pieces, |seconds| {
                    // Java nhân long nên quay vòng khi tràn, phần lẻ do tràn vẫn được viết.
                    let micros = seconds.wrapping_mul(MICROS);
                    let nanos = micros.rem_euclid(MICROS) * 1_000;
                    local(micros.div_euclid(MICROS), nanos)
                })
            }
            Source::TimeNanos => {
                let values = input.as_primitive::<Int64Type>().values();
                write_rows(values, nulls, &self.pieces, |nanos| {
                    local_of(nanos.div_euclid(NANOS), nanos.rem_euclid(NANOS), 0)
                })
            }
        }
    }
}

/// Byte của mẫu hằng ở đối số thứ hai.
fn constant(call: &Call) -> Option<&[u8]> {
    let literal = call.constants.get(1)?.as_ref()?;
    match &literal.value {
        Some(Value::Bytes(pattern)) => Some(pattern),
        _ => None,
    }
}

/// Dựng kernel viết. TIME không có ngày nên mẫu chỉ được chứa trường giờ.
fn format(call: Call, source: Source) -> Result<ExprRef> {
    let (zone, name) = match source {
        Source::TimeNanos => (Some(Arc::new(TimeZone::utc())), None),
        // `unit` mang tên múi giờ phiên để viết chữ VV.
        _ => (call.zone.clone(), Some(call.unit.as_str())),
    };
    let pieces = constant(&call)
        .and_then(|pattern| compile_writer(pattern, name))
        .filter(|pieces| {
            !matches!(source, Source::TimeNanos) || !pieces.iter().any(Piece::needs_date)
        });
    let (Some(pieces), Some(zone)) = (pieces, zone) else {
        return Err(call.unsupported());
    };
    let kernel = FormatKernel {
        pieces,
        source,
        zone,
    };
    Ok(call.null_intolerant(false, kernel))
}

/// Có cần múi giờ hay không và kiểu kết quả của phép đọc ra TIMESTAMP.
fn timestamp_output(call: &Call, result: &DataType) -> Option<(bool, Output)> {
    if let DataType::Timestamp(TimeUnit::Microsecond, tz) = result {
        return Some((tz.is_some(), Output::Micros(result.clone())));
    }
    // Bản nano giây: `index` là số chữ số lẻ, `unit` là họ LTZ hoặc NTZ.
    let precision = u32::try_from(call.index)
        .ok()
        .filter(|digits| (7..=9).contains(digits))?;
    let zoned = match call.unit.as_str() {
        "LTZ" => true,
        "NTZ" => false,
        _ => return None,
    };
    (*result == nanos_type()).then_some((zoned, Output::Nanos(precision)))
}

/// Dựng kernel đọc chuỗi, `zoned` là kết quả cần múi giờ phiên.
fn parser(call: Call, zoned: bool, output: Output) -> Result<ExprRef> {
    let zone = if zoned { call.zone.clone() } else { None };
    let pattern = constant(&call).and_then(Pattern::new);
    let (Some(pattern), true) = (pattern, zoned == zone.is_some()) else {
        return Err(call.unsupported());
    };
    let kernel = ParseKernel {
        pattern,
        zone,
        ansi: call.mode == EvalMode::Ansi,
        retry: call.count == 1,
        output,
    };
    // Năm quá lớn làm tràn số dù tắt ANSI.
    Ok(call.null_intolerant(true, kernel))
}

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::{Binary, Date32, Int64, Timestamp};
    const US: TimeUnit = TimeUnit::Microsecond;

    if !matches!(call.mode, EvalMode::Ansi | EvalMode::Legacy) {
        return Err(call.unsupported());
    }
    let types: Vec<DataType> = call.args.iter().map(|a| a.data_type().clone()).collect();
    match (call.function, types.as_slice(), &call.data_type) {
        (Function::ParseTimestamp, [Binary, Binary], result) => {
            let Some((zoned, output)) = timestamp_output(&call, result) else {
                return Err(call.unsupported());
            };
            parser(call, zoned, output)
        }
        (Function::ToUnixTimestamp, [Binary, Binary], Int64) => parser(call, true, Output::Seconds),
        (Function::ToUnixTimestamp, [from @ (Date32 | Timestamp(US, _)), Binary], Int64) => {
            let zone = match from {
                Date32 => match &call.zone {
                    Some(zone) => Some(Arc::clone(zone)),
                    None => return Err(call.unsupported()),
                },
                _ => None,
            };
            let [input, format] = call.args.as_slice() else {
                return Err(call.unsupported());
            };
            Ok(Arc::new(EpochSeconds {
                id: call.id,
                input: Arc::clone(input),
                format: Arc::clone(format),
                zone,
            }))
        }
        (Function::FromUnixtime, [Int64, Binary], Binary) => format(call, Source::Seconds),
        (Function::FormatTimestamp, [Timestamp(US, Some(_)), Binary], Binary) => {
            format(call, Source::Micros)
        }
        (Function::FormatTime, [Int64, Binary], Binary) => format(call, Source::TimeNanos),
        _ => Err(call.unsupported()),
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::Int16Type;

    use super::*;

    fn rendered(pattern: &str, zone: Option<&str>, time: &Local) -> String {
        let pieces = compile_writer(pattern.as_bytes(), zone).unwrap();
        let mut out = Vec::new();
        for piece in &pieces {
            write_piece(&mut out, piece, time);
        }
        String::from_utf8(out).unwrap()
    }

    fn written(pattern: &str, seconds: i64, nanos: i64) -> String {
        rendered(pattern, None, &local_of(seconds, nanos, 0))
    }

    // 2020-09-02 13:04:05.0000007 là thứ Tư, ngày thứ 246 của năm.
    #[test]
    fn viet_theo_mau() {
        let seconds = 18_507 * SECONDS_PER_DAY + 47_045;
        let cases = [
            ("y-M-d H:m:s", "2020-9-2 13:4:5"),
            ("yy MM dd", "20 09 02"),
            ("yyy|yyyyy", "2020|02020"),
            ("MMM MMMM E EEEE", "Sep September Wed Wednesday"),
            ("a h hh K KK k kk", "PM 1 01 1 01 13 13"),
            ("D DD DDD", "246 246 246"),
            ("S SSSSSSS", "0 0000007"),
            ("Q QQ QQQ QQQQ q qq", "3 03 Q3 3rd quarter 3 03"),
            ("L LL", "9 09"),
            ("'at' HH'h' '' 'o''clock' é", "at 13h ' o'clock é"),
        ];
        for (pattern, expected) in cases {
            assert_eq!(written(pattern, seconds, 700), expected, "{pattern}");
        }
        assert_eq!(written("h a k K", 0, 0), "12 AM 24 0");
        assert_eq!(written("yyyy-MM-dd HH:mm:ss", -1, 0), "1969-12-31 23:59:59");
    }

    // Theo SignStyle của appendPattern: chỉ từ bốn chữ y mới có dấu cộng.
    #[test]
    fn nam_ngoai_bon_chu_so() {
        let at_year = |year| epoch_day(year, 1, 1).unwrap() * SECONDS_PER_DAY;
        let large = written("y|yyy|yyyy|yyyyy|yy", at_year(12_345), 0);
        assert_eq!(large, "12345|12345|+12345|12345|45");
        assert_eq!(written("y|yyyy|yy", at_year(-5), 0), "-5|-0005|05");
    }

    // Theo datetime-formatting.sql.out, múi giờ America/Los_Angeles trước và sau năm 1883.
    #[test]
    fn do_lech_mui_gio() {
        for (offset, pattern, expected) in [
            (
                -28_378,
                "X XX XXX XXXX XXXXX",
                "-0752 -0752 -07:52 -075258 -07:52:58",
            ),
            (
                -28_378,
                "x xx xxx xxxx xxxxx",
                "-0752 -0752 -07:52 -075258 -07:52:58",
            ),
            (
                -28_378,
                "Z ZZ ZZZ ZZZZ ZZZZZ",
                "-0752 -0752 -0752 GMT-07:52:58 -07:52:58",
            ),
            (-28_378, "O OOOO", "GMT-7:52:58 GMT-07:52:58"),
            (-28_800, "X XX XXX", "-08 -0800 -08:00"),
            (-28_800, "O OOOO", "GMT-8 GMT-08:00"),
            (
                0,
                "X XXX x xx xxx Z ZZZZZ O OOOO",
                "Z Z +00 +0000 +00:00 +0000 Z GMT GMT",
            ),
            (19_800, "X XXX O", "+0530 +05:30 GMT+5:30"),
        ] {
            let time = local_of(0, 0, offset);
            let found = rendered(pattern, Some("UTC"), &time);
            assert_eq!(found, expected, "{offset} {pattern}");
        }
        let time = local_of(0, 0, 0);
        let found = rendered("[yyyy-MM-dd] VV", Some("America/Los_Angeles"), &time);
        assert_eq!(found, "1970-01-01 America/Los_Angeles");
    }

    #[test]
    fn mau_viet_ngoai_pham_vi() {
        for pattern in [
            "", "MMMMM", "EEEEE", "ddd", "HHH", "aa", "yyyyyyy", "uuuu", "G", "z", "F", "LLL",
            "qqq", "[HH]", "]", "#", "'T", "VV", "X", "O",
        ] {
            assert!(
                compile_writer(pattern.as_bytes(), None).is_none(),
                "{pattern}"
            );
        }
        assert!(compile_writer(b"VV", Some("")).is_none());
        for pattern in ["]", "OO", "XXXXXX", "V", "z", "{", "MMMMM"] {
            let found = compile_writer(pattern.as_bytes(), Some("UTC"));
            assert!(found.is_none(), "{pattern}");
        }
    }

    #[test]
    fn mau_cua_csv_va_json() {
        let pattern = DateTimePattern::new(b"yyyy-MM-dd HH:mm:ssXXX").unwrap();
        assert_eq!(pattern.timestamp(None, b"2020-01-02 03:04:05Z"), None);
        let utc = TimeZone::utc();
        let expected = (18_263 * SECONDS_PER_DAY + 11_045 - 25_200) * MICROS;
        let found = pattern.timestamp(Some(&utc), b"2020-01-02 03:04:05+07:00");
        assert_eq!(found, Some(expected));
        assert_eq!(pattern.date(b"2020-01-02 03:04:05Z"), Some(18_263));
    }

    // Tràn số giống Math.multiplyExact của Java.
    #[test]
    fn nam_qua_lon_bi_tran() {
        let pattern = DateTimePattern::new(b"yyyy").unwrap();
        assert_eq!(pattern.timestamp(None, b"+300000"), None);
        assert!(pattern.timestamp(None, b"+12020").is_some());
        assert_eq!(pattern.timestamp(None, b"-0000"), None);
    }

    #[test]
    fn cat_phan_nano_theo_do_chinh_xac() {
        let array = nanos_array(&[Some((5, 789)), None], 7).unwrap();
        let parts = array.as_struct();
        assert_eq!(parts.column(1).as_primitive::<Int16Type>().value(0), 700);
        assert!(array.is_null(1));
    }
}
