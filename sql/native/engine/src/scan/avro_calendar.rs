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

//! Chọn cách đổi lịch cho một file Avro và giải mã thử các khối ngay lúc mở.

use arrow::datatypes::Fields;

use super::avro::container::{self, Block, Header};
use super::avro::decode::{decode_record, Column, Context, Input, Step};
use super::ScanFile;
use crate::error::{EngineError, Result};
use crate::proto;
use crate::rebase::{self, FileCalendar, Rules};

/// Số dòng giải mã thử giữa hai lần kiểm tra huỷ.
const CANCEL_ROWS: usize = 1024;
/// Bỏ các cột giải mã thử khi đã đủ số byte này.
const BATCH_BYTES: usize = 64 * 1024 * 1024;

/// Cách đổi lịch theo metadata của file, None khi kế hoạch không kèm chế độ.
pub(super) fn file_rules(plan: &proto::AvroScan, header: &Header) -> Result<Option<Rules>> {
    let Some(read) = &plan.rebase else {
        return Ok(None);
    };
    let text = |key: &str| header.meta(key).map(String::from_utf8_lossy);
    let version = text("org.apache.spark.version");
    let zone = text("org.apache.spark.timeZone");
    let calendar = FileCalendar {
        version: version.as_deref(),
        legacy_datetime: header.meta("org.apache.spark.legacyDateTime").is_some(),
        legacy_int96: false,
        zone: zone.as_deref(),
    };
    Rules::new(read, &calendar).map(Some).ok_or_else(|| {
        EngineError::UnsupportedFile("Avro: không xác định được lịch của file".to_string())
    })
}

/// Giải mã thử mọi khối lúc mở vì lỗi giữa chừng không giao lại cho Spark được.
/// `record` là các bước đọc và cột thiếu.
pub(super) fn check_values(
    file: &ScanFile,
    header: &Header,
    blocks: &[Block],
    record: (&[Step], &[usize]),
    fields: &Fields,
    seed: Option<i32>,
) -> Result<()> {
    let codec = header.codec()?;
    let zone = header
        .meta("org.apache.spark.timeZone")
        .map(String::from_utf8_lossy)
        .unwrap_or_default();
    let (steps, missing) = record;
    let refuse = |error: &str| match error {
        rebase::NEEDS_TABLE => {
            EngineError::UnsupportedFile(format!("{}{zone}", rebase::ZONE_REQUEST))
        }
        other => EngineError::UnsupportedFile(format!("Avro: {other}")),
    };
    for &block in blocks {
        let data = file.read(block.offset, block.length)?;
        let data = container::decompress(codec, data).map_err(|e| file.error(e))?;
        let mut input = Input::new(&data);
        let mut remaining = block.records;
        while remaining > 0 {
            if file.source.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            let mut columns = fields
                .iter()
                .map(|field| Column::new(field.data_type()))
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|e| file.error(e))?;
            let mut context = Context { seed, used: 0 };
            let mut rows = 0;
            while remaining > 0 && rows < CANCEL_ROWS && context.used < BATCH_BYTES {
                decode_record(steps, missing, &mut input, &mut columns, &mut context)
                    .map_err(refuse)?;
                remaining -= 1;
                rows += 1;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field};

    use super::super::avro::decode::Action;
    use super::*;
    use crate::rebase::Rebase;
    use crate::scan::ByteSource;

    struct Memory(Vec<u8>);

    impl ByteSource for Memory {
        fn read_at(&self, offset: u64, buffer: &mut [u8]) -> std::result::Result<(), String> {
            let start = offset as usize;
            let data = self
                .0
                .get(start..start + buffer.len())
                .ok_or("đọc ngoài file")?;
            buffer.copy_from_slice(data);
            Ok(())
        }
    }

    /// Số zigzag của đặc tả Avro.
    fn long(value: i64) -> Vec<u8> {
        let mut bits = ((value << 1) ^ (value >> 63)) as u64;
        let mut out = Vec::new();
        while bits >= 0x80 {
            out.push(bits as u8 | 0x80);
            bits >>= 7;
        }
        out.push(bits as u8);
        out
    }

    fn text(value: &str) -> Vec<u8> {
        let mut out = long(value.len() as i64);
        out.extend(value.as_bytes());
        out
    }

    /// File không nén của Spark bản `version`, có một khối một dòng kiểu int.
    fn scan_file(version: &str, value: i64) -> ScanFile {
        let mut data = b"Obj\x01".to_vec();
        data.extend(long(2));
        data.extend(text("avro.schema"));
        data.extend(text("\"int\""));
        data.extend(text("org.apache.spark.version"));
        data.extend(text(version));
        data.extend(long(0));
        data.extend([7; 16]);
        let row = long(value);
        data.extend(long(1));
        data.extend(long(row.len() as i64));
        data.extend(row);
        data.extend([7; 16]);
        ScanFile {
            size: data.len() as u64,
            source: Arc::new(Memory(data)),
            path: "t.avro".to_string(),
        }
    }

    /// `DataSourceUtils.getRebaseSpec`: phiên bản từ 3.0.0 không có khoá lịch cũ là lịch mới.
    #[test]
    fn chon_lich_theo_metadata_cua_file() {
        let plan = proto::AvroScan {
            rebase: Some(proto::RebaseRead {
                datetime_mode: proto::RebaseMode::Exception.into(),
                int96_mode: proto::RebaseMode::Exception.into(),
                last_switch_micros: 0,
                table: None,
            }),
            ..Default::default()
        };
        for (version, expected) in [
            ("2.4.8", Rebase::Legacy(None)),
            ("3.5.0", Rebase::Corrected),
        ] {
            let file = scan_file(version, 0);
            let header = container::read_header(&file).unwrap();
            let rules = file_rules(&plan, &header).unwrap().unwrap();
            assert_eq!(rules.datetime, expected, "{version}");
        }
    }

    /// `localRebaseJulianToGregorianDays`: ngày trước 0001-01-01 nằm ngoài bảng.
    #[test]
    fn ngay_ngoai_bang_thi_giao_file_cho_spark() {
        for (day, accepted) in [(-141_704, true), (-719_165, false)] {
            let file = scan_file("2.4.8", day);
            let header = container::read_header(&file).unwrap();
            let codec = header.codec().unwrap();
            let blocks = container::blocks(&file, &header, codec, 0, file.size).unwrap();
            let steps = [Step::Read(0, Action::DateRebased(Rebase::Legacy(None)))];
            let fields: Fields = vec![Field::new("d", DataType::Date32, true)].into();
            let result = check_values(&file, &header, &blocks, (&steps, &[]), &fields, None);
            assert_eq!(result.is_ok(), accepted, "{day}");
        }
    }
}
