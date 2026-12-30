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

//! Ghép một stripe gồm chỉ mục dòng, các stream dữ liệu và footer, kèm nén theo khối.

use std::io::Write;

use arrow::array::{Array, ArrayRef};
use prost::Message;

use super::calendar::HybridCalendar;
use super::column::{self, Encoded, Mark};
use super::stats::{Detail, Stats};
use crate::error::{EngineError, Result};
use crate::proto;
use crate::scan::orc::proto as orc;

const ROW_INDEX: i32 = 6;
/// Mức nén mặc định của ZSTD.
const ZSTD_LEVEL: i32 = 3;

#[derive(Clone, PartialEq, ::prost::Message)]
pub(super) struct RowIndexEntry {
    #[prost(uint64, repeated, tag = "1")]
    pub positions: Vec<u64>,
    #[prost(message, optional, tag = "2")]
    pub statistics: Option<orc::ColumnStatistics>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub(super) struct RowIndex {
    #[prost(message, repeated, tag = "1")]
    pub entry: Vec<RowIndexEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Codec {
    None,
    Zlib,
    Snappy,
    Lz4,
    Zstd,
}

impl Codec {
    /// Số của CompressionKind trong orc_proto.
    pub fn from_number(number: u32) -> Result<Self> {
        Ok(match number {
            0 => Self::None,
            1 => Self::Zlib,
            2 => Self::Snappy,
            4 => Self::Lz4,
            5 => Self::Zstd,
            other => {
                return Err(EngineError::internal(format!(
                    "OrcWrite chưa nén được kiểu {other}"
                )))
            }
        })
    }

    pub fn number(self) -> i32 {
        match self {
            Self::None => 0,
            Self::Zlib => 1,
            Self::Snappy => 2,
            Self::Lz4 => 4,
            Self::Zstd => 5,
        }
    }

    fn pack(self, chunk: &[u8]) -> Result<Vec<u8>> {
        Ok(match self {
            Self::None => chunk.to_vec(),
            Self::Zlib => {
                // ORC dùng deflate trần, không có phần đầu zlib
                let level = flate2::Compression::default();
                let mut encoder = flate2::write::DeflateEncoder::new(Vec::new(), level);
                encoder.write_all(chunk).map_err(EngineError::internal)?;
                encoder.finish().map_err(EngineError::internal)?
            }
            Self::Snappy => snap::raw::Encoder::new()
                .compress_vec(chunk)
                .map_err(EngineError::internal)?,
            Self::Lz4 => lz4_flex::block::compress(chunk),
            Self::Zstd => zstd::bulk::compress(chunk, ZSTD_LEVEL).map_err(EngineError::internal)?,
        })
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Compression {
    pub codec: Codec,
    /// Cỡ khối chưa nén, từ 1 tới 2^23 - 1.
    pub block_size: usize,
}

impl Compression {
    /// Thêm dữ liệu vào out. Trả vị trí đầu mỗi khối và cuối khối cuối, rỗng khi không nén.
    pub fn append(self, data: &[u8], out: &mut Vec<u8>) -> Result<Vec<u64>> {
        if self.codec == Codec::None {
            out.extend_from_slice(data);
            return Ok(Vec::new());
        }
        let start = out.len();
        let mut blocks = vec![0];
        for chunk in data.chunks(self.block_size) {
            let packed = self.codec.pack(chunk)?;
            // Khối không nhỏ đi thì giữ bản gốc
            let (body, original) = if packed.len() < chunk.len() {
                (packed.as_slice(), 0)
            } else {
                (chunk, 1)
            };
            let header = body.len() << 1 | original;
            out.extend_from_slice(&header.to_le_bytes()[..3]);
            out.extend_from_slice(body);
            blocks.push((out.len() - start) as u64);
        }
        Ok(blocks)
    }

    /// Một message protobuf đã đóng khối.
    pub fn message(self, message: &impl Message) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.append(&message.encode_to_vec(), &mut out)?;
        Ok(out)
    }

    /// Vị trí của mark trong chỉ mục dòng.
    fn positions(self, mark: &Mark, blocks: &[u64], out: &mut Vec<u64>) {
        if self.codec == Codec::None {
            out.push(mark.offset as u64);
        } else {
            out.push(blocks[mark.offset / self.block_size]);
            out.push((mark.offset % self.block_size) as u64);
        }
        if mark.run {
            out.push(0);
        }
        out.extend(mark.bit);
    }
}

pub(super) struct Stripe {
    pub information: orc::StripeInformation,
    /// Thống kê của stripe theo thứ tự số cột.
    pub statistics: Vec<Stats>,
}

/// Thông số chung của mọi stripe trong một file.
pub(super) struct Layout<'a> {
    pub schema: &'a proto::OrcWriteType,
    pub compression: Compression,
    /// Số dòng của một mục chỉ mục, 0 là không ghi chỉ mục.
    pub stride: usize,
    pub calendar: &'a HybridCalendar,
    pub time_zone: &'a str,
}

/// Ghi một stripe có rows > 0 bắt đầu ở file_offset. `columns` theo thứ tự cột của gốc.
pub(super) fn write(
    layout: &Layout,
    columns: &[ArrayRef],
    rows: usize,
    file_offset: u64,
    out: &mut Vec<u8>,
) -> Result<Stripe> {
    let stride = if layout.stride == 0 {
        rows
    } else {
        layout.stride
    };
    let mut bounds: Vec<usize> = (0..rows).step_by(stride.max(1)).collect();
    bounds.push(rows);

    // Cột 0 là STRUCT gốc, không bao giờ null và không có stream
    let root = bounds
        .windows(2)
        .map(|pair| {
            let mut stats = Stats::new(Detail::Plain);
            stats.count = (pair[1] - pair[0]) as u64;
            stats
        })
        .collect();
    let mut encoded = vec![Encoded {
        encoding: column::DIRECT,
        dictionary_size: None,
        streams: Vec::new(),
        groups: root,
    }];
    for (node, array) in layout.schema.children.iter().zip(columns) {
        let array: &dyn Array = array.as_ref();
        column::encode(node, array, &bounds, layout.calendar, &mut encoded)?;
    }

    let compression = layout.compression;
    let (mut index, mut data) = (Vec::new(), Vec::new());
    let (mut index_streams, mut data_streams) = (Vec::new(), Vec::new());
    let mut encodings = Vec::with_capacity(encoded.len());
    let mut statistics = Vec::with_capacity(encoded.len());
    for (id, column) in encoded.into_iter().enumerate() {
        let id = u32::try_from(id).map_err(EngineError::internal)?;
        let mut positions = vec![Vec::new(); column.groups.len()];
        for stream in column.streams {
            let before = data.len();
            let blocks = compression.append(&stream.data, &mut data)?;
            data_streams.push(orc::Stream {
                kind: Some(stream.kind),
                column: Some(id),
                length: Some((data.len() - before) as u64),
            });
            for (entry, mark) in positions.iter_mut().zip(&stream.marks) {
                compression.positions(mark, &blocks, entry);
            }
        }
        if layout.stride > 0 {
            let entry = positions
                .into_iter()
                .zip(&column.groups)
                .map(|(positions, stats)| RowIndexEntry {
                    positions,
                    statistics: Some(stats.to_proto()),
                })
                .collect();
            let bytes = compression.message(&RowIndex { entry })?;
            index_streams.push(orc::Stream {
                kind: Some(ROW_INDEX),
                column: Some(id),
                length: Some(bytes.len() as u64),
            });
            index.extend_from_slice(&bytes);
        }
        encodings.push(orc::ColumnEncoding {
            kind: Some(column.encoding),
            dictionary_size: column.dictionary_size,
        });
        let mut groups = column.groups.into_iter();
        let mut total = groups
            .next()
            .ok_or_else(|| EngineError::internal("stripe không có dòng"))?;
        groups.for_each(|group| total.merge(&group));
        statistics.push(total);
    }

    index_streams.append(&mut data_streams);
    let footer = compression.message(&orc::StripeFooter {
        streams: index_streams,
        columns: encodings,
        writer_timezone: Some(layout.time_zone.to_string()),
        encryption: Vec::new(),
    })?;
    out.extend_from_slice(&index);
    out.extend_from_slice(&data);
    out.extend_from_slice(&footer);
    Ok(Stripe {
        information: orc::StripeInformation {
            offset: Some(file_offset),
            index_length: Some(index.len() as u64),
            data_length: Some(data.len() as u64),
            footer_length: Some(footer.len() as u64),
            number_of_rows: Some(rows as u64),
        },
        statistics,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vi_tri_theo_khoi_nen() {
        // Đặc tả ORC v1: vị trí trong stream nén gồm đầu khối và độ lệch trong khối
        let compression = Compression {
            codec: Codec::Zlib,
            block_size: 4,
        };
        // Dữ liệu ngắn không nén được nên mỗi khối là 3 byte đầu và bản gốc
        let mut out = Vec::new();
        let blocks = compression.append(&[1, 2, 3, 4, 5, 6], &mut out).unwrap();
        assert_eq!(blocks, [0, 7, 12]);
        assert_eq!(out[..3], [0x09, 0x00, 0x00]);
        let mut positions = Vec::new();
        let mark = Mark {
            offset: 5,
            run: true,
            bit: Some(3),
        };
        compression.positions(&mark, &blocks, &mut positions);
        assert_eq!(positions, [7, 1, 0, 3]);
    }
}
