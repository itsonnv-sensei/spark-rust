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

//! Đọc file ORC theo đặc tả ORC v1.
//!
//! Lịch cũ, múi giờ và đổi kiểu theo schema do toán tử gọi lo.

mod column;
mod compression;
pub(crate) mod proto;
mod prune;
mod rle;
mod stripe;

use std::fmt;

use arrow::datatypes::DataType;
use bytes::Bytes;
use prost::Message;

use self::compression::{ByteStream, Codec, Compression, MAX_BLOCK_SIZE};
use crate::error::{EngineError, Result};

pub(crate) use self::proto::ColumnStatistics;
pub(crate) use self::prune::{safe_dates, Condition, CUTOVER_DAY};
pub(crate) use self::stripe::StripeReader;

/// Số byte cuối file đọc trước để lấy postscript.
const TAIL_PREFETCH: u64 = 16 * 1024;
/// Phần metadata sau giải nén lớn hơn mức này bị từ chối.
const MAX_METADATA: usize = 256 * 1024 * 1024;
/// Độ sâu tối đa của cây kiểu.
const MAX_DEPTH: usize = 64;
/// Độ dài chữ "ORC" ở đầu file.
const HEADER_LENGTH: u64 = 3;

/// Đọc byte của file, lỗi mang mô tả.
pub(crate) type ReadAt<'a> = dyn Fn(u64, &mut [u8]) -> Result<()> + 'a;

fn corrupt(message: impl fmt::Display) -> EngineError {
    EngineError::File(format!("ORC: {message}"))
}

fn unsupported(reason: impl fmt::Display) -> EngineError {
    EngineError::UnsupportedFile(format!("ORC: {reason}"))
}

/// Đọc một đoạn nằm trọn trong file. Kiểm tra biên trước khi cấp phát.
fn read_range(read: &ReadAt, size: u64, offset: u64, length: u64) -> Result<Vec<u8>> {
    if offset.checked_add(length).is_none_or(|end| end > size) {
        return Err(corrupt(format!("đoạn {offset}+{length} vượt file {size}")));
    }
    let length = usize::try_from(length).map_err(corrupt)?;
    let mut buffer = Vec::new();
    buffer
        .try_reserve_exact(length)
        .map_err(|_| EngineError::OutOfMemory {
            requested: i64::try_from(length).unwrap_or(i64::MAX),
            granted: 0,
        })?;
    buffer.resize(length, 0);
    if length > 0 {
        read(offset, &mut buffer)?;
    }
    Ok(buffer)
}

/// Giải nén cả một phần metadata rồi giải mã protobuf.
fn decode<M: Message + Default>(data: impl Into<Bytes>, compression: Compression) -> Result<M> {
    let data = ByteStream::new(data.into(), compression).read_all(MAX_METADATA)?;
    M::decode(data.as_slice()).map_err(corrupt)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OrcKind {
    Boolean,
    Byte,
    Short,
    Int,
    Long,
    Float,
    Double,
    String,
    Binary,
    Timestamp,
    List,
    Map,
    Struct,
    Union,
    Decimal,
    Date,
    Varchar,
    Char,
    TimestampInstant,
}

impl OrcKind {
    fn from_proto(kind: i32) -> Result<Self> {
        Ok(match kind {
            0 => Self::Boolean,
            1 => Self::Byte,
            2 => Self::Short,
            3 => Self::Int,
            4 => Self::Long,
            5 => Self::Float,
            6 => Self::Double,
            7 => Self::String,
            8 => Self::Binary,
            9 => Self::Timestamp,
            10 => Self::List,
            11 => Self::Map,
            12 => Self::Struct,
            13 => Self::Union,
            14 => Self::Decimal,
            15 => Self::Date,
            16 => Self::Varchar,
            17 => Self::Char,
            18 => Self::TimestampInstant,
            other => return Err(unsupported(format!("kiểu số {other}"))),
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OrcType {
    pub kind: OrcKind,
    pub children: Vec<u32>,
    pub names: Vec<String>,
    pub precision: u32,
    pub scale: u32,
    pub length: u32,
    /// Kiểu Spark ghi trong thuộc tính `spark.sql.catalyst.type`.
    pub catalyst: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Stripe {
    pub offset: u64,
    /// Tổng số byte gồm chỉ mục, dữ liệu và footer.
    pub length: u64,
    pub rows: u64,
    index_length: u64,
    data_length: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Calendar {
    Unknown,
    Julian,
    Proleptic,
}

/// Cột cần đọc và kiểu Arrow phải trả.
#[derive(Debug, Clone)]
pub(crate) struct Projection {
    pub column: u32,
    pub data_type: DataType,
    /// Cùng thứ tự với kiểu lồng nhau, None là trường không có trong file.
    pub children: Vec<Option<Projection>>,
}

pub(crate) struct OrcFile {
    size: u64,
    compression: Compression,
    types: Vec<OrcType>,
    stripes: Vec<Stripe>,
    calendar: Calendar,
    statistics: Vec<proto::StripeStatistics>,
    /// Số dòng của một row group, 0 là file không có chỉ mục dòng.
    row_index_stride: usize,
}

const CATALYST_TYPE: &str = "spark.sql.catalyst.type";

/// Dựng cây kiểu. Con luôn đứng sau cha và chỉ có một cha nên không thể có vòng.
fn build_types(types: Vec<proto::Type>) -> Result<Vec<OrcType>> {
    let count = types.len();
    if count == 0 {
        return Err(unsupported("file không có schema"));
    }
    let mut depth = vec![0_usize; count];
    depth[0] = 1;
    let mut output = Vec::with_capacity(count);
    for (id, data_type) in types.into_iter().enumerate() {
        if depth[id] == 0 {
            return Err(corrupt("cột không thuộc cây kiểu"));
        }
        let kind = OrcKind::from_proto(data_type.kind.unwrap_or(0))?;
        if kind == OrcKind::Union {
            return Err(unsupported("kiểu UNION"));
        }
        for &child in &data_type.subtypes {
            let child = child as usize;
            if child <= id || child >= count || depth[child] != 0 {
                return Err(corrupt("cây kiểu không hợp lệ"));
            }
            depth[child] = depth[id] + 1;
            if depth[child] > MAX_DEPTH {
                return Err(unsupported("kiểu lồng quá sâu"));
            }
        }
        let children = data_type.subtypes.len();
        let valid = match kind {
            OrcKind::Struct => data_type.field_names.len() == children,
            OrcKind::List => children == 1,
            OrcKind::Map => children == 2,
            _ => children == 0,
        };
        if !valid {
            return Err(corrupt("số cột con không khớp kiểu"));
        }
        let catalyst = data_type
            .attributes
            .into_iter()
            .find(|pair| pair.key.as_deref() == Some(CATALYST_TYPE))
            .and_then(|pair| pair.value);
        output.push(OrcType {
            catalyst,
            kind,
            children: data_type.subtypes,
            names: data_type.field_names,
            precision: data_type.precision.unwrap_or(0),
            scale: data_type.scale.unwrap_or(0),
            length: data_type.maximum_length.unwrap_or(0),
        });
    }
    Ok(output)
}

fn build_stripes(stripes: &[proto::StripeInformation], size: u64) -> Result<Vec<Stripe>> {
    stripes
        .iter()
        .map(|stripe| {
            let offset = stripe.offset.unwrap_or(0);
            let index_length = stripe.index_length.unwrap_or(0);
            let data_length = stripe.data_length.unwrap_or(0);
            let length = index_length
                .checked_add(data_length)
                .and_then(|length| length.checked_add(stripe.footer_length.unwrap_or(0)))
                .filter(|&length| offset.checked_add(length).is_some_and(|end| end <= size))
                .ok_or_else(|| corrupt("stripe nằm ngoài file"))?;
            Ok(Stripe {
                offset,
                length,
                rows: stripe.number_of_rows.unwrap_or(0),
                index_length,
                data_length,
            })
        })
        .collect()
}

impl OrcFile {
    /// Đọc postscript, footer, metadata.
    pub(crate) fn open(read: &ReadAt, size: u64) -> Result<Self> {
        // File rỗng không có schema nên để Spark xử lý.
        if size == 0 {
            return Err(unsupported("file rỗng"));
        }
        let prefetch = size.min(TAIL_PREFETCH);
        let tail = read_range(read, size, size - prefetch, prefetch)?;
        let (&length, rest) = tail.split_last().ok_or_else(|| corrupt("file rỗng"))?;
        let start = rest
            .len()
            .checked_sub(usize::from(length))
            .ok_or_else(|| corrupt("postscript dài hơn file"))?;
        let postscript = proto::PostScript::decode(&rest[start..]).map_err(corrupt)?;
        if postscript.magic.as_deref() != Some("ORC") {
            return Err(unsupported("postscript không có chữ ORC"));
        }
        if !matches!(postscript.version[..], [] | [0, 11] | [0, 12]) {
            return Err(unsupported(format!("phiên bản {:?}", postscript.version)));
        }
        let codec = match postscript.compression.unwrap_or(0) {
            0 => Codec::None,
            1 => Codec::Zlib,
            2 => Codec::Snappy,
            4 => Codec::Lz4,
            5 => Codec::Zstd,
            other => return Err(unsupported(format!("kiểu nén {other}"))),
        };
        let block_size = postscript.compression_block_size.unwrap_or(256 * 1024);
        let block_size = usize::try_from(block_size).map_err(corrupt)?;
        if codec != Codec::None && !(1..=MAX_BLOCK_SIZE).contains(&block_size) {
            return Err(corrupt("kích thước khối nén không hợp lệ"));
        }
        let compression = Compression { codec, block_size };

        let footer_length = postscript.footer_length.unwrap_or(0);
        let metadata_length = postscript.metadata_length.unwrap_or(0);
        let suffix = u64::from(length) + 1;
        let total = footer_length
            .checked_add(metadata_length)
            .and_then(|total| total.checked_add(suffix))
            .filter(|&total| total <= size.saturating_sub(HEADER_LENGTH))
            .ok_or_else(|| corrupt("độ dài footer vượt file"))?;
        let mut metadata = read_range(read, size, size - total, total - suffix)?;
        // Độ dài metadata không lớn hơn đoạn vừa đọc.
        let footer = metadata.split_off(metadata_length as usize);
        let footer: proto::Footer = decode(footer, compression)?;
        if footer.encryption.is_some() {
            return Err(unsupported("file mã hoá"));
        }
        let statistics: proto::Metadata = decode(metadata, compression)?;
        let stripes = build_stripes(&footer.stripes, size)?;
        let calendar = match footer.calendar {
            Some(1) => Calendar::Julian,
            Some(2) => Calendar::Proleptic,
            _ => Calendar::Unknown,
        };
        log::debug!("mở file ORC: {} stripe, nén {codec:?}", stripes.len());
        Ok(Self {
            size,
            compression,
            types: build_types(footer.types)?,
            stripes,
            calendar,
            statistics: statistics.stripe_stats,
            row_index_stride: footer.row_index_stride.unwrap_or(0) as usize,
        })
    }

    /// Cây kiểu theo số thứ tự cột của ORC, 0 là gốc.
    pub(crate) fn types(&self) -> &[OrcType] {
        &self.types
    }

    pub(crate) fn stripes(&self) -> &[Stripe] {
        &self.stripes
    }

    pub(crate) fn calendar(&self) -> Calendar {
        self.calendar
    }

    /// Múi giờ ghi trong stripe footer, rỗng khi file không có.
    pub(crate) fn stripe_time_zone(&self, read: &ReadAt, stripe: usize) -> Result<String> {
        let footer = self.stripe_footer(read, self.stripe(stripe)?)?;
        Ok(footer.writer_timezone.unwrap_or_default())
    }

    /// Thống kê của stripe cho một cột, None khi file không có.
    pub(crate) fn stripe_statistics(&self, stripe: usize, column: u32) -> Option<ColumnStatistics> {
        self.statistics
            .get(stripe)?
            .col_stats
            .get(column as usize)
            .cloned()
    }

    /// Số row group của một stripe, file không có chỉ mục thì cả stripe là một.
    pub(crate) fn row_groups(&self, stripe: usize) -> usize {
        let rows = self.stripes.get(stripe).map_or(0, |stripe| stripe.rows);
        match u64::try_from(self.row_index_stride) {
            Ok(stride) if stride > 0 => usize::try_from(rows.div_ceil(stride)).unwrap_or(0),
            _ => 1,
        }
    }

    /// Đọc trọn stripe.
    #[cfg(test)]
    pub(crate) fn read_stripe(
        &self,
        read: &ReadAt,
        stripe: usize,
        columns: &[Projection],
        base: i64,
    ) -> Result<StripeReader> {
        self.read_matching(read, stripe, columns, base, &[])
    }

    /// Đọc stripe, bỏ các row group chắc chắn không thoả `conditions`.
    pub(crate) fn read_matching(
        &self,
        read: &ReadAt,
        stripe: usize,
        columns: &[Projection],
        base: i64,
        conditions: &[Condition],
    ) -> Result<StripeReader> {
        stripe::open(self, read, stripe, columns, base, conditions)
    }

    fn stripe(&self, index: usize) -> Result<&Stripe> {
        self.stripes
            .get(index)
            .ok_or_else(|| EngineError::internal(format!("không có stripe {index}")))
    }

    fn stripe_footer(&self, read: &ReadAt, stripe: &Stripe) -> Result<proto::StripeFooter> {
        let body = stripe.index_length + stripe.data_length;
        let data = read_range(read, self.size, stripe.offset + body, stripe.length - body)?;
        let footer: proto::StripeFooter = decode(data, self.compression)?;
        if !footer.encryption.is_empty() {
            return Err(unsupported("stripe mã hoá"));
        }
        Ok(footer)
    }
}

#[cfg(test)]
mod tests;
