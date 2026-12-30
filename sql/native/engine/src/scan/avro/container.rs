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

//! Khung file Avro: đầu file, các khối và codec. Cắt đoạn như `DataFileReader` của Avro Java.

use std::collections::HashMap;
use std::io::Read;

use super::super::ScanFile;
use super::decode::{Decoded, Input};
use crate::error::{EngineError, Result};

pub(crate) const SYNC: usize = 16;
const MAGIC: &[u8] = b"Obj\x01";
/// Số byte đọc trước để lấy đầu file, thiếu thì đọc gấp đôi.
const HEADER_PREFETCH: u64 = 64 * 1024;
const MAX_HEADER: u64 = 16 * 1024 * 1024;
/// Đoạn đọc mỗi lần khi tìm sync marker.
const SCAN_STEP: u64 = 64 * 1024;
/// Khối nén lớn nhất được đọc.
const MAX_BLOCK: u64 = 256 * 1024 * 1024;
/// Khối sau giải nén lớn nhất.
const MAX_DECODED: usize = 512 * 1024 * 1024;

fn unsupported(reason: &str) -> EngineError {
    EngineError::UnsupportedFile(format!("Avro: {reason}"))
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Codec {
    Null,
    Deflate,
    Snappy,
    Zstandard,
}

pub(crate) struct Header {
    pub metadata: HashMap<Vec<u8>, Vec<u8>>,
    pub sync: [u8; SYNC],
}

impl Header {
    pub(crate) fn meta(&self, key: &str) -> Option<&[u8]> {
        self.metadata.get(key.as_bytes()).map(Vec::as_slice)
    }

    pub(crate) fn codec(&self) -> Result<Codec> {
        Ok(match self.meta("avro.codec") {
            None | Some(b"null") => Codec::Null,
            Some(b"deflate") => Codec::Deflate,
            Some(b"snappy") => Codec::Snappy,
            Some(b"zstandard") => Codec::Zstandard,
            Some(_) => return Err(unsupported("codec chưa hỗ trợ")),
        })
    }
}

/// Vị trí và kích thước phần dữ liệu nén của một khối.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Block {
    pub offset: u64,
    pub length: u64,
    pub records: u64,
}

fn parse_header(data: &[u8]) -> Decoded<Header> {
    let mut input = Input::new(data);
    if input.take(MAGIC.len())? != MAGIC {
        return Err("không phải file Avro");
    }
    let mut metadata = HashMap::new();
    loop {
        let count = input.block_count()?;
        if count == 0 {
            break;
        }
        for _ in 0..count {
            let key = input.bytes()?.to_vec();
            metadata.insert(key, input.bytes()?.to_vec());
        }
    }
    let mut sync = [0; SYNC];
    sync.copy_from_slice(input.take(SYNC)?);
    Ok(Header { metadata, sync })
}

/// Mọi điều lạ lúc mở đều để Spark đọc, khi đó Spark báo đúng lỗi của nó.
pub(in crate::scan) fn read_header(file: &ScanFile) -> Result<Header> {
    let mut length = HEADER_PREFETCH.min(file.size);
    loop {
        match parse_header(&file.read(0, length)?) {
            // Marker nằm trong metadata kiểu cũ thì Java đọc khác
            Ok(header) if header.meta("avro.sync").is_none() => return Ok(header),
            Ok(_) => return Err(unsupported("metadata avro.sync")),
            Err(_) if length < file.size.min(MAX_HEADER) => {
                length = length.saturating_mul(2).min(file.size);
            }
            Err(reason) => return Err(unsupported(reason)),
        }
    }
}

fn check_cancelled(file: &ScanFile) -> Result<()> {
    if file.source.is_cancelled() {
        return Err(EngineError::Cancelled);
    }
    Ok(())
}

/// Vị trí ngay sau sync marker đầu tiên bắt đầu từ `start`, hết file thì trả kích thước file.
fn after_sync(file: &ScanFile, sync: &[u8; SYNC], start: u64) -> Result<u64> {
    let mut from = start;
    while from.saturating_add(SYNC as u64) <= file.size {
        check_cancelled(file)?;
        let length = SCAN_STEP.min(file.size - from);
        let data = file.read(from, length)?;
        if let Some(at) = data.windows(SYNC).position(|window| window == sync) {
            return Ok(from + (at + SYNC) as u64);
        }
        // Chừa lại 15 byte vì marker có thể nằm vắt giữa hai lần đọc
        from += length - (SYNC as u64 - 1);
    }
    Ok(file.size)
}

/// Các khối thuộc đoạn [start, stop), đúng những khối mà `RowReader` của Spark đọc.
pub(in crate::scan) fn blocks(
    file: &ScanFile,
    header: &Header,
    codec: Codec,
    start: u64,
    stop: u64,
) -> Result<Vec<Block>> {
    let mut position = after_sync(file, &header.sync, start)?;
    // Java chỉ dời mốc này sau khi đọc hết một khối có dòng
    let mut block_start = position;
    let mut empty = 0;
    let mut blocks = Vec::new();
    // Đủ chứa hai số của đầu khối
    let mut head = file.read(position, (file.size - position).min(20))?;
    while !head.is_empty() {
        check_cancelled(file)?;
        let mut input = Input::new(&head);
        let (Ok(records), Ok(length)) = (input.long(), input.long()) else {
            return Err(unsupported("đầu khối bị cắt cụt"));
        };
        let (Ok(records), Ok(length)) = (u64::try_from(records), u64::try_from(length)) else {
            return Err(unsupported("đầu khối không hợp lệ"));
        };
        let offset = position + input.position() as u64;
        let next = offset
            .checked_add(length)
            .and_then(|end| end.checked_add(SYNC as u64))
            .filter(|&next| next <= file.size && length <= MAX_BLOCK)
            .ok_or_else(|| unsupported("khối bị cắt cụt hoặc quá lớn"))?;
        let end = offset + length;
        let tail = file.read(end, (file.size - end).min(36))?;
        if tail.get(..SYNC) != Some(&header.sync[..]) {
            return Err(unsupported("sai sync marker"));
        }
        head = tail[SYNC..].to_vec();
        position = next;
        if records == 0 {
            if length != 0 || codec != Codec::Null {
                return Err(unsupported("khối rỗng có dữ liệu"));
            }
            // Spark gọi `hasNext` hai lần nên chỉ vượt được một khối rỗng
            empty += 1;
            if empty == 2 {
                break;
            }
            continue;
        }
        empty = 0;
        if block_start >= stop.saturating_add(SYNC as u64) || block_start >= file.size {
            break;
        }
        blocks.push(Block {
            offset,
            length,
            records,
        });
        block_start = next;
    }
    Ok(blocks)
}

fn read_limited(reader: impl Read) -> Decoded<Vec<u8>> {
    let mut output = Vec::new();
    reader
        .take(MAX_DECODED as u64 + 1)
        .read_to_end(&mut output)
        .map_err(|_| "không giải nén được khối")?;
    if output.len() > MAX_DECODED {
        return Err("khối sau giải nén quá lớn");
    }
    Ok(output)
}

pub(crate) fn decompress(codec: Codec, data: Vec<u8>) -> Decoded<Vec<u8>> {
    match codec {
        Codec::Null => Ok(data),
        Codec::Deflate => read_limited(flate2::read::DeflateDecoder::new(data.as_slice())),
        Codec::Zstandard => {
            let decoder = zstd::stream::read::Decoder::new(data.as_slice());
            read_limited(decoder.map_err(|_| "không mở được bộ giải nén zstd")?)
        }
        Codec::Snappy => {
            // 4 byte cuối là CRC32 của dữ liệu sau giải nén
            let (body, checksum) = data.split_last_chunk::<4>().ok_or("khối snappy quá ngắn")?;
            let size = snap::raw::decompress_len(body).map_err(|_| "khối snappy hỏng")?;
            if size > MAX_DECODED {
                return Err("khối sau giải nén quá lớn");
            }
            let output = snap::raw::Decoder::new()
                .decompress_vec(body)
                .map_err(|_| "khối snappy hỏng")?;
            if crc32fast::hash(&output) != u32::from_be_bytes(*checksum) {
                return Err("sai CRC32 của khối snappy");
            }
            Ok(output)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Khung khối snappy theo đặc tả Avro, mục Required Codecs.
    #[test]
    fn snappy_kiem_tra_crc() {
        let text = b"spark spark spark".to_vec();
        let mut data = snap::raw::Encoder::new().compress_vec(&text).unwrap();
        data.extend(crc32fast::hash(&text).to_be_bytes());
        assert_eq!(decompress(Codec::Snappy, data.clone()), Ok(text));
        *data.last_mut().unwrap() ^= 1;
        assert!(decompress(Codec::Snappy, data).is_err());
    }
}
