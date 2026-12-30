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

//! Khung nén của ORC: mỗi khối có 3 byte đầu, giải nén dần khi bộ giải mã cần.

use std::cell::RefCell;
use std::fmt;
use std::io::Read;

use bytes::{Buf, Bytes};

use super::corrupt;
use crate::error::{EngineError, Result};

/// Độ dài khối trong phần đầu chỉ có 23 bit.
pub(super) const MAX_BLOCK_SIZE: usize = 1 << 23;

thread_local! {
    /// Dùng lại cho mọi khối vì tạo ngữ cảnh zstd mới tốn hơn việc giải nén.
    static ZSTD: RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { RefCell::new(None) };
}

fn failed(error: impl fmt::Display) -> EngineError {
    corrupt(format!("giải nén khối lỗi: {error}"))
}

fn ended() -> EngineError {
    corrupt("stream kết thúc sớm")
}

/// Số byte thân khối và khối có giữ nguyên hay không.
fn block_header(&[a, b, c]: &[u8; 3]) -> (usize, bool) {
    let header = usize::from(a) | usize::from(b) << 8 | usize::from(c) << 16;
    (header >> 1, header & 1 == 1)
}

fn unzstd(input: &[u8], limit: usize) -> Result<Vec<u8>> {
    ZSTD.with_borrow_mut(|slot| {
        let decompressor = match slot {
            Some(decompressor) => decompressor,
            None => slot.insert(zstd::bulk::Decompressor::new().map_err(failed)?),
        };
        // Ghi thẳng vào vùng chưa khởi tạo nên không phải điền số 0 trước
        let mut output = Vec::with_capacity(limit);
        decompressor
            .decompress_to_buffer(input, &mut output)
            .map_err(failed)?;
        Ok(output)
    })
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Codec {
    None,
    Zlib,
    Snappy,
    Lz4,
    Zstd,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Compression {
    pub codec: Codec,
    /// Kích thước tối đa của một khối sau giải nén, không quá `MAX_BLOCK_SIZE`.
    pub block_size: usize,
}

impl Compression {
    fn decompress(&self, input: &[u8]) -> Result<Vec<u8>> {
        let limit = self.block_size;
        let output = match self.codec {
            Codec::None => return Err(corrupt("file không nén không có khối")),
            Codec::Zlib => {
                let mut output = Vec::with_capacity(limit.min(input.len().saturating_mul(4)));
                flate2::read::DeflateDecoder::new(input)
                    .take(limit as u64 + 1)
                    .read_to_end(&mut output)
                    .map_err(failed)?;
                output
            }
            Codec::Snappy => {
                let length = snap::raw::decompress_len(input).map_err(failed)?;
                if length > limit {
                    return Err(corrupt("khối snappy lớn hơn kích thước khối"));
                }
                let mut output = vec![0; length];
                let written = snap::raw::Decoder::new()
                    .decompress(input, &mut output)
                    .map_err(failed)?;
                output.truncate(written);
                output
            }
            Codec::Lz4 => {
                let mut output = vec![0; limit];
                let written =
                    lz4_flex::block::decompress_into(input, &mut output).map_err(failed)?;
                output.truncate(written);
                output
            }
            Codec::Zstd => unzstd(input, limit)?,
        };
        if output.len() > limit {
            return Err(corrupt("khối giải nén lớn hơn kích thước khối"));
        }
        Ok(output)
    }
}

/// Các số của một mục trong chỉ mục dòng, lấy lần lượt.
pub(super) struct Positions<'a>(std::slice::Iter<'a, u64>);

impl<'a> Positions<'a> {
    pub fn new(values: &'a [u64]) -> Self {
        Self(values.iter())
    }

    pub fn take(&mut self) -> Result<usize> {
        self.0
            .next()
            .and_then(|&value| usize::try_from(value).ok())
            .ok_or_else(|| corrupt("chỉ mục dòng thiếu vị trí"))
    }

    /// Mọi số đã được dùng.
    pub fn finished(&self) -> bool {
        self.0.as_slice().is_empty()
    }
}

/// Một stream đã tải, đọc tuần tự hoặc nhảy tới vị trí ghi trong chỉ mục dòng.
#[derive(Clone)]
pub(super) struct ByteStream {
    /// Toàn bộ stream.
    full: Bytes,
    /// Phần chưa giải nén.
    data: Bytes,
    /// Phần còn lại của khối hiện tại.
    block: Bytes,
    /// Số byte phải bỏ sau khi nhảy, chỉ giải nén khi có lần đọc kế tiếp.
    skip: usize,
    compression: Compression,
}

impl ByteStream {
    pub fn new(data: Bytes, compression: Compression) -> Self {
        let full = data.clone();
        let (data, block) = match compression.codec {
            Codec::None => (Bytes::new(), data),
            _ => (data, Bytes::new()),
        };
        Self {
            full,
            data,
            block,
            skip: 0,
            compression,
        }
    }

    /// Bảo đảm khối hiện tại còn byte. Trả false khi đã hết stream.
    fn fill(&mut self) -> Result<bool> {
        while self.block.is_empty() {
            if self.data.is_empty() {
                return Ok(false);
            }
            let Some(header) = self.data.first_chunk::<3>() else {
                return Err(corrupt("thiếu phần đầu khối nén"));
            };
            let (length, original) = block_header(header);
            if length > self.data.len() - 3 {
                return Err(corrupt("khối nén dài hơn stream"));
            }
            let chunk = self.data.slice(3..3 + length);
            self.data.advance(3 + length);
            self.block = if original {
                chunk
            } else {
                Bytes::from(self.compression.decompress(&chunk)?)
            };
            let skip = self.skip.min(self.block.len());
            self.block.advance(skip);
            self.skip -= skip;
        }
        Ok(true)
    }

    #[inline]
    pub fn byte(&mut self) -> Result<u8> {
        if self.block.is_empty() && !self.fill()? {
            return Err(ended());
        }
        Ok(self.block.get_u8())
    }

    /// Thêm đúng `length` byte vào `output`, chỉ cấp phát theo dữ liệu thật có.
    pub fn append(&mut self, output: &mut Vec<u8>, mut length: usize) -> Result<()> {
        while length > 0 {
            if !self.fill()? {
                return Err(ended());
            }
            let take = length.min(self.block.len());
            output.extend_from_slice(&self.block[..take]);
            self.block.advance(take);
            length -= take;
        }
        Ok(())
    }

    /// Lấp đầy `output`.
    pub fn read_exact(&mut self, mut output: &mut [u8]) -> Result<()> {
        while !output.is_empty() {
            if !self.fill()? {
                return Err(ended());
            }
            let take = output.len().min(self.block.len());
            let (head, rest) = std::mem::take(&mut output).split_at_mut(take);
            head.copy_from_slice(&self.block[..take]);
            self.block.advance(take);
            output = rest;
        }
        Ok(())
    }

    /// Thêm đúng `count` giá trị rộng `N` byte vào `output`, chuyển cả đoạn một lượt.
    pub fn fixed<const N: usize, T>(
        &mut self,
        mut count: usize,
        output: &mut Vec<T>,
        convert: impl Fn([u8; N]) -> T,
    ) -> Result<()> {
        while count > 0 {
            if !self.fill()? {
                return Err(ended());
            }
            let whole = (self.block.len() / N).min(count);
            if whole == 0 {
                // Giá trị nằm vắt qua hai khối
                let mut value = [0; N];
                self.read_exact(&mut value)?;
                output.push(convert(value));
                count -= 1;
                continue;
            }
            let (chunks, _) = self.block[..whole * N].as_chunks::<N>();
            output.extend(chunks.iter().map(|&chunk| convert(chunk)));
            self.block.advance(whole * N);
            count -= whole;
        }
        Ok(())
    }

    /// Vị trí gồm chỗ đầu khối trong stream và số byte đã dùng của khối. File không nén chỉ có
    /// chỗ trong stream. Không giải nén gì cho tới lần đọc kế tiếp.
    pub fn seek(&mut self, positions: &mut Positions) -> Result<()> {
        let bad = || corrupt("vị trí trong chỉ mục dòng không hợp lệ");
        let start = positions.take()?;
        if start > self.full.len() {
            return Err(bad());
        }
        if self.compression.codec == Codec::None {
            self.block = self.full.slice(start..);
            return Ok(());
        }
        // Chỗ bắt đầu phải trùng đầu một khối
        let mut at = 0;
        while at < start {
            let header = self.full[at..].first_chunk::<3>().ok_or_else(bad)?;
            at += 3 + block_header(header).0;
        }
        if at != start {
            return Err(bad());
        }
        self.data = self.full.slice(start..);
        self.block = Bytes::new();
        self.skip = positions.take()?;
        if self.skip > self.compression.block_size {
            return Err(bad());
        }
        Ok(())
    }

    /// Đọc hết phần còn lại, lỗi khi vượt `limit` byte.
    pub fn read_all(mut self, limit: usize) -> Result<Vec<u8>> {
        let mut output = Vec::new();
        while self.fill()? {
            if self.block.len() > limit - output.len() {
                return Err(corrupt("phần metadata lớn bất thường"));
            }
            output.extend_from_slice(&self.block);
            self.block.clear();
        }
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    fn stream(codec: Codec, data: Vec<u8>) -> ByteStream {
        let compression = Compression {
            codec,
            block_size: 1024,
        };
        ByteStream::new(Bytes::from(data), compression)
    }

    fn framed(chunk: &[u8]) -> Vec<u8> {
        let header = (chunk.len() << 1).to_le_bytes();
        let mut data = header[..3].to_vec();
        data.extend_from_slice(chunk);
        data
    }

    // Ví dụ phần đầu khối trong đặc tả ORC v1, mục Compression.
    #[test]
    fn khoi_giu_nguyen_theo_dac_ta() {
        let data = vec![0x0b, 0x00, 0x00, 1, 2, 3, 4, 5];
        let output = stream(Codec::Zlib, data).read_all(1024).unwrap();
        assert_eq!(output, [1, 2, 3, 4, 5]);
    }

    #[test]
    fn moi_codec_giai_nen_dung() {
        let plain = vec![7_u8; 500];
        let mut zlib = flate2::write::DeflateEncoder::new(Vec::new(), Default::default());
        zlib.write_all(&plain).unwrap();
        let chunks = [
            (Codec::Zlib, zlib.finish().unwrap()),
            (
                Codec::Snappy,
                snap::raw::Encoder::new().compress_vec(&plain).unwrap(),
            ),
            (Codec::Lz4, lz4_flex::block::compress(&plain)),
            (Codec::Zstd, zstd::bulk::compress(&plain, 0).unwrap()),
        ];
        for (codec, chunk) in chunks {
            let mut data = framed(&chunk);
            data.extend(framed(&chunk));
            let output = stream(codec, data).read_all(4096).unwrap();
            assert_eq!(output, vec![7_u8; 1000], "{codec:?}");
        }
    }

    #[test]
    fn khoi_hong_thanh_loi() {
        for data in [vec![1, 0], vec![0xff, 0xff, 0xff, 1], framed(&[0xff; 8])] {
            assert!(stream(Codec::Snappy, data).read_all(1024).is_err());
        }
    }

    // Vị trí theo đặc tả ORC v1, mục Row Group Index.
    #[test]
    fn nhay_toi_vi_tri_trong_khoi() {
        // Hai khối giữ nguyên dài 4 và 2 byte
        let data = vec![0x09, 0x00, 0x00, 1, 2, 3, 4, 0x05, 0x00, 0x00, 5, 6];
        let mut stream = stream(Codec::Zlib, data);
        stream.seek(&mut Positions::new(&[0, 3])).unwrap();
        assert_eq!([stream.byte().unwrap(), stream.byte().unwrap()], [4, 5]);
        stream.seek(&mut Positions::new(&[7, 1])).unwrap();
        assert_eq!(stream.byte().unwrap(), 6);
        assert!(stream.seek(&mut Positions::new(&[3, 0])).is_err());
        assert!(stream.seek(&mut Positions::new(&[99, 0])).is_err());
    }

    #[test]
    fn gia_tri_vat_qua_hai_khoi() {
        let data = vec![7, 0, 0, 1, 0, 0, 11, 0, 0, 0, 2, 0, 0, 0];
        let mut values = Vec::new();
        stream(Codec::Zlib, data)
            .fixed(2, &mut values, u32::from_le_bytes)
            .unwrap();
        assert_eq!(values, [1, 2]);
    }
}
