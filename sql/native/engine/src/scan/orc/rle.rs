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

//! Các bộ giải mã run length của đặc tả ORC v1. Trạng thái của run được giữ qua nhiều batch.

use super::compression::{ByteStream, Positions};
use super::corrupt;
use crate::error::Result;

/// Số giá trị tối đa của một run.
const MAX_RUN: usize = 512;
/// Đủ cho một run rộng 64 bit và 8 byte dư để lấy từng từ 8 byte.
const PACKED_BYTES: usize = MAX_RUN * 8 + 8;

/// Số giá trị đã dùng của run tại vị trí ghi trong chỉ mục dòng.
fn consumed(positions: &mut Positions) -> Result<usize> {
    let count = positions.take()?;
    if count > MAX_RUN {
        return Err(corrupt("vị trí trong run không hợp lệ"));
    }
    Ok(count)
}

#[derive(Clone)]
pub(super) struct ByteRle {
    stream: ByteStream,
    literal: bool,
    remaining: usize,
    value: u8,
    /// Số giá trị phải bỏ sau khi nhảy, bỏ ở lần đọc kế tiếp.
    skip: usize,
}

impl ByteRle {
    pub fn new(stream: ByteStream) -> Self {
        Self {
            stream,
            literal: false,
            remaining: 0,
            value: 0,
            skip: 0,
        }
    }

    /// Đọc phần đầu của run kế tiếp.
    fn header(&mut self) -> Result<()> {
        let control = self.stream.byte()?;
        self.literal = control >= 128;
        if self.literal {
            self.remaining = 256 - usize::from(control);
        } else {
            self.remaining = usize::from(control) + 3;
            self.value = self.stream.byte()?;
        }
        Ok(())
    }

    fn step(&mut self) -> Result<u8> {
        if self.remaining == 0 {
            self.header()?;
        }
        self.remaining -= 1;
        if self.literal {
            self.stream.byte()
        } else {
            Ok(self.value)
        }
    }

    /// Bỏ các giá trị đứng trước vị trí đã nhảy tới.
    fn settle(&mut self) -> Result<()> {
        for _ in 0..std::mem::take(&mut self.skip) {
            self.step()?;
        }
        Ok(())
    }

    pub fn next(&mut self) -> Result<u8> {
        self.settle()?;
        self.step()
    }

    /// Thêm đúng `count` byte vào `output`.
    pub fn read(&mut self, mut count: usize, output: &mut Vec<u8>) -> Result<()> {
        self.settle()?;
        while count > 0 {
            if self.remaining == 0 {
                self.header()?;
            }
            let take = count.min(self.remaining);
            if self.literal {
                self.stream.append(output, take)?;
            } else {
                output.resize(output.len() + take, self.value);
            }
            self.remaining -= take;
            count -= take;
        }
        Ok(())
    }

    pub fn seek(&mut self, positions: &mut Positions) -> Result<()> {
        self.stream.seek(positions)?;
        self.remaining = 0;
        self.skip = consumed(positions)?;
        Ok(())
    }
}

/// Bit cao của mỗi byte đứng trước.
#[derive(Clone)]
pub(super) struct BoolRle {
    bytes: ByteRle,
    current: u8,
    left: u32,
    /// Số bit đã dùng của byte tại vị trí vừa nhảy tới, chưa đọc byte đó.
    used: u32,
}

impl BoolRle {
    pub fn new(stream: ByteStream) -> Self {
        Self {
            bytes: ByteRle::new(stream),
            current: 0,
            left: 0,
            used: 0,
        }
    }

    /// Thêm đúng `count` bit vào `output`.
    pub fn read(&mut self, mut count: usize, output: &mut Vec<bool>) -> Result<()> {
        if self.used > 0 {
            self.current = self.bytes.next()?;
            self.left = 8 - std::mem::take(&mut self.used);
        }
        while count > 0 {
            if self.left == 0 {
                self.current = self.bytes.next()?;
                self.left = 8;
            }
            let take = count.min(self.left as usize) as u32;
            let (current, top) = (self.current, self.left);
            output.extend((1..=take).map(|bit| (current >> (top - bit)) & 1 == 1));
            self.left -= take;
            count -= take as usize;
        }
        Ok(())
    }

    /// Sau vị trí của byte RLE là số bit đã dùng trong byte hiện tại.
    pub fn seek(&mut self, positions: &mut Positions) -> Result<()> {
        self.bytes.seek(positions)?;
        let used = positions.take()?;
        if used > 8 {
            return Err(corrupt("vị trí bit không hợp lệ"));
        }
        self.left = 0;
        self.used = used as u32;
        Ok(())
    }
}

/// Integer RLE bản 1 và 2. Số không dấu 64 bit được giữ nguyên bit trong `i64`.
#[derive(Clone)]
pub(super) struct IntRle {
    stream: ByteStream,
    signed: bool,
    v2: bool,
    run: Vec<i64>,
    /// Vị trí trong `run`, vượt quá độ dài nghĩa là còn phải bỏ ở run kế tiếp.
    position: usize,
}

impl IntRle {
    pub fn new(stream: ByteStream, signed: bool, v2: bool) -> Self {
        Self {
            stream,
            signed,
            v2,
            run: Vec::new(),
            position: 0,
        }
    }

    /// Đọc `count` giá trị, đưa từng đoạn liền nhau cho `sink`.
    pub fn read(
        &mut self,
        mut count: usize,
        mut sink: impl FnMut(&[i64]) -> Result<()>,
    ) -> Result<()> {
        while count > 0 {
            while self.position >= self.run.len() {
                let beyond = self.position - self.run.len();
                self.fill()?;
                self.position = beyond;
            }
            let start = self.position;
            let take = count.min(self.run.len() - start);
            self.position += take;
            count -= take;
            sink(&self.run[start..start + take])?;
        }
        Ok(())
    }

    pub fn seek(&mut self, positions: &mut Positions) -> Result<()> {
        self.stream.seek(positions)?;
        self.run.clear();
        self.position = consumed(positions)?;
        Ok(())
    }

    /// Thay `run` bằng run kế tiếp của stream.
    fn fill(&mut self) -> Result<()> {
        self.run.clear();
        if self.v2 {
            self.fill_v2()
        } else {
            self.fill_v1()
        }
    }

    fn convert(&self, value: u64) -> i64 {
        if self.signed {
            unzigzag(value)
        } else {
            value as i64
        }
    }

    fn base_varint(&mut self) -> Result<i64> {
        let value = read_varint(&mut self.stream)?;
        Ok(self.convert(value))
    }

    fn fill_v1(&mut self) -> Result<()> {
        let control = self.stream.byte()?;
        if control >= 128 {
            for _ in 0..256 - usize::from(control) {
                let value = self.base_varint()?;
                self.run.push(value);
            }
            return Ok(());
        }
        let delta = i64::from(self.stream.byte()? as i8);
        let mut value = self.base_varint()?;
        for _ in 0..usize::from(control) + 3 {
            self.run.push(value);
            value = value.wrapping_add(delta);
        }
        Ok(())
    }

    fn fill_v2(&mut self) -> Result<()> {
        let first = self.stream.byte()?;
        match first >> 6 {
            0 => self.short_repeat(first),
            1 => self.direct(first),
            2 => self.patched_base(first),
            _ => self.delta(first),
        }
    }

    fn short_repeat(&mut self, first: u8) -> Result<()> {
        let width = usize::from((first >> 3) & 7) + 1;
        let value = read_big_endian(&mut self.stream, width)?;
        let value = self.convert(value);
        self.run.resize(usize::from(first & 7) + 3, value);
        Ok(())
    }

    /// Độ dài 9 bit nằm ở bit cuối của byte đầu và byte kế tiếp.
    fn run_length(&mut self, first: u8) -> Result<usize> {
        Ok((usize::from(first & 1) << 8 | usize::from(self.stream.byte()?)) + 1)
    }

    fn direct(&mut self, first: u8) -> Result<()> {
        let width = decode_width((first >> 1) & 0x1f);
        let length = self.run_length(first)?;
        let mut packed = [0; PACKED_BYTES];
        read_packed(&mut self.stream, width, length, &mut packed)?;
        let values = (0..length).map(|index| unpack(&packed, width, index));
        if self.signed {
            self.run.extend(values.map(unzigzag));
        } else {
            self.run.extend(values.map(|value| value as i64));
        }
        Ok(())
    }

    fn patched_base(&mut self, first: u8) -> Result<()> {
        let width = decode_width((first >> 1) & 0x1f);
        let length = self.run_length(first)?;
        let third = self.stream.byte()?;
        let fourth = self.stream.byte()?;
        let base_bytes = usize::from(third >> 5) + 1;
        let patch_width = decode_width(third & 0x1f);
        let gap_width = u32::from(fourth >> 5) + 1;
        let patches = usize::from(fourth & 0x1f);
        if patch_width + gap_width > 64 || width >= 64 {
            return Err(corrupt("độ rộng patch không hợp lệ"));
        }
        // Số nền ghi dạng dấu và độ lớn.
        let base = read_big_endian(&mut self.stream, base_bytes)?;
        let sign = 1_u64 << (base_bytes * 8 - 1);
        let base = if base & sign != 0 {
            -((base & !sign) as i64)
        } else {
            base as i64
        };
        let mut packed = [0; PACKED_BYTES];
        read_packed(&mut self.stream, width, length, &mut packed)?;
        self.run
            .extend((0..length).map(|index| unpack(&packed, width, index) as i64));
        let entry_width = closest_width(patch_width + gap_width);
        read_packed(&mut self.stream, entry_width, patches, &mut packed)?;
        // Độ rộng khoảng cách ít nhất 1 nên patch_width không quá 63.
        let mask = (1_u64 << patch_width) - 1;
        let mut index = 0_usize;
        for at in 0..patches {
            let entry = unpack(&packed, entry_width, at);
            let gap = entry >> patch_width;
            let patch = entry & mask;
            index = index.saturating_add(gap as usize);
            // Khoảng cách dài hơn 255 được nối bằng mục có patch bằng 0.
            if gap == 255 && patch == 0 {
                continue;
            }
            let value = self
                .run
                .get_mut(index)
                .ok_or_else(|| corrupt("patch nằm ngoài run"))?;
            *value |= (patch << width) as i64;
        }
        for value in &mut self.run {
            *value = base.wrapping_add(*value);
        }
        Ok(())
    }

    fn delta(&mut self, first: u8) -> Result<()> {
        let code = (first >> 1) & 0x1f;
        let extra = self.run_length(first)? - 1;
        let value = self.base_varint()?;
        let step = unzigzag(read_varint(&mut self.stream)?);
        self.run.push(value);
        if code == 0 {
            // Bước không đổi
            let next = |at: i64| value.wrapping_add(step.wrapping_mul(at));
            self.run.extend((1..=extra as i64).map(next));
            return Ok(());
        }
        if extra == 0 {
            return Ok(());
        }
        let width = decode_width(code);
        let mut value = value.wrapping_add(step);
        self.run.push(value);
        let mut packed = [0; PACKED_BYTES];
        read_packed(&mut self.stream, width, extra - 1, &mut packed)?;
        // Các bước sau cùng dấu với bước đầu
        let sign = if step < 0 { -1 } else { 1 };
        self.run.extend((0..extra - 1).map(|index| {
            let delta = unpack(&packed, width, index) as i64;
            value = value.wrapping_add(delta.wrapping_mul(sign));
            value
        }));
        Ok(())
    }
}

fn unzigzag(value: u64) -> i64 {
    (value >> 1) as i64 ^ -((value & 1) as i64)
}

fn read_varint(stream: &mut ByteStream) -> Result<u64> {
    let mut value = 0_u64;
    for shift in (0..64).step_by(7) {
        let byte = stream.byte()?;
        let bits = u64::from(byte & 0x7f);
        if shift == 63 && bits > 1 {
            break;
        }
        value |= bits << shift;
        if byte < 128 {
            return Ok(value);
        }
    }
    Err(corrupt("varint quá dài"))
}

/// Varint zigzag không giới hạn của DECIMAL, ở đây tối đa 128 bit.
pub(super) fn read_big_varint(stream: &mut ByteStream) -> Result<i128> {
    let mut value = 0_u128;
    for shift in (0..128).step_by(7) {
        let byte = stream.byte()?;
        let bits = u128::from(byte & 0x7f);
        if shift == 126 && bits > 3 {
            break;
        }
        value |= bits << shift;
        if byte < 128 {
            return Ok((value >> 1) as i128 ^ -((value & 1) as i128));
        }
    }
    Err(corrupt("số DECIMAL quá dài"))
}

fn read_big_endian(stream: &mut ByteStream, bytes: usize) -> Result<u64> {
    let mut value = 0_u64;
    for _ in 0..bytes {
        value = value << 8 | u64::from(stream.byte()?);
    }
    Ok(value)
}

/// Đọc phần byte của `count` số `width` bit, `count` không quá `MAX_RUN`.
fn read_packed(
    stream: &mut ByteStream,
    width: u32,
    count: usize,
    packed: &mut [u8; PACKED_BYTES],
) -> Result<()> {
    let bytes = (count * width as usize).div_ceil(8);
    stream.read_exact(&mut packed[..bytes])
}

/// Số thứ `index` rộng `width` bit, ghép liền theo big endian. Các độ rộng của bảng mã bảo đảm
/// số nằm trọn trong 8 byte tính từ byte chứa bit đầu.
#[inline]
fn unpack(packed: &[u8; PACKED_BYTES], width: u32, index: usize) -> u64 {
    let bit = index * width as usize;
    let word = packed[bit / 8..]
        .first_chunk::<8>()
        .map_or(0, |bytes| u64::from_be_bytes(*bytes));
    (word << (bit % 8)) >> (64 - width)
}

/// Bảng mã độ rộng 5 bit của RLE bản 2.
fn decode_width(code: u8) -> u32 {
    match code {
        0..=23 => u32::from(code) + 1,
        24 => 26,
        25 => 28,
        26 => 30,
        27 => 32,
        28 => 40,
        29 => 48,
        30 => 56,
        _ => 64,
    }
}

/// Độ rộng gần nhất mà bảng mã biểu diễn được.
fn closest_width(width: u32) -> u32 {
    match width {
        0 => 1,
        1..=24 => width,
        25..=26 => 26,
        27..=28 => 28,
        29..=30 => 30,
        31..=32 => 32,
        33..=40 => 40,
        41..=48 => 48,
        49..=56 => 56,
        _ => 64,
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::super::compression::{Codec, Compression};
    use super::*;

    // Các dãy byte dưới đây là ví dụ trong đặc tả ORC v1, mục Run Length Encoding.
    fn stream(data: &[u8]) -> ByteStream {
        let compression = Compression {
            codec: Codec::None,
            block_size: 0,
        };
        ByteStream::new(Bytes::copy_from_slice(data), compression)
    }

    fn take(rle: &mut IntRle, count: usize) -> Result<Vec<i64>> {
        let mut values = Vec::new();
        rle.read(count, |run| {
            values.extend_from_slice(run);
            Ok(())
        })?;
        Ok(values)
    }

    fn integers(data: &[u8], signed: bool, v2: bool, count: usize) -> Vec<i64> {
        let mut rle = IntRle::new(stream(data), signed, v2);
        let values = take(&mut rle, count).unwrap();
        assert!(take(&mut rle, 1).is_err());
        values
    }

    #[test]
    fn byte_va_boolean() {
        let mut rle = ByteRle::new(stream(&[0x61, 0x00]));
        let mut values = Vec::new();
        rle.read(100, &mut values).unwrap();
        assert_eq!(values, [0; 100]);
        assert!(rle.next().is_err());
        let mut rle = ByteRle::new(stream(&[0xfe, 0x44, 0x45]));
        assert_eq!([rle.next().unwrap(), rle.next().unwrap()], [0x44, 0x45]);
        let mut rle = BoolRle::new(stream(&[0xff, 0x80]));
        let mut values = Vec::new();
        rle.read(3, &mut values).unwrap();
        rle.read(5, &mut values).unwrap();
        assert_eq!(
            values,
            [true, false, false, false, false, false, false, false]
        );
        assert!(rle.read(1, &mut values).is_err());
    }

    #[test]
    fn ban_mot() {
        assert_eq!(integers(&[0x61, 0x00, 0x07], false, false, 100), [7; 100]);
        let data = [0xfb, 0x02, 0x03, 0x06, 0x07, 0x0b];
        assert_eq!(integers(&data, false, false, 5), [2, 3, 6, 7, 11]);
    }

    #[test]
    fn short_repeat_va_direct() {
        assert_eq!(integers(&[0x0a, 0x27, 0x10], false, true, 5), [10000; 5]);
        let data = [0x5e, 0x03, 0x5c, 0xa1, 0xab, 0x1e, 0xde, 0xad, 0xbe, 0xef];
        assert_eq!(
            integers(&data, false, true, 4),
            [23713, 43806, 57005, 48879]
        );
    }

    #[test]
    fn patched_base() {
        let data = [
            0x8e, 0x09, 0x2b, 0x21, 0x07, 0xd0, 0x1e, 0x00, 0x14, 0x70, 0x28, 0x32, 0x3c, 0x46,
            0x50, 0x5a, 0xfc, 0xe8,
        ];
        let expected = [
            2030, 2000, 2020, 1_000_000, 2040, 2050, 2060, 2070, 2080, 2090,
        ];
        assert_eq!(integers(&data, false, true, 10), expected);
    }

    #[test]
    fn delta() {
        let data = [0xc6, 0x09, 0x02, 0x02, 0x22, 0x42, 0x42, 0x46];
        let expected = [2, 3, 5, 7, 11, 13, 17, 19, 23, 29];
        assert_eq!(integers(&data, false, true, 10), expected);
    }

    #[test]
    fn varint_decimal() {
        assert_eq!(read_big_varint(&mut stream(&[0x01])).unwrap(), -1);
        assert_eq!(read_big_varint(&mut stream(&[0x80, 0x01])).unwrap(), 64);
        assert!(read_big_varint(&mut stream(&[0xff; 20])).is_err());
    }

    // Vị trí gồm chỗ trong stream và số giá trị đã dùng của run, như mục Row Group Index.
    #[test]
    fn nhay_toi_giua_run() {
        let data = [0xfb, 0x02, 0x03, 0x06, 0x07, 0x0b, 0x61, 0x00, 0x07];
        let mut rle = IntRle::new(stream(&data), false, false);
        rle.seek(&mut Positions::new(&[0, 3])).unwrap();
        assert_eq!(take(&mut rle, 3).unwrap(), [7, 11, 7]);
        rle.seek(&mut Positions::new(&[6, 98])).unwrap();
        assert_eq!(take(&mut rle, 2).unwrap(), [7, 7]);
        assert!(take(&mut rle, 1).is_err());

        let mut bits = BoolRle::new(stream(&[0xfe, 0x00, 0x05]));
        bits.seek(&mut Positions::new(&[0, 1, 5])).unwrap();
        let mut values = Vec::new();
        bits.read(3, &mut values).unwrap();
        assert_eq!(values, [true, false, true]);
    }
}
