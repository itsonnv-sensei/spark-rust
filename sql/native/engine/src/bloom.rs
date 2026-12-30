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

//! Bộ lọc bloom của `common/sketch`: ba phiên bản định dạng, cùng bit và cùng byte với bản Java.

/// Hằng tỉ lệ vàng 64 bit mà V3 cộng dồn cho từng vị trí.
const GOLDEN_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BloomShape {
    /// 1, 2 hoặc 3.
    pub version: u32,
    pub hashes: i32,
    /// Số từ 64 bit của mảng bit.
    pub words: usize,
}

/// Phần đầu đã đọc của một bộ lọc dạng byte: hình dạng, hạt giống và các từ.
struct Serialized<'a> {
    shape: BloomShape,
    seed: i32,
    words: &'a [[u8; 8]],
}

fn read_int(bytes: &[u8], at: usize) -> Option<i32> {
    let part = bytes.get(at..at.checked_add(4)?)?;
    Some(i32::from_be_bytes(part.try_into().ok()?))
}

/// None khi phiên bản lạ hoặc thiếu byte. Byte thừa phía sau được bỏ qua như Java.
fn split(bytes: &[u8]) -> Option<Serialized<'_>> {
    let version = read_int(bytes, 0)?;
    let hashes = read_int(bytes, 4)?;
    let (seed, at) = match version {
        1 => (0, 8),
        2 | 3 => (read_int(bytes, 8)?, 12),
        _ => return None,
    };
    let words = usize::try_from(read_int(bytes, at)?).ok()?;
    if words == 0 {
        return None;
    }
    let data = bytes.get(at + 4..)?;
    let data = data.get(..words.checked_mul(8)?)?;
    let (words, _) = data.as_chunks::<8>();
    Some(Serialized {
        shape: BloomShape {
            version: version as u32,
            hashes,
            words: words.len(),
        },
        seed,
        words,
    })
}

fn mix_k1(k: u32) -> u32 {
    k.wrapping_mul(0xcc9e_2d51)
        .rotate_left(15)
        .wrapping_mul(0x1b87_3593)
}

fn mix_h1(h: u32, k: u32) -> u32 {
    (h ^ k)
        .rotate_left(13)
        .wrapping_mul(5)
        .wrapping_add(0xe654_6b64)
}

fn fmix(mut h: u32, length: u32) -> u32 {
    h ^= length;
    h ^= h >> 16;
    h = h.wrapping_mul(0x85eb_ca6b);
    h ^= h >> 13;
    h = h.wrapping_mul(0xc2b2_ae35);
    h ^ (h >> 16)
}

/// `Murmur3_x86_32.hashLong`.
fn hash_long(value: i64, seed: i32) -> i32 {
    let low = value as u32;
    let high = (value as u64 >> 32) as u32;
    let h = mix_h1(seed as u32, mix_k1(low));
    fmix(mix_h1(h, mix_k1(high)), 8) as i32
}

/// `Murmur3_x86_32.hashUnsafeBytes`: byte lẻ cuối được trộn riêng và mở rộng dấu.
pub(crate) fn hash_bytes(bytes: &[u8], seed: i32) -> i32 {
    let (words, tail) = bytes.as_chunks::<4>();
    let mut h = seed as u32;
    for word in words {
        h = mix_h1(h, mix_k1(u32::from_le_bytes(*word)));
    }
    for &byte in tail {
        h = mix_h1(h, mix_k1(byte as i8 as i32 as u32));
    }
    fmix(h, bytes.len() as u32) as i32
}

/// Gọi `visit` cho từng vị trí bit của phần tử, dừng khi nó trả false.
fn positions(shape: BloomShape, h1: i32, h2: i32, mut visit: impl FnMut(u64) -> bool) -> bool {
    let bits = shape.words as u64 * 64;
    match shape.version {
        1 => (1..=shape.hashes).all(|i| {
            let combined = h1.wrapping_add(i.wrapping_mul(h2));
            let positive = if combined < 0 { !combined } else { combined };
            visit(positive as u64 % bits)
        }),
        2 => {
            let mut combined = i64::from(h1).wrapping_mul(i64::from(i32::MAX));
            (0..shape.hashes).all(|_| {
                combined = combined.wrapping_add(i64::from(h2));
                let positive = if combined < 0 { !combined } else { combined };
                visit(positive as u64 % bits)
            })
        }
        _ => {
            let mut state = (u64::from(h1 as u32) << 32) | u64::from(h2 as u32);
            (0..shape.hashes).all(|_| {
                state = state.wrapping_add(GOLDEN_GAMMA);
                let mut z = (state ^ (state >> 33)).wrapping_mul(0xff51_afd7_ed55_8ccd);
                z = (z ^ (z >> 33)).wrapping_mul(0xc4ce_b9fe_1a85_ec53);
                z ^= z >> 33;
                visit(((u128::from(z) * u128::from(bits)) >> 64) as u64)
            })
        }
    }
}

#[derive(Debug)]
pub(crate) struct BloomFilter {
    shape: BloomShape,
    seed: i32,
    words: Vec<u64>,
}

impl BloomFilter {
    /// Bộ lọc rỗng với hạt giống 0 như `BloomFilterAggregate`.
    pub fn new(shape: BloomShape) -> Self {
        Self {
            shape,
            seed: 0,
            words: vec![0; shape.words],
        }
    }

    pub fn parse(bytes: &[u8]) -> Option<Self> {
        let parsed = split(bytes)?;
        Some(Self {
            shape: parsed.shape,
            seed: parsed.seed,
            words: parsed
                .words
                .iter()
                .map(|w| u64::from_be_bytes(*w))
                .collect(),
        })
    }

    fn set(&mut self, h1: i32, h2: i32) {
        let words = &mut self.words;
        positions(self.shape, h1, h2, |bit| {
            if let Some(word) = words.get_mut((bit >> 6) as usize) {
                *word |= 1 << (bit & 63);
            }
            true
        });
    }

    fn test(&self, h1: i32, h2: i32) -> bool {
        positions(self.shape, h1, h2, |bit| {
            let word = self.words.get((bit >> 6) as usize);
            word.is_some_and(|word| word & (1 << (bit & 63)) != 0)
        })
    }

    pub fn put_long(&mut self, value: i64) {
        let h1 = hash_long(value, self.seed);
        self.set(h1, hash_long(value, h1));
    }

    pub fn put_binary(&mut self, value: &[u8]) {
        let h1 = hash_bytes(value, self.seed);
        self.set(h1, hash_bytes(value, h1));
    }

    pub fn might_contain_long(&self, value: i64) -> bool {
        let h1 = hash_long(value, self.seed);
        self.test(h1, hash_long(value, h1))
    }

    /// `mergeInPlace` với bộ lọc dạng byte. False khi hai bộ lọc không gộp được.
    pub fn merge(&mut self, bytes: &[u8]) -> bool {
        let Some(other) = split(bytes) else {
            return false;
        };
        if other.shape != self.shape || other.seed != self.seed {
            return false;
        }
        for (word, input) in self.words.iter_mut().zip(other.words) {
            *word |= u64::from_be_bytes(*input);
        }
        true
    }

    /// Không bit nào bật thì hàm gộp trả null.
    pub fn is_empty(&self) -> bool {
        self.words.iter().all(|&word| word == 0)
    }

    /// Ghi đúng định dạng `writeTo` vào cuối `out`.
    pub fn write(&self, out: &mut Vec<u8>) {
        write_header(self.shape, self.seed, out);
        for word in &self.words {
            out.extend_from_slice(&word.to_be_bytes());
        }
    }
}

fn write_header(shape: BloomShape, seed: i32, out: &mut Vec<u8>) {
    out.extend_from_slice(&(shape.version as i32).to_be_bytes());
    out.extend_from_slice(&shape.hashes.to_be_bytes());
    if shape.version != 1 {
        out.extend_from_slice(&seed.to_be_bytes());
    }
    out.extend_from_slice(&(shape.words as i32).to_be_bytes());
}

/// Số byte của một bộ lọc dạng byte với hình dạng này.
pub(crate) fn serialized_len(shape: BloomShape) -> usize {
    let header = if shape.version == 1 { 12 } else { 16 };
    header + shape.words * 8
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shape(version: u32, words: usize) -> BloomShape {
        BloomShape {
            version,
            hashes: 5,
            words,
        }
    }

    // Murmur3_x86_32Suite.testKnownLongInputs
    #[test]
    fn bam_long_giong_java() {
        for (input, wanted) in [
            (0, 1_669_671_676),
            (-42, -846_261_623),
            (42, 1_871_679_806),
            (i64::MIN, 1_366_273_829),
            (i64::MAX, -2_106_506_049),
        ] {
            assert_eq!(hash_long(input, 0), wanted);
        }
    }

    // BloomFilterSuite: phần tử đã thêm luôn được tìm thấy, đọc lại vẫn nguyên
    #[test]
    fn them_ghi_roi_doc_lai_o_ca_ba_phien_ban() {
        for version in 1..=3 {
            let mut filter = BloomFilter::new(shape(version, 16));
            assert!(filter.is_empty());
            let values = [0, -1, 7, i64::MIN, i64::MAX];
            values.iter().for_each(|&v| filter.put_long(v));
            let mut bytes = Vec::new();
            filter.write(&mut bytes);
            assert_eq!(bytes.len(), serialized_len(filter.shape));
            assert_eq!(bytes[..4], (version as i32).to_be_bytes());
            let read = BloomFilter::parse(&bytes).unwrap();
            assert_eq!(read.words, filter.words);
            assert!(values.iter().all(|&v| read.might_contain_long(v)));
        }
    }

    #[test]
    fn gop_hai_bo_loc_cung_hinh_dang() {
        let mut left = BloomFilter::new(shape(2, 8));
        let mut right = BloomFilter::new(shape(2, 8));
        left.put_binary(b"a");
        right.put_long(5);
        let mut bytes = Vec::new();
        right.write(&mut bytes);
        assert!(left.merge(&bytes));
        assert!(left.might_contain_long(5));
        assert!(!BloomFilter::new(shape(3, 8)).merge(&bytes));
        assert!(!BloomFilter::new(shape(2, 16)).merge(&bytes));
    }

    #[test]
    fn byte_hong_hoac_phien_ban_la_bi_tu_choi() {
        let mut bytes = Vec::new();
        BloomFilter::new(shape(1, 2)).write(&mut bytes);
        assert!(BloomFilter::parse(&bytes[..bytes.len() - 1]).is_none());
        bytes[3] = 4;
        assert!(BloomFilter::parse(&bytes).is_none());
        assert!(BloomFilter::parse(&[]).is_none());
    }
}
