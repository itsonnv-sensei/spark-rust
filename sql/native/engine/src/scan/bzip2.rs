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

//! Giải nén bzip2 theo đặc tả định dạng, kiểm CRC của từng khối và của cả dòng.

use std::io::{self, BufRead, Read};

/// Số byte của một khối ở mức nén 1.
const LEVEL: usize = 100_000;
const BLOCK_MAGIC: u64 = 0x3141_5926_5359;
const END_MAGIC: u64 = 0x1772_4538_5090;
/// Số ký hiệu dùng chung một bảng mã.
const GROUP: usize = 50;
const MAX_SELECTORS: usize = 18_002;
const MIN_TABLES: usize = 2;
const MAX_TABLES: usize = 6;
const MAX_LENGTH: usize = 20;
const MAX_ALPHA: usize = 258;
/// Ký hiệu RUNB, ký hiệu RUNA đứng trước nó mang số 0.
const RUN_B: usize = 1;

const CRC_TABLE: [u32; 256] = crc_table();

/// Khoảng cách giữa các byte bị lật bit cuối trong khối xáo trộn, giống `BZip2Constants.rNums`.
const SHUFFLE: [u16; 512] = [
    619, 720, 127, 481, 931, 816, 813, 233, 566, 247, 985, 724, 205, 454, 863, 491, 741, 242, 949,
    214, 733, 859, 335, 708, 621, 574, 73, 654, 730, 472, 419, 436, 278, 496, 867, 210, 399, 680,
    480, 51, 878, 465, 811, 169, 869, 675, 611, 697, 867, 561, 862, 687, 507, 283, 482, 129, 807,
    591, 733, 623, 150, 238, 59, 379, 684, 877, 625, 169, 643, 105, 170, 607, 520, 932, 727, 476,
    693, 425, 174, 647, 73, 122, 335, 530, 442, 853, 695, 249, 445, 515, 909, 545, 703, 919, 874,
    474, 882, 500, 594, 612, 641, 801, 220, 162, 819, 984, 589, 513, 495, 799, 161, 604, 958, 533,
    221, 400, 386, 867, 600, 782, 382, 596, 414, 171, 516, 375, 682, 485, 911, 276, 98, 553, 163,
    354, 666, 933, 424, 341, 533, 870, 227, 730, 475, 186, 263, 647, 537, 686, 600, 224, 469, 68,
    770, 919, 190, 373, 294, 822, 808, 206, 184, 943, 795, 384, 383, 461, 404, 758, 839, 887, 715,
    67, 618, 276, 204, 918, 873, 777, 604, 560, 951, 160, 578, 722, 79, 804, 96, 409, 713, 940,
    652, 934, 970, 447, 318, 353, 859, 672, 112, 785, 645, 863, 803, 350, 139, 93, 354, 99, 820,
    908, 609, 772, 154, 274, 580, 184, 79, 626, 630, 742, 653, 282, 762, 623, 680, 81, 927, 626,
    789, 125, 411, 521, 938, 300, 821, 78, 343, 175, 128, 250, 170, 774, 972, 275, 999, 639, 495,
    78, 352, 126, 857, 956, 358, 619, 580, 124, 737, 594, 701, 612, 669, 112, 134, 694, 363, 992,
    809, 743, 168, 974, 944, 375, 748, 52, 600, 747, 642, 182, 862, 81, 344, 805, 988, 739, 511,
    655, 814, 334, 249, 515, 897, 955, 664, 981, 649, 113, 974, 459, 893, 228, 433, 837, 553, 268,
    926, 240, 102, 654, 459, 51, 686, 754, 806, 760, 493, 403, 415, 394, 687, 700, 946, 670, 656,
    610, 738, 392, 760, 799, 887, 653, 978, 321, 576, 617, 626, 502, 894, 679, 243, 440, 680, 879,
    194, 572, 640, 724, 926, 56, 204, 700, 707, 151, 457, 449, 797, 195, 791, 558, 945, 679, 297,
    59, 87, 824, 713, 663, 412, 693, 342, 606, 134, 108, 571, 364, 631, 212, 174, 643, 304, 329,
    343, 97, 430, 751, 497, 314, 983, 374, 822, 928, 140, 206, 73, 263, 980, 736, 876, 478, 430,
    305, 170, 514, 364, 692, 829, 82, 855, 953, 676, 246, 369, 970, 294, 750, 807, 827, 150, 790,
    288, 923, 804, 378, 215, 828, 592, 281, 565, 555, 710, 82, 896, 831, 547, 261, 524, 462, 293,
    465, 502, 56, 661, 821, 976, 991, 658, 869, 905, 758, 745, 193, 768, 550, 608, 933, 378, 286,
    215, 979, 792, 961, 61, 688, 793, 644, 986, 403, 106, 366, 905, 644, 372, 567, 466, 434, 645,
    210, 389, 550, 919, 135, 780, 773, 635, 389, 707, 100, 626, 958, 165, 504, 920, 176, 193, 713,
    857, 265, 203, 50, 668, 108, 645, 990, 626, 197, 510, 357, 358, 850, 858, 364, 936, 638,
];

/// Bảng CRC32 đa thức 0x04C11DB7, tính từ bit cao xuống.
const fn crc_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut index = 0;
    while index < 256 {
        let mut crc = (index as u32) << 24;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 0x8000_0000 != 0 {
                (crc << 1) ^ 0x04C1_1DB7
            } else {
                crc << 1
            };
            bit += 1;
        }
        table[index] = crc;
        index += 1;
    }
    table
}

fn crc_update(crc: u32, data: &[u8]) -> u32 {
    data.iter().fold(crc, |crc, &byte| {
        (crc << 8) ^ CRC_TABLE[usize::from((crc >> 24) as u8 ^ byte)]
    })
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("bzip2: {reason}"))
}

/// Đọc từng nhóm bit, bit cao trước.
struct Bits<R> {
    input: R,
    hold: u64,
    count: u32,
}

impl<R: BufRead> Bits<R> {
    /// Byte kế tiếp của nguồn, None khi hết dữ liệu.
    fn byte(&mut self) -> io::Result<Option<u8>> {
        loop {
            match self.input.fill_buf() {
                Ok(buffer) => {
                    let byte = buffer.first().copied();
                    if byte.is_some() {
                        self.input.consume(1);
                    }
                    return Ok(byte);
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }

    /// Lấy `width` bit, không quá 32.
    fn take(&mut self, width: u32) -> io::Result<u32> {
        while self.count < width {
            let Some(byte) = self.byte()? else {
                return Err(invalid("dữ liệu bị cụt"));
            };
            self.hold = (self.hold << 8) | u64::from(byte);
            self.count += 8;
        }
        self.count -= width;
        Ok(((self.hold >> self.count) & ((1u64 << width) - 1)) as u32)
    }

    fn bit(&mut self) -> io::Result<bool> {
        Ok(self.take(1)? == 1)
    }

    /// Bỏ các bit đệm cuối dòng rồi cho biết còn dữ liệu hay không.
    fn next_stream(&mut self) -> io::Result<bool> {
        self.count = 0;
        Ok(!self.input.fill_buf()?.is_empty())
    }
}

/// Bảng mã Huffman chính tắc.
struct Table {
    /// Số ký hiệu theo từng độ dài mã.
    counts: [u16; MAX_LENGTH + 1],
    /// Ký hiệu xếp theo độ dài mã rồi theo số ký hiệu.
    symbols: [u16; MAX_ALPHA],
    shortest: usize,
}

impl Table {
    /// Mỗi độ dài trong `lengths` phải từ 1 tới `MAX_LENGTH`.
    fn new(lengths: &[u8]) -> io::Result<Self> {
        let mut counts = [0u16; MAX_LENGTH + 1];
        for &length in lengths {
            counts[usize::from(length)] += 1;
        }
        let used: u64 = (1..=MAX_LENGTH)
            .map(|length| u64::from(counts[length]) << (MAX_LENGTH - length))
            .sum();
        if used > 1 << MAX_LENGTH {
            return Err(invalid("bảng mã thừa ký hiệu"));
        }
        let mut symbols = [0u16; MAX_ALPHA];
        let mut next = 0;
        for length in 1..=MAX_LENGTH {
            for (symbol, &own) in lengths.iter().enumerate() {
                if usize::from(own) == length {
                    symbols[next] = symbol as u16;
                    next += 1;
                }
            }
        }
        let shortest = (1..=MAX_LENGTH)
            .find(|&length| counts[length] != 0)
            .unwrap_or(MAX_LENGTH);
        Ok(Self {
            counts,
            symbols,
            shortest,
        })
    }

    fn decode<R: BufRead>(&self, bits: &mut Bits<R>) -> io::Result<usize> {
        let mut code = bits.take(self.shortest as u32)?;
        let (mut first, mut index) = (0u32, 0u32);
        for &count in &self.counts[self.shortest..] {
            let count = u32::from(count);
            if let Some(offset) = code.checked_sub(first).filter(|&offset| offset < count) {
                return Ok(usize::from(self.symbols[(index + offset) as usize]));
            }
            index += count;
            first = (first + count) << 1;
            code = (code << 1) | bits.take(1)?;
        }
        Err(invalid("mã không hợp lệ"))
    }
}

/// Đọc danh sách byte có mặt trong khối, trả về số byte.
fn read_used<R: BufRead>(bits: &mut Bits<R>, order: &mut [u8; 256]) -> io::Result<usize> {
    let ranges = bits.take(16)?;
    let mut used = 0;
    for range in 0..16 {
        if ranges & (0x8000 >> range) == 0 {
            continue;
        }
        let present = bits.take(16)?;
        for low in 0..16 {
            if present & (0x8000 >> low) != 0 {
                order[used] = (range * 16 + low) as u8;
                used += 1;
            }
        }
    }
    if used == 0 {
        return Err(invalid("khối không có ký hiệu"));
    }
    Ok(used)
}

/// Bảng mã của từng nhóm, được ghi theo phép đưa lên đầu danh sách.
fn read_selectors<R: BufRead>(bits: &mut Bits<R>, tables: usize) -> io::Result<Vec<u8>> {
    let count = bits.take(15)? as usize;
    if count == 0 || count > MAX_SELECTORS {
        return Err(invalid("số bộ chọn không hợp lệ"));
    }
    let mut order: [u8; MAX_TABLES] = [0, 1, 2, 3, 4, 5];
    let mut selectors = Vec::with_capacity(count);
    for _ in 0..count {
        let mut position = 0;
        while bits.bit()? {
            position += 1;
            if position >= tables {
                return Err(invalid("bộ chọn vượt số bảng mã"));
            }
        }
        order[..=position].rotate_right(1);
        selectors.push(order[0]);
    }
    Ok(selectors)
}

/// Độ dài mã ghi theo chênh lệch so với ký hiệu đứng trước.
fn read_table<R: BufRead>(bits: &mut Bits<R>, alpha: usize) -> io::Result<Table> {
    let mut lengths = [0u8; MAX_ALPHA];
    let mut length = bits.take(5)?;
    for slot in &mut lengths[..alpha] {
        loop {
            if !(1..=MAX_LENGTH as u32).contains(&length) {
                return Err(invalid("độ dài mã không hợp lệ"));
            }
            if !bits.bit()? {
                break;
            }
            if bits.bit()? {
                length -= 1;
            } else {
                length += 1;
            }
        }
        *slot = length as u8;
    }
    Table::new(&lengths[..alpha])
}

/// Dãy bit lật của khối xáo trộn. Hadoop ghi dạng này khi dữ liệu lặp nhiều làm sắp xếp chậm.
#[derive(Default)]
struct Shuffle {
    left: u16,
    next: usize,
}

impl Shuffle {
    /// Bit cần lật ở byte kế tiếp.
    fn mask(&mut self) -> u8 {
        if self.left == 0 {
            self.left = SHUFFLE[self.next];
            self.next = (self.next + 1) % SHUFFLE.len();
        }
        self.left -= 1;
        u8::from(self.left == 1)
    }
}

/// Khối đang xuất dữ liệu.
#[derive(Default)]
struct Block {
    /// None là khối thường.
    shuffle: Option<Shuffle>,
    /// Byte của phép đổi BWT ở 8 bit thấp, vị trí kế tiếp ở các bit cao.
    links: Vec<u32>,
    next: u32,
    left: usize,
    /// Số byte giống nhau liên tiếp vừa xuất.
    run: u8,
    last: u8,
    /// Số byte lặp còn phải xuất.
    repeat: u8,
    crc: u32,
    expected: u32,
}

impl Block {
    fn load<R: BufRead>(&mut self, bits: &mut Bits<R>, capacity: usize) -> io::Result<()> {
        self.expected = bits.take(32)?;
        self.shuffle = bits.bit()?.then(Shuffle::default);
        let origin = bits.take(24)? as usize;
        let mut order = [0u8; 256];
        let used = read_used(bits, &mut order)?;
        let count = bits.take(3)? as usize;
        if !(MIN_TABLES..=MAX_TABLES).contains(&count) {
            return Err(invalid("số bảng mã không hợp lệ"));
        }
        let selectors = read_selectors(bits, count)?;
        // Bảng chữ gồm thêm RUNA, RUNB và dấu hết khối, bớt byte đứng đầu danh sách
        let tables = (0..count)
            .map(|_| read_table(bits, used + 2))
            .collect::<io::Result<Vec<_>>>()?;
        self.symbols(bits, capacity, &mut order, used + 1, &selectors, &tables)?;
        self.invert(origin)
    }

    /// Giải mã Huffman, đoạn lặp và phép đưa lên đầu thành dữ liệu của phép đổi BWT.
    fn symbols<R: BufRead>(
        &mut self,
        bits: &mut Bits<R>,
        capacity: usize,
        order: &mut [u8; 256],
        end: usize,
        selectors: &[u8],
        tables: &[Table],
    ) -> io::Result<()> {
        self.links.clear();
        self.links
            .try_reserve(capacity)
            .map_err(|_| io::Error::from(io::ErrorKind::OutOfMemory))?;
        let mut selectors = selectors.iter();
        let mut table = &tables[0];
        let mut left = 0;
        let (mut run, mut weight) = (0usize, 1usize);
        loop {
            if left == 0 {
                let Some(&selector) = selectors.next() else {
                    return Err(invalid("thiếu bộ chọn"));
                };
                table = &tables[usize::from(selector)];
                left = GROUP;
            }
            left -= 1;
            let symbol = table.decode(bits)?;
            if symbol <= RUN_B {
                // Độ dài đoạn lặp ghi theo cơ số 2 không có chữ số 0
                run += weight << symbol;
                weight <<= 1;
                if run > capacity - self.links.len() {
                    return Err(invalid("khối dài quá cỡ"));
                }
                continue;
            }
            if run > 0 {
                let length = self.links.len() + run;
                self.links.resize(length, u32::from(order[0]));
                (run, weight) = (0, 1);
            }
            if symbol == end {
                return Ok(());
            }
            let position = symbol - 1;
            let value = order[position];
            order.copy_within(0..position, 1);
            order[0] = value;
            if self.links.len() >= capacity {
                return Err(invalid("khối dài quá cỡ"));
            }
            self.links.push(u32::from(value));
        }
    }

    /// Đảo phép BWT tại chỗ.
    fn invert(&mut self, origin: usize) -> io::Result<()> {
        let length = self.links.len();
        if origin >= length {
            return Err(invalid("vị trí gốc ngoài khối"));
        }
        let mut starts = [0u32; 256];
        for &link in &self.links {
            starts[(link & 0xff) as usize] += 1;
        }
        let mut total = 0;
        for start in &mut starts {
            let count = *start;
            *start = total;
            total += count;
        }
        for i in 0..length {
            let byte = (self.links[i] & 0xff) as usize;
            // Vị trí dưới 900000 nên nằm vừa 24 bit cao
            self.links[starts[byte] as usize] |= (i as u32) << 8;
            starts[byte] += 1;
        }
        self.next = self.links[origin] >> 8;
        self.left = length;
        self.run = 0;
        self.repeat = 0;
        self.crc = u32::MAX;
        Ok(())
    }

    /// Xuất tiếp dữ liệu gốc, sau 4 byte giống nhau là số lần lặp thêm.
    fn drain(&mut self, output: &mut [u8]) -> usize {
        let mut written = 0;
        while written < output.len() {
            if self.repeat > 0 {
                let count = usize::from(self.repeat).min(output.len() - written);
                output[written..written + count].fill(self.last);
                written += count;
                self.repeat -= count as u8;
                continue;
            }
            if self.left == 0 {
                break;
            }
            let link = self.links[self.next as usize];
            self.next = link >> 8;
            self.left -= 1;
            let byte = match &mut self.shuffle {
                Some(shuffle) => link as u8 ^ shuffle.mask(),
                None => link as u8,
            };
            if self.run == 4 {
                self.repeat = byte;
                self.run = 0;
                continue;
            }
            if self.run > 0 && byte == self.last {
                self.run += 1;
            } else {
                self.run = 1;
                self.last = byte;
            }
            output[written] = byte;
            written += 1;
        }
        self.crc = crc_update(self.crc, &output[..written]);
        written
    }

    fn done(&self) -> bool {
        self.left == 0 && self.repeat == 0
    }
}

#[derive(Clone, Copy)]
enum State {
    /// Đầu một dòng bzip2.
    Header,
    /// Đầu một khối hoặc dấu hết dòng.
    Magic,
    Output,
    Done,
}

/// Giải nén một hay nhiều dòng bzip2 nối nhau, bộ nhớ không quá một khối lớn nhất.
pub(super) struct Bzip2Decoder<R> {
    bits: Bits<R>,
    state: State,
    capacity: usize,
    combined: u32,
    block: Block,
}

impl<R: BufRead> Bzip2Decoder<R> {
    pub(super) fn new(input: R) -> Self {
        Self {
            bits: Bits {
                input,
                hold: 0,
                count: 0,
            },
            state: State::Header,
            capacity: 0,
            combined: 0,
            block: Block::default(),
        }
    }

    fn open_stream(&mut self) -> io::Result<()> {
        for expected in *b"BZh" {
            if self.bits.byte()? != Some(expected) {
                return Err(invalid("thiếu phần đầu"));
            }
        }
        let level = match self.bits.byte()? {
            Some(level @ b'1'..=b'9') => usize::from(level - b'0'),
            _ => return Err(invalid("mức nén không hợp lệ")),
        };
        self.capacity = level * LEVEL;
        self.combined = 0;
        self.state = State::Magic;
        Ok(())
    }

    fn next_part(&mut self) -> io::Result<()> {
        let high = u64::from(self.bits.take(24)?);
        let magic = (high << 24) | u64::from(self.bits.take(24)?);
        match magic {
            BLOCK_MAGIC => {
                self.block.load(&mut self.bits, self.capacity)?;
                self.state = State::Output;
            }
            END_MAGIC => {
                if self.bits.take(32)? != self.combined {
                    return Err(invalid("CRC cả dòng không khớp"));
                }
                self.state = if self.bits.next_stream()? {
                    State::Header
                } else {
                    State::Done
                };
            }
            _ => return Err(invalid("dấu khối không hợp lệ")),
        }
        Ok(())
    }

    fn close_block(&mut self) -> io::Result<()> {
        if !self.block.crc != self.block.expected {
            return Err(invalid("CRC khối không khớp"));
        }
        self.combined = self.combined.rotate_left(1) ^ self.block.expected;
        self.state = State::Magic;
        Ok(())
    }
}

impl<R: BufRead> Read for Bzip2Decoder<R> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }
        loop {
            match self.state {
                State::Header => self.open_stream()?,
                State::Magic => self.next_part()?,
                State::Output => {
                    let written = self.block.drain(output);
                    if self.block.done() {
                        self.close_block()?;
                    }
                    if written > 0 {
                        return Ok(written);
                    }
                }
                State::Done => return Ok(0),
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::io::Read;

    use super::{crc_update, Bzip2Decoder, Shuffle, BLOCK_MAGIC, END_MAGIC};

    /// Ghi từng nhóm bit, bit cao trước.
    #[derive(Default)]
    struct Writer {
        bytes: Vec<u8>,
        hold: u64,
        count: u32,
    }

    impl Writer {
        fn put(&mut self, value: u64, width: u32) {
            for i in (0..width).rev() {
                self.hold = (self.hold << 1) | ((value >> i) & 1);
                self.count += 1;
                if self.count == 8 {
                    self.bytes.push(self.hold as u8);
                    self.count = 0;
                }
            }
        }

        fn finish(mut self) -> Vec<u8> {
            while self.count != 0 {
                self.put(0, 1);
            }
            self.bytes
        }
    }

    fn put_zeros(symbols: &mut Vec<usize>, mut rest: usize) {
        while rest > 0 {
            rest -= 1;
            symbols.push(rest & 1);
            rest >>= 1;
        }
    }

    /// Mã hoá một khối không rỗng theo đặc tả, trả về CRC của khối.
    fn block(out: &mut Writer, data: &[u8], shuffled: bool) -> u32 {
        let crc = !crc_update(u32::MAX, data);
        // Lượt nén đoạn lặp đầu tiên
        let mut packed = Vec::new();
        let mut rest = data;
        while let Some(&byte) = rest.first() {
            let run = rest
                .iter()
                .take(259)
                .take_while(|&&next| next == byte)
                .count();
            packed.extend(std::iter::repeat_n(byte, run.min(4)));
            if run >= 4 {
                packed.push((run - 4) as u8);
            }
            rest = &rest[run..];
        }
        if shuffled {
            let mut shuffle = Shuffle::default();
            packed.iter_mut().for_each(|byte| *byte ^= shuffle.mask());
        }

        // Phép đổi BWT bằng cách xếp mọi phép xoay, chỉ hợp cho dữ liệu nhỏ
        let mut rotations: Vec<usize> = (0..packed.len()).collect();
        rotations.sort_by_cached_key(|&start| [&packed[start..], &packed[..start]].concat());
        let origin = rotations.iter().position(|&start| start == 0).unwrap();
        let last: Vec<u8> = rotations
            .iter()
            .map(|&start| packed[(start + packed.len() - 1) % packed.len()])
            .collect();

        let mut used = packed.clone();
        used.sort_unstable();
        used.dedup();
        let mut order = used.clone();
        let mut symbols = Vec::new();
        let mut zeros = 0;
        for &byte in &last {
            let position = order.iter().position(|&value| value == byte).unwrap();
            if position == 0 {
                zeros += 1;
                continue;
            }
            put_zeros(&mut symbols, zeros);
            zeros = 0;
            order[..=position].rotate_right(1);
            symbols.push(position + 1);
        }
        put_zeros(&mut symbols, zeros);
        symbols.push(used.len() + 1);

        out.put(BLOCK_MAGIC, 48);
        out.put(u64::from(crc), 32);
        out.put(u64::from(shuffled), 1);
        out.put(origin as u64, 24);
        let mut ranges = 0u64;
        let mut maps = [0u64; 16];
        for &byte in &used {
            ranges |= 0x8000 >> (byte / 16);
            maps[usize::from(byte / 16)] |= 0x8000 >> (byte % 16);
        }
        out.put(ranges, 16);
        for map in maps {
            if map != 0 {
                out.put(map, 16);
            }
        }

        // Hai bảng mã độ dài đều, bảng sau dài hơn một bit, các nhóm dùng luân phiên
        let alpha = used.len() + 2;
        let width = alpha.next_power_of_two().trailing_zeros();
        let selectors = symbols.len().div_ceil(50);
        out.put(2, 3);
        out.put(selectors as u64, 15);
        for i in 0..selectors {
            if i == 0 {
                out.put(0, 1);
            } else {
                out.put(0b10, 2);
            }
        }
        // Giá trị đầu lệch một để thử cả bước giảm và bước tăng độ dài
        for (start, step) in [(width + 1, 0b11), (width, 0b10)] {
            out.put(u64::from(start), 5);
            out.put(step, 2);
            for _ in 0..alpha {
                out.put(0, 1);
            }
        }
        for (group, chunk) in symbols.chunks(50).enumerate() {
            let own = width + (group % 2) as u32;
            for &symbol in chunk {
                out.put(symbol as u64, own);
            }
        }
        crc
    }

    /// Một dòng bzip2 gồm các khối đã cho, dùng cho test.
    pub(crate) fn stream(level: u8, blocks: &[&[u8]]) -> Vec<u8> {
        write_stream(level, blocks, false)
    }

    fn write_stream(level: u8, blocks: &[&[u8]], shuffled: bool) -> Vec<u8> {
        let mut out = Writer::default();
        for &byte in b"BZh" {
            out.put(u64::from(byte), 8);
        }
        out.put(u64::from(b'0' + level), 8);
        let mut combined = 0u32;
        for &data in blocks {
            combined = combined.rotate_left(1) ^ block(&mut out, data, shuffled);
        }
        out.put(END_MAGIC, 48);
        out.put(u64::from(combined), 32);
        out.finish()
    }

    fn decode(data: &[u8], step: usize) -> std::io::Result<Vec<u8>> {
        let mut decoder = Bzip2Decoder::new(data);
        let mut output = Vec::new();
        let mut buffer = vec![0; step];
        loop {
            let count = decoder.read(&mut buffer)?;
            if count == 0 {
                return Ok(output);
            }
            output.extend_from_slice(&buffer[..count]);
        }
    }

    #[test]
    fn crc_dung_gia_tri_kiem_tra_cong_bo() {
        // Giá trị kiểm tra công bố của CRC-32/BZIP2
        assert_eq!(!crc_update(u32::MAX, b"123456789"), 0xFC89_1918);
    }

    /// Kết quả của lệnh bzip2 khi đầu vào rỗng.
    #[test]
    fn dong_rong_cua_bzip2_that() {
        let empty = [
            0x42, 0x5A, 0x68, 0x39, 0x17, 0x72, 0x45, 0x38, 0x50, 0x90, 0, 0, 0, 0,
        ];
        assert_eq!(decode(&empty, 16).unwrap(), b"");
        assert_eq!(stream(9, &[]), empty);
    }

    #[test]
    fn giai_dung_nhieu_dang_du_lieu() {
        let cases: Vec<Vec<u8>> = vec![
            b"banana".to_vec(),
            b"a".to_vec(),
            b"abababab".to_vec(),
            vec![b'x'; 4],
            vec![b'x'; 5],
            vec![b'x'; 259],
            vec![b'x'; 260],
            vec![b'x'; 1000],
            (0..=255).collect(),
            (0..3000u32).map(|i| (i * 7 % 251) as u8).collect(),
        ];
        for data in &cases {
            let packed = stream(1, &[data.as_slice()]);
            for step in [1, 7, 4096] {
                assert_eq!(&decode(&packed, step).unwrap(), data, "bước {step}");
            }
        }
    }

    #[test]
    fn khoi_xao_tron_giai_dung() {
        // Dài quá vài khoảng đầu của bảng để có byte bị lật, có cả đoạn lặp
        let data: Vec<u8> = (0..5000u32).map(|i| (i / 6 % 200) as u8).collect();
        let packed = write_stream(1, &[&data, b"khoi ngan\n"], true);
        let plain = stream(1, &[&data, b"khoi ngan\n"]);
        assert_ne!(packed, plain);
        for step in [1, 4096] {
            assert_eq!(
                decode(&packed, step).unwrap(),
                decode(&plain, step).unwrap()
            );
        }
        // Bật nhầm cờ xáo trộn thì CRC phải lệch
        let mut wrong = plain;
        wrong[14] |= 0x80;
        assert!(decode(&wrong, 4096).is_err());
    }

    #[test]
    fn nhieu_khoi_va_nhieu_dong_noi_tiep() {
        let mut data = stream(1, &[b"dong mot\n", b"dong hai\n"]);
        data.extend(stream(9, &[]));
        data.extend(stream(5, &[b"dong ba\n"]));
        assert_eq!(decode(&data, 5).unwrap(), b"dong mot\ndong hai\ndong ba\n");
    }

    #[test]
    fn du_lieu_hong_bao_loi() {
        let good = stream(9, &[b"hello hello\n"]);
        assert!(decode(&[], 16).is_err());
        for end in 1..good.len() {
            assert!(decode(&good[..end], 16).is_err(), "cụt còn {end} byte");
        }
        let broken = |change: &dyn Fn(&mut Vec<u8>)| {
            let mut data = good.clone();
            change(&mut data);
            decode(&data, 16).is_err()
        };
        // Byte 10 thuộc CRC khối
        assert!(broken(&|data| data[10] ^= 1));
        assert!(broken(&|data| data[3] = b'0'));
        assert!(broken(&|data| data.push(0)));
        // Byte áp cuối thuộc CRC cả dòng
        assert!(broken(&|data| {
            let index = data.len() - 2;
            data[index] ^= 1;
        }));
    }

    #[test]
    fn dao_bit_bat_ky_khong_gay_panic() {
        let good = stream(1, &[b"abc abc abcabcabc aaaaaaaaaa\n"]);
        for i in 0..good.len() * 8 {
            let mut bad = good.clone();
            bad[i / 8] ^= 0x80 >> (i % 8);
            let _ = decode(&bad, 64);
        }
    }
}
