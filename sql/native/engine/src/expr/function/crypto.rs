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

//! `hmac` và AES theo `ExpressionImplUtils.java`. Thuật toán theo FIPS 197 và NIST SP 800-38D.

use arrow::array::{Array, ArrayRef, AsArray, GenericByteArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, GenericBinaryType};
use md5::Md5;
use sha1::Sha1;
use sha2::{Digest, Sha224, Sha256, Sha384, Sha512};

use super::encoding::strings;
use super::{Call, Kernel, KernelError};
use crate::error::Result;
use crate::expr::ExprRef;
use crate::proto::scalar_function::Function;

type Binaries = GenericByteArray<GenericBinaryType<i32>>;

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    use DataType::Binary;

    let kernel = match (call.function, call.arg_types().as_slice()) {
        (Function::Hmac, [Binary, Binary, Binary]) => Crypto::Hmac,
        (Function::AesDecrypt, [Binary, Binary, Binary, Binary, Binary]) => {
            Crypto::Decrypt { lenient: false }
        }
        (Function::TryAesDecrypt, [Binary, Binary, Binary, Binary, Binary]) => {
            Crypto::Decrypt { lenient: true }
        }
        (Function::AesEncrypt, [Binary, Binary, Binary, Binary, Binary, Binary]) => Crypto::Encrypt,
        _ => return Err(call.unsupported()),
    };
    if call.data_type != Binary {
        return Err(call.unsupported());
    }
    Ok(call.null_intolerant(true, kernel))
}

#[derive(Debug, Clone, Copy)]
enum Crypto {
    Hmac,
    Decrypt { lenient: bool },
    Encrypt,
}

/// Lý do không ra kết quả.
#[derive(Debug, PartialEq)]
enum Problem {
    /// Spark chắc chắn báo lỗi.
    Fail,
    /// Không chắc, để Spark tính.
    Unsure,
}

impl Kernel for Crypto {
    fn evaluate(
        &self,
        args: &[ArrayRef],
        nulls: Option<&NullBuffer>,
    ) -> std::result::Result<ArrayRef, KernelError> {
        let columns: Vec<&Binaries> = args.iter().map(|a| a.as_binary::<i32>()).collect();
        let rows = args[0].len();
        // Khoá thường là hằng nên giữ lại lịch khoá của dòng trước.
        let mut cache: Option<(Vec<u8>, Aes)> = None;
        strings(rows, nulls, |row, out| {
            let value = |i: usize| columns[i].value(row);
            let result = match self {
                Self::Hmac => hmac(value(0), value(1), value(2)),
                Self::Decrypt { .. } => cached(&mut cache, value(1)).and_then(|aes| {
                    let mode = Mode::parse(value(2), value(3))?;
                    decrypt(aes, mode, value(0), value(4))
                }),
                Self::Encrypt => cached(&mut cache, value(1)).and_then(|aes| {
                    let mode = Mode::parse(value(2), value(3))?;
                    encrypt(aes, mode, value(0), value(4), value(5))
                }),
            };
            match result {
                Ok(bytes) => {
                    out.extend_from_slice(&bytes);
                    Ok(true)
                }
                Err(Problem::Fail) if matches!(self, Self::Decrypt { lenient: true }) => Ok(false),
                Err(_) => Err(KernelError::Host),
            }
        })
    }
}

fn cached<'a>(
    cache: &'a mut Option<(Vec<u8>, Aes)>,
    key: &[u8],
) -> std::result::Result<&'a Aes, Problem> {
    if cache.as_ref().is_none_or(|(known, _)| known != key) {
        *cache = Some((key.to_vec(), Aes::new(key).ok_or(Problem::Fail)?));
    }
    cache.as_ref().map(|(_, aes)| aes).ok_or(Problem::Unsure)
}

fn digest_hmac<D: Digest>(key: &[u8], message: &[u8], block: usize) -> Vec<u8> {
    let mut padded = if key.len() > block {
        D::digest(key).to_vec()
    } else {
        key.to_vec()
    };
    padded.resize(block, 0);
    let pad = |mask: u8| padded.iter().map(|b| b ^ mask).collect::<Vec<u8>>();
    let mut inner = D::new();
    inner.update(pad(0x36));
    inner.update(message);
    let mut outer = D::new();
    outer.update(pad(0x5c));
    outer.update(inner.finalize());
    outer.finalize().to_vec()
}

fn hmac(key: &[u8], message: &[u8], algorithm: &[u8]) -> std::result::Result<Vec<u8>, Problem> {
    // SecretKeySpec của Java không nhận khoá rỗng.
    if key.is_empty() {
        return Err(Problem::Fail);
    }
    Ok(match algorithm.to_ascii_uppercase().as_slice() {
        b"SHA-224" | b"SHA224" => digest_hmac::<Sha224>(key, message, 64),
        b"SHA-256" | b"SHA256" => digest_hmac::<Sha256>(key, message, 64),
        b"SHA-384" | b"SHA384" => digest_hmac::<Sha384>(key, message, 128),
        b"SHA-512" | b"SHA512" => digest_hmac::<Sha512>(key, message, 128),
        b"SHA-1" | b"SHA1" => digest_hmac::<Sha1>(key, message, 64),
        b"MD5" => digest_hmac::<Md5>(key, message, 64),
        _ => return Err(Problem::Unsure),
    })
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Mode {
    Ecb,
    Cbc,
    Gcm,
}

impl Mode {
    fn parse(mode: &[u8], padding: &[u8]) -> std::result::Result<Self, Problem> {
        // `equalsIgnoreCase` của Java còn nhận vài ký tự ngoài ASCII.
        if !mode.is_ascii() || !padding.is_ascii() {
            return Err(Problem::Unsure);
        }
        let is = |text: &[u8], name: &str| text.eq_ignore_ascii_case(name.as_bytes());
        let pkcs = is(padding, "PKCS") || is(padding, "DEFAULT");
        let none = is(padding, "NONE") || is(padding, "DEFAULT");
        if is(mode, "ECB") && pkcs {
            Ok(Self::Ecb)
        } else if is(mode, "CBC") && pkcs {
            Ok(Self::Cbc)
        } else if is(mode, "GCM") && none {
            Ok(Self::Gcm)
        } else {
            Err(Problem::Fail)
        }
    }
}

const fn multiply(mut a: u8, mut b: u8) -> u8 {
    let mut product = 0;
    while b != 0 {
        if b & 1 != 0 {
            product ^= a;
        }
        a = double(a);
        b >>= 1;
    }
    product
}

/// Nhân với x trong GF(2^8) của AES.
const fn double(a: u8) -> u8 {
    (a << 1) ^ if a & 0x80 != 0 { 0x1b } else { 0 }
}

/// Bảng S tính lúc biên dịch: nghịch đảo trong GF(2^8) rồi biến đổi affine.
const fn substitution() -> [u8; 256] {
    let mut table = [0; 256];
    let mut x = 0;
    while x < 256 {
        // Nghịch đảo là luỹ thừa 254.
        let mut inverse = 1;
        let mut i = 0;
        while i < 254 {
            inverse = multiply(inverse, x as u8);
            i += 1;
        }
        table[x] = inverse
            ^ inverse.rotate_left(1)
            ^ inverse.rotate_left(2)
            ^ inverse.rotate_left(3)
            ^ inverse.rotate_left(4)
            ^ 0x63;
        x += 1;
    }
    table
}

const fn inverted(table: [u8; 256]) -> [u8; 256] {
    let mut result = [0; 256];
    let mut x = 0;
    while x < 256 {
        result[table[x] as usize] = x as u8;
        x += 1;
    }
    result
}

const SBOX: [u8; 256] = substitution();
const INVERSE_SBOX: [u8; 256] = inverted(SBOX);

type Block = [u8; 16];

#[derive(Debug)]
struct Aes {
    keys: Vec<Block>,
}

fn add_key(state: &mut Block, key: &Block) {
    for (byte, k) in state.iter_mut().zip(key) {
        *byte ^= k;
    }
}

fn mix_columns(state: &mut Block) {
    for column in state.as_chunks_mut::<4>().0 {
        let all = column[0] ^ column[1] ^ column[2] ^ column[3];
        let first = column[0];
        for i in 0..4 {
            let next = if i == 3 { first } else { column[i + 1] };
            column[i] ^= all ^ double(column[i] ^ next);
        }
    }
}

impl Aes {
    /// `None` khi độ dài khoá không phải 16, 24 hoặc 32 byte.
    fn new(key: &[u8]) -> Option<Self> {
        if !matches!(key.len(), 16 | 24 | 32) {
            return None;
        }
        let words = key.len() / 4;
        let rounds = words + 6;
        let mut schedule: Vec<[u8; 4]> = key.as_chunks::<4>().0.to_vec();
        let mut constant = 1_u8;
        for i in words..4 * (rounds + 1) {
            let mut word = schedule[i - 1];
            if i % words == 0 {
                word.rotate_left(1);
                word = word.map(|b| SBOX[usize::from(b)]);
                word[0] ^= constant;
                constant = double(constant);
            } else if words > 6 && i % words == 4 {
                word = word.map(|b| SBOX[usize::from(b)]);
            }
            let previous = schedule[i - words];
            schedule.push(std::array::from_fn(|j| previous[j] ^ word[j]));
        }
        let keys = schedule
            .as_chunks::<4>()
            .0
            .iter()
            .map(|four| std::array::from_fn(|i| four[i / 4][i % 4]))
            .collect();
        Some(Self { keys })
    }

    fn encrypt_block(&self, input: Block) -> Block {
        let mut state = input;
        add_key(&mut state, &self.keys[0]);
        let last = self.keys.len() - 1;
        for (round, key) in self.keys.iter().enumerate().skip(1) {
            let old = state;
            // Thay byte và dịch hàng làm một lượt.
            state = std::array::from_fn(|i| SBOX[usize::from(old[(i + 4 * (i % 4)) % 16])]);
            if round != last {
                mix_columns(&mut state);
            }
            add_key(&mut state, key);
        }
        state
    }

    fn decrypt_block(&self, input: Block) -> Block {
        let mut state = input;
        let last = self.keys.len() - 1;
        add_key(&mut state, &self.keys[last]);
        for round in (0..last).rev() {
            let old = state;
            state = std::array::from_fn(|i| {
                INVERSE_SBOX[usize::from(old[(i + 16 - 4 * (i % 4)) % 16])]
            });
            add_key(&mut state, &self.keys[round]);
            if round != 0 {
                // Nghịch đảo của trộn cột là một bước tiền xử lý rồi trộn cột.
                for column in state.as_chunks_mut::<4>().0 {
                    let even = double(double(column[0] ^ column[2]));
                    let odd = double(double(column[1] ^ column[3]));
                    column[0] ^= even;
                    column[1] ^= odd;
                    column[2] ^= even;
                    column[3] ^= odd;
                }
                mix_columns(&mut state);
            }
        }
        state
    }
}

fn block_of(bytes: &[u8]) -> Block {
    let mut block = [0; 16];
    for (target, source) in block.iter_mut().zip(bytes) {
        *target = *source;
    }
    block
}

/// Thêm PKCS5 rồi mã hoá, `previous` khác `None` là CBC.
fn encrypt_blocks(aes: &Aes, input: &[u8], mut previous: Option<Block>, out: &mut Vec<u8>) {
    let pad = 16 - input.len() % 16;
    let mut padded = input.to_vec();
    padded.resize(input.len() + pad, pad as u8);
    for chunk in padded.as_chunks::<16>().0 {
        let mut block = *chunk;
        if let Some(previous) = &previous {
            add_key(&mut block, previous);
        }
        let encrypted = aes.encrypt_block(block);
        if previous.is_some() {
            previous = Some(encrypted);
        }
        out.extend_from_slice(&encrypted);
    }
}

fn decrypt_blocks(
    aes: &Aes,
    input: &[u8],
    mut previous: Option<Block>,
) -> std::result::Result<Vec<u8>, Problem> {
    if !input.len().is_multiple_of(16) {
        return Err(Problem::Fail);
    }
    // Java trả mảng rỗng hay báo lỗi ở đầu vào rỗng thì để Spark quyết định.
    if input.is_empty() {
        return Err(Problem::Unsure);
    }
    let mut out = Vec::with_capacity(input.len());
    for &block in input.as_chunks::<16>().0 {
        let mut plain = aes.decrypt_block(block);
        if let Some(previous) = &previous {
            add_key(&mut plain, previous);
        }
        if previous.is_some() {
            previous = Some(block);
        }
        out.extend_from_slice(&plain);
    }
    let pad = usize::from(out.last().copied().ok_or(Problem::Unsure)?);
    let length = out.len().checked_sub(pad).ok_or(Problem::Fail)?;
    if !(1..=16).contains(&pad) || out[length..].iter().any(|&b| usize::from(b) != pad) {
        return Err(Problem::Fail);
    }
    out.truncate(length);
    Ok(out)
}

struct Gcm<'a> {
    aes: &'a Aes,
    /// `H * x^i` để nhân trong GF(2^128).
    powers: [u128; 128],
    /// Khối đếm đầu tiên J0.
    start: u128,
}

impl<'a> Gcm<'a> {
    fn new(aes: &'a Aes, iv: &[u8]) -> Self {
        let mut value = u128::from_be_bytes(aes.encrypt_block([0; 16]));
        let mut powers = [0; 128];
        for power in &mut powers {
            *power = value;
            let carry = value & 1;
            value >>= 1;
            if carry != 0 {
                value ^= 0xe1 << 120;
            }
        }
        let mut start = block_of(iv);
        start[15] = 1;
        Self {
            aes,
            powers,
            start: u128::from_be_bytes(start),
        }
    }

    fn multiply(&self, mut x: u128) -> u128 {
        let mut result = 0;
        while x != 0 {
            let i = x.leading_zeros();
            result ^= self.powers[i as usize];
            x &= !(1_u128 << (127 - i));
        }
        result
    }

    /// Chế độ đếm, vừa mã hoá vừa giải mã.
    fn apply(&self, input: &[u8], out: &mut Vec<u8>) {
        let high = self.start & !u128::from(u32::MAX);
        let mut counter = self.start as u32;
        for chunk in input.chunks(16) {
            counter = counter.wrapping_add(1);
            let stream = self
                .aes
                .encrypt_block((high | u128::from(counter)).to_be_bytes());
            out.extend(chunk.iter().zip(stream).map(|(a, b)| a ^ b));
        }
    }

    fn tag(&self, aad: &[u8], cipher: &[u8]) -> Block {
        let mut hash = 0;
        for chunk in aad.chunks(16).chain(cipher.chunks(16)) {
            hash = self.multiply(hash ^ u128::from_be_bytes(block_of(chunk)));
        }
        let lengths = ((aad.len() as u128 * 8) << 64) | (cipher.len() as u128 * 8);
        hash = self.multiply(hash ^ lengths);
        let mask = u128::from_be_bytes(self.aes.encrypt_block(self.start.to_be_bytes()));
        (hash ^ mask).to_be_bytes()
    }
}

fn decrypt(
    aes: &Aes,
    mode: Mode,
    input: &[u8],
    aad: &[u8],
) -> std::result::Result<Vec<u8>, Problem> {
    match mode {
        // ECB không kiểm tra AAD khi giải mã.
        Mode::Ecb => decrypt_blocks(aes, input, None),
        Mode::Cbc => {
            if input.len() < 16 || !aad.is_empty() {
                return Err(Problem::Fail);
            }
            let (iv, body) = input.split_at(16);
            decrypt_blocks(aes, body, Some(block_of(iv)))
        }
        Mode::Gcm => {
            if input.len() < 12 + 16 {
                return Err(Problem::Fail);
            }
            let (iv, rest) = input.split_at(12);
            let (body, tag) = rest.split_at(rest.len() - 16);
            let gcm = Gcm::new(aes, iv);
            let difference = gcm
                .tag(aad, body)
                .iter()
                .zip(tag)
                .fold(0_u8, |sum, (a, b)| sum | (a ^ b));
            if difference != 0 {
                return Err(Problem::Fail);
            }
            let mut out = Vec::with_capacity(body.len());
            gcm.apply(body, &mut out);
            Ok(out)
        }
    }
}

fn encrypt(
    aes: &Aes,
    mode: Mode,
    input: &[u8],
    iv: &[u8],
    aad: &[u8],
) -> std::result::Result<Vec<u8>, Problem> {
    let iv_length = match mode {
        Mode::Ecb => 0,
        Mode::Cbc => 16,
        Mode::Gcm => 12,
    };
    // IV bỏ trống thì Spark sinh ngẫu nhiên nên để Spark tính.
    if iv.is_empty() && iv_length != 0 {
        return Err(Problem::Unsure);
    }
    if iv.len() != iv_length || (mode != Mode::Gcm && !aad.is_empty()) {
        return Err(Problem::Fail);
    }
    let mut out = iv.to_vec();
    match mode {
        Mode::Ecb => encrypt_blocks(aes, input, None, &mut out),
        Mode::Cbc => encrypt_blocks(aes, input, Some(block_of(iv)), &mut out),
        Mode::Gcm => {
            let gcm = Gcm::new(aes, iv);
            gcm.apply(input, &mut out);
            let tag = gcm.tag(aad, &out[iv.len()..]);
            out.extend_from_slice(&tag);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use base64::engine::general_purpose::STANDARD;
    use base64::Engine;

    use super::*;

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }

    // FIPS 197, phụ lục C.
    #[test]
    fn khoi_aes_theo_fips_197() {
        let plain = block_of(&hex("00112233445566778899aabbccddeeff"));
        for (length, expected) in [
            (16, "69c4e0d86a7b0430d8cdb78070b4c55a"),
            (24, "dda97ca4864cdfe06eaf70a0ec0d7191"),
            (32, "8ea2b7ca516745bfeafc49904b496089"),
        ] {
            let bytes: Vec<u8> = (0..length).collect();
            let aes = Aes::new(&bytes).unwrap();
            let cipher = aes.encrypt_block(plain);
            assert_eq!(cipher.to_vec(), hex(expected));
            assert_eq!(aes.decrypt_block(cipher), plain);
        }
    }

    // Test case 1 và 2 của tài liệu GCM gửi NIST.
    #[test]
    fn gcm_theo_nist() {
        let aes = Aes::new(&[0; 16]).unwrap();
        let empty = encrypt(&aes, Mode::Gcm, &[], &[0; 12], &[]).unwrap();
        assert_eq!(
            empty[12..].to_vec(),
            hex("58e2fccefa7e3061367f1d57a4e7455a")
        );
        let one = encrypt(&aes, Mode::Gcm, &[0; 16], &[0; 12], &[]).unwrap();
        let expected = "0388dace60b6a392f328c2b971b2fe78ab6e47d42cec13bdf53a67b21257bddf";
        assert_eq!(one[12..].to_vec(), hex(expected));
    }

    // Ví dụ của AesEncrypt và AesDecrypt trong misc.scala.
    #[test]
    fn vi_du_cua_spark() {
        let aes = Aes::new(b"abcdefghijklmnop12345678ABCDEFGH").unwrap();
        let cbc = encrypt(&aes, Mode::Cbc, b"Spark", &[0; 16], &[]).unwrap();
        assert_eq!(
            STANDARD.encode(&cbc),
            "AAAAAAAAAAAAAAAAAAAAAPSd4mWyMZ5mhvjiAPQJnfg="
        );
        let aad = b"This is an AAD mixed into the input";
        let gcm = encrypt(&aes, Mode::Gcm, b"Spark", &[0; 12], aad).unwrap();
        assert_eq!(
            STANDARD.encode(&gcm),
            "AAAAAAAAAAAAAAAAQiYi+sTLm7KD9UcZ2nlRdYDe/PX4"
        );
        assert_eq!(decrypt(&aes, Mode::Gcm, &gcm, aad), Ok(b"Spark".to_vec()));
        assert_eq!(decrypt(&aes, Mode::Gcm, &gcm, &[]), Err(Problem::Fail));

        let aes = Aes::new(b"1234567890abcdef").unwrap();
        let ecb = STANDARD.decode("3lmwu+Mw0H3fi5NDvcu9lg==").unwrap();
        assert_eq!(
            decrypt(&aes, Mode::Ecb, &ecb, &[]),
            Ok(b"Spark SQL".to_vec())
        );
        let cbc = STANDARD
            .decode("2NYmDCjgXTbbxGA3/SnJEfFC/JQ7olk2VQWReIAAFKo=")
            .unwrap();
        assert_eq!(
            decrypt(&aes, Mode::Cbc, &cbc, &[]),
            Ok(b"Apache Spark".to_vec())
        );
    }

    // RFC 4231, test case 2.
    #[test]
    fn hmac_theo_rfc_4231() {
        let message = b"what do ya want for nothing?";
        let expected = "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843";
        assert_eq!(hmac(b"Jefe", message, b"sha-256"), Ok(hex(expected)));
        assert_eq!(hmac(b"", message, b"SHA-256"), Err(Problem::Fail));
    }
}
