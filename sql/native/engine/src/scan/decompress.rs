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

//! Giải nén theo luồng file văn bản nén cả file, như các codec của Hadoop.

use std::fmt;
use std::io::{self, BufRead, Read};
use std::sync::Arc;

use flate2::bufread::{MultiGzDecoder, ZlibDecoder};
use zstd::stream::read::Decoder as ZstdDecoder;

use super::bzip2::Bzip2Decoder;
use super::{ByteSource, ScanFile};
use crate::error::{EngineError, Result};

/// Loại nén trong `FileSplit.compression`, cùng số với phía JVM.
pub(super) const NONE: u32 = 0;
const GZIP: u32 = 1;
const ZLIB: u32 = 2;
pub(super) const ZSTD: u32 = 3;
pub(super) const BZIP2: u32 = 4;
const SNAPPY: u32 = 5;
pub(super) const LZ4: u32 = 6;

/// Số byte nén mỗi lần đọc file.
const INPUT: u64 = 128 * 1024;
/// Vùng đệm mặc định của SnappyCodec và Lz4Codec, khối con nén hay giải ra đều không lớn hơn.
const HADOOP_BUFFER: usize = 256 * 1024;

/// Lỗi đọc file, phân biệt với lỗi dữ liệu nén hỏng.
#[derive(Debug)]
struct ReadFailed(String);

impl fmt::Display for ReadFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ReadFailed {}

/// Byte nén của file, vùng đệm không quá `INPUT`.
struct Raw {
    source: Arc<dyn ByteSource>,
    size: u64,
    offset: u64,
    buffer: Vec<u8>,
    head: usize,
}

impl BufRead for Raw {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.head >= self.buffer.len() && self.offset < self.size {
            let length = INPUT.min(self.size - self.offset);
            // Độ dài không quá INPUT nên ép kiểu an toàn
            self.buffer.resize(length as usize, 0);
            self.head = 0;
            if let Err(message) = self.source.read_at(self.offset, &mut self.buffer) {
                self.buffer.clear();
                return Err(io::Error::other(ReadFailed(message)));
            }
            self.offset += length;
        }
        Ok(self.buffer.get(self.head..).unwrap_or_default())
    }

    fn consume(&mut self, amount: usize) {
        self.head = self.head.saturating_add(amount).min(self.buffer.len());
    }
}

impl Read for Raw {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let input = self.fill_buf()?;
        let count = input.len().min(output.len());
        output[..count].copy_from_slice(&input[..count]);
        self.consume(count);
        Ok(count)
    }
}

/// Codec nén theo khối của Hadoop.
#[derive(Clone, Copy)]
enum BlockCodec {
    Snappy,
    Lz4,
}

fn damaged(reason: impl fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.to_string())
}

/// Độ dài 4 byte, byte cao trước.
fn read_length<R: Read>(input: &mut R) -> io::Result<usize> {
    let mut bytes = [0; 4];
    input.read_exact(&mut bytes)?;
    Ok(u32::from_be_bytes(bytes) as usize)
}

/// Khuôn của `BlockCompressorStream`: độ dài gốc rồi các khối con, mỗi khối có độ dài nén.
struct HadoopBlocks<R> {
    input: R,
    codec: BlockCodec,
    /// Số byte gốc của khối lớn hiện tại chưa được giải.
    pending: usize,
    compressed: Vec<u8>,
    /// Khối con vừa giải, phần chưa trả nằm giữa `head` và `filled`.
    output: Vec<u8>,
    filled: usize,
    head: usize,
    finished: bool,
}

impl<R: BufRead> HadoopBlocks<R> {
    fn new(input: R, codec: BlockCodec) -> Self {
        Self {
            input,
            codec,
            pending: 0,
            compressed: Vec::new(),
            output: vec![0; HADOOP_BUFFER],
            filled: 0,
            head: 0,
            finished: false,
        }
    }

    /// Giải khối con kế tiếp, không còn thì đánh dấu hết.
    fn advance(&mut self) -> io::Result<()> {
        if self.pending == 0 {
            if self.input.fill_buf()?.is_empty() {
                self.finished = true;
                return Ok(());
            }
            self.pending = read_length(&mut self.input)?;
            if self.pending == 0 {
                // Hadoop dừng ở độ dài 0, còn byte phía sau thì để Spark đọc
                if !self.input.fill_buf()?.is_empty() {
                    return Err(damaged("còn dữ liệu sau khối rỗng"));
                }
                self.finished = true;
                return Ok(());
            }
            if self.pending > i32::MAX as usize {
                return Err(damaged("độ dài khối không hợp lệ"));
            }
        }
        let length = read_length(&mut self.input)?;
        if length == 0 || length > HADOOP_BUFFER {
            return Err(damaged("độ dài khối nén không hợp lệ"));
        }
        self.compressed.resize(length, 0);
        self.input.read_exact(&mut self.compressed)?;
        let count = match self.codec {
            BlockCodec::Snappy => snap::raw::Decoder::new()
                .decompress(&self.compressed, &mut self.output)
                .map_err(damaged)?,
            BlockCodec::Lz4 => lz4_flex::block::decompress_into(&self.compressed, &mut self.output)
                .map_err(damaged)?,
        };
        if count == 0 || count > self.pending {
            return Err(damaged("khối giải ra sai độ dài"));
        }
        self.pending -= count;
        self.filled = count;
        self.head = 0;
        Ok(())
    }
}

impl<R: BufRead> Read for HadoopBlocks<R> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        while self.head == self.filled && !self.finished {
            self.advance()?;
        }
        let rest = &self.output[self.head..self.filled];
        let count = rest.len().min(output.len());
        output[..count].copy_from_slice(&rest[..count]);
        self.head += count;
        Ok(count)
    }
}

enum Stream {
    Gzip(MultiGzDecoder<Raw>),
    Zlib(ZlibDecoder<Raw>),
    Zstd(ZstdDecoder<'static, Raw>),
    Bzip2(Bzip2Decoder<Raw>),
    Blocks(HadoopBlocks<Raw>),
}

/// Luồng byte đã giải nén của một file.
pub(super) struct Inflater {
    stream: Stream,
    source: Arc<dyn ByteSource>,
    path: String,
}

fn corrupt(path: &str, error: impl fmt::Display) -> EngineError {
    // Spark đọc tiếp và tự báo lỗi của Hadoop nếu file hỏng thật
    EngineError::UnsupportedFile(format!("{path}: không giải nén được: {error}"))
}

impl Inflater {
    pub(super) fn new(file: &ScanFile, kind: u32) -> Result<Self> {
        let raw = Raw {
            source: Arc::clone(&file.source),
            size: file.size,
            offset: 0,
            buffer: Vec::new(),
            head: 0,
        };
        let stream = match kind {
            GZIP => Stream::Gzip(MultiGzDecoder::new(raw)),
            ZLIB => Stream::Zlib(ZlibDecoder::new(raw)),
            ZSTD => {
                Stream::Zstd(ZstdDecoder::with_buffer(raw).map_err(|e| corrupt(&file.path, e))?)
            }
            BZIP2 => Stream::Bzip2(Bzip2Decoder::new(raw)),
            SNAPPY => Stream::Blocks(HadoopBlocks::new(raw, BlockCodec::Snappy)),
            LZ4 => Stream::Blocks(HadoopBlocks::new(raw, BlockCodec::Lz4)),
            other => {
                return Err(EngineError::internal(format!(
                    "loại nén không hợp lệ {other}"
                )))
            }
        };
        Ok(Self {
            stream,
            source: Arc::clone(&file.source),
            path: file.path.clone(),
        })
    }

    fn failure(&self, error: io::Error) -> EngineError {
        if error.get_ref().is_some_and(|e| e.is::<ReadFailed>()) {
            EngineError::File(format!("{}: {error}", self.path))
        } else {
            corrupt(&self.path, error)
        }
    }

    fn read(&mut self, output: &mut [u8]) -> Result<usize> {
        loop {
            if self.source.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            let count = match &mut self.stream {
                Stream::Gzip(stream) => stream.read(output),
                Stream::Zlib(stream) => stream.read(output),
                Stream::Zstd(stream) => stream.read(output),
                Stream::Bzip2(stream) => stream.read(output),
                Stream::Blocks(stream) => stream.read(output),
            };
            match count {
                Ok(count) => return Ok(count),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(self.failure(error)),
            }
        }
    }

    /// Hadoop đọc tiếp luồng zlib nối phía sau, còn bộ giải ở đây dừng ở luồng đầu.
    fn check_end(&mut self) -> Result<()> {
        let Stream::Zlib(stream) = &mut self.stream else {
            return Ok(());
        };
        let rest = stream.get_mut().fill_buf().map(|rest| rest.is_empty());
        match rest {
            Ok(true) => Ok(()),
            Ok(false) => Err(corrupt(&self.path, "còn dữ liệu sau luồng nén")),
            Err(error) => Err(self.failure(error)),
        }
    }

    /// Nối thêm tối đa `limit` byte vào `output`, false khi đã hết.
    pub(super) fn read_block(&mut self, output: &mut Vec<u8>, limit: usize) -> Result<bool> {
        let start = output.len();
        output
            .try_reserve(limit)
            .map_err(|_| EngineError::OutOfMemory {
                requested: i64::try_from(limit).unwrap_or(i64::MAX),
                granted: 0,
            })?;
        output.resize(start + limit, 0);
        let mut filled = start;
        let mut result = Ok(());
        while filled < output.len() {
            match self.read(&mut output[filled..]) {
                Ok(0) => {
                    result = self.check_end();
                    break;
                }
                Ok(count) => filled += count,
                Err(error) => {
                    result = Err(error);
                    break;
                }
            }
        }
        output.truncate(filled);
        result.map(|()| filled > start)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use arrow::array::{ArrayRef, AsArray, Int32Array, RecordBatch, RecordBatchIterator};
    use arrow::datatypes::{DataType, Field, Int32Type, Schema};
    use datafusion_execution::TaskContext;
    use datafusion_physical_plan::ExecutionPlan;
    use flate2::write::{GzEncoder, ZlibEncoder};
    use flate2::Compression;
    use futures::{FutureExt, StreamExt};

    use super::*;
    use crate::plan::InputReader;
    use crate::proto;
    use crate::proto::text_scan::Format;
    use crate::scan::bzip2::tests::stream as bzip2_stream;
    use crate::scan::{ScanInput, TextScanExec};

    struct Memory(Vec<u8>);

    impl ByteSource for Memory {
        fn read_at(&self, offset: u64, buffer: &mut [u8]) -> std::result::Result<(), String> {
            let start = offset as usize;
            let data = self
                .0
                .get(start..start + buffer.len())
                .ok_or("ngoài file")?;
            buffer.copy_from_slice(data);
            Ok(())
        }
    }

    fn inflate(data: Vec<u8>, kind: u32) -> Result<Vec<u8>> {
        let file = ScanFile {
            size: data.len() as u64,
            source: Arc::new(Memory(data)),
            path: "t".to_string(),
        };
        let mut inflater = Inflater::new(&file, kind)?;
        let mut output = Vec::new();
        while inflater.read_block(&mut output, 7)? {}
        Ok(output)
    }

    fn gzip(data: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(data).unwrap();
        encoder.finish().unwrap()
    }

    fn zlib(data: &[u8]) -> Vec<u8> {
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(data).unwrap();
        encoder.finish().unwrap()
    }

    /// Như `BlockCompressorStream`: mỗi khối lớn ghi độ dài gốc rồi các khối con.
    fn blocks(parts: &[&[u8]], size: usize, kind: u32) -> Vec<u8> {
        let mut data = Vec::new();
        for part in parts {
            data.extend((part.len() as u32).to_be_bytes());
            for chunk in part.chunks(size) {
                let packed = if kind == SNAPPY {
                    snap::raw::Encoder::new().compress_vec(chunk).unwrap()
                } else {
                    lz4_flex::block::compress(chunk)
                };
                data.extend((packed.len() as u32).to_be_bytes());
                data.extend(packed);
            }
        }
        data
    }

    fn unsupported(result: Result<Vec<u8>>) -> bool {
        matches!(result, Err(EngineError::UnsupportedFile(_)))
    }

    /// Theo `GzipCodec` của Hadoop: nhiều phần gzip nối nhau là một file.
    #[test]
    fn giai_nen_nhieu_phan() {
        let data = [gzip(b"a\nb\n"), gzip(b"c\n")].concat();
        assert_eq!(inflate(data, GZIP).unwrap(), b"a\nb\nc\n");
        assert_eq!(inflate(zlib(b"xin chao"), ZLIB).unwrap(), b"xin chao");
        let frames = [
            zstd::stream::encode_all(&b"ab"[..], 1).unwrap(),
            zstd::stream::encode_all(&b"cd"[..], 1).unwrap(),
        ]
        .concat();
        assert_eq!(inflate(frames, ZSTD).unwrap(), b"abcd");
    }

    #[test]
    fn du_lieu_hong_hoac_cut_de_spark() {
        let mut short = gzip(b"abcdefgh");
        short.truncate(short.len() - 3);
        assert!(unsupported(inflate(short, GZIP)));
        let mut short = zlib(b"abcdefgh");
        short.truncate(short.len() - 6);
        assert!(unsupported(inflate(short, ZLIB)));
        assert!(unsupported(inflate(b"khong nen".to_vec(), GZIP)));
        assert!(unsupported(inflate(b"khong nen".to_vec(), ZSTD)));
        let twice = [zlib(b"a"), zlib(b"b")].concat();
        assert!(unsupported(inflate(twice, ZLIB)));
    }

    /// Khối lớn chia nhiều khối con, nhiều khối lớn, file rỗng và độ dài 0 ở cuối.
    #[test]
    fn giai_nen_khoi_hadoop() {
        let lines = "dong 0123456789\n".repeat(100);
        let long = "x".repeat(40_000);
        let expected = format!("{lines}{long}");
        for kind in [SNAPPY, LZ4] {
            let mut data = blocks(&[lines.as_bytes(), long.as_bytes()], 512, kind);
            assert_eq!(inflate(data.clone(), kind).unwrap(), expected.as_bytes());
            data.extend(0u32.to_be_bytes());
            assert_eq!(inflate(data, kind).unwrap(), expected.as_bytes());
            assert_eq!(inflate(Vec::new(), kind).unwrap(), b"");
            // File rỗng do Hadoop ghi ra là độ dài gốc bằng 0
            assert_eq!(inflate(vec![0; 4], kind).unwrap(), b"");
        }
    }

    #[test]
    fn khoi_hong_hoac_cut_de_spark() {
        for kind in [SNAPPY, LZ4] {
            let good = blocks(&[b"abcdefghabcdefgh"], 8, kind);
            for end in 1..good.len() {
                let cut = good[..end].to_vec();
                assert!(unsupported(inflate(cut, kind)), "cụt còn {end} byte");
            }
            let mut tail = good.clone();
            tail.extend([0, 0, 0, 0, 1]);
            assert!(unsupported(inflate(tail, kind)));
            // Độ dài gốc nhỏ hơn dữ liệu giải ra
            let mut short = good.clone();
            short[3] = 4;
            assert!(unsupported(inflate(short, kind)));
            for length in [0, u32::MAX] {
                let mut bad = good.clone();
                bad[4..8].copy_from_slice(&length.to_be_bytes());
                assert!(unsupported(inflate(bad, kind)));
            }
            // Khối con giải ra lớn hơn vùng đệm của Hadoop
            let big = vec![b'a'; HADOOP_BUFFER + 1];
            assert!(unsupported(inflate(blocks(&[&big], big.len(), kind), kind)));
            for i in 0..good.len() * 8 {
                let mut bad = good.clone();
                bad[i / 8] ^= 0x80 >> (i % 8);
                let _ = inflate(bad, kind);
            }
        }
    }

    #[test]
    fn giai_nen_bzip2() {
        let data = [bzip2_stream(9, &[b"a\nb\n"]), bzip2_stream(1, &[b"c\n"])].concat();
        assert_eq!(inflate(data.clone(), BZIP2).unwrap(), b"a\nb\nc\n");
        let cut = data[..data.len() - 1].to_vec();
        assert!(unsupported(inflate(cut, BZIP2)));
        assert!(unsupported(inflate(b"khong nen".to_vec(), BZIP2)));
        assert!(unsupported(inflate(Vec::new(), BZIP2)));
    }

    /// Cột `a` của file JSON nén snappy, Spark đọc thay thì trả 10, 20, 30.
    fn scan(data: &[u8], validate_first: bool, batch_size: usize) -> Vec<i32> {
        let data = blocks(&[data], 8, SNAPPY);
        let size = data.len() as i64;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let column = Arc::new(Int32Array::from(vec![10, 20, 30])) as ArrayRef;
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column]);
        let spark = RecordBatchIterator::new(vec![batch], Arc::clone(&schema));
        let field = proto::ParquetField {
            name: "a".to_string(),
            ..Default::default()
        };
        let plan = proto::TextScan {
            file_columns: 1,
            format: Some(Format::Json(proto::JsonFormat {
                fields: vec![field],
                ..Default::default()
            })),
            validate_first,
            ..Default::default()
        };
        let split = proto::FileSplit {
            file_size: size,
            length: size,
            compression: SNAPPY,
            ..Default::default()
        };
        let input = ScanInput {
            split,
            source: Arc::new(Memory(data)),
        };
        let spark = Some(Box::new(spark) as InputReader);
        let exec = TextScanExec::new(&plan, input, schema, batch_size, spark).unwrap();
        let stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
        let batches = stream.collect::<Vec<_>>().now_or_never().unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                let column = batch.as_ref().unwrap().column(0);
                column.as_primitive::<Int32Type>().values().to_vec()
            })
            .collect()
    }

    /// File nén có bộ lọc đẩy xuống: đọc thử hết trước nên Spark đọc lại từ đầu không bị trùng.
    #[test]
    fn file_nen_co_bo_loc_doc_thu_het_truoc() {
        let bad = b"{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n\xff\n";
        assert_eq!(scan(bad, true, 2), [10, 20, 30]);
        // Không đọc thử thì bỏ đúng 2 dòng engine đã trả
        assert_eq!(scan(bad, false, 2), [1, 2, 30]);
        let good = b"{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n";
        assert_eq!(scan(good, true, 2), [1, 2, 3]);
        assert_eq!(scan(good, true, 10), [1, 2, 3]);
    }
}
