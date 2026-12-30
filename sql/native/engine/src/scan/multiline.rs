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

//! Đọc file không cắt được: CSV, JSON `multiLine` và TEXT `wholetext`, kèm việc đổi bảng mã.

use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::builder::BinaryBuilder;
use arrow::array::{Array, BinaryArray};

use super::decompress::{self, Inflater};
use super::text::{LineParser, ParsedLines};
use super::ScanFile;
use crate::error::{EngineError, Result};
use crate::memory::Reservation;
use crate::proto;
use crate::proto::text_scan::Format;

/// Số byte mỗi lần đọc file.
const BLOCK: u64 = 1024 * 1024;
/// Batch dừng nhận thêm bản ghi khi đã đủ số byte này.
const BATCH_BYTES: usize = 4 * 1024 * 1024;
/// Bản ghi dài nhất được giữ, kể cả file đọc nguyên.
const MAX_RECORD: usize = 256 * 1024 * 1024;
/// Bước xin bộ nhớ cho bản ghi lớn.
const STEP: usize = 1024 * 1024;
/// `\r\n` đầu tiên phải nằm trong đoạn đầu mà Univocity dùng để dò kiểu xuống dòng.
const DETECT: usize = 4000;
/// Độ sâu ngoặc lớn nhất của một object JSON.
const MAX_DEPTH: usize = 500;
const BOM: &[u8] = &[0xEF, 0xBB, 0xBF];

/// Giá trị của `TextScan.charset`, 0 là không đặt tuỳ chọn.
const DEFAULT: u32 = 0;
const UTF8: u32 = 1;
const LATIN1: u32 = 2;
const ASCII: u32 = 3;

/// Chế độ FAILFAST của `JsonFormat.mode`.
const FAIL_FAST: u32 = 2;

fn unsure(reason: &str) -> EngineError {
    EngineError::UnsupportedFile(format!("file cần Spark đọc: {reason}"))
}

fn exhausted(bytes: usize) -> EngineError {
    EngineError::OutOfMemory {
        requested: i64::try_from(bytes).unwrap_or(i64::MAX),
        granted: 0,
    }
}

/// Đổi byte sang UTF-8 như `new String(bytes, charset)` của Java, nối vào `output`.
fn decode(charset: u32, bytes: &[u8], output: &mut Vec<u8>) -> Result<()> {
    let longest = bytes.len().saturating_mul(3);
    output
        .try_reserve(longest)
        .map_err(|_| exhausted(longest))?;
    match charset {
        LATIN1 => {
            for &byte in bytes {
                if byte.is_ascii() {
                    output.push(byte);
                } else {
                    output.extend_from_slice(&[0xC0 | (byte >> 6), 0x80 | (byte & 0x3F)]);
                }
            }
        }
        ASCII => {
            for &byte in bytes {
                if byte.is_ascii() {
                    output.push(byte);
                } else {
                    output.extend_from_slice("\u{FFFD}".as_bytes());
                }
            }
        }
        _ => output.extend_from_slice(bytes),
    }
    Ok(())
}

fn append(builder: &mut BinaryBuilder, value: &[u8]) -> Result<()> {
    // Builder của Arrow panic khi offset tràn nên phải kiểm tra trước
    if builder.values_slice().len().saturating_add(value.len()) > i32::MAX as usize {
        return Err(EngineError::BatchTooLarge);
    }
    builder.append_value(value);
    Ok(())
}

/// Đổi bảng mã từng dòng trước khi đưa cho bộ đổi cột.
struct Recode {
    inner: Box<dyn LineParser>,
    charset: u32,
    /// Jackson đọc qua `Reader` nên viết lại giá trị khác chuỗi, không chép byte gốc.
    json: bool,
}

impl LineParser for Recode {
    fn parse(&mut self, lines: &BinaryArray) -> Result<ParsedLines> {
        let mut builder = BinaryBuilder::new();
        let mut line = Vec::new();
        for index in 0..lines.len() {
            let bytes = lines.value(index);
            line.clear();
            let blank = bytes.iter().all(|&b| matches!(b, b' ' | b'\t' | b'\r'));
            // Jackson báo lỗi byte ngoài US-ASCII thay vì thay bằng ký tự thay thế
            if self.json && self.charset == ASCII && !bytes.is_ascii() {
                return Err(unsure("byte ngoài US-ASCII"));
            }
            if self.json && !blank {
                if self.charset == UTF8 && bytes.starts_with(BOM) {
                    return Err(unsure("BOM giữa file khi đã đặt bảng mã"));
                }
                // Dòng có BOM khiến `JsonLines` để Spark lo mọi giá trị phải chép byte gốc
                line.extend_from_slice(BOM);
            }
            decode(self.charset, bytes, &mut line)?;
            append(&mut builder, &line)?;
        }
        self.inner.parse(&builder.finish())
    }

    fn rewind(&mut self) {
        self.inner.rewind();
    }
}

/// Bộ đổi cột của chế độ đọc từng dòng khi có đặt bảng mã. File đọc nguyên tự đổi lấy.
pub(super) fn with_charset(
    parser: Box<dyn LineParser>,
    plan: &proto::TextScan,
) -> Result<Box<dyn LineParser>> {
    if plan.charset > ASCII {
        return Err(EngineError::internal("bảng mã không hợp lệ"));
    }
    if plan.whole_file || plan.charset == DEFAULT {
        return Ok(parser);
    }
    let json = match &plan.format {
        // Cột bản ghi hỏng giữ byte gốc của dòng, ở đây đã đổi mất
        Some(Format::Json(json)) if json.corrupt_column.is_none() => true,
        Some(Format::Csv(_)) if plan.charset == UTF8 => return Ok(parser),
        Some(Format::Csv(_)) => false,
        _ => return Err(EngineError::internal("bảng mã không dùng được ở đây")),
    };
    Ok(Box::new(Recode {
        inner: parser,
        charset: plan.charset,
        json,
    }))
}

/// JSON `multiLine` có cả file là một bản ghi, nên gặp bản ghi hỏng nào cũng để Spark đọc.
pub(super) fn all_or_nothing(plan: &proto::TextScan) -> Cow<'_, proto::TextScan> {
    match &plan.format {
        Some(Format::Json(json)) if plan.whole_file => {
            let mut strict = plan.clone();
            strict.format = Some(Format::Json(proto::JsonFormat {
                mode: FAIL_FAST,
                ..json.clone()
            }));
            Cow::Owned(strict)
        }
        _ => Cow::Borrowed(plan),
    }
}

/// Byte đã giải nén của cả file.
struct Input {
    file: ScanFile,
    inflater: Option<Inflater>,
    loaded: u64,
    buffer: Vec<u8>,
    /// Vị trí chưa dùng trong `buffer`.
    head: usize,
}

impl Input {
    fn new(file: ScanFile, compression: u32) -> Result<Self> {
        let inflater = (compression != decompress::NONE)
            .then(|| Inflater::new(&file, compression))
            .transpose()?;
        Ok(Self {
            file,
            inflater,
            loaded: 0,
            buffer: Vec::new(),
            head: 0,
        })
    }

    fn rest(&self) -> &[u8] {
        self.buffer.get(self.head..).unwrap_or_default()
    }

    /// Tải thêm một khối, false khi đã hết file.
    fn fill(&mut self) -> Result<bool> {
        if self.file.source.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        self.buffer.drain(..self.head.min(self.buffer.len()));
        self.head = 0;
        if let Some(inflater) = &mut self.inflater {
            return inflater.read_block(&mut self.buffer, BLOCK as usize);
        }
        if self.loaded >= self.file.size {
            return Ok(false);
        }
        let length = BLOCK.min(self.file.size - self.loaded);
        let data = self.file.read(self.loaded, length)?;
        self.buffer
            .try_reserve(data.len())
            .map_err(|_| exhausted(data.len()))?;
        self.buffer.extend_from_slice(&data);
        self.loaded += length;
        Ok(true)
    }

    /// Bỏ BOM UTF-8 ở đầu file, true khi có.
    fn skip_bom(&mut self) -> Result<bool> {
        while self.rest().len() < BOM.len() && self.fill()? {}
        let found = self.rest().starts_with(BOM);
        if found {
            self.head += BOM.len();
        }
        Ok(found)
    }

    /// Dấu xuống dòng đầu tiên quyết định kiểu như bộ dò của Univocity, true là `\r\n`.
    fn line_style(&mut self) -> Result<bool> {
        let mut scanned = 0;
        loop {
            let rest = self.rest();
            let tail = rest.get(scanned..).unwrap_or_default();
            match tail.iter().position(|&b| b == b'\n' || b == b'\r') {
                Some(found) => {
                    let at = scanned + found;
                    if rest.get(at) == Some(&b'\n') {
                        return Ok(false);
                    }
                    match rest.get(at + 1) {
                        Some(b'\n') if at + 1 < DETECT => return Ok(true),
                        Some(_) => return Err(unsure("kiểu xuống dòng")),
                        None => scanned = at,
                    }
                }
                None => scanned = rest.len(),
            }
            if rest.len() > MAX_RECORD {
                return Err(unsure("bản ghi quá dài"));
            }
            if !self.fill()? {
                // Hết file mà còn lại `\r` đứng cuối
                return match self.rest().get(scanned) {
                    Some(b'\r') => Err(unsure("kiểu xuống dòng")),
                    _ => Ok(false),
                };
            }
        }
    }
}

/// Phần cấu hình CSV cần để biết một bản ghi kết thúc ở đâu.
#[derive(Debug, Clone, Copy)]
struct CsvShape {
    delimiter: u8,
    quote: u8,
    escape: u8,
    comment: Option<u8>,
    ignore_leading: bool,
    /// Dòng đầu là tiêu đề và không bị so tên.
    unchecked_header: bool,
}

impl CsvShape {
    fn new(spec: &proto::CsvFormat) -> Result<Self> {
        let byte = |code: u32| {
            u8::try_from(code).map_err(|_| EngineError::internal("ký tự CSV không hợp lệ"))
        };
        Ok(Self {
            delimiter: byte(spec.delimiter)?,
            quote: byte(spec.quote)?,
            escape: byte(spec.escape)?,
            comment: spec.comment.map(byte).transpose()?,
            ignore_leading: spec.ignore_leading,
            unchecked_header: spec.header && spec.enforce_schema,
        })
    }

    /// Dòng đầu là tiêu đề bị bỏ, nên Univocity có giữ BOM hay không thì kết quả vẫn vậy.
    fn hides_bom(&self, data: &[u8]) -> bool {
        let end = data.iter().position(|&b| b == b'\n' || b == b'\r');
        let line = &data[..end.unwrap_or(data.len())];
        self.unchecked_header
            && line.iter().any(|&b| b > b' ')
            && !line.contains(&self.quote)
            && line.first().copied() != self.comment
    }
}

/// Khoảng trắng đã gặp ở đầu ô.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Lead {
    None,
    /// Chỉ có dấu cách và tab.
    Spaces,
    /// Có ký tự điều khiển khác.
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Csv {
    /// Đầu bản ghi, chưa có byte nào.
    Record,
    Start(Lead),
    Unquoted,
    Quoted,
    /// Vừa gặp ký tự thoát khác dấu nháy.
    Escaped,
    /// Vừa gặp dấu nháy trong ô khi ký tự thoát trùng dấu nháy.
    Quote,
    /// Sau dấu nháy đóng.
    Closed,
    Comment,
}

/// Cắt bản ghi CSV như Univocity, gặp điều không chắc thì để Spark đọc.
struct CsvSplitter {
    shape: CsvShape,
    /// Kiểu xuống dòng của file là `\r\n`.
    crlf: bool,
    state: Csv,
    /// Đang giữ một `\r` chờ xem byte sau.
    carriage: bool,
}

impl CsvSplitter {
    fn new(shape: CsvShape, crlf: bool) -> Self {
        Self {
            shape,
            crlf,
            state: Csv::Record,
            carriage: false,
        }
    }

    fn emit(&mut self, record: &[u8]) -> Result<bool> {
        // Univocity giữ dòng chỉ có khoảng trắng, còn bộ đổi cột thì bỏ
        if record.iter().all(|&b| b <= b' ') {
            return Err(unsure("dòng chỉ có khoảng trắng"));
        }
        self.state = Csv::Record;
        Ok(true)
    }

    /// Xuống dòng ngoài ngoặc kép, true khi xong một bản ghi.
    fn end_line(&mut self, record: &[u8]) -> Result<bool> {
        match self.state {
            // Dòng rỗng và dòng chú thích không cho bản ghi
            Csv::Record | Csv::Comment => {
                self.state = Csv::Record;
                Ok(false)
            }
            _ => self.emit(record),
        }
    }

    /// Nhận một byte, true khi byte đó kết thúc một bản ghi.
    fn push(&mut self, byte: u8, record: &mut Vec<u8>) -> Result<bool> {
        let shape = self.shape;
        match self.state {
            Csv::Escaped => {
                if byte != shape.quote {
                    return Err(unsure("ký tự thoát"));
                }
                record.push(byte);
                self.state = Csv::Quoted;
                return Ok(false);
            }
            Csv::Quote if byte == shape.quote => {
                record.push(byte);
                self.state = Csv::Quoted;
                return Ok(false);
            }
            Csv::Quote => self.state = Csv::Closed,
            _ => {}
        }
        let quoted = self.state == Csv::Quoted;
        if std::mem::take(&mut self.carriage) {
            if byte == b'\n' {
                // `\r\n` trong ngoặc kép được Univocity đổi thành `\n`
                if quoted {
                    record.push(byte);
                    return Ok(false);
                }
                return self.end_line(record);
            }
            if !quoted {
                return Err(unsure("`\\r` đứng một mình"));
            }
            record.push(b'\r');
        }
        match byte {
            b'\r' if self.crlf => {
                self.carriage = true;
                return Ok(false);
            }
            b'\r' | b'\n' if quoted => {
                record.push(byte);
                return Ok(false);
            }
            b'\r' if self.state == Csv::Comment => return Ok(false),
            b'\n' if !self.crlf => return self.end_line(record),
            b'\r' | b'\n' => return Err(unsure("kiểu xuống dòng lẫn lộn")),
            _ => {}
        }
        if self.state == Csv::Record {
            if Some(byte) == shape.comment {
                self.state = Csv::Comment;
                return Ok(false);
            }
            self.state = Csv::Start(Lead::None);
        }
        if self.state == Csv::Comment {
            return Ok(false);
        }
        record.push(byte);
        self.state = match self.state {
            Csv::Start(_) | Csv::Unquoted | Csv::Closed if byte == shape.delimiter => {
                Csv::Start(Lead::None)
            }
            Csv::Start(lead) if byte == shape.quote => match lead {
                Lead::None => Csv::Quoted,
                Lead::Spaces if shape.ignore_leading => Csv::Quoted,
                _ => return Err(unsure("khoảng trắng trước dấu nháy")),
            },
            Csv::Start(lead) if byte <= b' ' => {
                let plain = matches!(byte, b' ' | b'\t') && lead != Lead::Other;
                Csv::Start(if plain { Lead::Spaces } else { Lead::Other })
            }
            // Dấu nháy giữa ô không nằm trong ngoặc là ký tự thường
            Csv::Start(_) | Csv::Unquoted => Csv::Unquoted,
            Csv::Quoted if byte == shape.escape && shape.escape != shape.quote => Csv::Escaped,
            Csv::Quoted if byte == shape.quote => {
                if shape.escape == shape.quote {
                    Csv::Quote
                } else {
                    Csv::Closed
                }
            }
            Csv::Closed => return Err(unsure("có ký tự sau dấu nháy đóng")),
            other => other,
        };
        Ok(false)
    }

    fn feed(&mut self, data: &[u8], record: &mut Vec<u8>) -> Result<(usize, bool)> {
        let mut at = 0;
        while at < data.len() {
            // Chép một lèo đoạn không có ký tự đặc biệt
            if !self.carriage && matches!(self.state, Csv::Unquoted | Csv::Quoted) {
                let shape = self.shape;
                let quoted = self.state == Csv::Quoted;
                let rest = &data[at..];
                let special = |&b: &u8| {
                    b == b'\r'
                        || b == b'\n'
                        || if quoted {
                            b == shape.quote || b == shape.escape
                        } else {
                            b == shape.delimiter
                        }
                };
                let run = rest.iter().position(special).unwrap_or(rest.len());
                record.extend_from_slice(&rest[..run]);
                at += run;
            }
            let Some(&byte) = data.get(at) else {
                break;
            };
            at += 1;
            if self.push(byte, record)? {
                return Ok((at, true));
            }
        }
        Ok((at, false))
    }

    /// Hết file, true khi còn một bản ghi không có ký tự xuống dòng.
    fn finish(&mut self, record: &[u8]) -> Result<bool> {
        if self.carriage {
            return Err(unsure("`\\r` ở cuối file"));
        }
        match self.state {
            Csv::Record | Csv::Comment => Ok(false),
            Csv::Quoted | Csv::Escaped => Err(unsure("dấu nháy chưa đóng")),
            _ => self.emit(record),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
enum Json {
    #[default]
    Root,
    /// Chờ object kế tiếp của mảng ở gốc, `first` là ngay sau dấu mở mảng.
    Element { first: bool },
    /// Đang chép một object, `array` khi nó nằm trong mảng ở gốc.
    Object { array: bool },
    /// Sau một phần tử của mảng.
    Between,
    /// Jackson không đọc gì thêm sau giá trị đầu tiên.
    Done,
}

/// Tách object ở gốc hoặc từng phần tử của mảng ở gốc. Cú pháp bên trong do `JsonLines` xét.
#[derive(Default)]
struct JsonSplitter {
    state: Json,
    depth: usize,
    /// Dấu mở của chuỗi đang đọc.
    quote: Option<u8>,
    escaped: bool,
}

impl JsonSplitter {
    /// Một byte của object đang chép, true khi object đóng.
    fn inside(&mut self, byte: u8) -> Result<bool> {
        if let Some(quote) = self.quote {
            if self.escaped {
                self.escaped = false;
            } else if byte == b'\\' {
                self.escaped = true;
            } else if byte == quote {
                self.quote = None;
            }
            return Ok(false);
        }
        match byte {
            b'"' | b'\'' => self.quote = Some(byte),
            b'{' | b'[' => {
                self.depth += 1;
                if self.depth > MAX_DEPTH {
                    return Err(unsure("JSON lồng quá sâu"));
                }
            }
            b'}' | b']' => {
                self.depth = self.depth.saturating_sub(1);
                return Ok(self.depth == 0);
            }
            _ => {}
        }
        Ok(false)
    }

    fn feed(&mut self, data: &[u8], record: &mut Vec<u8>) -> Result<(usize, bool)> {
        let mut at = 0;
        while at < data.len() {
            if matches!(self.state, Json::Object { .. }) && !self.escaped {
                let quote = self.quote;
                let rest = &data[at..];
                let special = |&b: &u8| match quote {
                    Some(quote) => b == quote || b == b'\\',
                    None => matches!(b, b'"' | b'\'' | b'{' | b'}' | b'[' | b']'),
                };
                let run = rest.iter().position(special).unwrap_or(rest.len());
                record.extend_from_slice(&rest[..run]);
                at += run;
            }
            let Some(&byte) = data.get(at) else {
                break;
            };
            at += 1;
            if let Json::Object { array } = self.state {
                record.push(byte);
                if self.inside(byte)? {
                    self.state = if array { Json::Between } else { Json::Done };
                    return Ok((at, true));
                }
                continue;
            }
            if self.state == Json::Done {
                return Ok((data.len(), false));
            }
            if matches!(byte, b' ' | b'\t' | b'\r' | b'\n') {
                continue;
            }
            self.state = match (self.state, byte) {
                (Json::Root | Json::Element { .. }, b'{') => {
                    record.push(byte);
                    self.depth = 1;
                    Json::Object {
                        array: self.state != Json::Root,
                    }
                }
                (Json::Root, b'[') => Json::Element { first: true },
                (Json::Element { first: true } | Json::Between, b']') => Json::Done,
                (Json::Between, b',') => Json::Element { first: false },
                _ => return Err(unsure("cấu trúc JSON ở gốc")),
            };
        }
        Ok((at, false))
    }

    fn finish(&self) -> Result<bool> {
        match self.state {
            Json::Root | Json::Done => Ok(false),
            _ => Err(unsure("JSON bị cắt cụt")),
        }
    }
}

enum Splitter {
    /// Cả file là một giá trị.
    Text,
    Csv(CsvSplitter),
    Json(JsonSplitter),
}

impl Splitter {
    /// Trả số byte đã dùng và cờ đã xong một bản ghi. Chưa xong thì dùng hết `data`.
    fn feed(&mut self, data: &[u8], record: &mut Vec<u8>) -> Result<(usize, bool)> {
        match self {
            Self::Text => {
                record.extend_from_slice(data);
                Ok((data.len(), false))
            }
            Self::Csv(csv) => csv.feed(data, record),
            Self::Json(json) => json.feed(data, record),
        }
    }

    /// Hết file, true khi còn một bản ghi.
    fn finish(&mut self, record: &[u8]) -> Result<bool> {
        match self {
            // File rỗng vẫn cho một chuỗi rỗng
            Self::Text => Ok(true),
            Self::Csv(csv) => csv.finish(record),
            Self::Json(json) => json.finish(),
        }
    }

    /// Không cần đọc thêm.
    fn finished(&self) -> bool {
        matches!(self, Self::Json(json) if json.state == Json::Done)
    }
}

/// Xin bộ nhớ cho bản ghi lớn, không đủ thì để Spark đọc.
fn account(length: usize, memory: &mut Option<Reservation>) -> Result<()> {
    if length > MAX_RECORD {
        return Err(unsure("bản ghi quá dài"));
    }
    if length <= STEP {
        return Ok(());
    }
    if let Some(memory) = memory {
        // Gấp đôi vì bản ghi còn được chép vào mảng Arrow
        let wanted = length.next_multiple_of(STEP) * 2;
        if wanted > memory.size() && !memory.try_resize(wanted) {
            return Err(unsure("không đủ bộ nhớ"));
        }
    }
    Ok(())
}

/// Một lượt đọc từ đầu file.
struct Pass {
    input: Input,
    splitter: Splitter,
    /// Thêm BOM vào đầu bản ghi để `JsonLines` không chép byte gốc.
    mark: bool,
    done: bool,
}

impl Pass {
    /// Đọc bản ghi kế tiếp vào `record`, false khi hết.
    fn next(&mut self, record: &mut Vec<u8>, memory: &mut Option<Reservation>) -> Result<bool> {
        record.clear();
        loop {
            if self.done || self.splitter.finished() {
                return Ok(false);
            }
            let rest = self.input.rest();
            if !rest.is_empty() {
                // CSV có thể thêm một byte `\r` đang giữ
                record
                    .try_reserve(rest.len() + 1)
                    .map_err(|_| exhausted(rest.len()))?;
                let (used, complete) = self.splitter.feed(rest, record)?;
                self.input.head += used;
                account(record.len(), memory)?;
                if complete {
                    return Ok(true);
                }
            } else if !self.input.fill()? {
                self.done = true;
                return self.splitter.finish(record);
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Kind {
    Text,
    Csv(CsvShape),
    Json,
}

/// Đọc cả một file thành từng batch bản ghi. Không có điểm nối lại cho Spark.
pub(super) struct WholeReader {
    file: ScanFile,
    compression: u32,
    charset: u32,
    kind: Kind,
    /// Cột bản ghi hỏng của CSV, Univocity giữ nội dung khác nên gặp bản ghi hỏng là bỏ.
    corrupt: Option<usize>,
    batch_size: usize,
    /// Đọc thử hết file trước khi trả dòng đầu, để lúc giao cho Spark thì chưa trả dòng nào.
    validate_first: bool,
    /// Đã đọc thử xong.
    checked: bool,
    held: Option<ParsedLines>,
    pass: Option<Pass>,
    finished: bool,
    memory: Option<Reservation>,
}

impl WholeReader {
    pub(super) fn new(
        file: &ScanFile,
        compression: u32,
        plan: &proto::TextScan,
        batch_size: usize,
    ) -> Result<Self> {
        let invalid = || EngineError::internal("kế hoạch đọc nguyên file không hợp lệ");
        let (kind, corrupt) = match &plan.format {
            Some(Format::Text(_)) if plan.charset == DEFAULT => (Kind::Text, None),
            Some(Format::Json(_)) => (Kind::Json, None),
            Some(Format::Csv(csv)) => (
                Kind::Csv(CsvShape::new(csv)?),
                csv.corrupt_column.map(|at| at as usize),
            ),
            _ => return Err(invalid()),
        };
        Ok(Self {
            file: ScanFile {
                source: Arc::clone(&file.source),
                path: file.path.clone(),
                size: file.size,
            },
            compression,
            charset: plan.charset,
            kind,
            corrupt,
            batch_size,
            // Lỗi muộn của JSON làm Spark đổi cả các dòng đứng trước
            validate_first: plan.validate_first || matches!(kind, Kind::Json),
            checked: false,
            held: None,
            pass: None,
            finished: false,
            memory: None,
        })
    }

    /// Nguồn bộ nhớ cho bản ghi lớn.
    pub(super) fn set_memory(&mut self, memory: Reservation) {
        self.memory = Some(memory);
    }

    /// Mở file từ đầu, xét BOM và kiểu xuống dòng trước khi cắt.
    fn open(&self) -> Result<Pass> {
        let file = ScanFile {
            source: Arc::clone(&self.file.source),
            path: self.file.path.clone(),
            size: self.file.size,
        };
        let mut input = Input::new(file, self.compression)?;
        let mut mark = false;
        let splitter = match self.kind {
            Kind::Text => Splitter::Text,
            Kind::Json => {
                let bom = input.skip_bom()?;
                if bom && self.charset != DEFAULT {
                    return Err(unsure("BOM khi đã đặt bảng mã"));
                }
                // Các trường hợp này Spark không chép được đúng byte gốc
                mark = bom || self.charset != DEFAULT || self.compression != decompress::NONE;
                Splitter::Json(JsonSplitter::default())
            }
            Kind::Csv(shape) => {
                let bom = self.charset <= UTF8 && input.skip_bom()?;
                let crlf = input.line_style()?;
                if bom && !shape.hides_bom(input.rest()) {
                    return Err(unsure("BOM ở đầu file CSV"));
                }
                Splitter::Csv(CsvSplitter::new(shape, crlf))
            }
        };
        Ok(Pass {
            input,
            splitter,
            mark,
            done: false,
        })
    }

    /// Các bản ghi kế tiếp, đã đổi bảng mã.
    fn batch(&mut self) -> Result<Option<BinaryArray>> {
        if self.pass.is_none() {
            self.pass = Some(self.open()?);
        }
        let Some(pass) = &mut self.pass else {
            return Ok(None);
        };
        let mut builder = BinaryBuilder::new();
        let (mut rows, mut bytes) = (0, 0);
        let mut record = Vec::new();
        let mut decoded = Vec::new();
        // Jackson báo lỗi byte ngoài US-ASCII thay vì thay bằng ký tự thay thế
        let ascii_only = self.charset == ASCII && matches!(self.kind, Kind::Json);
        while rows < self.batch_size.max(1) && bytes < BATCH_BYTES {
            if !pass.next(&mut record, &mut self.memory)? {
                break;
            }
            if ascii_only && !record.is_ascii() {
                return Err(unsure("byte ngoài US-ASCII"));
            }
            let value = if pass.mark || self.charset > UTF8 {
                decoded.clear();
                if pass.mark {
                    decoded.extend_from_slice(BOM);
                }
                decode(self.charset, &record, &mut decoded)?;
                &decoded
            } else {
                &record
            };
            append(&mut builder, value)?;
            bytes += value.len();
            rows += 1;
        }
        Ok((rows > 0).then(|| builder.finish()))
    }

    fn parse_next(&mut self, parser: &mut dyn LineParser) -> Result<Option<ParsedLines>> {
        if self.file.source.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        if self.finished {
            return Ok(None);
        }
        let Some(lines) = self.batch()? else {
            self.finished = true;
            return Ok(None);
        };
        let parsed = parser.parse(&lines)?;
        let broken = self
            .corrupt
            .and_then(|at| parsed.columns.get(at))
            .is_some_and(|column| column.null_count() < column.len());
        if broken {
            return Err(unsure("bản ghi hỏng nhiều dòng"));
        }
        Ok(Some(parsed))
    }

    /// Đọc thử hết file. File chỉ có một batch thì giữ lại, không phải đọc lần hai.
    fn validate(&mut self, parser: &mut dyn LineParser) -> Result<()> {
        let first = self.parse_next(parser)?;
        let mut more = false;
        while self.parse_next(parser)?.is_some() {
            more = true;
        }
        if more {
            self.pass = None;
            self.finished = false;
            self.checked = true;
            parser.rewind();
        } else {
            self.held = first;
        }
        Ok(())
    }

    /// Batch bản ghi kế tiếp đã đổi thành cột.
    pub(super) fn next_lines(
        &mut self,
        parser: &mut dyn LineParser,
    ) -> Result<Option<ParsedLines>> {
        if std::mem::take(&mut self.validate_first) {
            self.validate(parser)?;
        }
        if let Some(lines) = self.held.take() {
            return Ok(Some(lines));
        }
        self.parse_next(parser).map_err(|error| match error {
            // Đã đọc thử mà giờ khác đi thì không được giao cho Spark nữa
            EngineError::UnsupportedFile(reason) if self.checked => EngineError::File(format!(
                "{}: file đổi khi đang đọc: {reason}",
                self.file.path
            )),
            other => other,
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{AsArray, Int32Array, RecordBatch, RecordBatchIterator};
    use arrow::datatypes::{DataType, Field, Int32Type, Schema};
    use datafusion_execution::TaskContext;
    use datafusion_physical_plan::ExecutionPlan;
    use futures::{FutureExt, StreamExt};

    use super::*;
    use crate::plan::InputReader;
    use crate::scan::{ByteSource, ScanInput, TextScanExec};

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

    fn csv(header: bool) -> proto::CsvFormat {
        proto::CsvFormat {
            delimiter: u32::from(b','),
            quote: u32::from(b'"'),
            escape: u32::from(b'\\'),
            header,
            enforce_schema: true,
            ..Default::default()
        }
    }

    fn plan(format: Format, charset: u32) -> proto::TextScan {
        proto::TextScan {
            format: Some(format),
            whole_file: true,
            charset,
            ..Default::default()
        }
    }

    fn records(plan: &proto::TextScan, data: &[u8]) -> Result<Vec<Vec<u8>>> {
        let file = ScanFile {
            source: Arc::new(Memory(data.to_vec())),
            path: "test".to_string(),
            size: data.len() as u64,
        };
        let mut reader = WholeReader::new(&file, decompress::NONE, plan, 2)?;
        let mut found = Vec::new();
        while let Some(batch) = reader.batch()? {
            for index in 0..batch.len() {
                found.push(batch.value(index).to_vec());
            }
        }
        Ok(found)
    }

    fn strings(plan: &proto::TextScan, data: &[u8]) -> Vec<String> {
        let found = records(plan, data).unwrap();
        found
            .iter()
            .map(|r| String::from_utf8_lossy(r).into_owned())
            .collect()
    }

    fn csv_records(data: &str) -> Vec<String> {
        strings(&plan(Format::Csv(csv(false)), DEFAULT), data.as_bytes())
    }

    fn assert_unsure(plan: &proto::TextScan, data: &[u8]) {
        let result = records(plan, data);
        assert!(
            matches!(result, Err(EngineError::UnsupportedFile(_))),
            "{:?}: {result:?}",
            String::from_utf8_lossy(data)
        );
    }

    /// Theo `CSVSuite` phần `multiLine` và `crlf line separators in multiline mode`.
    #[test]
    fn csv_ngoac_kep_chua_xuong_dong() {
        assert_eq!(
            csv_records("a,\"x\ny\"\n\n1,\"\"\nb,\"p\rq\",c"),
            ["a,\"x\ny\"", "1,\"\"", "b,\"p\rq\",c"]
        );
        // `\r\n` trong ngoặc kép thành `\n`, `\n` và `\r` đơn giữ nguyên
        assert_eq!(
            csv_records("a,b\r\n\"x\r\ny\nz\rw\",2\r\n"),
            ["a,b", "\"x\ny\nz\rw\",2"]
        );
        assert_eq!(
            csv_records("a,\n,\n\"q\\\"\n\",1"),
            ["a,", ",", "\"q\\\"\n\",1"]
        );
        assert!(csv_records("").is_empty());
        assert!(csv_records("\n\n").is_empty());
    }

    /// Theo `CSVSuite`, test `parse unescaped quotes with maxCharsPerColumn`.
    #[test]
    fn csv_ngoac_kep_giua_o() {
        assert_eq!(
            csv_records("ab,cc\"c,ddd\"\n1,2,3"),
            ["ab,cc\"c,ddd\"", "1,2,3"]
        );
    }

    #[test]
    fn csv_chu_thich_va_ky_tu_thoat_trung_dau_nhay() {
        let mut spec = csv(false);
        spec.comment = Some(u32::from(b'#'));
        spec.escape = u32::from(b'"');
        let plan = plan(Format::Csv(spec), DEFAULT);
        assert_eq!(
            strings(&plan, b"#\"\n\"a\"\"\n#\",1\n# x\n2,\"\"\"\""),
            ["\"a\"\"\n#\",1", "2,\"\"\"\""]
        );
    }

    #[test]
    fn csv_khong_chac_de_spark() {
        let plan = plan(Format::Csv(csv(false)), DEFAULT);
        for data in [
            "a,\"b",
            "\"a\"b,1",
            "\"a\\b\",1",
            "a, \"b\"",
            "a\n  \nb",
            "a\rb",
            "a\r\nb\nc",
            "a\nb\r\n",
        ] {
            assert_unsure(&plan, data.as_bytes());
        }
    }

    #[test]
    fn csv_bom_chi_nhan_khi_dong_dau_la_tieu_de() {
        let data = b"\xEF\xBB\xBFa,b\n1,2";
        let header = plan(Format::Csv(csv(true)), DEFAULT);
        assert_eq!(strings(&header, data), ["a,b", "1,2"]);
        assert_unsure(&plan(Format::Csv(csv(false)), DEFAULT), data);
        assert_unsure(&header, b"\xEF\xBB\xBF\"a\",b\n1,2");
    }

    /// Theo `String(bytes, charset)` của Java.
    #[test]
    fn doi_bang_ma() {
        let latin = plan(Format::Csv(csv(false)), LATIN1);
        assert_eq!(strings(&latin, b"\xE9,\xA0"), ["é,\u{A0}"]);
        let ascii = plan(Format::Csv(csv(false)), ASCII);
        assert_eq!(strings(&ascii, b"\xE9a"), ["\u{FFFD}a"]);
    }

    /// Theo `MultiLineJsonDataSource` và `JacksonParser.parse`: chỉ đọc giá trị đầu tiên.
    #[test]
    fn json_tach_object() {
        let json = plan(Format::Json(proto::JsonFormat::default()), DEFAULT);
        let found = |data: &str| strings(&json, data.as_bytes());
        assert_eq!(
            found(" {\n \"a\": \"}\\\"{\"\n}\n{\"a\":2}"),
            ["{\n \"a\": \"}\\\"{\"\n}"]
        );
        assert_eq!(
            found("[ {\"a\":[1,{}]} ,\r\n{'b':']'}] rác"),
            ["{\"a\":[1,{}]}", "{'b':']'}"]
        );
        assert!(found("[]").is_empty());
        assert!(found("  \n ").is_empty());
        // BOM bị bỏ và được thêm lại vào từng bản ghi
        assert_eq!(found("\u{FEFF}{}"), ["\u{FEFF}{}"]);
    }

    #[test]
    fn json_khong_chac_de_spark() {
        let json = plan(Format::Json(proto::JsonFormat::default()), DEFAULT);
        for data in [
            "12", "null", "[1]", "[{},]", "[{}{}]", "[{}", "{\"a\":1", "[null]", "[[{}]]",
        ] {
            assert_unsure(&json, data.as_bytes());
        }
        assert_unsure(&json, b"\xFF\xFE{\0}\0");
        let deep = format!("{}{}", "{\"a\":".repeat(600), "}".repeat(600));
        assert_unsure(&json, deep.as_bytes());
    }

    /// Theo `HadoopFileWholeTextReader`: giữ nguyên byte, file rỗng cho một chuỗi rỗng.
    #[test]
    fn wholetext_ca_file_la_mot_gia_tri() {
        let text = plan(Format::Text(proto::TextFormat {}), DEFAULT);
        let data = b"\xEF\xBB\xBFa\r\nb\n\xFF\0";
        assert_eq!(records(&text, data).unwrap(), [data.to_vec()]);
        assert_eq!(records(&text, b"").unwrap(), [Vec::<u8>::new()]);
        let large = vec![b'x'; 3 * BLOCK as usize + 7];
        assert_eq!(
            records(&text, &large).unwrap(),
            std::slice::from_ref(&large)
        );
    }

    #[test]
    fn ban_ghi_vat_qua_nhieu_khoi() {
        let long = "y".repeat(BLOCK as usize + 3);
        let data = format!("a,\"{long}\nz\"\r\nb,c\r\n");
        assert_unsure(&plan(Format::Csv(csv(false)), DEFAULT), data.as_bytes());
        let data = format!("a\r\n\"{long}\r\nz\",1\r\nb,c\r\n");
        let expected = [
            "a".to_string(),
            format!("\"{long}\nz\",1"),
            "b,c".to_string(),
        ];
        assert_eq!(csv_records(&data), expected);
    }

    /// Dòng khó ở cuối file nhiều batch: khi phải đọc thử trước thì Spark đọc từ đầu.
    #[test]
    fn doc_thu_truoc_thi_khong_tra_dong_nao_cua_engine() {
        let data = b"1\n2\n3\n\"x\"y\n".to_vec();
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let column = Arc::new(Int32Array::from(vec![10, 20])) as arrow::array::ArrayRef;
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column]).unwrap();
        for (validate_first, expected) in [(true, vec![10, 20]), (false, vec![1, 2])] {
            let mut spec = csv(false);
            spec.mode = proto::csv_format::Mode::Permissive as i32;
            spec.data_columns = vec!["a".to_string()];
            spec.columns = vec![0];
            spec.max_columns = 20480;
            let mut scan = plan(Format::Csv(spec), DEFAULT);
            scan.file_columns = 1;
            scan.validate_first = validate_first;
            let split = proto::FileSplit {
                file_size: data.len() as i64,
                length: data.len() as i64,
                ..Default::default()
            };
            let input = ScanInput {
                split,
                source: Arc::new(Memory(data.clone())),
            };
            let spark = RecordBatchIterator::new(vec![Ok(batch.clone())], Arc::clone(&schema));
            let spark = Some(Box::new(spark) as InputReader);
            let exec = TextScanExec::new(&scan, input, Arc::clone(&schema), 2, spark).unwrap();
            let stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
            let batches = stream.collect::<Vec<_>>().now_or_never().unwrap();
            let found: Vec<i32> = batches
                .iter()
                .flat_map(|batch| {
                    let column = batch.as_ref().unwrap().column(0);
                    column.as_primitive::<Int32Type>().values().to_vec()
                })
                .collect();
            assert_eq!(found, expected, "validate_first={validate_first}");
        }
    }
}
