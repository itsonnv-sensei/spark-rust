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

//! Engine thực thi SQL của Spark viết bằng Rust, chạy trên Arrow và DataFusion.
//! Duyệt thrift compact của footer, page header, index trước khi giao cho crate parquet.
//!
//! Crate cấp phát theo số lượng ghi trong file và đệ quy theo cây schema, nên file hỏng có thể làm
//! sập tiến trình. Trường crate đọc theo kiểu khai báo phải có đúng kiểu đó, nhờ vậy hai bên luôn
//! đi cùng một vị trí.

use parquet::basic::{Compression, Encoding};
use parquet::file::metadata::ColumnChunkMetaData;

/// Số hiệu trường `schema` và `encryption_algorithm` của `FileMetaData`.
const SCHEMA_FIELD: i16 = 2;
const ENCRYPTION_FIELD: i16 = 8;
/// Độ sâu tối đa của giá trị thrift lồng nhau.
const MAX_DEPTH: u32 = 32;
/// Độ sâu tối đa của cây schema.
const MAX_SCHEMA_DEPTH: usize = 64;

/// Kiểu mà crate parquet dùng để đọc một trường.
#[derive(Clone, Copy)]
enum Shape {
    Int,
    Byte,
    Bool,
    Double,
    Binary,
    List(&'static Shape),
    Struct(Fields),
}

/// Các trường được đọc của một struct. Trường không liệt kê thì crate bỏ qua theo kiểu trong file.
type Fields = &'static [(i16, Shape)];

/// Giá trị của các trường số hiệu 1 tới 8.
type Record = [Option<i64>; 8];

const INT: Shape = Shape::Int;
const BOOL: Shape = Shape::Bool;
const BINARY: Shape = Shape::Binary;
const DOUBLE: Shape = Shape::Double;
const EMPTY: Shape = Shape::Struct(&[]);

const TIME_UNIT: Shape = Shape::Struct(&[(1, EMPTY), (2, EMPTY), (3, EMPTY)]);
const TIME: Shape = Shape::Struct(&[(1, BOOL), (2, TIME_UNIT)]);
const LOGICAL_TYPE: Shape = Shape::Struct(&[
    (1, EMPTY),
    (2, EMPTY),
    (3, EMPTY),
    (4, EMPTY),
    (5, Shape::Struct(&[(1, INT), (2, INT)])),
    (6, EMPTY),
    (7, TIME),
    (8, TIME),
    (10, Shape::Struct(&[(1, Shape::Byte), (2, BOOL)])),
    (11, EMPTY),
    (12, EMPTY),
    (13, EMPTY),
    (14, EMPTY),
    (15, EMPTY),
    (16, Shape::Struct(&[(1, Shape::Byte)])),
    (17, Shape::Struct(&[(1, BINARY)])),
    (18, Shape::Struct(&[(1, BINARY), (2, INT)])),
]);
const SCHEMA_ELEMENT: Fields = &[
    (1, INT),
    (2, INT),
    (3, INT),
    (4, BINARY),
    (5, INT),
    (6, INT),
    (7, INT),
    (8, INT),
    (9, INT),
    (10, LOGICAL_TYPE),
];
const KEY_VALUE: Shape = Shape::Struct(&[(1, BINARY), (2, BINARY)]);
const STATISTICS: Shape = Shape::Struct(&[
    (1, BINARY),
    (2, BINARY),
    (3, INT),
    (4, INT),
    (5, BINARY),
    (6, BINARY),
    (7, BOOL),
    (8, BOOL),
]);
const ENCODING_STATS: Shape = Shape::Struct(&[(1, INT), (2, INT), (3, INT)]);
const SIZE_STATISTICS: Shape =
    Shape::Struct(&[(1, INT), (2, Shape::List(&INT)), (3, Shape::List(&INT))]);
const BOUNDING_BOX: Shape = Shape::Struct(&[
    (1, DOUBLE),
    (2, DOUBLE),
    (3, DOUBLE),
    (4, DOUBLE),
    (5, DOUBLE),
    (6, DOUBLE),
    (7, DOUBLE),
    (8, DOUBLE),
]);
const GEO_STATISTICS: Shape = Shape::Struct(&[(1, BOUNDING_BOX), (2, Shape::List(&INT))]);
const COLUMN_METADATA: Shape = Shape::Struct(&[
    (1, INT),
    (2, Shape::List(&INT)),
    (4, INT),
    (5, INT),
    (6, INT),
    (7, INT),
    (9, INT),
    (10, INT),
    (11, INT),
    (12, STATISTICS),
    (13, Shape::List(&ENCODING_STATS)),
    (14, INT),
    (15, INT),
    (16, SIZE_STATISTICS),
    (17, GEO_STATISTICS),
]);
const COLUMN_CHUNK: Shape = Shape::Struct(&[
    (1, BINARY),
    (2, INT),
    (3, COLUMN_METADATA),
    (4, INT),
    (5, INT),
    (6, INT),
    (7, INT),
]);
const SORTING_COLUMN: Shape = Shape::Struct(&[(1, INT), (2, BOOL), (3, BOOL)]);
const ROW_GROUP: Shape = Shape::Struct(&[
    (1, Shape::List(&COLUMN_CHUNK)),
    (2, INT),
    (3, INT),
    (4, Shape::List(&SORTING_COLUMN)),
    (5, INT),
    (7, INT),
]);
const FILE_METADATA: Fields = &[
    (1, INT),
    (3, INT),
    (4, Shape::List(&ROW_GROUP)),
    (5, Shape::List(&KEY_VALUE)),
    (6, BINARY),
    (7, Shape::List(&Shape::Struct(&[(1, EMPTY)]))),
];

const PAGE_LOCATION: Shape = Shape::Struct(&[(1, INT), (2, INT), (3, INT)]);
const OFFSET_INDEX: Fields = &[(1, Shape::List(&PAGE_LOCATION)), (2, Shape::List(&INT))];
const COLUMN_INDEX: Fields = &[
    (1, Shape::List(&BOOL)),
    (2, Shape::List(&BINARY)),
    (3, Shape::List(&BINARY)),
    (4, INT),
    (5, Shape::List(&INT)),
    (6, Shape::List(&INT)),
    (7, Shape::List(&INT)),
];

/// Loại trang theo định nghĩa thrift của Parquet.
const DATA_PAGE_TYPE: i64 = 0;
const DICTIONARY_PAGE_TYPE: i64 = 2;
const DATA_PAGE_V2_TYPE: i64 = 3;

/// Mã hoá có dãy độ dài ở đầu thân trang.
const DELTA_LENGTH_BYTE_ARRAY: i64 = 6;
const DELTA_BYTE_ARRAY: i64 = 7;

const DATA_PAGE: Fields = &[(1, INT), (2, INT), (3, INT), (4, INT)];
const DICTIONARY_PAGE: Fields = &[(1, INT), (2, INT), (3, BOOL)];
const DATA_PAGE_V2: Fields = &[
    (1, INT),
    (2, INT),
    (3, INT),
    (4, INT),
    (5, INT),
    (6, INT),
    (7, BOOL),
];

fn shape_of(fields: Fields, id: i16) -> Option<Shape> {
    fields
        .iter()
        .find(|(field, _)| *field == id)
        .map(|(_, shape)| *shape)
}

/// Kiểm tra toàn bộ footer. Trả về file có khai thuật toán mã hoá hay không, `None` khi hỏng.
///
/// File để footer không mã hoá vẫn có thể mã hoá cột, crate bỏ qua trường này nên phải tự tìm.
pub(super) fn check_footer(footer: &[u8]) -> Option<bool> {
    let mut thrift = Compact::new(footer);
    let mut encrypted = false;
    let mut last = 0;
    while let Some((id, kind)) = thrift.field(last)? {
        if id == SCHEMA_FIELD {
            thrift.schema(kind)?;
        } else {
            encrypted |= id == ENCRYPTION_FIELD;
            thrift.value(shape_of(FILE_METADATA, id), kind, 0)?;
        }
        last = id;
    }
    Some(encrypted)
}

/// Kiểm tra `ColumnIndex`. `None` khi crate không đọc an toàn được.
pub(super) fn check_column_index(bytes: &[u8]) -> Option<()> {
    Compact::new(bytes).record(COLUMN_INDEX, 0).map(drop)
}

/// Kiểm tra `OffsetIndex`. `None` khi crate không đọc an toàn được.
pub(super) fn check_offset_index(bytes: &[u8]) -> Option<()> {
    Compact::new(bytes).record(OFFSET_INDEX, 0).map(drop)
}

/// Kiểm tra các page header trong đoạn byte của một cột. `None` khi có trang khai sai.
pub(super) fn check_pages(chunk: &[u8], column: &ColumnChunkMetaData) -> Option<()> {
    let mut thrift = Compact::new(chunk);
    while thrift.position < chunk.len() {
        check_page(&mut thrift, column)?;
    }
    Some(())
}

/// Đoạn byte phải là đúng một trang từ điển.
pub(super) fn check_dictionary_page(page: &[u8], column: &ColumnChunkMetaData) -> Option<()> {
    let header = check_single_page(page, column)?;
    let valid = header.kind == Some(DICTIONARY_PAGE_TYPE)
        && header.dictionary.is_some()
        && header.data.is_none()
        && header.data_v2.is_none();
    valid.then_some(())
}

/// Đoạn byte phải là đúng một trang dữ liệu chứa `rows` dòng của cột phẳng.
pub(super) fn check_data_page(
    page: &[u8],
    column: &ColumnChunkMetaData,
    rows: usize,
) -> Option<()> {
    let header = check_single_page(page, column)?;
    let rows = Some(i64::try_from(rows).ok()?);
    let valid = match (header.kind, header.data, header.data_v2) {
        (Some(DATA_PAGE_TYPE), Some(data), None) => data[0] == rows,
        // Trang v2 khai cả số giá trị lẫn số dòng.
        (Some(DATA_PAGE_V2_TYPE), None, Some(data)) => data[0] == rows && data[2] == rows,
        _ => false,
    };
    (valid && header.dictionary.is_none()).then_some(())
}

/// Phần của page header cần để đối chiếu.
struct PageHeader {
    kind: Option<i64>,
    data: Option<Record>,
    dictionary: Option<Record>,
    data_v2: Option<Record>,
}

fn check_single_page(page: &[u8], column: &ColumnChunkMetaData) -> Option<PageHeader> {
    let mut thrift = Compact::new(page);
    let header = check_page(&mut thrift, column)?;
    (thrift.position == page.len()).then_some(header)
}

/// Kiểm tra một trang tại vị trí hiện tại rồi đi qua phần thân.
fn check_page(thrift: &mut Compact, column: &ColumnChunkMetaData) -> Option<PageHeader> {
    let (mut kind_of_page, mut uncompressed, mut compressed) = (None, None, None);
    let (mut data, mut dictionary, mut data_v2) = (None, None, None);
    let mut last = 0;
    while let Some((id, kind)) = thrift.field(last)? {
        match id {
            1 => kind_of_page = Some(thrift.value(Some(INT), kind, 0)?),
            2 => uncompressed = Some(thrift.value(Some(INT), kind, 0)?),
            3 => compressed = Some(thrift.value(Some(INT), kind, 0)?),
            4 => {
                thrift.value(Some(INT), kind, 0)?;
            }
            5 => data = Some(thrift.nested(DATA_PAGE, kind)?),
            7 => dictionary = Some(thrift.nested(DICTIONARY_PAGE, kind)?),
            8 => data_v2 = Some(thrift.nested(DATA_PAGE_V2, kind)?),
            _ => {
                thrift.value(None, kind, 0)?;
            }
        }
        last = id;
    }
    let uncompressed = uncompressed.filter(|n| (0..=column.uncompressed_size()).contains(n))?;
    let compressed = u64::try_from(compressed?).ok()?;
    let start = thrift.position;
    thrift.advance(compressed)?;
    let body = thrift.bytes.get(start..thrift.position)?;
    // Mỗi giá trị từ điển chiếm ít nhất một byte. Trang không nén thì chỉ có đúng thân trang.
    if let Some(header) = dictionary {
        let size = match column.compression() {
            Compression::UNCOMPRESSED => i64::try_from(body.len()).ok()?,
            _ => uncompressed,
        };
        header[0].filter(|n| (0..=size).contains(n))?;
    }
    let data_encoding = data.map(|header: Record| (header[0], header[1]));
    let data_v2_encoding = data_v2.map(|header: Record| (header[0], header[3]));
    for (values, encoding) in [data_encoding, data_v2_encoding].into_iter().flatten() {
        values.filter(|n| (0..=column.num_values()).contains(n))?;
        // Metadata của cột phải khai các mã hoá này thì thân trang mới được xét tiếp.
        let declared = match encoding {
            Some(DELTA_LENGTH_BYTE_ARRAY) => Encoding::DELTA_LENGTH_BYTE_ARRAY,
            Some(DELTA_BYTE_ARRAY) => Encoding::DELTA_BYTE_ARRAY,
            _ => continue,
        };
        column.encodings().find(|&e| e == declared)?;
    }
    if column.compression() == Compression::SNAPPY {
        check_snappy(body, data_v2, uncompressed)?;
    }
    Some(PageHeader {
        kind: kind_of_page,
        data,
        dictionary,
        data_v2,
    })
}

/// Crate cấp phát theo độ dài ghi ở đầu khối snappy nên độ dài này không được vượt cỡ trang.
fn check_snappy(body: &[u8], data_v2: Option<Record>, uncompressed: i64) -> Option<()> {
    // Trang v2 để level không nén ở đầu và có thể không nén cả phần dữ liệu.
    if data_v2.is_some_and(|header| header[6] == Some(0)) {
        return Some(());
    }
    let levels = data_v2.map_or(Some(0), |header| {
        header[4].unwrap_or(0).checked_add(header[5].unwrap_or(0))
    })?;
    let values = body.get(usize::try_from(levels).ok()?..)?;
    // Trang không có giá trị nào thì không có khối snappy.
    let declared = Compact::new(values).varint().unwrap_or(0);
    (declared <= u64::try_from(uncompressed).ok()?).then_some(())
}

/// Bộ đọc lướt giao thức thrift compact. Mọi hàm trả `None` khi dữ liệu không hợp lệ.
pub(super) struct Compact<'a> {
    bytes: &'a [u8],
    pub(super) position: usize,
}

impl<'a> Compact<'a> {
    pub(super) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn byte(&mut self) -> Option<u8> {
        let byte = *self.bytes.get(self.position)?;
        self.position += 1;
        Some(byte)
    }

    fn advance(&mut self, count: u64) -> Option<()> {
        let count = usize::try_from(count).ok()?;
        let end = self.position.checked_add(count)?;
        if end > self.bytes.len() {
            return None;
        }
        self.position = end;
        Some(())
    }

    /// Lấy `count` byte kế tiếp.
    pub(super) fn take(&mut self, count: usize) -> Option<&'a [u8]> {
        let start = self.position;
        self.advance(u64::try_from(count).ok()?)?;
        self.bytes.get(start..self.position)
    }

    pub(super) fn varint(&mut self) -> Option<u64> {
        let mut value = 0;
        for shift in (0..64).step_by(7) {
            let byte = self.byte()?;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some(value);
            }
        }
        None
    }

    pub(super) fn zigzag(&mut self) -> Option<i64> {
        self.varint()
            .map(|value| (value >> 1) as i64 ^ -((value & 1) as i64))
    }

    /// Đầu trường kế tiếp gồm số hiệu và kiểu, `Some(None)` khi hết struct.
    fn field(&mut self, last: i16) -> Option<Option<(i16, u8)>> {
        let header = self.byte()?;
        if header & 0x0f == 0 {
            return Some(None);
        }
        let id = match header >> 4 {
            0 => i16::try_from(self.zigzag()?).ok()?,
            delta => last.checked_add(i16::from(delta))?,
        };
        Some(Some((id, header & 0x0f)))
    }

    /// Đi qua một giá trị kiểu `kind`. Trả về giá trị của số nguyên và boolean, còn lại là 0.
    fn value(&mut self, shape: Option<Shape>, kind: u8, depth: u32) -> Option<i64> {
        if depth > MAX_DEPTH {
            return None;
        }
        match (kind, shape) {
            // Giá trị boolean nằm ngay trong đầu trường.
            (1 | 2, None | Some(Shape::Bool)) => Some(i64::from(kind == 1)),
            (3, None | Some(Shape::Byte)) => self.byte().map(i64::from),
            (4..=6, None | Some(Shape::Int)) => self.zigzag(),
            (7, None | Some(Shape::Double)) => self.advance(8).map(|()| 0),
            (8, None | Some(Shape::Binary)) => {
                let length = self.varint()?;
                self.advance(length).map(|()| 0)
            }
            (9, None) => self.list(None, depth).map(|()| 0),
            (9, Some(Shape::List(element))) => self.list(Some(*element), depth).map(|()| 0),
            (12, None) => self.record(&[], depth).map(|_| 0),
            (12, Some(Shape::Struct(fields))) => self.record(fields, depth).map(|_| 0),
            // Định dạng Parquet không có set, map và uuid.
            _ => None,
        }
    }

    fn record(&mut self, fields: Fields, depth: u32) -> Option<Record> {
        let mut found = Record::default();
        let mut last = 0;
        while let Some((id, kind)) = self.field(last)? {
            let value = self.value(shape_of(fields, id), kind, depth + 1)?;
            let index = usize::try_from(id).ok().and_then(|id| id.checked_sub(1));
            if let Some(slot) = index.and_then(|index| found.get_mut(index)) {
                *slot = Some(value);
            }
            last = id;
        }
        Some(found)
    }

    fn nested(&mut self, fields: Fields, kind: u8) -> Option<Record> {
        if kind != 12 {
            return None;
        }
        // Mọi số trong header trang đều rộng 32 bit, crate cắt bỏ phần thừa nên ra số khác.
        self.record(fields, 1).filter(|record| {
            let mut values = record.iter().flatten();
            values.all(|&value| i32::try_from(value).is_ok())
        })
    }

    /// Kiểu và số phần tử của list. Mỗi phần tử chiếm ít nhất một byte.
    fn list_header(&mut self) -> Option<(u8, u64)> {
        let header = self.byte()?;
        let count = match header >> 4 {
            15 => self.varint()?,
            count => u64::from(count),
        };
        let remaining = (self.bytes.len() - self.position) as u64;
        (count <= remaining).then_some((header & 0x0f, count))
    }

    fn list(&mut self, element: Option<Shape>, depth: u32) -> Option<()> {
        let (kind, count) = self.list_header()?;
        // Trong list, crate đọc mỗi boolean bằng đúng một byte.
        if matches!(element, Some(Shape::Bool)) {
            return if count == 0 || matches!(kind, 1 | 2) {
                self.advance(count)
            } else {
                None
            };
        }
        // Crate không tính byte nào cho boolean trong list bị bỏ qua, Parquet không có list này.
        if count > 0 && element.is_none() && matches!(kind, 1 | 2) {
            return None;
        }
        (0..count).try_for_each(|_| self.value(element, kind, depth + 1).map(drop))
    }

    /// Danh sách phần tử schema theo thứ tự duyệt trước, số con phải dựng được đúng một cây.
    fn schema(&mut self, kind: u8) -> Option<()> {
        if kind != 9 {
            return None;
        }
        let (element, count) = self.list_header()?;
        if element != 12 || count == 0 {
            return None;
        }
        // Số con còn thiếu của từng nút cha đang mở.
        let mut pending: Vec<u64> = Vec::new();
        for index in 0..count {
            if index > 0 {
                let parent = pending.last_mut()?;
                *parent -= 1;
            }
            let children = self.record(SCHEMA_ELEMENT, 1)?[4].unwrap_or(0);
            let children = u64::try_from(children).ok().filter(|&n| n <= count)?;
            if children > 0 {
                pending.push(children);
                if pending.len() > MAX_SCHEMA_DEPTH {
                    return None;
                }
            }
            while pending.last() == Some(&0) {
                pending.pop();
            }
        }
        pending.is_empty().then_some(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    use super::*;

    fn varint(mut value: u64) -> Vec<u8> {
        let mut bytes = Vec::new();
        while value > 0x7f {
            bytes.push(value as u8 | 0x80);
            value >>= 7;
        }
        bytes.push(value as u8);
        bytes
    }

    fn zigzag(value: i64) -> Vec<u8> {
        varint(((value << 1) ^ (value >> 63)) as u64)
    }

    /// Footer chỉ có danh sách schema, mỗi phần tử khai một số con.
    fn footer_of(children: &[i64]) -> Vec<u8> {
        let mut bytes = vec![0x29, 0xfc];
        bytes.extend(varint(children.len() as u64));
        for &count in children {
            bytes.push(0x55);
            bytes.extend(zigzag(count));
            bytes.push(0);
        }
        bytes.push(0);
        bytes
    }

    #[test]
    fn tim_duoc_thuat_toan_ma_hoa_trong_footer() {
        // Trường 1 kiểu i32, trường 4 là list hai struct rỗng, trường 8 là struct rỗng.
        let encrypted = [0x15, 0x02, 0x39, 0x2c, 0x00, 0x00, 0x4c, 0x00, 0x00];
        assert_eq!(check_footer(&encrypted), Some(true));
        assert_eq!(check_footer(&[0x15, 0x02, 0x00]), Some(false));
        assert_eq!(check_footer(&[0x18, 0xff]), None);
    }

    #[test]
    fn so_luong_khong_lo_bi_tu_choi() {
        // Trường 2, 4 và 5 là list khai i32::MAX phần tử.
        for field in [0x29, 0x49, 0x59] {
            let mut footer = vec![field, 0xfc];
            footer.extend(varint(i32::MAX as u64));
            footer.push(0);
            assert_eq!(check_footer(&footer), None, "{field:#x}");
        }
        // Chuỗi created_by dài hơn footer.
        let mut footer = vec![0x68];
        footer.extend(varint(u64::MAX));
        assert_eq!(check_footer(&footer), None);
        // Trường 4 khai là list nhưng file ghi kiểu chuỗi.
        assert_eq!(check_footer(&[0x48, 0x00, 0x00]), None);
    }

    #[test]
    fn cay_schema_phai_hop_le() {
        assert_eq!(check_footer(&footer_of(&[2, 0, 1, 0])), Some(false));
        assert_eq!(check_footer(&footer_of(&[0])), Some(false));
        for broken in [
            &[1_000_000_000][..],
            &[-1],
            &[2, 0],
            &[1, 0, 0],
            &[0, 0],
            &[],
        ] {
            assert_eq!(check_footer(&footer_of(broken)), None, "{broken:?}");
        }
        let chain = |depth: usize| {
            let mut children = vec![1; depth];
            children.push(0);
            check_footer(&footer_of(&children))
        };
        assert_eq!(chain(MAX_SCHEMA_DEPTH), Some(false));
        assert_eq!(chain(MAX_SCHEMA_DEPTH + 1), None);
        assert_eq!(chain(100_000), None);
    }

    #[test]
    fn thrift_long_qua_sau_bi_tu_choi() {
        // Trường lạ chứa struct lồng nhau nhiều lớp.
        let mut footer = vec![0xfc];
        footer.extend(vec![0x1c; 100_000]);
        footer.extend(vec![0; 100_001]);
        assert_eq!(check_footer(&footer), None);
    }

    /// Một trang gồm header rồi `body`. `field` là số hiệu của header riêng theo loại trang.
    fn page(field: i16, uncompressed: i64, num_values: i64, body: &[u8]) -> Vec<u8> {
        let mut bytes = vec![0x15, 0x00, 0x15];
        bytes.extend(zigzag(uncompressed));
        bytes.push(0x15);
        bytes.extend(zigzag(body.len() as i64));
        bytes.push((((field - 3) as u8) << 4) | 12);
        bytes.push(0x15);
        bytes.extend(zigzag(num_values));
        bytes.extend([0, 0]);
        bytes.extend(body);
        bytes
    }

    fn column(compression: Compression) -> ColumnChunkMetaData {
        let schema = parse_message_type("message m { optional int32 a; }").unwrap();
        let descriptor = SchemaDescriptor::new(Arc::new(schema));
        ColumnChunkMetaData::builder(descriptor.column(0))
            .set_num_values(10)
            .set_total_uncompressed_size(100)
            .set_compression(compression)
            .build()
            .unwrap()
    }

    #[test]
    fn page_header_khai_sai_bi_tu_choi() {
        let plain = column(Compression::UNCOMPRESSED);
        let check = |bytes: Vec<u8>| check_pages(&bytes, &plain);
        let body = [0_u8; 8];
        // 5 là trang dữ liệu, 7 là trang từ điển, 8 là trang dữ liệu v2.
        for field in [5, 7, 8] {
            assert_eq!(check(page(field, 8, 2, &body)), Some(()), "{field}");
            assert_eq!(check(page(field, 8, i64::from(i32::MAX), &body)), None);
            assert_eq!(check(page(field, 8, -1, &body)), None);
            assert_eq!(check(page(field, 101, 2, &body)), None);
            assert_eq!(check(page(field, -1, 2, &body)), None);
        }
        assert_eq!(check(page(5, 8, 11, &body)), None);
        assert_eq!(check(page(7, 8, 9, &body)), None);
        let two = [page(7, 8, 8, &body), page(5, 8, 10, &body)].concat();
        assert_eq!(check(two), Some(()));
        // Trang dài hơn phần còn lại của cột.
        let mut short = page(5, 8, 2, &body);
        short.pop();
        assert_eq!(check(short), None);
    }

    #[test]
    fn chi_muc_trang_khai_so_luong_khong_lo_bi_tu_choi() {
        // Trường 1 là list khai i32::MAX phần tử.
        let mut huge = vec![0x19, 0xfc];
        huge.extend(varint(i32::MAX as u64));
        huge.push(0);
        assert_eq!(check_offset_index(&huge), None);
        assert_eq!(check_column_index(&huge), None);
        // list<bool> hai phần tử, mỗi phần tử một byte.
        assert_eq!(check_column_index(&[0x19, 0x21, 1, 2, 0]), Some(()));
        assert_eq!(check_column_index(&[0x19, 0x21, 1]), None);
    }

    #[test]
    fn mot_trang_phai_dung_loai_va_so_dong() {
        let plain = column(Compression::UNCOMPRESSED);
        let body = [0_u8; 8];
        // `page` luôn ghi loại 0 là trang dữ liệu.
        let data = page(5, 8, 2, &body);
        assert_eq!(check_data_page(&data, &plain, 2), Some(()));
        assert_eq!(check_data_page(&data, &plain, 3), None);
        assert_eq!(check_dictionary_page(&data, &plain), None);
        let two = [data.clone(), data].concat();
        assert_eq!(check_data_page(&two, &plain, 2), None);
    }

    #[test]
    fn ma_hoa_cua_trang_phai_vua_32_bit() {
        let plain = column(Compression::UNCOMPRESSED);
        let encoded = |encoding: i64| {
            let mut bytes = vec![0x15, 0x00, 0x15];
            bytes.extend(zigzag(8));
            bytes.push(0x15);
            bytes.extend(zigzag(8));
            bytes.extend([0x2c, 0x15]);
            bytes.extend(zigzag(2));
            bytes.push(0x15);
            bytes.extend(zigzag(encoding));
            bytes.extend([0, 0]);
            bytes.extend([0; 8]);
            check_pages(&bytes, &plain)
        };
        assert_eq!(encoded(0), Some(()));
        // Metadata của cột không khai mã hoá delta cho chuỗi.
        assert_eq!(encoded(DELTA_BYTE_ARRAY), None);
        assert_eq!(encoded((1 << 32) + DELTA_BYTE_ARRAY), None);
    }

    #[test]
    fn do_dai_snappy_khong_duoc_vuot_co_trang() {
        let snappy = column(Compression::SNAPPY);
        let check = |body: &[u8]| check_pages(&page(5, 8, 2, body), &snappy);
        assert_eq!(check(&varint(8)), Some(()));
        assert_eq!(check(&[]), Some(()));
        assert_eq!(check(&varint(u64::from(u32::MAX))), None);
    }
}
