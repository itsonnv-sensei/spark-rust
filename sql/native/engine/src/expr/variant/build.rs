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

//! Dựng giá trị VARIANT, port từ phần dựng của VariantBuilder.java.

use std::collections::HashMap;

use super::format::*;
use super::value::Variant;
use super::{check_depth, utf8, VariantError, VariantResult};

/// Giá trị vừa dựng xong.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OwnedVariant {
    pub(crate) value: Vec<u8>,
    pub(crate) metadata: Vec<u8>,
}

impl OwnedVariant {
    pub(crate) fn as_variant(&self) -> VariantResult<Variant<'_>> {
        Variant::new(&self.value, &self.metadata)
    }
}

/// Một trường của object đang dựng.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FieldEntry {
    /// Mã khoá trả về từ add_key.
    pub(crate) id: usize,
    /// Vị trí giá trị tính từ đầu object.
    pub(crate) offset: usize,
}

pub(crate) struct VariantBuilder {
    buffer: Vec<u8>,
    dictionary: HashMap<String, usize>,
    keys: Vec<String>,
    allow_duplicate_keys: bool,
    size_limit: usize,
}

/// Số byte nhỏ nhất chứa được giá trị không âm.
fn integer_size(value: usize) -> usize {
    match value {
        0..=U8_MAX => 1,
        _ if value <= U16_MAX => 2,
        _ if value <= U24_MAX => 3,
        _ => 4,
    }
}

/// Ghi num_bytes byte thấp theo little endian.
fn push_le(out: &mut Vec<u8>, value: usize, num_bytes: usize) {
    out.extend_from_slice(&(value as u64).to_le_bytes()[..num_bytes]);
}

impl VariantBuilder {
    pub(crate) fn new(allow_duplicate_keys: bool) -> Self {
        Self::with_size_limit(allow_duplicate_keys, SIZE_LIMIT)
    }

    /// size_limit phải là luỹ thừa của 2, như hai giá trị Spark dùng.
    pub(crate) fn with_size_limit(allow_duplicate_keys: bool, size_limit: usize) -> Self {
        Self {
            buffer: Vec::new(),
            dictionary: HashMap::new(),
            keys: Vec::new(),
            allow_duplicate_keys,
            size_limit,
        }
    }

    pub(crate) fn write_pos(&self) -> usize {
        self.buffer.len()
    }

    fn check_capacity(&self, additional: usize) -> VariantResult<()> {
        if self.buffer.len().saturating_add(additional) > self.size_limit {
            return Err(VariantError::SizeLimit);
        }
        Ok(())
    }

    /// Byte đầu rồi tới nội dung, capacity là mức Java xin trước.
    fn append(&mut self, type_info: u8, content: &[u8], capacity: usize) -> VariantResult<()> {
        self.check_capacity(capacity)?;
        self.buffer.push(primitive_header(type_info));
        self.buffer.extend_from_slice(content);
        Ok(())
    }

    fn append_fixed(&mut self, type_info: u8, content: &[u8]) -> VariantResult<()> {
        self.append(type_info, content, 1 + content.len())
    }

    pub(crate) fn append_string(&mut self, text: &str) -> VariantResult<()> {
        let length = text.len();
        let long = length > MAX_SHORT_STR_SIZE;
        let header = if long { 1 + U32_SIZE } else { 1 };
        self.check_capacity(header.saturating_add(length))?;
        if long {
            self.buffer.push(primitive_header(LONG_STR));
            push_le(&mut self.buffer, length, U32_SIZE);
        } else {
            self.buffer.push(short_str_header(length));
        }
        self.buffer.extend_from_slice(text.as_bytes());
        Ok(())
    }

    pub(crate) fn append_null(&mut self) -> VariantResult<()> {
        self.append_fixed(NULL, &[])
    }

    pub(crate) fn append_boolean(&mut self, value: bool) -> VariantResult<()> {
        self.append_fixed(if value { TRUE } else { FALSE }, &[])
    }

    /// Chọn kiểu số nguyên nhỏ nhất.
    pub(crate) fn append_long(&mut self, value: i64) -> VariantResult<()> {
        let bytes = value.to_le_bytes();
        let (type_info, size) = if i8::try_from(value).is_ok() {
            (INT1, 1)
        } else if i16::try_from(value).is_ok() {
            (INT2, 2)
        } else if i32::try_from(value).is_ok() {
            (INT4, 4)
        } else {
            (INT8, 8)
        };
        self.append(type_info, &bytes[..size], 1 + 8)
    }

    pub(crate) fn append_double(&mut self, value: f64) -> VariantResult<()> {
        // Như doubleToLongBits: mọi NaN về một mẫu bit
        let bits = if value.is_nan() {
            0x7ff8_0000_0000_0000
        } else {
            value.to_bits()
        };
        self.append_fixed(DOUBLE, &bits.to_le_bytes())
    }

    pub(crate) fn append_float(&mut self, value: f32) -> VariantResult<()> {
        let bits = if value.is_nan() {
            0x7fc0_0000
        } else {
            value.to_bits()
        };
        self.append_fixed(FLOAT, &bits.to_le_bytes())
    }

    /// Số chưa chia scale và scale, độ chính xác tối đa 38.
    pub(crate) fn append_decimal(&mut self, unscaled: i128, scale: u8) -> VariantResult<()> {
        self.check_capacity(2 + 16)?;
        let precision = digit_count(unscaled);
        let width = u32::from(scale).max(precision);
        let (type_info, size) = if width <= MAX_DECIMAL4_PRECISION {
            (DECIMAL4, 4)
        } else if width <= MAX_DECIMAL8_PRECISION {
            (DECIMAL8, 8)
        } else if width <= MAX_DECIMAL16_PRECISION {
            (DECIMAL16, 16)
        } else {
            return Err(VariantError::NeedsSpark);
        };
        self.buffer.push(primitive_header(type_info));
        self.buffer.push(scale);
        self.buffer
            .extend_from_slice(&unscaled.to_le_bytes()[..size]);
        Ok(())
    }

    pub(crate) fn append_date(&mut self, days: i32) -> VariantResult<()> {
        self.append_fixed(DATE, &days.to_le_bytes())
    }

    pub(crate) fn append_timestamp(&mut self, micros: i64) -> VariantResult<()> {
        self.append_fixed(TIMESTAMP, &micros.to_le_bytes())
    }

    pub(crate) fn append_timestamp_ntz(&mut self, micros: i64) -> VariantResult<()> {
        self.append_fixed(TIMESTAMP_NTZ, &micros.to_le_bytes())
    }

    pub(crate) fn append_binary(&mut self, binary: &[u8]) -> VariantResult<()> {
        self.check_capacity(binary.len().saturating_add(1 + U32_SIZE))?;
        self.buffer.push(primitive_header(BINARY));
        push_le(&mut self.buffer, binary.len(), U32_SIZE);
        self.buffer.extend_from_slice(binary);
        Ok(())
    }

    /// Mã của khoá, khoá mới được thêm vào cuối từ điển.
    pub(crate) fn add_key(&mut self, key: &str) -> usize {
        if let Some(&id) = self.dictionary.get(key) {
            return id;
        }
        let id = self.keys.len();
        self.dictionary.insert(key.to_string(), id);
        self.keys.push(key.to_string());
        id
    }

    /// Thêm một trường bắt đầu tại vị trí ghi hiện tại.
    pub(crate) fn add_field(&mut self, fields: &mut Vec<FieldEntry>, start: usize, key: &str) {
        let id = self.add_key(key);
        let offset = self.buffer.len() - start;
        fields.push(FieldEntry { id, offset });
    }

    fn sort_by_key(&self, fields: &mut [FieldEntry]) -> VariantResult<()> {
        if fields.iter().any(|f| f.id >= self.keys.len()) {
            return Err(VariantError::Malformed);
        }
        // Sắp ổn định theo byte UTF-8 không dấu
        fields.sort_by(|a, b| self.keys[a.id].cmp(&self.keys[b.id]));
        Ok(())
    }

    /// Khoá trùng: giữ trường ghi sau cùng rồi dồn dữ liệu lại.
    fn deduplicate(&mut self, start: usize, fields: &mut Vec<FieldEntry>) -> VariantResult<()> {
        let mut kept = 0;
        for i in 1..fields.len() {
            if fields[i].id == fields[kept].id {
                fields[kept].offset = fields[kept].offset.max(fields[i].offset);
            } else {
                kept += 1;
                fields[kept] = fields[i];
            }
        }
        if kept + 1 >= fields.len() {
            return Ok(());
        }
        fields.truncate(kept + 1);
        fields.sort_by_key(|f| f.offset);
        let mut current = 0;
        for field in fields.iter_mut() {
            let from = start + field.offset;
            let size = value_size(&self.buffer, from)?;
            slice(&self.buffer, from, size)?;
            self.buffer.copy_within(from..from + size, start + current);
            field.offset = current;
            current += size;
        }
        self.buffer.truncate(start + current);
        self.sort_by_key(fields)
    }

    /// Chèn phần đầu object trước dữ liệu các trường đã ghi.
    pub(crate) fn finish_writing_object(
        &mut self,
        start: usize,
        fields: &mut Vec<FieldEntry>,
    ) -> VariantResult<()> {
        self.sort_by_key(fields)?;
        let max_id = fields.iter().map(|f| f.id).max().unwrap_or(0);
        if self.allow_duplicate_keys {
            self.deduplicate(start, fields)?;
        } else if fields.windows(2).any(|w| w[0].id == w[1].id) {
            return Err(VariantError::DuplicateKey);
        }
        let size = fields.len();
        let data_size = self.buffer.len() - start;
        let large = size > U8_MAX;
        let size_bytes = if large { U32_SIZE } else { 1 };
        let id_size = integer_size(max_id);
        let offset_size = integer_size(data_size);
        let header_size = 1 + size_bytes + size * id_size + (size + 1) * offset_size;
        self.check_capacity(header_size)?;
        let mut header = Vec::with_capacity(header_size);
        header.push(object_header(large, id_size, offset_size));
        push_le(&mut header, size, size_bytes);
        for field in fields.iter() {
            push_le(&mut header, field.id, id_size);
        }
        for field in fields.iter() {
            push_le(&mut header, field.offset, offset_size);
        }
        push_le(&mut header, data_size, offset_size);
        self.buffer.splice(start..start, header);
        Ok(())
    }

    /// Chèn phần đầu array trước dữ liệu các phần tử đã ghi.
    pub(crate) fn finish_writing_array(
        &mut self,
        start: usize,
        offsets: &[usize],
    ) -> VariantResult<()> {
        let size = offsets.len();
        let data_size = self.buffer.len() - start;
        let large = size > U8_MAX;
        let size_bytes = if large { U32_SIZE } else { 1 };
        let offset_size = integer_size(data_size);
        let header_size = 1 + size_bytes + (size + 1) * offset_size;
        self.check_capacity(header_size)?;
        let mut header = Vec::with_capacity(header_size);
        header.push(array_header(large, offset_size));
        push_le(&mut header, size, size_bytes);
        for &offset in offsets {
            push_le(&mut header, offset, offset_size);
        }
        push_le(&mut header, data_size, offset_size);
        self.buffer.splice(start..start, header);
        Ok(())
    }

    /// Chép một giá trị khác vào, đánh lại mã khoá theo từ điển hiện tại.
    pub(crate) fn append_variant(&mut self, variant: &Variant) -> VariantResult<()> {
        self.append_at(variant.value, variant.metadata, variant.pos, 0)
    }

    pub(super) fn append_at(
        &mut self,
        value: &[u8],
        metadata: &[u8],
        pos: usize,
        depth: usize,
    ) -> VariantResult<()> {
        check_depth(depth)?;
        let start = self.write_pos();
        match byte_at(value, pos)? & BASIC_TYPE_MASK {
            OBJECT => {
                let object = handle_object(value, pos)?;
                let mut fields = Vec::new();
                for i in 0..object.size {
                    let id = object.id(value, i)?;
                    let element = object.element(value, i)?;
                    let key = utf8(get_metadata_key(metadata, id)?)?;
                    self.add_field(&mut fields, start, key);
                    self.append_at(value, metadata, element, depth + 1)?;
                }
                self.finish_writing_object(start, &mut fields)
            }
            ARRAY => {
                let array = handle_array(value, pos)?;
                let mut offsets = Vec::new();
                for i in 0..array.size {
                    let element = array.element(value, i)?;
                    offsets.push(self.write_pos() - start);
                    self.append_at(value, metadata, element, depth + 1)?;
                }
                self.finish_writing_array(start, &offsets)
            }
            _ => {
                let bytes = slice(value, pos, value_size(value, pos)?)?;
                self.check_capacity(bytes.len())?;
                self.buffer.extend_from_slice(bytes);
                Ok(())
            }
        }
    }

    /// Ghép từ điển khoá thành metadata và trả kết quả.
    pub(crate) fn result(self) -> VariantResult<OwnedVariant> {
        let num_keys = self.keys.len();
        let text_size: usize = self.keys.iter().map(String::len).sum();
        let max_size = text_size.max(num_keys);
        if max_size > self.size_limit {
            return Err(VariantError::SizeLimit);
        }
        let offset_size = integer_size(max_size);
        let metadata_size = 1 + offset_size + (num_keys + 1) * offset_size + text_size;
        if metadata_size > self.size_limit {
            return Err(VariantError::SizeLimit);
        }
        let mut metadata = Vec::with_capacity(metadata_size);
        metadata.push(VERSION | ((offset_size as u8 - 1) << 6));
        push_le(&mut metadata, num_keys, offset_size);
        let mut offset = 0;
        for key in &self.keys {
            push_le(&mut metadata, offset, offset_size);
            offset += key.len();
        }
        push_le(&mut metadata, offset, offset_size);
        for key in &self.keys {
            metadata.extend_from_slice(key.as_bytes());
        }
        Ok(OwnedVariant {
            value: self.buffer,
            metadata,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Object {"b":1,"a":2} theo finishWritingObject: khoá sắp theo tên, dữ liệu giữ thứ tự ghi.
    #[test]
    fn object_sap_khoa_giu_du_lieu() {
        let mut builder = VariantBuilder::new(false);
        let mut fields = Vec::new();
        builder.add_field(&mut fields, 0, "b");
        builder.append_long(1).unwrap();
        builder.add_field(&mut fields, 0, "a");
        builder.append_long(2).unwrap();
        builder.finish_writing_object(0, &mut fields).unwrap();
        let result = builder.result().unwrap();
        assert_eq!(result.value, [2, 2, 1, 0, 2, 0, 4, 12, 1, 12, 2]);
        assert_eq!(result.metadata, [1, 2, 0, 1, 2, b'b', b'a']);
    }

    #[test]
    fn khoa_trung() {
        for allow in [false, true] {
            let mut builder = VariantBuilder::new(allow);
            let mut fields = Vec::new();
            for value in [1, 2] {
                builder.add_field(&mut fields, 0, "a");
                builder.append_long(value).unwrap();
            }
            let finished = builder.finish_writing_object(0, &mut fields);
            if allow {
                finished.unwrap();
                let value = builder.result().unwrap().value;
                assert_eq!(value, [2, 1, 0, 0, 2, 12, 2]);
            } else {
                assert_eq!(finished, Err(VariantError::DuplicateKey));
            }
        }
    }

    /// Độ rộng số nguyên và decimal theo appendLong, appendDecimal.
    #[test]
    fn chon_kieu_nho_nhat() {
        fn header(append: &dyn Fn(&mut VariantBuilder) -> VariantResult<()>) -> (u8, usize) {
            let mut builder = VariantBuilder::new(false);
            append(&mut builder).unwrap();
            let value = builder.result().unwrap().value;
            (value[0], value.len())
        }
        assert_eq!(
            header(&|b| b.append_long(-128)),
            (primitive_header(INT1), 2)
        );
        assert_eq!(header(&|b| b.append_long(128)), (primitive_header(INT2), 3));
        assert_eq!(
            header(&|b| b.append_long(1 << 31)),
            (primitive_header(INT8), 9)
        );
        let small = primitive_header(DECIMAL4);
        assert_eq!(header(&|b| b.append_decimal(999_999_999, 0)), (small, 6));
        let middle = primitive_header(DECIMAL8);
        assert_eq!(header(&|b| b.append_decimal(1, 10)), (middle, 10));
        let large = primitive_header(DECIMAL16);
        assert_eq!(header(&|b| b.append_decimal(-1, 19)), (large, 18));
        let long_text = "a".repeat(64);
        assert_eq!(
            header(&|b| b.append_string(&long_text)),
            (primitive_header(LONG_STR), 69)
        );
    }

    #[test]
    fn vuot_gioi_han_kich_co() {
        let mut builder = VariantBuilder::with_size_limit(false, 128);
        assert_eq!(
            builder.append_binary(&[0; 124]),
            Err(VariantError::SizeLimit)
        );
        builder.append_binary(&[0; 123]).unwrap();
        assert_eq!(builder.append_null(), Err(VariantError::SizeLimit));
    }
}
