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

//! Các phép sửa theo đường dẫn của VariantBuilder.java.

// Thứ tự gọi add_key quyết định byte của metadata nên phải giữ đúng như Java

use std::collections::HashMap;

use super::build::{FieldEntry, OwnedVariant, VariantBuilder};
use super::format::*;
use super::path::Segment;
use super::value::Variant;
use super::{check_depth, utf8, VariantError, VariantResult};

/// Số phần tử null đệm thêm tối đa, nhiều hơn thì để Spark tránh tốn bộ nhớ.
const MAX_PADDING: usize = 1 << 20;

/// Đường dẫn cho phép sửa không có ký tự đại diện và không quá sâu.
fn check_segments(segments: &[Segment], allow_root: bool) -> VariantResult<()> {
    if (segments.is_empty() && !allow_root) || segments.contains(&Segment::Wildcard) {
        return Err(VariantError::NeedsSpark);
    }
    check_depth(segments.len())
}

fn field_key<'a>(v: &Variant<'a>, object: &ObjectHeader, index: usize) -> VariantResult<&'a str> {
    utf8(get_metadata_key(v.metadata, object.id(v.value, index)?)?)
}

/// Giá trị con ở vị trí pos, dùng chung value và metadata.
fn child<'a>(v: &Variant<'a>, pos: usize) -> Variant<'a> {
    Variant { pos, ..*v }
}

pub(crate) fn delete_at_path(v: &Variant, segments: &[Segment]) -> VariantResult<OwnedVariant> {
    check_segments(segments, false)?;
    let mut builder = VariantBuilder::new(false);
    delete(&mut builder, v, segments)?;
    builder.result()
}

fn delete(b: &mut VariantBuilder, v: &Variant, segments: &[Segment]) -> VariantResult<()> {
    let Some((segment, rest)) = segments.split_first() else {
        return b.append_variant(v);
    };
    let last = rest.is_empty();
    let start = b.write_pos();
    match (segment, byte_at(v.value, v.pos)? & BASIC_TYPE_MASK) {
        (Segment::Key(key), OBJECT) => {
            let object = handle_object(v.value, v.pos)?;
            let mut fields = Vec::new();
            for i in 0..object.size {
                let element = child(v, object.element(v.value, i)?);
                let name = field_key(v, &object, i)?;
                let target = name == key;
                if target && last {
                    continue;
                }
                b.add_field(&mut fields, start, name);
                if target {
                    delete(b, &element, rest)?;
                } else {
                    b.append_variant(&element)?;
                }
            }
            b.finish_writing_object(start, &mut fields)
        }
        (&Segment::Index(index), ARRAY) => {
            let array = handle_array(v.value, v.pos)?;
            let mut offsets = Vec::new();
            for i in 0..array.size {
                let target = i == index;
                if target && last {
                    continue;
                }
                let element = child(v, array.element(v.value, i)?);
                offsets.push(b.write_pos() - start);
                if target {
                    delete(b, &element, rest)?;
                } else {
                    b.append_variant(&element)?;
                }
            }
            b.finish_writing_array(start, &offsets)
        }
        _ => b.append_variant(v),
    }
}

/// Đệm null từ size tới index.
fn pad(
    b: &mut VariantBuilder,
    start: usize,
    offsets: &mut Vec<usize>,
    size: usize,
    index: usize,
) -> VariantResult<()> {
    if index.saturating_sub(size) > MAX_PADDING {
        return Err(VariantError::NeedsSpark);
    }
    for _ in size..index {
        offsets.push(b.write_pos() - start);
        b.append_null()?;
    }
    Ok(())
}

/// Dựng chuỗi container mới cho phần đường dẫn còn thiếu.
fn new_path(b: &mut VariantBuilder, segments: &[Segment], val: &Variant) -> VariantResult<()> {
    let Some((segment, rest)) = segments.split_first() else {
        return b.append_variant(val);
    };
    let start = b.write_pos();
    match segment {
        Segment::Key(key) => {
            let mut fields = Vec::new();
            b.add_field(&mut fields, start, key);
            new_path(b, rest, val)?;
            b.finish_writing_object(start, &mut fields)
        }
        &Segment::Index(index) => {
            let mut offsets = Vec::new();
            pad(b, start, &mut offsets, 0, index)?;
            offsets.push(b.write_pos() - start);
            new_path(b, rest, val)?;
            b.finish_writing_array(start, &offsets)
        }
        Segment::Wildcard => Err(VariantError::NeedsSpark),
    }
}

pub(crate) fn insert_at_path(
    v: &Variant,
    segments: &[Segment],
    val: &Variant,
) -> VariantResult<OwnedVariant> {
    check_segments(segments, false)?;
    let mut builder = VariantBuilder::new(false);
    insert(&mut builder, v, segments, 0, val)?;
    builder.result()
}

fn insert(
    b: &mut VariantBuilder,
    v: &Variant,
    segments: &[Segment],
    depth: usize,
    val: &Variant,
) -> VariantResult<()> {
    let segment = segments.get(depth).ok_or(VariantError::NeedsSpark)?;
    let last = depth + 1 == segments.len();
    let start = b.write_pos();
    match (segment, byte_at(v.value, v.pos)? & BASIC_TYPE_MASK) {
        (Segment::Key(key), OBJECT) => {
            let object = handle_object(v.value, v.pos)?;
            let mut fields = Vec::new();
            let mut found = false;
            for i in 0..object.size {
                let element = child(v, object.element(v.value, i)?);
                let name = field_key(v, &object, i)?;
                let target = name == key;
                found |= target;
                b.add_field(&mut fields, start, name);
                if target && !last {
                    insert(b, &element, segments, depth + 1, val)?;
                } else {
                    b.append_variant(&element)?;
                }
            }
            if last {
                // Khoá đã có thì finish_writing_object báo trùng khoá
                b.add_field(&mut fields, start, key);
                b.append_variant(val)?;
            } else if !found {
                b.add_field(&mut fields, start, key);
                new_path(b, &segments[depth + 1..], val)?;
            }
            b.finish_writing_object(start, &mut fields)
        }
        (&Segment::Index(index), ARRAY) => {
            let array = handle_array(v.value, v.pos)?;
            let mut offsets = Vec::new();
            for i in 0..array.size {
                if last && i == index {
                    offsets.push(b.write_pos() - start);
                    b.append_variant(val)?;
                }
                let element = child(v, array.element(v.value, i)?);
                offsets.push(b.write_pos() - start);
                if !last && i == index {
                    insert(b, &element, segments, depth + 1, val)?;
                } else {
                    b.append_variant(&element)?;
                }
            }
            if index >= array.size {
                pad(b, start, &mut offsets, array.size, index)?;
                offsets.push(b.write_pos() - start);
                new_path(b, &segments[depth + 1..], val)?;
            }
            b.finish_writing_array(start, &offsets)
        }
        _ => Err(VariantError::PathMismatch(depth)),
    }
}

pub(crate) fn set_at_path(
    v: &Variant,
    segments: &[Segment],
    val: &Variant,
    create_if_missing: bool,
) -> VariantResult<OwnedVariant> {
    check_segments(segments, false)?;
    let mut builder = VariantBuilder::new(false);
    set(&mut builder, v, segments, 0, val, create_if_missing)?;
    builder.result()
}

fn set(
    b: &mut VariantBuilder,
    v: &Variant,
    segments: &[Segment],
    depth: usize,
    val: &Variant,
    create: bool,
) -> VariantResult<()> {
    let segment = segments.get(depth).ok_or(VariantError::NeedsSpark)?;
    let last = depth + 1 == segments.len();
    let start = b.write_pos();
    match (segment, byte_at(v.value, v.pos)? & BASIC_TYPE_MASK) {
        (Segment::Key(key), OBJECT) => {
            let object = handle_object(v.value, v.pos)?;
            let mut fields = Vec::new();
            let mut found = false;
            for i in 0..object.size {
                let element = child(v, object.element(v.value, i)?);
                let name = field_key(v, &object, i)?;
                let target = name == key;
                found |= target;
                b.add_field(&mut fields, start, name);
                if target && last {
                    b.append_variant(val)?;
                } else if target {
                    set(b, &element, segments, depth + 1, val, create)?;
                } else {
                    b.append_variant(&element)?;
                }
            }
            if !found && create {
                b.add_field(&mut fields, start, key);
                new_path(b, &segments[depth + 1..], val)?;
            }
            b.finish_writing_object(start, &mut fields)
        }
        (&Segment::Index(index), ARRAY) => {
            let array = handle_array(v.value, v.pos)?;
            let mut offsets = Vec::new();
            for i in 0..array.size {
                let element = child(v, array.element(v.value, i)?);
                offsets.push(b.write_pos() - start);
                if i != index {
                    b.append_variant(&element)?;
                } else if last {
                    b.append_variant(val)?;
                } else {
                    set(b, &element, segments, depth + 1, val, create)?;
                }
            }
            if index >= array.size && create {
                pad(b, start, &mut offsets, array.size, index)?;
                offsets.push(b.write_pos() - start);
                new_path(b, &segments[depth + 1..], val)?;
            }
            b.finish_writing_array(start, &offsets)
        }
        _ => Err(VariantError::PathMismatch(depth)),
    }
}

/// segments rỗng là nối vào chính mảng gốc.
pub(crate) fn array_append_at_path(
    v: &Variant,
    segments: &[Segment],
    val: &Variant,
) -> VariantResult<OwnedVariant> {
    check_segments(segments, true)?;
    let mut builder = VariantBuilder::new(false);
    array_append(&mut builder, v, segments, 0, val)?;
    builder.result()
}

fn array_append(
    b: &mut VariantBuilder,
    v: &Variant,
    segments: &[Segment],
    depth: usize,
    val: &Variant,
) -> VariantResult<()> {
    let basic_type = byte_at(v.value, v.pos)? & BASIC_TYPE_MASK;
    let start = b.write_pos();
    match (segments.get(depth), basic_type) {
        (None, ARRAY) => {
            let array = handle_array(v.value, v.pos)?;
            let mut offsets = Vec::new();
            for i in 0..array.size {
                let element = child(v, array.element(v.value, i)?);
                offsets.push(b.write_pos() - start);
                b.append_variant(&element)?;
            }
            offsets.push(b.write_pos() - start);
            b.append_variant(val)?;
            b.finish_writing_array(start, &offsets)
        }
        (Some(Segment::Key(key)), OBJECT) => {
            let object = handle_object(v.value, v.pos)?;
            let mut fields = Vec::new();
            for i in 0..object.size {
                let element = child(v, object.element(v.value, i)?);
                let name = field_key(v, &object, i)?;
                b.add_field(&mut fields, start, name);
                if name == key {
                    array_append(b, &element, segments, depth + 1, val)?;
                } else {
                    b.append_variant(&element)?;
                }
            }
            b.finish_writing_object(start, &mut fields)
        }
        (Some(&Segment::Index(index)), ARRAY) => {
            let array = handle_array(v.value, v.pos)?;
            let mut offsets = Vec::new();
            for i in 0..array.size {
                let element = child(v, array.element(v.value, i)?);
                offsets.push(b.write_pos() - start);
                if i == index {
                    array_append(b, &element, segments, depth + 1, val)?;
                } else {
                    b.append_variant(&element)?;
                }
            }
            b.finish_writing_array(start, &offsets)
        }
        _ => Err(VariantError::PathMismatch(depth)),
    }
}

/// Bỏ trường null, include_arrays thì bỏ cả phần tử null của mảng.
pub(crate) fn strip_nulls(v: &Variant, include_arrays: bool) -> VariantResult<OwnedVariant> {
    let mut builder = VariantBuilder::new(false);
    strip(&mut builder, v, include_arrays, 0)?;
    builder.result()
}

fn strip(
    b: &mut VariantBuilder,
    v: &Variant,
    include_arrays: bool,
    depth: usize,
) -> VariantResult<()> {
    check_depth(depth)?;
    let start = b.write_pos();
    match byte_at(v.value, v.pos)? & BASIC_TYPE_MASK {
        OBJECT => {
            let object = handle_object(v.value, v.pos)?;
            let mut fields = Vec::new();
            for i in 0..object.size {
                let element = child(v, object.element(v.value, i)?);
                if element.get_type()? == Type::Null {
                    continue;
                }
                b.add_field(&mut fields, start, field_key(v, &object, i)?);
                strip(b, &element, include_arrays, depth + 1)?;
            }
            b.finish_writing_object(start, &mut fields)
        }
        ARRAY => {
            let array = handle_array(v.value, v.pos)?;
            let mut offsets = Vec::new();
            for i in 0..array.size {
                let element = child(v, array.element(v.value, i)?);
                if include_arrays && element.get_type()? == Type::Null {
                    continue;
                }
                offsets.push(b.write_pos() - start);
                strip(b, &element, include_arrays, depth + 1)?;
            }
            b.finish_writing_array(start, &offsets)
        }
        _ => b.append_variant(v),
    }
}

/// Cây các đường dẫn cần giữ.
#[derive(Debug, Default)]
pub(crate) struct PickNode {
    keep_all: bool,
    object_children: HashMap<String, PickNode>,
    array_children: HashMap<usize, PickNode>,
}

impl PickNode {
    fn add(&mut self, path: &[Segment]) -> VariantResult<()> {
        if self.keep_all {
            return Ok(());
        }
        let Some((segment, rest)) = path.split_first() else {
            self.keep_all = true;
            self.object_children.clear();
            self.array_children.clear();
            return Ok(());
        };
        match segment {
            Segment::Key(key) => self
                .object_children
                .entry(key.clone())
                .or_default()
                .add(rest),
            &Segment::Index(index) => self.array_children.entry(index).or_default().add(rest),
            Segment::Wildcard => Err(VariantError::NeedsSpark),
        }
    }
}

pub(crate) fn build_pick_tree(paths: &[Vec<Segment>]) -> VariantResult<PickNode> {
    let mut root = PickNode::default();
    for path in paths {
        check_segments(path, true)?;
        root.add(path)?;
    }
    Ok(root)
}

pub(crate) fn pick_at_paths(v: &Variant, tree: &PickNode) -> VariantResult<OwnedVariant> {
    let mut builder = VariantBuilder::new(false);
    let basic_type = byte_at(v.value, v.pos)? & BASIC_TYPE_MASK;
    if tree.keep_all || (basic_type != OBJECT && basic_type != ARRAY) {
        builder.append_variant(v)?;
    } else if !pick(&mut builder, v, tree)? {
        // Không giữ gì thì vẫn trả object hoặc array rỗng
        let start = builder.write_pos();
        if basic_type == OBJECT {
            builder.finish_writing_object(start, &mut Vec::new())?;
        } else {
            builder.finish_writing_array(start, &[])?;
        }
    }
    builder.result()
}

/// Trả true khi có ghi ra, khoá chỉ được đăng ký khi trường được giữ.
fn pick(b: &mut VariantBuilder, v: &Variant, node: &PickNode) -> VariantResult<bool> {
    if node.keep_all {
        b.append_variant(v)?;
        return Ok(true);
    }
    let start = b.write_pos();
    match byte_at(v.value, v.pos)? & BASIC_TYPE_MASK {
        OBJECT => {
            let object = handle_object(v.value, v.pos)?;
            let mut fields = Vec::new();
            // Không có khoá cần giữ thì khỏi duyệt
            let size = if node.object_children.is_empty() {
                0
            } else {
                object.size
            };
            for i in 0..size {
                let name = field_key(v, &object, i)?;
                if let Some(next) = node.object_children.get(name) {
                    let element = child(v, object.element(v.value, i)?);
                    let offset = b.write_pos() - start;
                    if pick(b, &element, next)? {
                        let id = b.add_key(name);
                        fields.push(FieldEntry { id, offset });
                    }
                }
            }
            if fields.is_empty() {
                return Ok(false);
            }
            b.finish_writing_object(start, &mut fields)?;
        }
        ARRAY => {
            let array = handle_array(v.value, v.pos)?;
            let mut offsets = Vec::new();
            let size = if node.array_children.is_empty() {
                0
            } else {
                array.size
            };
            for i in 0..size {
                if let Some(next) = node.array_children.get(&i) {
                    let element = child(v, array.element(v.value, i)?);
                    let offset = b.write_pos() - start;
                    if pick(b, &element, next)? {
                        offsets.push(offset);
                    }
                }
            }
            if offsets.is_empty() {
                return Ok(false);
            }
            b.finish_writing_array(start, &offsets)?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::variant::parse::parse_json;
    use crate::expr::variant::path::parse_path;
    use crate::expr::TimeZone;

    fn parse(json: &str) -> OwnedVariant {
        parse_json(json.as_bytes(), false).unwrap()
    }

    fn path(text: &str) -> Vec<Segment> {
        parse_path(text, false, false).unwrap()
    }

    fn json(result: VariantResult<OwnedVariant>) -> VariantResult<String> {
        result?.as_variant()?.to_json(&TimeZone::utc())
    }

    /// Hành vi theo chú thích của deleteAtPath, insertAtPath, setAtPath trong VariantBuilder.java.
    #[test]
    fn xoa_chen_dat() {
        let base = parse(r#"{"a":[1,2],"b":{"c":3}}"#);
        let v = base.as_variant().unwrap();
        let new = parse("9");
        let val = new.as_variant().unwrap();
        assert_eq!(
            json(delete_at_path(&v, &path("$.a[0]"))).as_deref(),
            Ok(r#"{"a":[2],"b":{"c":3}}"#)
        );
        assert_eq!(
            json(delete_at_path(&v, &path("$.x"))).as_deref(),
            Ok(r#"{"a":[1,2],"b":{"c":3}}"#)
        );
        assert_eq!(
            json(insert_at_path(&v, &path("$.a[3]"), &val)).as_deref(),
            Ok(r#"{"a":[1,2,null,9],"b":{"c":3}}"#)
        );
        assert_eq!(
            json(insert_at_path(&v, &path("$.b.c"), &val)),
            Err(VariantError::DuplicateKey)
        );
        assert_eq!(
            json(insert_at_path(&v, &path("$.a.b"), &val)),
            Err(VariantError::PathMismatch(1))
        );
        assert_eq!(
            json(set_at_path(&v, &path("$.b.d[1]"), &val, true)).as_deref(),
            Ok(r#"{"a":[1,2],"b":{"c":3,"d":[null,9]}}"#)
        );
        assert_eq!(
            json(set_at_path(&v, &path("$.b.d"), &val, false)).as_deref(),
            Ok(r#"{"a":[1,2],"b":{"c":3}}"#)
        );
        assert_eq!(
            json(array_append_at_path(&v, &path("$.a"), &val)).as_deref(),
            Ok(r#"{"a":[1,2,9],"b":{"c":3}}"#)
        );
        assert_eq!(
            json(array_append_at_path(&v, &[], &val)),
            Err(VariantError::PathMismatch(0))
        );
    }

    /// Theo chú thích của stripNulls và pickAtPaths.
    #[test]
    fn bo_null_va_chon_duong_dan() {
        let base = parse(r#"{"a":null,"b":[null,{"c":null}],"d":1}"#);
        let v = base.as_variant().unwrap();
        assert_eq!(
            json(strip_nulls(&v, true)).as_deref(),
            Ok(r#"{"b":[{}],"d":1}"#)
        );
        assert_eq!(
            json(strip_nulls(&v, false)).as_deref(),
            Ok(r#"{"b":[null,{}],"d":1}"#)
        );
        let pick = |paths: &[&str]| {
            let paths: Vec<_> = paths.iter().map(|p| path(p)).collect();
            json(pick_at_paths(&v, &build_pick_tree(&paths).unwrap()))
        };
        assert_eq!(
            pick(&["$.d", "$.b[1]"]).as_deref(),
            Ok(r#"{"b":[{"c":null}],"d":1}"#)
        );
        assert_eq!(pick(&["$.x", "$.d.e"]).as_deref(), Ok("{}"));
    }
}
