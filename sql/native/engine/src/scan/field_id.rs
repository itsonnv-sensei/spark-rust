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

//! Ghép trường theo field ID như ParquetReadSupport.clipParquetGroupFields.

use parquet::schema::types::{Type, TypePtr};

/// Cây schema có nút nào mang field ID không, như ParquetReadSupport.containsFieldIds.
pub(super) fn any_id(root: &Type) -> bool {
    let mut pending = vec![root];
    while let Some(node) = pending.pop() {
        if node.get_basic_info().has_id() {
            return true;
        }
        if node.is_group() {
            pending.extend(node.get_fields().iter().map(|child| child.as_ref()));
        }
    }
    false
}

/// Vị trí trong file của trường cần đọc, Some(None) là thiếu, None là để Spark quyết định.
pub(super) fn find(
    children: &[TypePtr],
    keys: &[String],
    wanted: &str,
    id: Option<i32>,
    requested: &[String],
) -> Option<Option<usize>> {
    // keys là tên đã chuẩn hoá của children, requested là tên mọi trường cần đọc cùng cấp
    let mut named = keys
        .iter()
        .enumerate()
        .filter(|(_, key)| key.as_str() == wanted)
        .map(|(at, _)| at);
    let Some(id) = id else {
        let first = named.next();
        return named.next().is_none().then_some(first);
    };
    let mut same = children.iter().enumerate().filter(|(_, child)| {
        let info = child.get_basic_info();
        info.has_id() && info.id() == id
    });
    let found = same.next().map(|(at, _)| at);
    if same.next().is_some() {
        return None;
    }
    // Trường khác trùng tên dễ bị bộ đọc vector của Spark gán nhầm kiểu
    if named.any(|at| Some(at) != found) {
        return None;
    }
    if let Some(key) = found.and_then(|at| keys.get(at)) {
        if key.as_str() != wanted && requested.iter().any(|name| name == key) {
            return None;
        }
    }
    Some(found)
}

#[cfg(test)]
mod tests {
    use parquet::schema::parser::parse_message_type;

    use super::*;

    fn check(
        message: &str,
        wanted: &str,
        id: Option<i32>,
        asked: &[&str],
    ) -> Option<Option<usize>> {
        let schema = parse_message_type(message).unwrap();
        let children = schema.get_fields();
        let keys: Vec<String> = children.iter().map(|c| c.name().to_string()).collect();
        let asked: Vec<String> = asked.iter().map(|name| name.to_string()).collect();
        find(children, &keys, wanted, id, &asked)
    }

    const PLAIN: &str = "message m { optional int32 a = 1; optional int32 b = 2; \
                         optional int32 c; }";

    #[test]
    fn khop_theo_id_va_theo_ten() {
        // ParquetSchemaSuite: trường có id khớp theo id, không id khớp theo tên
        assert_eq!(check(PLAIN, "x", Some(2), &["x"]), Some(Some(1)));
        assert_eq!(check(PLAIN, "a", Some(1), &["a"]), Some(Some(0)));
        assert_eq!(check(PLAIN, "x", Some(7), &["x"]), Some(None));
        assert_eq!(check(PLAIN, "c", None, &["c"]), Some(Some(2)));
        assert_eq!(check(PLAIN, "z", None, &["z"]), Some(None));
    }

    #[test]
    fn truong_hop_nhap_nhang_de_spark() {
        // Trùng id thì Spark báo lỗi "Found duplicate field(s)"
        let twice = "message m { optional int32 a = 1; optional int32 b = 1; }";
        assert_eq!(check(twice, "x", Some(1), &["x"]), None);
        // Có trường trùng tên nhưng khác id
        assert_eq!(check(PLAIN, "a", Some(2), &["a"]), None);
        assert_eq!(check(PLAIN, "a", Some(7), &["a"]), None);
        // Trường khớp id lại mang tên của một trường khác đang đọc
        assert_eq!(check(PLAIN, "x", Some(2), &["x", "b"]), None);
    }

    #[test]
    fn tim_field_id_o_moi_cap() {
        let nested = "message m { optional group s { optional int32 a = 3; } }";
        assert!(any_id(&parse_message_type(nested).unwrap()));
        let none = "message m { optional group s { optional int32 a; } optional int32 b; }";
        assert!(!any_id(&parse_message_type(none).unwrap()));
    }
}
