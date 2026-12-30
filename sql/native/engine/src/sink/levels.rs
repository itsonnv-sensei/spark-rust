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

//! Cây cột cần ghi: schema Parquet, mức definition và repetition, lỗi theo thứ tự của Spark.

use std::sync::Arc;

use ::parquet::basic::{LogicalType, Repetition};
use ::parquet::schema::types::{GroupTypeBuilder, Type as SchemaType};
use arrow::array::{Array, ArrayRef, AsArray, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::DataType;

use super::parquet::{Encode, STATUS_NOT_NULL};
use crate::error::{EngineError, Result};
use crate::proto;

/// Một nút kiểu của cột, nullable theo schema Spark chứ không theo Arrow.
#[derive(Debug)]
pub(super) struct Node {
    pub(super) name: String,
    pub(super) nullable: bool,
    kind: Kind,
}

#[derive(Debug)]
enum Kind {
    Leaf(Encode),
    Struct(Vec<Node>),
    List(Box<Node>),
    Map(Box<Node>, Box<Node>),
}

/// Dữ liệu của một cột lá: giá trị khác null cùng các mức.
pub(super) struct Piece {
    pub(super) values: ArrayRef,
    pub(super) def: Option<Vec<i16>>,
    pub(super) rep: Option<Vec<i16>>,
}

#[derive(Default)]
struct Levels {
    def: Vec<i16>,
    rep: Vec<i16>,
    /// Vị trí các giá trị khác null trong mảng lá.
    indices: Vec<u32>,
}

/// Nút đã gắn với mảng Arrow của một batch.
struct Bound<'a> {
    node: &'a Node,
    array: ArrayRef,
    children: Vec<Bound<'a>>,
    /// Các cột lá thuộc nút này là first..first + leaves.
    first: usize,
    leaves: usize,
}

impl Node {
    pub(super) fn new(
        column: &proto::ParquetWriteColumn,
        data_type: &DataType,
        write: &proto::ParquetWrite,
    ) -> Result<Self> {
        let children = &column.children;
        let node = |index: usize, data_type: &DataType| {
            Node::new(&children[index], data_type, write).map(Box::new)
        };
        let kind = match data_type {
            DataType::Struct(fields) if !fields.is_empty() && fields.len() == children.len() => {
                Kind::Struct(
                    children
                        .iter()
                        .zip(fields)
                        .map(|(child, field)| Node::new(child, field.data_type(), write))
                        .collect::<Result<Vec<_>>>()?,
                )
            }
            DataType::List(element) if children.len() == 1 => {
                Kind::List(node(0, element.data_type())?)
            }
            DataType::Map(entries, _) if children.len() == 2 => match entries.data_type() {
                DataType::Struct(fields) if fields.len() == 2 => Kind::Map(
                    node(0, fields[0].data_type())?,
                    node(1, fields[1].data_type())?,
                ),
                _ => {
                    return Err(EngineError::internal(
                        "MAP cần đúng hai cột khoá và giá trị",
                    ))
                }
            },
            // TIME cũng là Int64 trong Arrow, precision quyết định đơn vị ghi
            DataType::Int64 if children.is_empty() && column.time_precision.is_some() => {
                Kind::Leaf(Encode::time(column.time_precision()))
            }
            other if children.is_empty() => Kind::Leaf(Encode::new(other, column.utf8, write)?),
            other => {
                return Err(EngineError::internal(format!(
                    "ParquetWrite có số trường con không khớp kiểu {other}"
                )))
            }
        };
        Ok(Self {
            name: column.name.clone(),
            nullable: column.nullable,
            kind,
        })
    }

    pub(super) fn repetition(&self) -> Repetition {
        if self.nullable {
            Repetition::OPTIONAL
        } else {
            Repetition::REQUIRED
        }
    }

    /// Phần tử schema theo SparkToParquetSchemaConverter.
    pub(super) fn parquet_type(
        &self,
        name: &str,
        repetition: Repetition,
        legacy: bool,
    ) -> Result<SchemaType> {
        let builder = match &self.kind {
            Kind::Leaf(encode) => return encode.parquet_type(name, repetition),
            Kind::Struct(fields) => {
                let fields = fields
                    .iter()
                    .map(|f| f.parquet_type(&f.name, f.repetition(), legacy))
                    .collect::<Result<Vec<_>>>()?;
                group(name, repetition, fields)
            }
            Kind::List(element) => {
                let child = if !legacy {
                    let item = element.parquet_type("element", element.repetition(), legacy)?;
                    group("list", Repetition::REPEATED, vec![item])
                        .build()
                        .map_err(EngineError::internal)?
                } else if element.nullable {
                    let item = element.parquet_type("array", element.repetition(), legacy)?;
                    group("bag", Repetition::REPEATED, vec![item])
                        .build()
                        .map_err(EngineError::internal)?
                } else {
                    // Dạng hai lớp cũ, phần tử tự nó là trường lặp
                    element.parquet_type("array", Repetition::REPEATED, legacy)?
                };
                group(name, repetition, vec![child]).with_logical_type(Some(LogicalType::List))
            }
            Kind::Map(key, value) => {
                let fields = vec![
                    key.parquet_type("key", Repetition::REQUIRED, legacy)?,
                    value.parquet_type("value", value.repetition(), legacy)?,
                ];
                // Dạng cũ cũng dùng tên này, theo ConversionPatterns.mapType của parquet-java
                let entries = group("key_value", Repetition::REPEATED, fields)
                    .build()
                    .map_err(EngineError::internal)?;
                group(name, repetition, vec![entries]).with_logical_type(Some(LogicalType::Map))
            }
        };
        builder.build().map_err(EngineError::internal)
    }

    /// Cách ghi của từng cột lá, đúng thứ tự trong schema.
    pub(super) fn encodes(&self) -> Vec<Encode> {
        match &self.kind {
            Kind::Leaf(encode) => vec![*encode],
            Kind::Struct(fields) => fields.iter().flat_map(Node::encodes).collect(),
            Kind::List(element) => element.encodes(),
            Kind::Map(key, value) => {
                let mut encodes = key.encodes();
                encodes.extend(value.encodes());
                encodes
            }
        }
    }

    /// false thì không giá trị nào của cột này làm Spark báo lỗi.
    fn needs_check(&self) -> bool {
        !self.nullable
            || match &self.kind {
                Kind::Leaf(encode) => encode.checks_rebase(),
                Kind::Struct(fields) => fields.iter().any(Node::needs_check),
                Kind::List(element) => element.needs_check(),
                Kind::Map(key, value) => key.needs_check() || value.needs_check(),
            }
    }

    /// Dòng đầu tiên Spark từ chối ghi, mã lỗi và đường dẫn trường nối bằng dấu xuống dòng.
    pub(super) fn violation(&self, array: &ArrayRef) -> Option<(usize, i32, String)> {
        if !self.needs_check() {
            return None;
        }
        let bound = Bound::new(self, Arc::clone(array), &mut 0);
        (0..array.len()).find_map(|row| {
            bound.check(row, &self.name).map(|(status, mut path)| {
                path.reverse();
                (row, status, path.join("\n"))
            })
        })
    }

    /// Tách một mảng thành dữ liệu của từng cột lá.
    pub(super) fn shred(&self, array: &ArrayRef) -> Result<Vec<Piece>> {
        if matches!(self.kind, Kind::Leaf(_)) {
            let def = self.nullable.then(|| {
                (0..array.len())
                    .map(|row| i16::from(array.is_valid(row)))
                    .collect()
            });
            return Ok(vec![Piece {
                values: Arc::clone(array),
                def,
                rep: None,
            }]);
        }
        let bound = Bound::new(self, Arc::clone(array), &mut 0);
        let mut levels: Vec<Levels> = (0..bound.leaves).map(|_| Levels::default()).collect();
        for row in 0..array.len() {
            bound.visit(row, 0, 0, 0, &mut levels);
        }
        let mut arrays = Vec::with_capacity(bound.leaves);
        bound.leaf_arrays(&mut arrays);
        arrays
            .into_iter()
            .zip(levels)
            .map(|(array, levels)| {
                let values = take(array.as_ref(), &UInt32Array::from(levels.indices), None)?;
                Ok(Piece {
                    values,
                    def: Some(levels.def),
                    rep: Some(levels.rep),
                })
            })
            .collect()
    }
}

fn group(name: &str, repetition: Repetition, fields: Vec<SchemaType>) -> GroupTypeBuilder<'_> {
    SchemaType::group_type_builder(name)
        .with_repetition(repetition)
        .with_fields(fields.into_iter().map(Arc::new).collect())
}

impl<'a> Bound<'a> {
    fn new(node: &'a Node, array: ArrayRef, next: &mut usize) -> Self {
        let first = *next;
        let children = match &node.kind {
            Kind::Leaf(_) => {
                *next += 1;
                Vec::new()
            }
            Kind::Struct(fields) => fields
                .iter()
                .zip(array.as_struct().columns())
                .map(|(field, column)| Bound::new(field, Arc::clone(column), next))
                .collect(),
            Kind::List(element) => {
                let values = Arc::clone(array.as_list::<i32>().values());
                vec![Bound::new(element, values, next)]
            }
            Kind::Map(key, value) => {
                let map = array.as_map();
                let keys = Bound::new(key, Arc::clone(map.keys()), next);
                let values = Bound::new(value, Arc::clone(map.values()), next);
                vec![keys, values]
            }
        };
        Self {
            node,
            array,
            children,
            first,
            leaves: *next - first,
        }
    }

    /// Đoạn phần tử của một ARRAY hay MAP khác null.
    fn range(&self, index: usize) -> (usize, usize) {
        let offsets = match self.node.kind {
            Kind::Map(..) => self.array.as_map().value_offsets(),
            _ => self.array.as_list::<i32>().value_offsets(),
        };
        (offsets[index] as usize, offsets[index + 1] as usize)
    }

    /// Cả nhánh vắng mặt: mỗi cột lá nhận một cặp mức, không có giá trị.
    fn absent(&self, def: i16, rep: i16, out: &mut [Levels]) {
        for levels in &mut out[self.first..self.first + self.leaves] {
            levels.def.push(def);
            levels.rep.push(rep);
        }
    }

    /// depth là số tầng lặp bên trên, cũng là mức repetition của tầng lặp gần nhất.
    fn visit(&self, index: usize, def: i16, rep: i16, depth: i16, out: &mut [Levels]) {
        if self.node.nullable && self.array.is_null(index) {
            return self.absent(def, rep, out);
        }
        let def = def + i16::from(self.node.nullable);
        match self.node.kind {
            Kind::Leaf(_) => {
                let levels = &mut out[self.first];
                levels.def.push(def);
                levels.rep.push(rep);
                // Mảng Arrow không quá i32::MAX phần tử
                levels.indices.push(index as u32);
            }
            Kind::Struct(_) => {
                for child in &self.children {
                    child.visit(index, def, rep, depth, out);
                }
            }
            Kind::List(_) | Kind::Map(..) => {
                let (start, end) = self.range(index);
                if start == end {
                    return self.absent(def, rep, out);
                }
                let depth = depth + 1;
                for item in start..end {
                    let rep = if item == start { rep } else { depth };
                    for child in &self.children {
                        child.visit(item, def + 1, rep, depth, out);
                    }
                }
            }
        }
    }

    fn leaf_arrays(&self, out: &mut Vec<ArrayRef>) {
        if matches!(self.node.kind, Kind::Leaf(_)) {
            out.push(Arc::clone(&self.array));
        }
        for child in &self.children {
            child.leaf_arrays(out);
        }
    }

    /// Lỗi đầu tiên tại index theo thứ tự ghi của ParquetWriteSupport, đường dẫn xếp ngược.
    fn check(&self, index: usize, label: &'a str) -> Option<(i32, Vec<&'a str>)> {
        let found = if self.array.is_null(index) {
            (!self.node.nullable).then(|| (STATUS_NOT_NULL, Vec::new()))
        } else {
            match self.node.kind {
                Kind::Leaf(encode) => encode
                    .rebase_error(&self.array, index)
                    .map(|status| (status, Vec::new())),
                Kind::Struct(_) => self
                    .children
                    .iter()
                    .find_map(|child| child.check(index, &child.node.name)),
                Kind::List(_) => {
                    let (start, end) = self.range(index);
                    (start..end).find_map(|item| self.children[0].check(item, "element"))
                }
                Kind::Map(..) => {
                    let (start, end) = self.range(index);
                    let (key, value) = (&self.children[0], &self.children[1]);
                    (start..end).find_map(|item| {
                        // Spark xét giá trị null trước khi ghi khoá
                        if !value.node.nullable && value.array.is_null(item) {
                            return value.check(item, "value");
                        }
                        key.check(item, "key")
                            .or_else(|| value.check(item, "value"))
                    })
                }
            }
        };
        found.map(|(status, mut path)| {
            path.push(label);
            (status, path)
        })
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int32Array, ListArray};
    use arrow::datatypes::Int32Type;

    use super::*;

    fn list_node(element_nullable: bool) -> Node {
        let element = proto::ParquetWriteColumn {
            name: "element".to_string(),
            nullable: element_nullable,
            ..Default::default()
        };
        let column = proto::ParquetWriteColumn {
            name: "a".to_string(),
            nullable: true,
            children: vec![element],
            ..Default::default()
        };
        let data_type = DataType::new_list(DataType::Int32, true);
        Node::new(&column, &data_type, &proto::ParquetWrite::default()).unwrap()
    }

    fn lists() -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), None]),
            Some(vec![]),
            None,
            Some(vec![Some(4)]),
        ]))
    }

    #[test]
    fn muc_cua_mang_nhu_make_array_writer() {
        // ParquetWriteSupport.makeArrayWriter: mảng rỗng chỉ mở group, null thì bỏ cả trường
        let pieces = list_node(true).shred(&lists()).unwrap();
        assert_eq!(pieces.len(), 1);
        assert_eq!(pieces[0].def, Some(vec![3, 2, 1, 0, 3]));
        assert_eq!(pieces[0].rep, Some(vec![0, 1, 0, 0, 0]));
        let values = pieces[0].values.as_primitive::<Int32Type>();
        assert_eq!(values, &Int32Array::from(vec![1, 4]));
    }

    #[test]
    fn lat_cat_cua_mang_chi_lay_phan_cua_no() {
        let pieces = list_node(true).shred(&lists().slice(3, 1)).unwrap();
        assert_eq!(pieces[0].def, Some(vec![3]));
        assert_eq!(pieces[0].values.len(), 1);
    }

    #[test]
    fn phan_tu_null_khi_khong_cho_null() {
        // QueryExecutionErrors.notNullAssertViolation với đường dẫn a, element
        let found = list_node(false).violation(&lists()).unwrap();
        assert_eq!(found, (0, STATUS_NOT_NULL, "a\nelement".to_string()));
    }

    #[test]
    fn ten_truong_theo_dang_cu_va_moi() {
        // SparkToParquetSchemaConverter.convertFieldDefault cho ArrayType
        let path = |node: Node, legacy: bool| {
            let mut schema = node.parquet_type("a", node.repetition(), legacy).unwrap();
            let mut names = Vec::new();
            while schema.is_group() {
                let child = schema.get_fields()[0].as_ref().clone();
                names.push(child.name().to_string());
                schema = child;
            }
            names
        };
        assert_eq!(path(list_node(true), false), ["list", "element"]);
        assert_eq!(path(list_node(true), true), ["bag", "array"]);
        assert_eq!(path(list_node(false), true), ["array"]);
    }
}
