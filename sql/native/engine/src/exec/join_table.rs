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

//! Bảng băm của bên dựng trong hash join. Bảng của broadcast chỉ đọc và dùng chung nhiều lần chạy.

use std::fmt;
use std::hash::BuildHasher;
use std::sync::Arc;

use arrow::array::{
    make_array, new_null_array, Array, ArrayData, ArrayRef, AsArray, MutableArrayData, RecordBatch,
    UInt32Array,
};
use arrow::buffer::NullBuffer;
use arrow::compute::{interleave, take};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Field, Int16Type, Int32Type, Int64Type, Int8Type,
    Schema, SchemaRef, TimeUnit, TimestampMicrosecondType,
};
use arrow::row::{RowConverter, Rows, SortField};
use datafusion_common::hash_utils::RandomState;
use datafusion_execution::TaskContext;
use datafusion_physical_plan::ExecutionPlan;
use futures::{FutureExt, StreamExt};
use hashbrown::hash_table::{Entry, HashTable};

use super::{batch_with_rows, InputExec};
use crate::error::{EngineError, Result};
use crate::expr::{compile, CompileContext, ExprRef, TimeZone};
use crate::plan::InputReader;
use crate::proto;
use crate::types::{dynamic_bytes, is_nested, range_bytes, to_arrow_type, widest_bytes};

/// Không có dòng dựng nào: hết chuỗi, không khớp, hoặc cột bên dựng phải là null.
pub(super) const NO_ROW: u32 = u32::MAX;

/// Byte chuỗi tối đa khi gộp nhiều batch thành một khối, để offset i32 không tràn.
const CHUNK_BYTES: usize = 1 << 30;

/// Byte ước lượng của chuỗi cùng khoá và ô băm trên mỗi dòng.
const ROW_OVERHEAD: usize = 20;

/// Dữ liệu bên dựng cùng bảng băm trên khoá của nó. Dòng được đánh số liên tục qua các khối.
pub struct JoinTable {
    schema: SchemaRef,
    key_types: Vec<DataType>,
    /// Không có khối rỗng.
    chunks: Vec<RecordBatch>,
    /// Số thứ tự của dòng đầu mỗi khối.
    starts: Vec<u32>,
    keys: Keys,
    state: RandomState,
    /// Dòng đầu tiên của mỗi khoá.
    heads: HashTable<u32>,
    /// Dòng kế tiếp cùng khoá.
    next: Vec<u32>,
    /// Spark biết trước là rỗng, khác với bảng tình cờ không có dòng nào khớp được.
    known_empty: bool,
    /// Bên dựng của NOT IN có khoá null, khi đó bảng không giữ dòng nào.
    has_null_key: bool,
    /// Số byte chuỗi lớn nhất mà một dòng có thể có.
    widest: usize,
}

/// Khoá của mọi dòng dựng, theo số thứ tự dòng.
enum Keys {
    /// Đường riêng cho một khoá số nguyên, ngày hoặc thời điểm.
    Int(Vec<i64>),
    Rows {
        converter: RowConverter,
        rows: Rows,
    },
}

impl Keys {
    fn new(key_types: &[DataType]) -> Result<Self> {
        if let [data_type] = key_types {
            if is_integer_key(data_type) {
                return Ok(Self::Int(Vec::new()));
            }
        }
        let fields = key_types.iter().cloned().map(SortField::new).collect();
        let converter = RowConverter::new(fields)?;
        let rows = converter.empty_rows(0, 0);
        Ok(Self::Rows { converter, rows })
    }

    fn append(&mut self, columns: &[ArrayRef]) -> Result<()> {
        match self {
            Self::Int(values) => {
                for column in columns {
                    values.extend(int_values(column.as_ref())?);
                }
            }
            Self::Rows { converter, rows } => converter.append(rows, columns)?,
        }
        Ok(())
    }

    fn bytes(&self) -> usize {
        match self {
            Self::Int(values) => values.capacity() * size_of::<i64>(),
            Self::Rows { rows, .. } => rows.size(),
        }
    }

    fn hash(&self, state: &RandomState, row: usize) -> u64 {
        match self {
            Self::Int(values) => state.hash_one(values[row]),
            Self::Rows { rows, .. } => state.hash_one(rows.row(row).data()),
        }
    }

    fn same(&self, left: usize, right: usize) -> bool {
        match self {
            Self::Int(values) => values[left] == values[right],
            Self::Rows { rows, .. } => rows.row(left).data() == rows.row(right).data(),
        }
    }
}

fn is_integer_key(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Timestamp(TimeUnit::Microsecond, _)
    )
}

/// Đưa khoá số nguyên về i64, giá trị dưới null là tuỳ ý.
fn int_values(array: &dyn Array) -> Result<Vec<i64>> {
    fn widen<T: ArrowPrimitiveType>(array: &dyn Array) -> Vec<i64>
    where
        T::Native: Into<i64>,
    {
        let values = array.as_primitive::<T>().values();
        values.iter().map(|&value| value.into()).collect()
    }
    Ok(match array.data_type() {
        DataType::Int8 => widen::<Int8Type>(array),
        DataType::Int16 => widen::<Int16Type>(array),
        DataType::Int32 => widen::<Int32Type>(array),
        DataType::Int64 => widen::<Int64Type>(array),
        DataType::Date32 => widen::<Date32Type>(array),
        DataType::Timestamp(TimeUnit::Microsecond, _) => widen::<TimestampMicrosecondType>(array),
        other => {
            return Err(EngineError::internal(format!(
                "khoá kiểu {other} không phải số nguyên"
            )))
        }
    })
}

/// Dòng chỉ khớp được khi mọi cột khoá đều khác null.
fn key_nulls(columns: &[ArrayRef]) -> Option<NullBuffer> {
    columns.iter().fold(None, |nulls, column| {
        NullBuffer::union(nulls.as_ref(), column.logical_nulls().as_ref())
    })
}

/// Gom dần khoá và các khối bên dựng rồi lập bảng. Khoá và khối phải cùng thứ tự dòng.
pub(super) struct Builder {
    schema: SchemaRef,
    key_types: Vec<DataType>,
    chunks: Vec<RecordBatch>,
    starts: Vec<u32>,
    keys: Keys,
    valid: Vec<bool>,
    /// Số dòng đã có trong các khối.
    stored: usize,
    chunk_bytes: usize,
}

impl Builder {
    pub(super) fn new(schema: SchemaRef, key_types: Vec<DataType>) -> Result<Self> {
        Ok(Self {
            keys: Keys::new(&key_types)?,
            schema,
            key_types,
            chunks: Vec::new(),
            starts: Vec::new(),
            valid: Vec::new(),
            stored: 0,
            chunk_bytes: 0,
        })
    }

    pub(super) fn add_keys(&mut self, columns: &[ArrayRef], rows: usize) -> Result<()> {
        u32::try_from(self.valid.len().saturating_add(rows)).map_err(|_| too_many_rows())?;
        let nulls = key_nulls(columns);
        self.valid
            .extend((0..rows).map(|row| nulls.as_ref().is_none_or(|n| n.is_valid(row))));
        self.keys.append(columns)
    }

    pub(super) fn add_chunk(&mut self, chunk: RecordBatch) -> Result<()> {
        let start = u32::try_from(self.stored).map_err(|_| too_many_rows())?;
        self.starts.push(start);
        self.stored += chunk.num_rows();
        self.chunk_bytes += chunk.get_array_memory_size();
        self.chunks.push(chunk);
        Ok(())
    }

    /// Byte đang giữ, gồm cả phần bảng băm sẽ cần.
    pub(super) fn bytes(&self) -> usize {
        self.chunk_bytes + self.keys.bytes() + self.valid.len() * ROW_OVERHEAD
    }

    /// `newest_first` cho chuỗi cùng khoá theo thứ tự ngược, như HashedRelation dựng trong task.
    pub(super) fn finish(self, known_empty: bool, newest_first: bool) -> Result<JoinTable> {
        let Self {
            schema,
            key_types,
            chunks,
            starts,
            keys,
            valid,
            ..
        } = self;
        let total = u32::try_from(valid.len()).map_err(|_| too_many_rows())?;
        if known_empty && total > 0 {
            return Err(EngineError::internal("JoinTable báo rỗng nhưng có dòng"));
        }
        let state = RandomState::default();
        let mut heads: HashTable<u32> = HashTable::with_capacity(valid.len());
        let mut next = vec![NO_ROW; valid.len()];
        // Mỗi dòng chèn vào đầu chuỗi, nên duyệt từ cuối thì chuỗi giữ thứ tự xuất hiện
        for step in 0..total {
            let row = if newest_first { step } else { total - 1 - step };
            let index = row as usize;
            if valid.get(index) != Some(&true) {
                continue;
            }
            let entry = heads.entry(
                keys.hash(&state, index),
                |&other| keys.same(other as usize, index),
                |&other| keys.hash(&state, other as usize),
            );
            match entry {
                Entry::Occupied(mut head) => {
                    next[index] = *head.get();
                    *head.get_mut() = row;
                }
                Entry::Vacant(slot) => {
                    slot.insert(row);
                }
            }
        }
        log::debug!(
            "dựng bảng join: {total} dòng, {} khoá, {} khối",
            heads.len(),
            chunks.len()
        );
        let widest = chunks.iter().map(widest_row).max().unwrap_or(0);
        Ok(JoinTable {
            schema,
            key_types,
            chunks,
            starts,
            keys,
            state,
            heads,
            next,
            known_empty,
            has_null_key: false,
            widest,
        })
    }
}

impl JoinTable {
    /// Đọc hết `input` và dựng bảng.
    pub fn build(definition: &proto::JoinTable, input: InputReader) -> Result<Self> {
        Self::build_chunked(definition, input, CHUNK_BYTES)
    }

    fn build_chunked(
        definition: &proto::JoinTable,
        input: InputReader,
        chunk_bytes: usize,
    ) -> Result<Self> {
        let time_zone = definition.session_time_zone.as_str();
        let fields = definition
            .output
            .iter()
            .map(|field| {
                let data_type = to_arrow_type(field.r#type.as_ref(), time_zone)?;
                Ok(Field::new(&field.name, data_type, true))
            })
            .collect::<Result<Vec<_>>>()?;
        let schema: SchemaRef = Arc::new(Schema::new(fields));
        let zone = definition
            .time_zone_rules
            .as_ref()
            .map(|rules| TimeZone::new(rules).map(Arc::new))
            .transpose()?;
        let context = CompileContext {
            input: &schema,
            time_zone,
            zone: zone.as_ref(),
        };
        let expressions = definition
            .keys
            .iter()
            .map(|key| compile(key, &context))
            .collect::<Result<Vec<ExprRef>>>()?;
        if expressions.is_empty() {
            return Err(EngineError::internal("JoinTable không có khoá"));
        }
        let key_types: Vec<DataType> = expressions
            .iter()
            .map(|key| key.data_type().clone())
            .collect();

        let chunks = read_chunks(&schema, input, chunk_bytes)?;
        let mut builder = Builder::new(Arc::clone(&schema), key_types)?;
        for chunk in chunks {
            let columns = expressions
                .iter()
                .map(|key| key.evaluate(&chunk))
                .collect::<Result<Vec<_>>>()?;
            builder.add_keys(&columns, chunk.num_rows())?;
            builder.add_chunk(chunk)?;
        }
        let mut table = builder.finish(definition.known_empty, false)?;
        if definition.has_null_key {
            if !table.next.is_empty() {
                return Err(EngineError::internal(
                    "JoinTable có khoá null nhưng có dòng",
                ));
            }
            table.has_null_key = true;
        }
        Ok(table)
    }

    pub(super) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub(super) fn key_types(&self) -> &[DataType] {
        &self.key_types
    }

    /// Số dòng dựng, kể cả dòng khoá null.
    pub(super) fn rows(&self) -> usize {
        self.next.len()
    }

    pub(super) fn known_empty(&self) -> bool {
        self.known_empty
    }

    pub(super) fn has_null_key(&self) -> bool {
        self.has_null_key
    }

    pub(super) fn widest(&self) -> usize {
        self.widest
    }

    /// Số byte chuỗi của một dòng, NO_ROW là 0.
    pub(super) fn row_bytes(&self, row: u32) -> usize {
        if row == NO_ROW {
            return 0;
        }
        let chunk = self.starts.partition_point(|&start| start <= row) - 1;
        row_bytes(&self.chunks[chunk], (row - self.starts[chunk]) as usize)
    }

    /// Cột đầu vào của điều kiện phụ: mọi cột bên quét rồi tới mọi cột bên dựng.
    pub fn pair_schema(&self, probe: &SchemaRef) -> SchemaRef {
        let fields: Vec<_> = probe
            .fields()
            .iter()
            .chain(self.schema.fields())
            .cloned()
            .collect();
        Arc::new(Schema::new(fields))
    }

    /// Dòng kế tiếp cùng khoá với `row`, hoặc NO_ROW.
    pub(super) fn next_row(&self, row: u32) -> u32 {
        self.next.get(row as usize).copied().unwrap_or(NO_ROW)
    }

    /// Dòng khớp đầu tiên của từng dòng quét, hoặc NO_ROW. Khoá phải đúng kiểu của bảng.
    pub(super) fn lookup(&self, columns: &[ArrayRef], rows: usize) -> Result<Vec<u32>> {
        let nulls = key_nulls(columns);
        let valid = |row| nulls.as_ref().is_none_or(|n| n.is_valid(row));
        match &self.keys {
            Keys::Int(stored) => {
                let [column] = columns else {
                    return Err(EngineError::internal("bảng này cần đúng một khoá"));
                };
                let values = int_values(column.as_ref())?;
                let heads = values.iter().enumerate().map(|(row, &value)| {
                    if !valid(row) {
                        return NO_ROW;
                    }
                    let hash = self.state.hash_one(value);
                    let found = self.heads.find(hash, |&r| stored[r as usize] == value);
                    found.copied().unwrap_or(NO_ROW)
                });
                Ok(heads.collect())
            }
            Keys::Rows {
                converter,
                rows: stored,
            } => {
                let probe = converter.convert_columns(columns)?;
                let heads = (0..rows).map(|row| {
                    if !valid(row) {
                        return NO_ROW;
                    }
                    let key = probe.row(row);
                    let hash = self.state.hash_one(key.data());
                    let found = self
                        .heads
                        .find(hash, |&r| stored.row(r as usize).data() == key.data());
                    found.copied().unwrap_or(NO_ROW)
                });
                Ok(heads.collect())
            }
        }
    }

    /// Cột bên dựng tại các dòng đã cho, NO_ROW cho dòng null.
    pub(super) fn take(&self, rows: &[u32]) -> Result<Vec<ArrayRef>> {
        let fields = self.schema.fields();
        match self.chunks.as_slice() {
            [] => Ok(fields
                .iter()
                .map(|field| new_null_array(field.data_type(), rows.len()))
                .collect()),
            [chunk] => {
                let indices: UInt32Array = rows
                    .iter()
                    .map(|&row| (row != NO_ROW).then_some(row))
                    .collect();
                chunk
                    .columns()
                    .iter()
                    .map(|column| Ok(take(column.as_ref(), &indices, None)?))
                    .collect()
            }
            chunks => {
                // Nguồn cuối cùng là mảng một phần tử null cho NO_ROW.
                let positions: Vec<(usize, usize)> = rows
                    .iter()
                    .map(|&row| {
                        if row == NO_ROW {
                            return (chunks.len(), 0);
                        }
                        let chunk = self.starts.partition_point(|&start| start <= row) - 1;
                        (chunk, (row - self.starts[chunk]) as usize)
                    })
                    .collect();
                fields
                    .iter()
                    .enumerate()
                    .map(|(index, field)| {
                        let null = new_null_array(field.data_type(), 1);
                        let sources: Vec<&dyn Array> = chunks
                            .iter()
                            .map(|chunk| chunk.column(index).as_ref())
                            .chain([null.as_ref()])
                            .collect();
                        Ok(interleave(&sources, &positions)?)
                    })
                    .collect()
            }
        }
    }
}

impl fmt::Debug for JoinTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinTable")
            .field("rows", &self.next.len())
            .field("keys", &self.key_types)
            .finish_non_exhaustive()
    }
}

fn too_many_rows() -> EngineError {
    EngineError::internal("bên dựng của join có quá nhiều dòng")
}

/// Đọc hết input và chép vào các khối, vì bảng sống lâu hơn task đã cấp dữ liệu.
fn read_chunks(schema: &SchemaRef, input: InputReader, limit: usize) -> Result<Vec<RecordBatch>> {
    let mut stream = InputExec::new(0, input, Arc::clone(schema))?
        .execute(0, Arc::new(TaskContext::default()))?;
    let mut chunks = Vec::new();
    let mut pending: Vec<RecordBatch> = Vec::new();
    let mut bytes = 0;
    let mut rows = 0_usize;
    loop {
        let item = stream
            .next()
            .now_or_never()
            .ok_or_else(|| EngineError::internal("đầu vào của bảng join chưa sẵn sàng"))?;
        let Some(batch) = item else { break };
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        rows = rows.saturating_add(batch.num_rows());
        u32::try_from(rows).map_err(|_| too_many_rows())?;
        let size = binary_bytes(&batch);
        if !pending.is_empty() && bytes + size > limit {
            chunks.push(copy_batches(schema, &pending)?);
            pending.clear();
            bytes = 0;
        }
        bytes += size;
        pending.push(batch);
    }
    if !pending.is_empty() {
        chunks.push(copy_batches(schema, &pending)?);
    }
    Ok(chunks)
}

/// Chặn trên số byte chuỗi của một dòng: tổng giá trị dài nhất của từng cột.
pub(super) fn widest_row(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| widest_bytes(column.as_ref()))
        .sum()
}

/// Có cột mà độ dài đổi theo từng dòng.
pub(super) fn has_dynamic_columns(batch: &RecordBatch) -> bool {
    let dynamic = |data_type: &DataType| is_nested(data_type) || data_type.is_binary();
    batch.columns().iter().any(|c| dynamic(c.data_type()))
}

/// Số byte chuỗi của một dòng trên mọi cột.
pub(super) fn row_bytes(batch: &RecordBatch, row: usize) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| dynamic_bytes(column.as_ref(), row))
        .sum()
}

/// Tổng byte chuỗi của mọi cột, lấy dư so với giới hạn của từng cột.
fn binary_bytes(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .filter(|column| is_nested(column.data_type()) || column.data_type().is_binary())
        .map(|column| range_bytes(column.as_ref(), 0, column.len()))
        .sum()
}

/// Gộp và luôn chép, kể cả khi chỉ có một batch.
pub(super) fn copy_batches(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<RecordBatch> {
    let rows = batches.iter().map(RecordBatch::num_rows).sum();
    let columns = (0..schema.fields().len())
        .map(|index| {
            let data: Vec<ArrayData> = batches
                .iter()
                .map(|batch| batch.column(index).to_data())
                .collect();
            let mut copy = MutableArrayData::new(data.iter().collect(), false, rows);
            for (source, part) in data.iter().enumerate() {
                copy.extend(source, 0, part.len());
            }
            make_array(copy.freeze())
        })
        .collect();
    batch_with_rows(schema, columns, rows)
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int32Array, RecordBatchIterator, StringArray};

    use super::*;

    fn data_type(primitive: proto::PrimitiveType) -> Option<proto::DataType> {
        let kind = proto::data_type::Kind::Primitive(primitive.into());
        Some(proto::DataType { kind: Some(kind) })
    }

    /// Bảng hai cột STRING, INT với khoá là cả hai cột.
    fn definition() -> proto::JoinTable {
        let types = [proto::PrimitiveType::String, proto::PrimitiveType::Int];
        proto::JoinTable {
            version: crate::PLAN_VERSION,
            session_time_zone: "UTC".to_string(),
            output: types
                .iter()
                .map(|&primitive| proto::Field {
                    name: "c".to_string(),
                    r#type: data_type(primitive),
                    nullable: true,
                })
                .collect(),
            keys: types
                .iter()
                .zip(0..)
                .map(|(&primitive, index)| proto::Expression {
                    id: index,
                    r#type: data_type(primitive),
                    kind: Some(proto::expression::Kind::Column(index)),
                })
                .collect(),
            time_zone_rules: None,
            known_empty: false,
            has_null_key: false,
        }
    }

    fn reader(batches: &[&[(Option<&str>, i32)]]) -> InputReader {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("i", DataType::Int32, true),
        ]));
        let batches: Vec<_> = batches
            .iter()
            .map(|rows| {
                let strings: StringArray = rows.iter().map(|row| row.0).collect();
                let ints = Int32Array::from_iter_values(rows.iter().map(|row| row.1));
                let columns: Vec<ArrayRef> = vec![Arc::new(strings), Arc::new(ints)];
                RecordBatch::try_new(Arc::clone(&schema), columns)
            })
            .collect();
        Box::new(RecordBatchIterator::new(batches, schema))
    }

    fn chain(table: &JoinTable, mut row: u32) -> Vec<u32> {
        let mut rows = Vec::new();
        while row != NO_ROW {
            rows.push(row);
            row = table.next_row(row);
        }
        rows
    }

    #[test]
    fn nhieu_khoi_va_nhieu_khoa() {
        let input = reader(&[
            &[(Some("a"), 1), (Some("b"), 1)],
            &[],
            &[(None, 1), (Some("a"), 1)],
        ]);
        let table = JoinTable::build_chunked(&definition(), input, 1).unwrap();
        assert_eq!(table.chunks.len(), 2);

        let columns = table.take(&[1, 3, NO_ROW]).unwrap();
        let ints = columns[1].as_primitive::<Int32Type>();
        assert_eq!(ints.iter().collect::<Vec<_>>(), [Some(1), Some(1), None]);

        let strings: ArrayRef = Arc::new(arrow::array::BinaryArray::from_opt_vec(vec![
            Some(b"a"),
            Some(b"c"),
            None,
        ]));
        let ints: ArrayRef = Arc::new(Int32Array::from(vec![1, 1, 1]));
        let heads = table.lookup(&[strings, ints], 3).unwrap();
        assert_eq!(chain(&table, heads[0]), [0, 3]);
        assert_eq!(heads[1..], [NO_ROW, NO_ROW]);
    }

    #[test]
    fn chuoi_dong_moi_dung_truoc() {
        let column: ArrayRef = Arc::new(Int32Array::from(vec![7, 7, 8, 7]));
        let schema: SchemaRef = Arc::new(Schema::empty());
        let mut builder = Builder::new(Arc::clone(&schema), vec![DataType::Int32]).unwrap();
        builder.add_keys(&[Arc::clone(&column)], 4).unwrap();
        builder
            .add_chunk(batch_with_rows(&schema, vec![], 4).unwrap())
            .unwrap();
        let table = builder.finish(false, true).unwrap();
        let heads = table.lookup(&[column], 4).unwrap();
        assert_eq!(chain(&table, heads[0]), [3, 1, 0]);
    }

    #[test]
    fn bao_rong_ma_co_dong_thi_tu_choi() {
        let mut definition = definition();
        definition.known_empty = true;
        assert!(JoinTable::build(&definition, reader(&[&[]])).is_ok());
        assert!(JoinTable::build(&definition, reader(&[&[(None, 1)]])).is_err());
    }

    #[test]
    fn bao_co_khoa_null_thi_bang_phai_rong() {
        let mut definition = definition();
        definition.has_null_key = true;
        let table = JoinTable::build(&definition, reader(&[&[]])).unwrap();
        assert!(table.has_null_key() && !table.known_empty());
        assert!(JoinTable::build(&definition, reader(&[&[(None, 1)]])).is_err());
    }

    #[test]
    fn bang_dung_chung_duoc_giua_cac_luong() {
        fn shared<T: Send + Sync>() {}
        shared::<JoinTable>();
    }
}
