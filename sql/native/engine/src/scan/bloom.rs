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

//! Bỏ row group nhờ bloom filter của file, như BloomFilterImpl của parquet-java.

use arrow::datatypes::{DataType, SchemaRef};
use bytes::buf::Reader;
use bytes::Bytes;
use parquet::basic::Type as PhysicalType;
use parquet::bloom_filter::Sbbf;
use parquet::errors::ParquetError;
use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::statistics::Statistics;

use super::{guard, schema, ScanFile};
use crate::error::{EngineError, Result};
use crate::proto;
use crate::proto::column_predicate::Op;
use crate::proto::literal::Value;

/// Trần byte của một bloom filter được đọc.
const MAX_BYTES: usize = 32 << 20;
/// Số byte crate đọc thử để lấy header khi footer không ghi độ dài.
const HEADER_GUESS: usize = 20;

/// false khi bloom filter cho thấy row group không có dòng nào thoả một điều kiện bằng hoặc IN.
pub(super) fn may_match(
    plan: &proto::ParquetScan,
    file: &ScanFile,
    group: &RowGroupMetaData,
    mapping: &schema::Mapping,
    output: &SchemaRef,
) -> Result<bool> {
    if !plan.bloom_filter {
        return Ok(true);
    }
    for predicate in &plan.predicates {
        if !matches!(Op::try_from(predicate.op), Ok(Op::Equal | Op::In)) {
            continue;
        }
        let at = predicate.column as usize;
        let (Some(Some(column)), Some(Some(schema::Shape::Leaf))) =
            (mapping.columns.get(at), mapping.shapes.get(at))
        else {
            continue;
        };
        let Some(field) = output.fields().get(at) else {
            continue;
        };
        let chunk = group.column(column.leaf);
        if chunk.bloom_filter_offset().is_none() {
            continue;
        }
        let Some(values) = plain_values(field.data_type(), chunk, &predicate.values) else {
            continue;
        };
        if values.is_empty() {
            continue;
        }
        // Đọc bloom filter có thể chậm nên task huỷ phải được phát hiện
        if file.source.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        if let Some(filter) = load(file, chunk) {
            if !values.iter().any(|value| filter.check(value.as_slice())) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// Byte PLAIN của từng hằng theo kiểu vật lý của cột. None khi không băm được chắc chắn.
fn plain_values(
    data_type: &DataType,
    chunk: &ColumnChunkMetaData,
    literals: &[proto::Literal],
) -> Option<Vec<Vec<u8>>> {
    let physical = chunk.column_type();
    let domain = match data_type {
        DataType::Int8 => Some((i32::from(i8::MIN), i32::from(i8::MAX))),
        DataType::Int16 => Some((i32::from(i16::MIN), i32::from(i16::MAX))),
        _ => None,
    };
    if let Some((lowest, highest)) = domain {
        // Giá trị ngoài miền bị cắt bit khi đọc nên hằng tìm trong file không còn đúng
        let Some(Statistics::Int32(statistics)) = chunk.statistics() else {
            return None;
        };
        if *statistics.min_opt()? < lowest || *statistics.max_opt()? > highest {
            return None;
        }
    }
    literals
        .iter()
        .map(
            |literal| match (data_type, physical, literal.value.as_ref()?) {
                (
                    DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Date32,
                    PhysicalType::INT32,
                    Value::Integral(v),
                ) => Some(i32::try_from(*v).ok()?.to_le_bytes().to_vec()),
                (DataType::Int64, PhysicalType::INT64, Value::Integral(v)) => {
                    Some(v.to_le_bytes().to_vec())
                }
                (DataType::Binary, PhysicalType::BYTE_ARRAY, Value::Bytes(v)) => Some(v.clone()),
                _ => None,
            },
        )
        .collect()
}

/// Bloom filter của một column chunk. None khi hỏng hoặc quá lớn, lúc đó giữ row group.
fn load(file: &ScanFile, chunk: &ColumnChunkMetaData) -> Option<Sbbf> {
    let filter = match chunk.bloom_filter_length() {
        Some(length) => {
            let length = usize::try_from(length).ok().filter(|&n| n <= MAX_BYTES)?;
            let offset = u64::try_from(chunk.bloom_filter_offset()?).ok()?;
            let bytes = file.read(offset, length as u64).ok()?;
            guard(|| Sbbf::from_bytes(&bytes)).ok()?
        }
        // File cũ không ghi độ dài, header được đọc trước để biết cỡ
        None => guard(|| Sbbf::read_from_column_chunk(chunk, &OnDemand(file))).ok()??,
    };
    // Bộ lọc rỗng làm crate đi ra ngoài biên khi tra
    (filter.num_blocks() > 0).then_some(filter)
}

/// Cho crate parquet đọc từng đoạn của file khi cần.
struct OnDemand<'a>(&'a ScanFile);

impl Length for OnDemand<'_> {
    fn len(&self) -> u64 {
        self.0.size
    }
}

impl ChunkReader for OnDemand<'_> {
    type T = Reader<Bytes>;

    fn get_read(&self, _start: u64) -> parquet::errors::Result<Self::T> {
        Err(ParquetError::General(
            "bloom filter không đọc tuần tự".to_string(),
        ))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let failed = || ParquetError::General("không đọc được bloom filter".to_string());
        if length > MAX_BYTES {
            return Err(failed());
        }
        let mut wanted = length as u64;
        // Chỉ đoạn đọc header được ngắn lại, bitset thiếu byte sẽ loại nhầm row group
        if length <= HEADER_GUESS {
            wanted = wanted.min(self.0.size.saturating_sub(start));
        }
        self.0
            .read(start, wanted)
            .map(Bytes::from)
            .map_err(|_| failed())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, BinaryArray, Int32Array, RecordBatch};
    use arrow::datatypes::{Field, Schema};
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
    use parquet::file::properties::WriterProperties;

    use super::super::ByteSource;
    use super::*;

    struct Memory(Vec<u8>);

    impl ByteSource for Memory {
        fn read_at(&self, offset: u64, buffer: &mut [u8]) -> std::result::Result<(), String> {
            let start = usize::try_from(offset).map_err(|e| e.to_string())?;
            let data = self
                .0
                .get(start..start + buffer.len())
                .ok_or("đọc ngoài file")?;
            buffer.copy_from_slice(data);
            Ok(())
        }
    }

    /// File có cột INT32 và cột chuỗi, cả hai đều kèm bloom filter.
    fn sample() -> (Vec<u8>, ParquetMetaData) {
        let numbers: ArrayRef = Arc::new(Int32Array::from(vec![1, 500, 1000]));
        let texts: ArrayRef = Arc::new(BinaryArray::from(vec![&b"a"[..], b"m", b"z"]));
        let batch = RecordBatch::try_from_iter(vec![("i", numbers), ("s", texts)]).unwrap();
        let properties = WriterProperties::builder()
            .set_bloom_filter_enabled(true)
            .set_bloom_filter_ndv(1000)
            .set_bloom_filter_fpp(0.01)
            .build();
        let mut data = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut data, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let metadata = ParquetMetaDataReader::new()
            .parse_and_finish(&Bytes::from(data.clone()))
            .unwrap();
        (data, metadata)
    }

    /// Kết quả của một điều kiện trên cột `column` với kiểu Spark cho trước.
    fn check(
        data: &[u8],
        group: &RowGroupMetaData,
        first: DataType,
        column: u32,
        op: Op,
        values: Vec<Value>,
        enabled: bool,
    ) -> bool {
        let file = ScanFile {
            source: Arc::new(Memory(data.to_vec())),
            path: "test.parquet".to_string(),
            size: data.len() as u64,
        };
        let literals = values
            .into_iter()
            .map(|value| proto::Literal { value: Some(value) })
            .collect();
        let plan = proto::ParquetScan {
            bloom_filter: enabled,
            predicates: vec![proto::ColumnPredicate {
                column,
                op: op.into(),
                values: literals,
            }],
            ..Default::default()
        };
        let mapping = schema::Mapping {
            columns: (0..2)
                .map(|at| Some(schema::Column { root: at, leaf: at }))
                .collect(),
            shapes: vec![Some(schema::Shape::Leaf), Some(schema::Shape::Leaf)],
            leaves: Vec::new(),
        };
        let output = Arc::new(Schema::new(vec![
            Field::new("i", first, true),
            Field::new("s", DataType::Binary, true),
        ]));
        may_match(&plan, &file, group, &mapping, &output).unwrap()
    }

    fn numbers(values: &[i64]) -> Vec<Value> {
        values.iter().map(|&v| Value::Integral(v)).collect()
    }

    fn texts(values: &[&str]) -> Vec<Value> {
        values
            .iter()
            .map(|v| Value::Bytes(v.as_bytes().to_vec()))
            .collect()
    }

    #[test]
    fn bang_va_in_theo_bloom_filter() {
        // parquet-java BloomFilterImpl.visit cho Eq và In
        let (data, metadata) = sample();
        let group = metadata.row_group(0);
        let number = |op, values: &[i64]| {
            let values = numbers(values);
            check(&data, group, DataType::Int32, 0, op, values, true)
        };
        assert!(number(Op::Equal, &[500]));
        assert!(!number(Op::Equal, &[7]));
        assert!(number(Op::In, &[7, 1000]));
        assert!(!number(Op::In, &[7, 9]));
        // Điều kiện so sánh không tra bloom filter
        assert!(number(Op::LessThan, &[7]));
        let text = |values: &[&str]| {
            let values = texts(values);
            check(&data, group, DataType::Int32, 1, Op::Equal, values, true)
        };
        assert!(text(&["m"]));
        assert!(!text(&["b"]));
        let off = check(
            &data,
            group,
            DataType::Int32,
            0,
            Op::Equal,
            numbers(&[7]),
            false,
        );
        assert!(off);
    }

    #[test]
    fn kieu_hep_co_gia_tri_ngoai_mien_thi_giu() {
        // 500 đọc thành TINYINT là -12 nên bloom filter của file không dùng được
        let (data, metadata) = sample();
        let group = metadata.row_group(0);
        let values = numbers(&[-12]);
        let kept = check(&data, group, DataType::Int8, 0, Op::Equal, values, true);
        assert!(kept);
        let values = numbers(&[7]);
        let skipped = !check(&data, group, DataType::Int16, 0, Op::Equal, values, true);
        assert!(skipped);
    }

    #[test]
    fn file_khong_ghi_do_dai_bloom_filter() {
        // Footer của parquet-mr cũ chỉ có bloom_filter_offset
        let (data, metadata) = sample();
        let group = metadata.row_group(0);
        let columns = group
            .columns()
            .iter()
            .map(|chunk| {
                let builder = chunk.clone().into_builder();
                builder.set_bloom_filter_length(None).build().unwrap()
            })
            .collect();
        let group = group
            .clone()
            .into_builder()
            .set_column_metadata(columns)
            .build()
            .unwrap();
        let check_one = |value| {
            let values = numbers(&[value]);
            check(&data, &group, DataType::Int32, 0, Op::Equal, values, true)
        };
        assert!(check_one(500));
        assert!(!check_one(7));
    }
}
