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

//! Test đọc cả file, file dựng tay theo đặc tả Avro.

use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Field, Int32Type, Schema, SchemaRef};
use datafusion_execution::TaskContext;
use datafusion_physical_plan::ExecutionPlan;
use futures::{FutureExt, StreamExt};

use crate::error::{EngineError, Result};
use crate::proto;
use crate::proto::avro_column::Kind;
use crate::scan::{AvroScanExec, ByteSource, ScanInput};

const MARK: [u8; 16] = [7; 16];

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

fn long(value: i64) -> Vec<u8> {
    let mut bits = ((value << 1) ^ (value >> 63)) as u64;
    let mut out = Vec::new();
    while bits >= 0x80 {
        out.push(bits as u8 | 0x80);
        bits >>= 7;
    }
    out.push(bits as u8);
    out
}

fn text(value: &str) -> Vec<u8> {
    let mut out = long(value.len() as i64);
    out.extend(value.as_bytes());
    out
}

/// File không nén, mỗi phần tử của `blocks` là số dòng và dữ liệu của một khối.
fn file(schema: &str, blocks: &[(i64, Vec<u8>)]) -> Vec<u8> {
    let mut out = b"Obj\x01".to_vec();
    out.extend(long(1));
    out.extend(text("avro.schema"));
    out.extend(text(schema));
    out.extend(long(0));
    out.extend(MARK);
    for (records, data) in blocks {
        out.extend(long(*records));
        out.extend(long(data.len() as i64));
        out.extend(data);
        out.extend(MARK);
    }
    out
}

fn column(name: &str, kind: Kind, children: Vec<proto::AvroColumn>) -> proto::AvroColumn {
    proto::AvroColumn {
        name: name.to_string(),
        kind: kind.into(),
        children,
    }
}

fn read(
    data: &[u8],
    columns: Vec<(proto::AvroColumn, DataType)>,
    start: usize,
    length: usize,
) -> Result<Vec<RecordBatch>> {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(column, data_type)| Field::new(&column.name, data_type.clone(), true))
        .collect();
    let schema: SchemaRef = Arc::new(Schema::new(fields));
    let plan = proto::AvroScan {
        file_columns: columns.len() as u32,
        case_sensitive: false,
        ignore_extension: true,
        rebase_corrected: true,
        map_hash_seed: Some(0),
        rebase: None,
        columns: columns.into_iter().map(|(column, _)| column).collect(),
    };
    let split = proto::FileSplit {
        compression: 0,
        path: "t.avro".to_string(),
        file_size: data.len() as i64,
        start: start as i64,
        length: length as i64,
        partition_values: vec![],
    };
    let source = Arc::new(Memory(data.to_vec()));
    let exec = AvroScanExec::new(&plan, ScanInput { split, source }, schema, 3)?;
    let stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
    stream
        .collect::<Vec<_>>()
        .now_or_never()
        .unwrap()
        .into_iter()
        .map(|item| item.map_err(EngineError::from))
        .collect()
}

const INTS: &str = r#"{"type":"record","name":"R","fields":[{"name":"a","type":"int"}]}"#;

fn ints(data: &[u8], start: usize, length: usize) -> Vec<i32> {
    let columns = vec![(column("A", Kind::Plain, vec![]), DataType::Int32)];
    read(data, columns, start, length)
        .unwrap()
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
        .collect()
}

/// `DataFileReader.sync` và `pastSync`: mỗi khối thuộc đúng một đoạn.
#[test]
fn moi_diem_cat_khong_trung_khong_sot_dong() {
    let blocks: Vec<(i64, Vec<u8>)> = (0..4)
        .map(|i| (2, [long(2 * i), long(2 * i + 1)].concat()))
        .collect();
    let data = file(INTS, &blocks);
    for cut in 0..=data.len() {
        let mut rows = ints(&data, 0, cut);
        rows.extend(ints(&data, cut, data.len() - cut));
        assert_eq!(rows, (0..8).collect::<Vec<_>>(), "cắt ở {cut}");
    }
}

/// `RowReader` gọi `hasNext` hai lần nên dừng khi gặp hai khối rỗng liền nhau.
#[test]
fn khoi_rong() {
    let block = |v: i64| (1, long(v));
    let empty = (0, Vec::new());
    let one = file(INTS, &[block(1), empty.clone(), block(2)]);
    assert_eq!(ints(&one, 0, one.len()), [1, 2]);
    let two = file(INTS, &[block(1), empty.clone(), empty, block(2)]);
    assert_eq!(ints(&two, 0, two.len()), [1]);
}

#[test]
fn union_cot_thieu_va_file_hong() {
    let schema = r#"{"type":"record","name":"R","fields":[
        {"name":"skip","type":{"type":"array","items":"string"}},
        {"name":"u","type":["int","null"]}]}"#;
    let mut row = [long(1), text("x"), long(0)].concat();
    row.extend([long(0), long(5)].concat());
    let null = [long(0), long(1)].concat();
    let data = file(schema, &[(2, [row, null].concat())]);
    let columns = || {
        vec![
            (column("u", Kind::Plain, vec![]), DataType::Int32),
            (column("moi", Kind::Text, vec![]), DataType::Binary),
        ]
    };
    let output = read(&data, columns(), 0, data.len()).unwrap();
    let values = output[0].column(0).as_primitive::<Int32Type>();
    assert_eq!((values.value(0), values.is_null(1)), (5, true));
    assert_eq!(output[0].column(1).null_count(), 2);

    let mut broken = data.clone();
    *broken.last_mut().unwrap() ^= 1;
    let result = read(&broken, columns(), 0, broken.len());
    assert!(matches!(result, Err(EngineError::UnsupportedFile(_))));
    // Khối khai nhiều dòng hơn dữ liệu chỉ lộ ra khi giải mã
    let short = file(INTS, &[(2, long(1))]);
    let columns = vec![(column("a", Kind::Plain, vec![]), DataType::Int32)];
    let result = read(&short, columns, 0, short.len());
    assert!(matches!(result, Err(EngineError::File(_))));
}
