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

//! Ghi bằng OrcWriteExec rồi đọc lại bằng bộ đọc ORC của engine.

use arrow::array::{
    BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, Int8Array, ListArray, MapArray, RecordBatchIterator, StructArray,
    TimestampMicrosecondArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{Field, Int64Type, Schema};
use futures::FutureExt;

use super::*;
use crate::exec::InputExec;
use crate::scan::orc::{OrcFile, Projection};
use crate::types::{list_type, map_type};

const ROWS: usize = 10_000;
/// Số giây của 2015-01-01 00:00 UTC.
const ORC_EPOCH: i64 = 1_420_070_400;

fn node(kind: u32, children: Vec<proto::OrcWriteType>) -> proto::OrcWriteType {
    let field_names = if kind == column::STRUCT {
        (0..children.len()).map(|i| format!("c{i}")).collect()
    } else {
        Vec::new()
    };
    proto::OrcWriteType {
        kind,
        field_names,
        precision: if kind == 14 { 38 } else { 0 },
        scale: if kind == 14 { 4 } else { 0 },
        attributes: Vec::new(),
        children,
    }
}

/// Null ở mỗi dòng thứ `every`.
fn optional<T>(every: usize, value: impl Fn(usize) -> T) -> Vec<Option<T>> {
    (0..ROWS)
        .map(|i| (i % every != 1).then(|| value(i)))
        .collect()
}

fn strings(values: &[Option<String>]) -> ArrayRef {
    let bytes: Vec<Option<&[u8]>> = values
        .iter()
        .map(|v| v.as_ref().map(|s| s.as_bytes()))
        .collect();
    Arc::new(BinaryArray::from_opt_vec(bytes))
}

/// Offset của ARRAY và MAP, mỗi dòng có i % 4 phần tử, dòng null không có phần tử.
fn shape() -> (OffsetBuffer<i32>, NullBuffer, usize) {
    let valid: Vec<bool> = (0..ROWS).map(|i| i % 9 != 1).collect();
    let lengths = (0..ROWS).map(|i| if valid[i] { i % 4 } else { 0 });
    let offsets = OffsetBuffer::from_lengths(lengths);
    let total = offsets[ROWS] as usize;
    (offsets, NullBuffer::from(valid), total)
}

/// Mỗi cột kèm nút kiểu ORC của nó.
fn columns() -> Vec<(proto::OrcWriteType, ArrayRef)> {
    let leaf = |kind| node(kind, Vec::new());
    let extreme = |i: usize| match i % 1000 {
        0 => i64::MIN,
        500 => i64::MAX,
        // Phần lớn nhỏ, vài giá trị rất lớn để có patched base
        n if n % 97 == 0 => 1 << 40,
        n => (n * 7 % 31) as i64,
    };
    let decimals = Decimal128Array::from(optional(11, |i| i as i128 * -12_345_678_901))
        .with_precision_and_scale(38, 4)
        .unwrap();
    let times =
        TimestampMicrosecondArray::from(optional(13, |i| (i as i64 - 5000) * 86_400_000_123))
            .with_timezone("UTC");

    let (offsets, nulls, total) = shape();
    let numbers: ArrayRef = Arc::new(Int32Array::from_iter_values(0..total as i32));
    let list_field = Arc::new(Field::new("element", DataType::Int32, true));
    let list = ListArray::try_new(
        list_field,
        offsets.clone(),
        Arc::clone(&numbers),
        Some(nulls.clone()),
    )
    .unwrap();
    assert_eq!(list.data_type(), &list_type(DataType::Int32));

    let DataType::Map(entries, sorted) = map_type(DataType::Int32, DataType::Int32) else {
        unreachable!("map_type phải trả Map")
    };
    let DataType::Struct(entry_fields) = entries.data_type() else {
        unreachable!("entries phải là Struct")
    };
    let pairs = StructArray::try_new(
        entry_fields.clone(),
        vec![Arc::clone(&numbers), Arc::clone(&numbers)],
        None,
    )
    .unwrap();
    let map = MapArray::try_new(entries, offsets, pairs, Some(nulls), sorted).unwrap();

    let inner: ArrayRef = Arc::new(Int32Array::from(optional(5, |i| i as i32)));
    let text = strings(&optional(3, |i| format!("s{}", i % 7)));
    let fields = vec![
        Field::new("c0", DataType::Int32, true),
        Field::new("c1", DataType::Binary, true),
    ];
    let structs = StructArray::try_new(
        fields.into(),
        vec![inner, Arc::clone(&text)],
        Some(NullBuffer::from(
            (0..ROWS).map(|i| i % 6 != 1).collect::<Vec<_>>(),
        )),
    )
    .unwrap();

    let booleans = BooleanArray::from(optional(7, |i| i % 3 == 0));
    let bytes = Int8Array::from(optional(8, |i| i as i8));
    let shorts = Int16Array::from(optional(9, |i| (i / 20) as i16));
    let ints = Int32Array::from(optional(10, |i| i as i32 * 3));
    let longs = Int64Array::from(optional(1000, extreme));
    let floats = Float32Array::from(optional(4, |i| i as f32 / 3.0));
    let doubles = Float64Array::from(optional(5, |i| {
        if i % 100 == 0 {
            f64::NAN
        } else {
            -(i as f64)
        }
    }));
    let distinct = strings(&optional(12, |i| format!("chuỗi số {i}")));
    // Cột toàn null
    let nulls_only: Vec<Option<String>> = (0..ROWS).map(|_| None).collect();
    let empty = strings(&nulls_only);
    let dates = Date32Array::from(optional(6, |i| (i as i32 - 5000) * 20));

    vec![
        (leaf(0), Arc::new(booleans)),
        (leaf(1), Arc::new(bytes)),
        (leaf(2), Arc::new(shorts)),
        (leaf(3), Arc::new(ints)),
        (leaf(4), Arc::new(longs)),
        (leaf(5), Arc::new(floats)),
        (leaf(6), Arc::new(doubles)),
        (leaf(7), text),
        (leaf(7), distinct),
        (leaf(8), empty),
        (leaf(15), Arc::new(dates)),
        (leaf(14), Arc::new(decimals)),
        (leaf(9), Arc::new(times)),
        (node(10, vec![leaf(3)]), Arc::new(list)),
        (node(11, vec![leaf(3), leaf(3)]), Arc::new(map)),
        (node(12, vec![leaf(3), leaf(7)]), Arc::new(structs)),
    ]
}

/// Chạy toán tử, ghép các khúc của file duy nhất.
fn run(write: &proto::OrcWrite, columns: Vec<ArrayRef>) -> Vec<u8> {
    let fields: Vec<Field> = columns
        .iter()
        .map(|c| Field::new("a", c.data_type().clone(), true))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], Arc::clone(&schema));
    let input = Arc::new(InputExec::new(0, Box::new(reader), schema).unwrap());
    let output = Arc::new(Schema::new(vec![
        Field::new("file", DataType::Int32, true),
        Field::new("data", DataType::Binary, true),
        Field::new("rows", DataType::Int64, true),
        Field::new("status", DataType::Int32, true),
    ]));
    let plan = OrcWriteExec::new(input, write, output).unwrap();
    let stream = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
    let items: Vec<_> = stream.collect::<Vec<_>>().now_or_never().unwrap();
    let mut file = Vec::new();
    let mut rows = 0;
    for item in items {
        let batch = item.unwrap();
        file.extend_from_slice(batch.column(1).as_binary::<i32>().value(0));
        rows += batch.column(2).as_primitive::<Int64Type>().value(0);
    }
    assert_eq!(rows, ROWS as i64);
    file
}

fn projection(data_type: &DataType, next: &mut u32) -> Projection {
    let column = *next;
    *next += 1;
    let children = match data_type {
        DataType::Struct(fields) => fields
            .iter()
            .map(|f| Some(projection(f.data_type(), next)))
            .collect(),
        DataType::List(field) => vec![Some(projection(field.data_type(), next))],
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) => fields
                .iter()
                .map(|f| Some(projection(f.data_type(), next)))
                .collect(),
            _ => Vec::new(),
        },
        _ => Vec::new(),
    };
    Projection {
        column,
        data_type: data_type.clone(),
        children,
    }
}

fn round_trip(compression: u32, stripe_size: u64, stride: u32) {
    let (nodes, arrays): (Vec<_>, Vec<_>) = columns().into_iter().unzip();
    let write = proto::OrcWrite {
        data_columns: (0..arrays.len() as u32).collect(),
        compression,
        compression_block_size: 4096,
        stripe_size,
        row_index_stride: stride,
        schema: Some(node(column::STRUCT, nodes)),
        jvm_time_zone: "UTC".to_string(),
        ..Default::default()
    };
    let data = run(&write, arrays.clone());
    let size = data.len() as u64;
    let read = |offset: u64, buffer: &mut [u8]| -> Result<()> {
        let start = offset as usize;
        buffer.copy_from_slice(&data[start..start + buffer.len()]);
        Ok(())
    };
    let file = OrcFile::open(&read, size).unwrap();
    let mut next = 1;
    let projections: Vec<Projection> = arrays
        .iter()
        .map(|a| projection(a.data_type(), &mut next))
        .collect();
    let mut parts = vec![Vec::new(); arrays.len()];
    for stripe in 0..file.stripes().len() {
        let mut reader = file
            .read_stripe(&read, stripe, &projections, ORC_EPOCH)
            .unwrap();
        while reader.remaining() > 0 {
            for (part, array) in parts.iter_mut().zip(reader.next(1500).unwrap()) {
                part.push(array);
            }
        }
    }
    for (index, (part, expected)) in parts.iter().zip(&arrays).enumerate() {
        let refs: Vec<&dyn Array> = part.iter().map(|a| a.as_ref()).collect();
        let actual = concat(&refs).unwrap();
        assert!(
            actual.as_ref() == expected.as_ref(),
            "cột {index}, nén {compression}, stripe {stripe_size}"
        );
    }
}

#[test]
fn moi_kieu_va_moi_codec_doc_lai_dung() {
    for compression in [0, 1, 2, 4, 5] {
        round_trip(compression, 64 << 20, 1000);
    }
}

#[test]
fn nhieu_stripe_va_khong_chi_muc() {
    round_trip(1, 1, 0);
    round_trip(0, 1, 1000);
}
