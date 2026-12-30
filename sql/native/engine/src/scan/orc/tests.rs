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

//! File hai cột dựng bằng tay theo đặc tả ORC v1 và file do `OrcWriteExec` ghi.

use std::sync::Arc;

use arrow::array::{
    new_empty_array, Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array,
    Decimal128Array, Float32Array, Float64Array, Int32Array, Int64Array, Int8Array, ListArray,
    MapArray, RecordBatch, RecordBatchIterator, StructArray, TimestampMicrosecondArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::concat;
use arrow::datatypes::{DataType, Field, Int64Type, Schema};
use datafusion_execution::TaskContext;
use datafusion_physical_plan::ExecutionPlan;
use futures::{FutureExt, StreamExt};

use super::*;
use crate::exec::InputExec;
use crate::proto as plan;
use crate::proto::column_predicate::Op;
use crate::proto::literal::Value;
use crate::sink::OrcWriteExec;
use crate::types::{list_type, map_type};

/// Số dòng của file ghi thử.
const ROWS: usize = 10_000;
/// Số dòng của một row group trong file ghi thử.
const STRIDE: usize = 1000;
/// Số giây của 2015-01-01 00:00 UTC.
const ORC_EPOCH: i64 = 1_420_070_400;

/// Cột `a` là INT [1, null, 3], cột `b` là STRING ["x", "", "yz"], không nén. `indexes` là số
/// cột kèm chỉ mục dòng đã mã hoá.
fn sample_with(stride: Option<u32>, indexes: &[(u32, Vec<u8>)]) -> Vec<u8> {
    let body: [&[u8]; 4] = [
        // PRESENT của a: byte RLE một literal, bit 101.
        &[0xff, 0xa0],
        // DATA của a: RLE v2 direct rộng 3 bit, zigzag 2 và 6.
        &[0x44, 0x01, 0x58],
        b"xyz",
        // LENGTH của b: RLE v2 direct rộng 2 bit, 1 0 2.
        &[0x42, 0x02, 0x48],
    ];
    let stream = |kind, column, length| proto::Stream {
        kind: Some(kind),
        column: Some(column),
        length: Some(length),
    };
    let encoding = |kind| proto::ColumnEncoding {
        kind: Some(kind),
        dictionary_size: None,
    };
    let mut streams: Vec<proto::Stream> = indexes
        .iter()
        .map(|(column, index)| stream(6, *column, index.len() as u64))
        .collect();
    streams.extend([
        stream(0, 1, 2),
        stream(1, 1, 3),
        stream(1, 2, 3),
        stream(2, 2, 3),
    ]);
    let stripe_footer = proto::StripeFooter {
        streams,
        columns: vec![encoding(0), encoding(2), encoding(2)],
        writer_timezone: Some("UTC".to_string()),
        encryption: vec![],
    }
    .encode_to_vec();
    let node = |kind, subtypes: Vec<u32>, names: &[&str]| proto::Type {
        kind: Some(kind),
        subtypes,
        field_names: names.iter().map(ToString::to_string).collect(),
        maximum_length: None,
        precision: None,
        scale: None,
        attributes: vec![],
    };
    let index_length: usize = indexes.iter().map(|(_, index)| index.len()).sum();
    let footer = proto::Footer {
        stripes: vec![proto::StripeInformation {
            offset: Some(3),
            index_length: Some(index_length as u64),
            data_length: Some(11),
            footer_length: Some(stripe_footer.len() as u64),
            number_of_rows: Some(3),
        }],
        types: vec![
            node(12, vec![1, 2], &["a", "b"]),
            node(3, vec![], &[]),
            node(7, vec![], &[]),
        ],
        metadata: vec![proto::UserMetadataItem {
            name: Some("k".to_string()),
            value: Some(b"v".to_vec()),
        }],
        number_of_rows: Some(3),
        row_index_stride: stride,
        encryption: None,
        calendar: Some(2),
    }
    .encode_to_vec();
    let postscript = proto::PostScript {
        footer_length: Some(footer.len() as u64),
        compression: Some(0),
        compression_block_size: None,
        version: vec![0, 12],
        metadata_length: Some(0),
        writer_version: Some(6),
        magic: Some("ORC".to_string()),
    };
    let mut data = b"ORC".to_vec();
    for (_, index) in indexes {
        data.extend_from_slice(index);
    }
    for part in body {
        data.extend_from_slice(part);
    }
    data.extend(stripe_footer);
    data.extend(footer);
    let postscript = postscript.encode_to_vec();
    data.extend_from_slice(&postscript);
    data.push(postscript.len() as u8);
    data
}

fn sample() -> Vec<u8> {
    sample_with(None, &[])
}

/// Mẫu có hai row group mỗi nhóm tối đa hai dòng, `data` là vị trí DATA của a ở nhóm sau.
fn indexed(data: &[u64]) -> Vec<u8> {
    let entry = |positions: Vec<u64>, statistics: proto::ColumnStatistics| proto::RowIndexEntry {
        positions,
        statistics: Some(statistics),
    };
    let integers = |value| proto::ColumnStatistics {
        number_of_values: Some(1),
        int_statistics: Some(proto::IntegerStatistics {
            minimum: Some(value),
            maximum: Some(value),
            sum: None,
        }),
        ..Default::default()
    };
    let strings = |minimum: &str, maximum: &str| proto::ColumnStatistics {
        number_of_values: Some(2),
        string_statistics: Some(proto::StringStatistics {
            minimum: Some(minimum.as_bytes().to_vec()),
            maximum: Some(maximum.as_bytes().to_vec()),
            ..Default::default()
        }),
        ..Default::default()
    };
    // Dòng thứ ba nằm ở bit 2 của byte PRESENT
    let mut second = vec![0, 0, 2];
    second.extend_from_slice(data);
    let a = proto::RowIndex {
        entry: vec![
            entry(vec![0, 0, 0, 0, 0], integers(1)),
            entry(second, integers(3)),
        ],
    };
    let b = proto::RowIndex {
        entry: vec![
            entry(vec![0, 0, 0], strings("", "x")),
            entry(vec![1, 0, 2], strings("yz", "yz")),
        ],
    };
    sample_with(Some(2), &[(1, a.encode_to_vec()), (2, b.encode_to_vec())])
}

fn reader(data: &[u8]) -> impl Fn(u64, &mut [u8]) -> Result<()> + '_ {
    move |offset: u64, buffer: &mut [u8]| {
        let start = offset as usize;
        let source = data
            .get(start..start + buffer.len())
            .ok_or_else(|| corrupt("đọc ngoài file"))?;
        buffer.copy_from_slice(source);
        Ok(())
    }
}

fn leaf(column: u32, data_type: DataType) -> Projection {
    Projection {
        column,
        data_type,
        children: vec![],
    }
}

fn read_all(data: &[u8], batch: usize) -> Result<Vec<Vec<ArrayRef>>> {
    let read = reader(data);
    let file = OrcFile::open(&read, data.len() as u64)?;
    let columns = [leaf(1, DataType::Int32), leaf(2, DataType::Binary)];
    let mut stripe = file.read_stripe(&read, 0, &columns, 0)?;
    let mut batches = Vec::new();
    while stripe.remaining() > 0 {
        batches.push(stripe.next(batch)?);
    }
    Ok(batches)
}

fn combine(data_type: &DataType, parts: &[ArrayRef]) -> ArrayRef {
    if parts.is_empty() {
        return new_empty_array(data_type);
    }
    let refs: Vec<&dyn Array> = parts.iter().map(|part| part.as_ref()).collect();
    concat(&refs).unwrap()
}

/// Đọc mọi stripe với điều kiện, trả từng cột đã ghép và số row group bị bỏ.
fn read_matching(
    data: &[u8],
    projections: &[Projection],
    conditions: &[Condition],
) -> (Vec<ArrayRef>, usize) {
    let read = reader(data);
    let file = OrcFile::open(&read, data.len() as u64).unwrap();
    let mut parts = vec![Vec::new(); projections.len()];
    let mut skipped = 0;
    for stripe in 0..file.stripes().len() {
        let mut rows = file
            .read_matching(&read, stripe, projections, ORC_EPOCH, conditions)
            .unwrap();
        skipped += rows.skipped_groups();
        while rows.remaining() > 0 {
            for (part, array) in parts.iter_mut().zip(rows.next(700).unwrap()) {
                part.push(array);
            }
        }
    }
    let columns = projections
        .iter()
        .zip(&parts)
        .map(|(projection, part)| combine(&projection.data_type, part))
        .collect();
    (columns, skipped)
}

fn condition(column: u32, kind: OrcKind, op: Op, values: Vec<Value>) -> Condition {
    Condition {
        column,
        kind,
        op,
        values,
    }
}

#[test]
fn doc_file_hai_cot_qua_nhieu_batch() {
    let data = sample();
    let read = reader(&data);
    let file = OrcFile::open(&read, data.len() as u64).unwrap();
    assert_eq!(file.stripes()[0].rows, 3);
    assert_eq!(file.calendar(), Calendar::Proleptic);
    assert_eq!(file.types()[0].names, ["a", "b"]);
    assert_eq!(file.stripes().len(), 1);
    assert_eq!(file.stripe_time_zone(&read, 0).unwrap(), "UTC");
    assert!(file.stripe_statistics(0, 1).is_none());
    assert_eq!(file.row_groups(0), 1);

    let batches = read_all(&data, 2).unwrap();
    assert_eq!(batches.len(), 2);
    let first = Int32Array::from(vec![Some(1), None]);
    let strings = BinaryArray::from(vec![&b"x"[..], b""]);
    assert_eq!(batches[0][0].as_ref(), &first as &dyn Array);
    assert_eq!(batches[0][1].as_ref(), &strings as &dyn Array);
    let last = Int32Array::from(vec![Some(3)]);
    assert_eq!(batches[1][0].as_ref(), &last as &dyn Array);
}

#[test]
fn file_hong_khong_gay_panic() {
    for data in [sample(), indexed(&[0, 1])] {
        for at in 0..data.len() {
            // Kết quả đúng hay lỗi đều được, chỉ không được panic.
            drop(read_all(&data[..at], 16));
            for mask in [0x01, 0x80, 0xff] {
                let mut broken = data.clone();
                broken[at] ^= mask;
                // Số dòng bị sửa thành rất lớn thì lỗi ngay ở batch đầu vì stream hết.
                drop(read_all(&broken, 16));
                let read = reader(&broken);
                let Ok(file) = OrcFile::open(&read, broken.len() as u64) else {
                    continue;
                };
                let columns = [leaf(1, DataType::Int32), leaf(2, DataType::Binary)];
                let wanted = [condition(
                    1,
                    OrcKind::Int,
                    Op::Equal,
                    vec![Value::Integral(3)],
                )];
                if let Ok(mut rows) = file.read_matching(&read, 0, &columns, 0, &wanted) {
                    drop(rows.next(16));
                }
            }
        }
    }
}

// Vị trí theo đặc tả ORC v1, mục Row Group Index.
#[test]
fn chi_muc_dong_dung_thi_bo_nhom_sai_thi_doc_ca_stripe() {
    let projections = [leaf(1, DataType::Int32), leaf(2, DataType::Binary)];
    let number = |value| {
        let values = vec![Value::Integral(value)];
        [condition(1, OrcKind::Int, Op::Equal, values)]
    };
    let data = indexed(&[0, 1]);
    let (columns, skipped) = read_matching(&data, &projections, &number(3));
    assert_eq!(skipped, 1);
    assert_eq!(
        columns[0].as_ref(),
        &Int32Array::from(vec![3]) as &dyn Array
    );
    let text = BinaryArray::from(vec![&b"yz"[..]]);
    assert_eq!(columns[1].as_ref(), &text as &dyn Array);

    let (columns, skipped) = read_matching(&data, &projections, &number(99));
    assert_eq!((columns[0].len(), skipped), (0, 2));

    // Thiếu hoặc thừa một vị trí
    for positions in [&[0][..], &[0, 1, 0]] {
        let data = indexed(positions);
        let (columns, skipped) = read_matching(&data, &projections, &number(3));
        assert_eq!((columns[0].len(), skipped), (3, 0), "{positions:?}");
    }
}

fn node(kind: u32, children: Vec<plan::OrcWriteType>) -> plan::OrcWriteType {
    let field_names = if kind == 12 {
        (0..children.len()).map(|i| format!("c{i}")).collect()
    } else {
        Vec::new()
    };
    plan::OrcWriteType {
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
        .map(|v| v.as_ref().map(String::as_bytes))
        .collect();
    Arc::new(BinaryArray::from_opt_vec(bytes))
}

/// Mỗi cột kèm nút kiểu ORC, cột đầu tăng dần để bỏ được row group.
fn columns() -> Vec<(plan::OrcWriteType, ArrayRef)> {
    let kind = |kind| node(kind, Vec::new());
    let ids = Int64Array::from_iter_values(0..ROWS as i64);
    let booleans = BooleanArray::from(optional(7, |i| i % 3 == 0));
    let bytes = Int8Array::from(optional(8, |i| i as i8));
    let ints = Int32Array::from(optional(10, |i| (i / 300) as i32));
    let floats = Float32Array::from(optional(4, |i| i as f32 / 3.0));
    let doubles = Float64Array::from_iter_values((0..ROWS).map(|i| i as f64));
    let distinct = BinaryArray::from_iter_values((0..ROWS).map(|i| format!("s{i:06}")));
    let repeated = strings(&optional(3, |i| format!("d{}", i % 7)));
    let dates = Date32Array::from(optional(6, |i| (i as i32 - 5000) * 20));
    let decimals = Decimal128Array::from(optional(11, |i| i as i128 * -12_345_678_901))
        .with_precision_and_scale(38, 4)
        .unwrap();
    let times =
        TimestampMicrosecondArray::from(optional(13, |i| (i as i64 - 5000) * 86_400_000_123))
            .with_timezone("UTC");

    let valid: Vec<bool> = (0..ROWS).map(|i| i % 9 != 1).collect();
    let lengths = (0..ROWS).map(|i| if valid[i] { i % 4 } else { 0 });
    let offsets: OffsetBuffer<i32> = OffsetBuffer::from_lengths(lengths);
    let total = offsets[ROWS] as usize;
    let nulls = NullBuffer::from(valid);
    let numbers: ArrayRef = Arc::new(Int32Array::from_iter_values(0..total as i32));
    let element = Arc::new(Field::new("element", DataType::Int32, true));
    let list = ListArray::try_new(
        element,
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
    let text = strings(&optional(3, |i| format!("t{}", i % 5)));
    let fields = vec![
        Field::new("c0", DataType::Int32, true),
        Field::new("c1", DataType::Binary, true),
    ];
    let present: Vec<bool> = (0..ROWS).map(|i| i % 6 != 1).collect();
    let structs = StructArray::try_new(
        fields.into(),
        vec![inner, text],
        Some(NullBuffer::from(present)),
    )
    .unwrap();

    vec![
        (kind(4), Arc::new(ids)),
        (kind(0), Arc::new(booleans)),
        (kind(1), Arc::new(bytes)),
        (kind(3), Arc::new(ints)),
        (kind(5), Arc::new(floats)),
        (kind(6), Arc::new(doubles)),
        (kind(7), Arc::new(distinct)),
        (kind(7), repeated),
        (kind(15), Arc::new(dates)),
        (kind(14), Arc::new(decimals)),
        (kind(9), Arc::new(times)),
        (node(10, vec![kind(3)]), Arc::new(list)),
        (node(11, vec![kind(3), kind(3)]), Arc::new(map)),
        (node(12, vec![kind(3), kind(7)]), Arc::new(structs)),
    ]
}

/// Ghi một file bằng `OrcWriteExec`.
fn write(
    nodes: &[plan::OrcWriteType],
    arrays: &[ArrayRef],
    compression: u32,
    stride: u32,
) -> Vec<u8> {
    let settings = plan::OrcWrite {
        data_columns: (0..arrays.len() as u32).collect(),
        compression,
        compression_block_size: 4096,
        stripe_size: 64 << 20,
        row_index_stride: stride,
        schema: Some(node(12, nodes.to_vec())),
        jvm_time_zone: "UTC".to_string(),
        ..Default::default()
    };
    let fields: Vec<Field> = arrays
        .iter()
        .map(|array| Field::new("a", array.data_type().clone(), true))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), arrays.to_vec()).unwrap();
    let batches = RecordBatchIterator::new(vec![Ok(batch)], Arc::clone(&schema));
    let input = Arc::new(InputExec::new(0, Box::new(batches), schema).unwrap());
    let output = Arc::new(Schema::new(vec![
        Field::new("file", DataType::Int32, true),
        Field::new("data", DataType::Binary, true),
        Field::new("rows", DataType::Int64, true),
        Field::new("status", DataType::Int32, true),
    ]));
    let writer = OrcWriteExec::new(input, &settings, output).unwrap();
    let stream = writer.execute(0, Arc::new(TaskContext::default())).unwrap();
    let mut file = Vec::new();
    let mut rows = 0;
    for item in stream.collect::<Vec<_>>().now_or_never().unwrap() {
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

fn projections(arrays: &[ArrayRef]) -> Vec<Projection> {
    let mut next = 1;
    arrays
        .iter()
        .map(|array| projection(array.data_type(), &mut next))
        .collect()
}

#[test]
fn bo_row_group_va_nhay_dung_vi_tri() {
    let (nodes, arrays): (Vec<_>, Vec<_>) = columns().into_iter().unzip();
    let id = |op, values: &[i64]| {
        let values = values.iter().map(|&v| Value::Integral(v)).collect();
        condition(1, OrcKind::Long, op, values)
    };
    let text = |column, value: &str| {
        let values = vec![Value::Bytes(value.as_bytes().to_vec())];
        condition(column, OrcKind::String, Op::Equal, values)
    };
    let real = vec![Value::Double(8999.5)];
    let day = vec![Value::Integral(0)];
    let cases: Vec<(Vec<Condition>, Vec<usize>)> = vec![
        (vec![id(Op::Equal, &[5500])], vec![5]),
        (vec![id(Op::In, &[1500, 7500])], vec![1, 7]),
        (
            vec![
                id(Op::GreaterThanOrEqual, &[1000]),
                id(Op::LessThan, &[3000]),
            ],
            vec![1, 2],
        ),
        (vec![id(Op::Equal, &[-1])], vec![]),
        (vec![text(7, "s009999")], vec![9]),
        (vec![text(8, "d3")], (0..ROWS / STRIDE).collect()),
        (
            vec![condition(6, OrcKind::Double, Op::GreaterThan, real)],
            vec![9],
        ),
        (vec![condition(9, OrcKind::Date, Op::Equal, day)], vec![5]),
    ];
    let projections = projections(&arrays);
    for compression in [0, 1, 2, 4, 5] {
        let data = write(&nodes, &arrays, compression, STRIDE as u32);
        for (conditions, groups) in &cases {
            let (actual, skipped) = read_matching(&data, &projections, conditions);
            let context = format!("nén {compression}, {conditions:?}");
            assert_eq!(skipped, ROWS / STRIDE - groups.len(), "{context}");
            for (index, (actual, input)) in actual.iter().zip(&arrays).enumerate() {
                let parts: Vec<ArrayRef> = groups
                    .iter()
                    .map(|&group| input.slice(group * STRIDE, STRIDE))
                    .collect();
                let expected = combine(input.data_type(), &parts);
                assert!(
                    actual.as_ref() == expected.as_ref(),
                    "cột {index}, {context}"
                );
            }
        }
    }
    // Không có chỉ mục dòng thì đọc cả stripe
    let data = write(&nodes, &arrays, 1, 0);
    let (actual, skipped) = read_matching(&data, &projections, &cases[0].0);
    assert_eq!((actual[0].len(), skipped), (ROWS, 0));
}
