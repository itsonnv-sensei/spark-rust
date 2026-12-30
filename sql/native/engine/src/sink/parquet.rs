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

//! Mã hoá batch thành byte Parquet, JVM ghi byte vào luồng Hadoop.
//! Đầu ra: file INT, data BINARY, rows LONG, status INT, rồi các cột partition.

use std::collections::VecDeque;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use ::parquet::basic::{
    Compression, Encoding, GzipLevel, LogicalType, PageType, Repetition, TimeUnit,
    Type as PhysicalType, ZstdLevel,
};
use ::parquet::bloom_filter::Sbbf;
use ::parquet::column::writer::{get_column_writer, get_typed_column_writer_mut, ColumnWriter};
use ::parquet::data_type::{self as physical, ByteArray, FixedLenByteArray, Int96};
use ::parquet::file::metadata::{ColumnChunkMetaData, KeyValue};
use ::parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use ::parquet::file::writer::{
    SerializedFileWriter, SerializedPageWriter, SerializedRowGroupWriter, TrackedWrite,
};
use ::parquet::schema::types::{SchemaDescriptor, Type as SchemaType};
use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BinaryArray, Int32Array, Int64Array, RecordBatch,
};
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, SchemaRef, TimeUnit as ArrowTimeUnit, TimestampMicrosecondType,
};
use bytes::Bytes;
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};

use super::levels::{Node, Piece};
use super::options;
use super::partition;
use crate::error::{EngineError, Result};
use crate::exec::{plan_properties, Cancellation};
use crate::memory::{Reservation, TaskMemory};
use crate::proto;

/// Cỡ tối đa của một khúc byte trả về JVM.
const CHUNK: usize = 4 << 20;
/// Bước xin bộ nhớ.
const STEP: usize = 1 << 20;

/// Định dạng Parquet cho tối đa 32767 row group, từ mức này thì gom row group lớn hơn.
const CROWDED_GROUPS: usize = 1 << 14;
const CROWDED_BYTES: usize = 8 << 20;

/// Khúc dữ liệu chưa phải cuối file.
const STATUS_CHUNK: i32 = 0;
/// Khúc cuối của file, cột rows là số dòng của file.
const STATUS_LAST: i32 = 1;
/// Ngày giờ cổ cần rebase, JVM ném lỗi của Spark.
const STATUS_REBASE: i32 = 2;
const STATUS_REBASE_INT96: i32 = 3;
/// Null ở trường không cho null, cột data là đường dẫn trường.
pub(super) const STATUS_NOT_NULL: i32 = 4;
/// Bắt đầu một partition mới, giá trị nằm ở các cột sau status.
const STATUS_PARTITION: i32 = 5;

const JULIAN_DAY_OF_EPOCH: i64 = 2_440_588;
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Cách ghi một cột lá. min là mốc dưới đó phải báo lỗi rebase.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Encode {
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    Float,
    Double,
    Binary { utf8: bool },
    Date { min: Option<i32> },
    TimestampInt96 { min: Option<i64> },
    TimestampMicros { min: Option<i64> },
    TimestampMillis { min: Option<i64> },
    TimestampNtz,
    TimeMicros,
    TimeNanos,
    Decimal32 { precision: u8, scale: i8 },
    Decimal64 { precision: u8, scale: i8 },
    DecimalFixed { precision: u8, scale: i8 },
}

#[derive(Debug)]
struct Spec {
    columns: Vec<Node>,
    /// Vị trí trong đầu vào của từng cột cần ghi.
    inputs: Vec<usize>,
    /// Vị trí trong đầu vào của các cột partition.
    partitions: Vec<usize>,
    parquet_schema: Arc<SchemaType>,
    properties: Arc<WriterProperties>,
    /// Cho khúc cột có NaN.
    without_statistics: Arc<WriterProperties>,
    /// Số byte bloom filter của từng cột lá, None là không ghi.
    blooms: Vec<Option<usize>>,
    /// Tổng byte bloom filter của một row group.
    bloom_bytes: usize,
    block_size: usize,
    block_rows: usize,
    /// 0 là không giới hạn.
    max_records: u64,
    schema: SchemaRef,
}

/// Số byte ít nhất chứa được decimal, như Decimal.minBytesForPrecision.
fn decimal_bytes(precision: u8) -> usize {
    let limit = 10_i128.pow(u32::from(precision.min(38)));
    (1..16_usize)
        .find(|bytes| (1_i128 << (8 * bytes - 1)) >= limit)
        .unwrap_or(16)
}

/// Ba từ INT96 theo DateTimeUtils.toJulianDay: nano trong ngày rồi ngày Julian.
fn julian(micros: i64) -> [u32; 3] {
    // Spark cộng kiểu Java nên tràn thì quay vòng
    let julian = micros.wrapping_add(JULIAN_DAY_OF_EPOCH * MICROS_PER_DAY);
    let day = (julian / MICROS_PER_DAY) as i32;
    let nanos = ((julian % MICROS_PER_DAY) * 1000) as u64;
    [nanos as u32, (nanos >> 32) as u32, day as u32]
}

impl Encode {
    pub(super) fn new(
        data_type: &DataType,
        utf8: bool,
        write: &proto::ParquetWrite,
    ) -> Result<Self> {
        Ok(match data_type {
            DataType::Boolean => Encode::Bool,
            DataType::Int8 => Encode::Int8,
            DataType::Int16 => Encode::Int16,
            DataType::Int32 => Encode::Int32,
            DataType::Int64 => Encode::Int64,
            DataType::Float32 => Encode::Float,
            DataType::Float64 => Encode::Double,
            DataType::Binary => Encode::Binary { utf8 },
            DataType::Date32 => Encode::Date {
                min: write.min_date,
            },
            DataType::Timestamp(ArrowTimeUnit::Microsecond, None) => Encode::TimestampNtz,
            DataType::Timestamp(ArrowTimeUnit::Microsecond, Some(_)) => {
                match write.timestamp_type() {
                    proto::ParquetTimestampType::Int96 => Encode::TimestampInt96 {
                        min: write.min_int96,
                    },
                    proto::ParquetTimestampType::Micros => Encode::TimestampMicros {
                        min: write.min_timestamp,
                    },
                    proto::ParquetTimestampType::Millis => Encode::TimestampMillis {
                        min: write.min_timestamp,
                    },
                }
            }
            &DataType::Decimal128(precision, scale)
                if (1..=38).contains(&precision)
                    && scale >= 0
                    && scale.unsigned_abs() <= precision =>
            {
                if !write.legacy_decimal && precision <= 9 {
                    Encode::Decimal32 { precision, scale }
                } else if !write.legacy_decimal && precision <= 18 {
                    Encode::Decimal64 { precision, scale }
                } else {
                    Encode::DecimalFixed { precision, scale }
                }
            }
            other => {
                return Err(EngineError::internal(format!(
                    "ParquetWrite chưa ghi được kiểu {other}"
                )))
            }
        })
    }

    /// TIME quá 6 chữ số lẻ thì ghi nano giây, theo TimeTypeParquetOps.
    pub(super) fn time(precision: u32) -> Self {
        if precision > 6 {
            Encode::TimeNanos
        } else {
            Encode::TimeMicros
        }
    }

    /// Phần tử schema, theo SparkToParquetSchemaConverter.
    pub(super) fn parquet_type(&self, name: &str, repetition: Repetition) -> Result<SchemaType> {
        use PhysicalType as P;
        let integer = |bit_width| {
            Some(LogicalType::Integer {
                bit_width,
                is_signed: true,
            })
        };
        let timestamp = |utc, unit| {
            Some(LogicalType::Timestamp {
                is_adjusted_to_u_t_c: utc,
                unit,
            })
        };
        let time = |unit| {
            Some(LogicalType::Time {
                is_adjusted_to_u_t_c: false,
                unit,
            })
        };
        let (physical, logical) = match *self {
            Encode::Bool => (P::BOOLEAN, None),
            Encode::Int8 => (P::INT32, integer(8)),
            Encode::Int16 => (P::INT32, integer(16)),
            Encode::Int32 => (P::INT32, None),
            Encode::Int64 => (P::INT64, None),
            Encode::Float => (P::FLOAT, None),
            Encode::Double => (P::DOUBLE, None),
            Encode::Binary { utf8 } => (P::BYTE_ARRAY, utf8.then_some(LogicalType::String)),
            Encode::Date { .. } => (P::INT32, Some(LogicalType::Date)),
            Encode::TimestampInt96 { .. } => (P::INT96, None),
            Encode::TimestampMicros { .. } => (P::INT64, timestamp(true, TimeUnit::MICROS)),
            Encode::TimestampMillis { .. } => (P::INT64, timestamp(true, TimeUnit::MILLIS)),
            Encode::TimestampNtz => (P::INT64, timestamp(false, TimeUnit::MICROS)),
            Encode::TimeMicros => (P::INT64, time(TimeUnit::MICROS)),
            Encode::TimeNanos => (P::INT64, time(TimeUnit::NANOS)),
            Encode::Decimal32 { precision, scale }
            | Encode::Decimal64 { precision, scale }
            | Encode::DecimalFixed { precision, scale } => {
                let physical = match self {
                    Encode::Decimal32 { .. } => P::INT32,
                    Encode::Decimal64 { .. } => P::INT64,
                    _ => P::FIXED_LEN_BYTE_ARRAY,
                };
                let logical = LogicalType::Decimal {
                    scale: i32::from(scale),
                    precision: i32::from(precision),
                };
                (physical, Some(logical))
            }
        };
        let mut builder = SchemaType::primitive_type_builder(name, physical)
            .with_repetition(repetition)
            .with_logical_type(logical);
        match *self {
            Encode::Decimal32 { precision, scale } | Encode::Decimal64 { precision, scale } => {
                builder = builder
                    .with_precision(i32::from(precision))
                    .with_scale(i32::from(scale));
            }
            Encode::DecimalFixed { precision, scale } => {
                builder = builder
                    .with_length(decimal_bytes(precision) as i32)
                    .with_precision(i32::from(precision))
                    .with_scale(i32::from(scale));
            }
            _ => {}
        }
        builder.build().map_err(EngineError::internal)
    }

    pub(super) fn checks_rebase(&self) -> bool {
        matches!(
            self,
            Encode::Date { min: Some(_) }
                | Encode::TimestampInt96 { min: Some(_) }
                | Encode::TimestampMicros { min: Some(_) }
                | Encode::TimestampMillis { min: Some(_) }
        )
    }

    /// Mã lỗi khi giá trị khác null ở row cổ hơn mốc rebase.
    pub(super) fn rebase_error(&self, array: &ArrayRef, row: usize) -> Option<i32> {
        let micros = || array.as_primitive::<TimestampMicrosecondType>().value(row);
        match *self {
            Encode::Date { min: Some(min) } => {
                (array.as_primitive::<Date32Type>().value(row) < min).then_some(STATUS_REBASE)
            }
            Encode::TimestampInt96 { min: Some(min) } => {
                (micros() < min).then_some(STATUS_REBASE_INT96)
            }
            Encode::TimestampMicros { min: Some(min) }
            | Encode::TimestampMillis { min: Some(min) } => {
                (micros() < min).then_some(STATUS_REBASE)
            }
            _ => None,
        }
    }

    /// parquet-rs bỏ NaN khỏi min max, còn Spark coi NaN là lớn nhất nên lọc sẽ mất dòng.
    fn has_nan(&self, array: &ArrayRef) -> bool {
        match self {
            Encode::Float => {
                let mut values = array.as_primitive::<Float32Type>().iter().flatten();
                values.any(f32::is_nan)
            }
            Encode::Double => {
                let mut values = array.as_primitive::<Float64Type>().iter().flatten();
                values.any(f64::is_nan)
            }
            _ => false,
        }
    }

    /// Số byte parquet-java tính cho dữ liệu chưa mã hoá, 0 là kiểu không dùng từ điển ở bản v1.
    fn plain_bytes(&self, array: &ArrayRef) -> usize {
        let count = array.len() - array.null_count();
        match self {
            Encode::Bool | Encode::DecimalFixed { .. } => 0,
            Encode::Int8 | Encode::Int16 | Encode::Int32 | Encode::Float => count * 4,
            Encode::Date { .. } | Encode::Decimal32 { .. } => count * 4,
            Encode::Int64 | Encode::Double | Encode::Decimal64 { .. } => count * 8,
            Encode::TimestampMicros { .. } | Encode::TimestampMillis { .. } => count * 8,
            Encode::TimestampNtz | Encode::TimeMicros | Encode::TimeNanos => count * 8,
            // Giá trị dạng byte được cộng thêm 4 byte độ dài, kể cả INT96
            Encode::TimestampInt96 { .. } => count * 16,
            Encode::Binary { .. } => {
                let offsets = array.as_binary::<i32>().value_offsets();
                let bytes = offsets[offsets.len() - 1] - offsets[0];
                bytes as usize + count * 4
            }
        }
    }

    /// Ghi một phần vào column chunk đang mở, giá trị null trong mảng được bỏ qua.
    fn write(&self, writer: &mut ColumnWriter<'_>, piece: &Piece) -> Result<()> {
        let array = &piece.values;
        let levels = (piece.def.as_deref(), piece.rep.as_deref());

        // Lấy các giá trị khác null rồi đổi sang kiểu vật lý
        macro_rules! primitive {
            ($arrow:ty, $parquet:ty, $map:expr) => {{
                let values: Vec<_> = array
                    .as_primitive::<$arrow>()
                    .iter()
                    .flatten()
                    .map($map)
                    .collect();
                put::<$parquet>(writer, &values, levels)
            }};
        }

        match *self {
            Encode::Bool => {
                let values: Vec<bool> = array.as_boolean().iter().flatten().collect();
                put::<physical::BoolType>(writer, &values, levels)
            }
            Encode::Int8 => primitive!(Int8Type, physical::Int32Type, i32::from),
            Encode::Int16 => primitive!(Int16Type, physical::Int32Type, i32::from),
            Encode::Int32 => primitive!(Int32Type, physical::Int32Type, |v| v),
            Encode::Int64 | Encode::TimeNanos => {
                primitive!(Int64Type, physical::Int64Type, |v| v)
            }
            // DateTimeUtils.nanosToMicros
            Encode::TimeMicros => {
                primitive!(Int64Type, physical::Int64Type, |v: i64| v.div_euclid(1000))
            }
            Encode::Float => primitive!(Float32Type, physical::FloatType, |v| v),
            Encode::Double => primitive!(Float64Type, physical::DoubleType, |v| v),
            Encode::Date { .. } => primitive!(Date32Type, physical::Int32Type, |v| v),
            Encode::TimestampMicros { .. } | Encode::TimestampNtz => {
                primitive!(TimestampMicrosecondType, physical::Int64Type, |v| v)
            }
            // Math.floorDiv của Spark
            Encode::TimestampMillis { .. } => {
                primitive!(TimestampMicrosecondType, physical::Int64Type, |v: i64| v
                    .div_euclid(1000))
            }
            Encode::TimestampInt96 { .. } => {
                primitive!(TimestampMicrosecondType, physical::Int96Type, |v| {
                    let [low, high, day] = julian(v);
                    let mut value = Int96::new();
                    value.set_data(low, high, day);
                    value
                })
            }
            // Precision tối đa 9 và 18 nên giá trị hợp lệ luôn vừa kiểu đích
            Encode::Decimal32 { .. } => {
                primitive!(Decimal128Type, physical::Int32Type, |v| v as i32)
            }
            Encode::Decimal64 { .. } => {
                primitive!(Decimal128Type, physical::Int64Type, |v| v as i64)
            }
            Encode::DecimalFixed { precision, .. } => {
                let skip = 16 - decimal_bytes(precision);
                primitive!(
                    Decimal128Type,
                    physical::FixedLenByteArrayType,
                    |v: i128| { FixedLenByteArray::from(v.to_be_bytes()[skip..].to_vec()) }
                )
            }
            Encode::Binary { .. } => {
                let binary = array.as_binary::<i32>();
                let offsets = binary.value_offsets();
                let start = offsets[0] as usize;
                let end = offsets[binary.len()] as usize;
                // Chép một lần, mỗi giá trị chỉ là lát cắt
                let data = Bytes::copy_from_slice(&binary.value_data()[start..end]);
                let values: Vec<ByteArray> = (0..binary.len())
                    .filter(|&row| binary.is_valid(row))
                    .map(|row| {
                        let from = offsets[row] as usize - start;
                        let to = offsets[row + 1] as usize - start;
                        ByteArray::from(data.slice(from..to))
                    })
                    .collect();
                put::<physical::ByteArrayType>(writer, &values, levels)
            }
        }
    }

    /// Chèn mọi giá trị khác null theo đúng byte PLAIN đã ghi, như parquet-java.
    fn insert(&self, filter: &mut Sbbf, array: &ArrayRef) {
        macro_rules! plain {
            ($arrow:ty, $map:expr) => {
                array
                    .as_primitive::<$arrow>()
                    .iter()
                    .flatten()
                    .map($map)
                    .for_each(|bytes| filter.insert(bytes.as_slice()))
            };
        }

        match *self {
            // parquet-java không băm BOOLEAN
            Encode::Bool => {}
            Encode::Int8 => plain!(Int8Type, |v| i32::from(v).to_le_bytes()),
            Encode::Int16 => plain!(Int16Type, |v| i32::from(v).to_le_bytes()),
            Encode::Int32 => plain!(Int32Type, i32::to_le_bytes),
            Encode::Int64 | Encode::TimeNanos => plain!(Int64Type, i64::to_le_bytes),
            Encode::TimeMicros => {
                plain!(Int64Type, |v: i64| v.div_euclid(1000).to_le_bytes())
            }
            Encode::Float => plain!(Float32Type, f32::to_le_bytes),
            Encode::Double => plain!(Float64Type, f64::to_le_bytes),
            Encode::Date { .. } => plain!(Date32Type, i32::to_le_bytes),
            Encode::TimestampMicros { .. } | Encode::TimestampNtz => {
                plain!(TimestampMicrosecondType, i64::to_le_bytes)
            }
            Encode::TimestampMillis { .. } => {
                plain!(TimestampMicrosecondType, |v: i64| v
                    .div_euclid(1000)
                    .to_le_bytes())
            }
            Encode::TimestampInt96 { .. } => {
                plain!(TimestampMicrosecondType, |v| julian(v)
                    .map(u32::to_le_bytes)
                    .concat())
            }
            Encode::Decimal32 { .. } => {
                plain!(Decimal128Type, |v| (v as i32).to_le_bytes())
            }
            Encode::Decimal64 { .. } => {
                plain!(Decimal128Type, |v| (v as i64).to_le_bytes())
            }
            Encode::DecimalFixed { precision, .. } => {
                let skip = 16 - decimal_bytes(precision);
                let values = array.as_primitive::<Decimal128Type>().iter().flatten();
                values.for_each(|v| filter.insert(&v.to_be_bytes()[skip..]));
            }
            Encode::Binary { .. } => {
                let values = array.as_binary::<i32>().iter().flatten();
                values.for_each(|v| filter.insert(v));
            }
        }
    }
}

/// levels là cặp definition và repetition.
fn put<T: physical::DataType>(
    writer: &mut ColumnWriter<'_>,
    values: &[T::T],
    levels: (Option<&[i16]>, Option<&[i16]>),
) -> Result<()> {
    get_typed_column_writer_mut::<T>(writer)
        .write_batch(values, levels.0, levels.1)
        .map_err(EngineError::internal)?;
    Ok(())
}

/// Cả khúc còn mã hoá từ điển và gọn hơn ghi thẳng, khi đó parquet-java không ghi bloom filter.
fn keeps_dictionary(chunk: &ColumnChunkMetaData, plain: usize) -> bool {
    let encoded = chunk.page_encoding_stats().is_some_and(|pages| {
        pages.iter().all(|page| {
            page.page_type == PageType::DICTIONARY_PAGE
                || matches!(
                    page.encoding,
                    Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY
                )
        })
    });
    encoded && usize::try_from(chunk.uncompressed_size()).is_ok_and(|size| size < plain)
}

/// Mã hoá trọn một khúc cột lá rồi nối vào row group.
fn write_chunk(
    group: &mut SerializedRowGroupWriter<'_, Vec<u8>>,
    spec: &Spec,
    leaf: usize,
    encode: Encode,
    pieces: &[&Piece],
) -> Result<()> {
    let nan = pieces.iter().any(|piece| encode.has_nan(&piece.values));
    // Java chuẩn hoá NaN trước khi băm nên khúc có NaN không kèm bloom filter
    let bloom = spec.blooms.get(leaf).copied().flatten().filter(|_| !nan);
    if nan || bloom.is_some() {
        let descriptor = SchemaDescriptor::new(Arc::clone(&spec.parquet_schema)).column(leaf);
        let mut sink = TrackedWrite::new(Vec::new());
        let page_writer = Box::new(SerializedPageWriter::new(&mut sink));
        let properties = if nan {
            Arc::clone(&spec.without_statistics)
        } else {
            Arc::clone(&spec.properties)
        };
        let mut writer = get_column_writer(descriptor, properties, page_writer);
        for piece in pieces {
            encode.write(&mut writer, piece)?;
        }
        let mut closed = writer.close().map_err(EngineError::internal)?;
        let data = Bytes::from(sink.into_inner().map_err(EngineError::internal)?);
        // Crate tự thu nhỏ bộ lọc nên tự dựng để giữ đúng cỡ của parquet-java
        let plain = pieces
            .iter()
            .map(|piece| encode.plain_bytes(&piece.values))
            .sum();
        let bloom = bloom.filter(|_| !keeps_dictionary(&closed.metadata, plain));
        closed.bloom_filter = bloom.map(|bytes| {
            let mut filter = Sbbf::new_with_num_of_bytes(bytes);
            for piece in pieces {
                encode.insert(&mut filter, &piece.values);
            }
            filter
        });
        return group
            .append_column(&data, closed)
            .map_err(EngineError::internal);
    }
    let mut writer = group
        .next_column()
        .map_err(EngineError::internal)?
        .ok_or_else(|| EngineError::internal("thiếu cột trong row group"))?;
    for piece in pieces {
        encode.write(writer.untyped(), piece)?;
    }
    writer.close().map_err(EngineError::internal)
}

/// Ước lượng số byte dữ liệu của một mảng đã cắt lát.
fn array_bytes(array: &dyn Array) -> usize {
    let rows = array.len();
    let offsets_bytes = rows.saturating_mul(4);
    // Phần tử con chỉ tính đoạn mà lát này trỏ tới
    let range = |offsets: &[i32]| {
        let start = offsets[0] as usize;
        (start, offsets[rows] as usize - start)
    };
    let values = match array.data_type() {
        DataType::Binary => {
            let (_, length) = range(array.as_binary::<i32>().value_offsets());
            length.saturating_add(offsets_bytes)
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let (start, length) = range(list.value_offsets());
            array_bytes(list.values().slice(start, length).as_ref()).saturating_add(offsets_bytes)
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let (start, length) = range(map.value_offsets());
            array_bytes(&map.entries().slice(start, length)).saturating_add(offsets_bytes)
        }
        DataType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .map(|column| array_bytes(column.as_ref()))
            .fold(0, usize::saturating_add),
        DataType::Boolean => rows / 8 + 1,
        other => rows.saturating_mul(other.primitive_width().unwrap_or(16)),
    };
    values.saturating_add(rows / 8 + 1)
}

/// Ước lượng số byte các cột cần ghi của một lát batch.
fn slice_bytes(batch: &RecordBatch, inputs: &[usize]) -> usize {
    inputs
        .iter()
        .map(|&input| array_bytes(batch.column(input).as_ref()))
        .fold(0, usize::saturating_add)
}

fn properties(
    write: &proto::ParquetWrite,
    schema: &SchemaDescriptor,
    statistics: EnabledStatistics,
) -> Result<WriterProperties> {
    let level = write.compression_level;
    let compression = match write.compression() {
        proto::ParquetCompression::Uncompressed => Compression::UNCOMPRESSED,
        proto::ParquetCompression::Snappy => Compression::SNAPPY,
        proto::ParquetCompression::Gzip => Compression::GZIP(
            GzipLevel::try_new(u32::try_from(level).map_err(EngineError::internal)?)
                .map_err(EngineError::internal)?,
        ),
        proto::ParquetCompression::Zstd => {
            Compression::ZSTD(ZstdLevel::try_new(level).map_err(EngineError::internal)?)
        }
    };
    let positive = |value: u64| usize::try_from(value).unwrap_or(usize::MAX).max(1);
    // 0 là không cắt ngắn
    let truncate = |value: u32| (value > 0).then_some(value as usize);
    let metadata = write
        .metadata
        .iter()
        .map(|entry| KeyValue::new(entry.key.clone(), entry.value.clone()))
        .collect();
    let paged = matches!(statistics, EnabledStatistics::Page);
    let mut builder = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(compression)
        .set_dictionary_enabled(write.dictionary)
        .set_dictionary_page_size_limit(positive(write.dictionary_page_size))
        .set_data_page_size_limit(positive(write.page_size))
        .set_data_page_row_count_limit(positive(write.page_rows))
        .set_statistics_enabled(statistics)
        .set_statistics_truncate_length(truncate(write.statistics_truncate))
        .set_column_index_truncate_length(truncate(write.column_index_truncate))
        .set_key_value_metadata(Some(metadata));
    for column in schema.columns() {
        // Nhiều bộ đọc cũ hiểu sai thứ tự của INT96
        if column.physical_type() == PhysicalType::INT96 {
            builder = builder
                .set_column_statistics_enabled(column.path().clone(), EnabledStatistics::None);
        } else if paged && column.max_rep_level() > 0 {
            // Chỉ mục trang của cột lặp dễ đánh dấu nhầm trang toàn null
            builder = builder
                .set_column_statistics_enabled(column.path().clone(), EnabledStatistics::Chunk);
        }
    }
    Ok(options::dictionary(write, schema, builder).build())
}

/// Toán tử ghi nội dung file Parquet của một task.
#[derive(Debug)]
pub struct ParquetWriteExec {
    input: Arc<dyn ExecutionPlan>,
    spec: Arc<Spec>,
    write: proto::ParquetWrite,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl ParquetWriteExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        write: &proto::ParquetWrite,
        schema: SchemaRef,
    ) -> Result<Self> {
        let input_schema = input.schema();
        let width = input_schema.fields().len();
        let position = |&index: &u32| {
            usize::try_from(index)
                .ok()
                .filter(|&index| index < width)
                .ok_or_else(|| EngineError::internal("ParquetWrite trỏ ra ngoài đầu vào"))
        };
        // Không khai data_columns thì ghi mọi cột đầu vào
        let inputs = if write.data_columns.is_empty() {
            (0..width).collect()
        } else {
            write
                .data_columns
                .iter()
                .map(position)
                .collect::<Result<Vec<_>>>()?
        };
        if write.columns.is_empty() || write.columns.len() != inputs.len() {
            return Err(EngineError::internal(
                "ParquetWrite cần số cột khớp với toán tử con",
            ));
        }
        let partitions = write
            .partition_columns
            .iter()
            .map(position)
            .collect::<Result<Vec<_>>>()?;

        let types: Vec<_> = schema.fields().iter().map(|f| f.data_type()).collect();
        let fixed = [
            &DataType::Int32,
            &DataType::Binary,
            &DataType::Int64,
            &DataType::Int32,
        ];
        let keys = partitions
            .iter()
            .map(|&index| input_schema.field(index).data_type());
        if !types
            .iter()
            .copied()
            .eq(fixed.into_iter().chain(keys.clone()))
        {
            return Err(EngineError::internal(
                "đầu ra của ParquetWrite phải là INT, BINARY, LONG, INT và các cột partition",
            ));
        }
        if !keys.clone().all(partition::supported) {
            return Err(EngineError::internal(
                "ParquetWrite chưa chia partition theo kiểu này",
            ));
        }

        let columns = write
            .columns
            .iter()
            .zip(&inputs)
            .map(|(column, &index)| Node::new(column, input_schema.field(index).data_type(), write))
            .collect::<Result<Vec<_>>>()?;
        let fields = columns
            .iter()
            .map(|node| {
                node.parquet_type(&node.name, node.repetition(), write.legacy_decimal)
                    .map(Arc::new)
            })
            .collect::<Result<Vec<_>>>()?;
        let fields = options::with_field_ids(fields, write)?;
        let parquet_schema = Arc::new(
            SchemaType::group_type_builder("spark_schema")
                .with_fields(fields)
                .build()
                .map_err(EngineError::internal)?,
        );
        let descriptor = SchemaDescriptor::new(Arc::clone(&parquet_schema));
        let size = |value: u64| usize::try_from(value).unwrap_or(usize::MAX).max(1);
        let blooms = options::bloom_sizes(write, &descriptor);
        let bloom_bytes = blooms
            .iter()
            .flatten()
            .fold(0, |total: usize, &bytes| total.saturating_add(bytes));
        let spec = Spec {
            properties: Arc::new(properties(write, &descriptor, EnabledStatistics::Page)?),
            without_statistics: Arc::new(properties(write, &descriptor, EnabledStatistics::None)?),
            blooms,
            bloom_bytes,
            columns,
            inputs,
            partitions,
            parquet_schema,
            block_size: size(write.block_size),
            block_rows: size(write.block_rows),
            max_records: write.max_records_per_file,
            schema: Arc::clone(&schema),
        };
        Ok(Self {
            input,
            spec: Arc::new(spec),
            write: write.clone(),
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

/// Một dòng đầu ra đang chờ trả.
struct Chunk {
    file: i32,
    data: Bytes,
    rows: i64,
    status: i32,
    /// Giá trị partition, chỉ có ở dòng STATUS_PARTITION.
    keys: Option<Vec<ArrayRef>>,
}

/// File đang ghi vào bộ đệm.
struct OpenFile {
    writer: SerializedFileWriter<Vec<u8>>,
    /// Số dòng đã nằm trong các row group đã đóng.
    rows: u64,
    groups: usize,
}

/// Lúc nào thì đóng row group đang gom.
struct Limits {
    rows: usize,
    bytes: usize,
    /// Thiếu bộ nhớ cũng phải gom đủ số byte này.
    least: usize,
}

struct WriteStream {
    spec: Arc<Spec>,
    /// Thành None khi đã đọc hết hoặc đã có lỗi.
    input: Option<SendableRecordBatchStream>,
    /// Phần chưa gom của batch đang xử lý.
    current: Option<RecordBatch>,
    /// Các lát của row group đang gom.
    buffer: Vec<RecordBatch>,
    buffer_rows: usize,
    buffer_bytes: usize,
    /// Giá trị partition của các dòng đang ghi.
    key: Option<Vec<ArrayRef>>,
    file: Option<OpenFile>,
    /// Số file đã mở.
    files: i32,
    output: VecDeque<Chunk>,
    queued_bytes: usize,
    reservation: Reservation,
    cancellation: Option<Arc<Cancellation>>,
    metrics: BaselineMetrics,
}

impl WriteStream {
    fn cancelled(&self) -> Result<()> {
        match &self.cancellation {
            Some(cancellation) if (cancellation.0)() => Err(EngineError::Cancelled),
            _ => Ok(()),
        }
    }

    /// Bỏ mọi thứ đang giữ, file dở dang không được trả ra thêm.
    fn stop(&mut self) {
        self.input = None;
        self.current = None;
        self.buffer = Vec::new();
        self.buffer_rows = 0;
        self.buffer_bytes = 0;
        self.key = None;
        self.file = None;
        self.output.clear();
        self.queued_bytes = 0;
        self.reservation.free();
    }

    /// Kiểm tra cả batch trước khi gom. Có lỗi thì chỉ còn trả đúng dòng báo lỗi.
    fn accept(&mut self, batch: RecordBatch) {
        if batch.num_rows() == 0 {
            return;
        }
        // Dòng nhỏ nhất rồi đến cột nhỏ nhất, như Spark ghi từng dòng từng cột
        let violation = self
            .spec
            .columns
            .iter()
            .zip(&self.spec.inputs)
            .enumerate()
            .filter_map(|(index, (column, &input))| {
                column
                    .violation(batch.column(input))
                    .map(|(row, status, path)| (row, index, status, path))
            })
            .min_by_key(|&(row, index, ..)| (row, index));
        match violation {
            Some((_, index, status, path)) => {
                self.stop();
                let data = if status == STATUS_NOT_NULL {
                    Bytes::from(path)
                } else {
                    Bytes::new()
                };
                self.output.push_back(Chunk {
                    file: self.files,
                    data,
                    rows: index as i64,
                    status,
                    keys: None,
                });
            }
            None => self.current = Some(batch),
        }
    }

    /// Đóng file của partition cũ rồi báo giá trị partition mới cho JVM.
    fn switch(&mut self, batch: &RecordBatch) -> Result<()> {
        self.flush_row_group()?;
        self.finish_file()?;
        let key = partition::key(batch, &self.spec.partitions, 0)?;
        self.output.push_back(Chunk {
            file: self.files,
            data: Bytes::new(),
            rows: 0,
            status: STATUS_PARTITION,
            keys: Some(key.clone()),
        });
        self.key = Some(key);
        Ok(())
    }

    /// Gom thêm một lát, đủ ngưỡng thì mã hoá thành row group.
    fn step(&mut self, batch: RecordBatch) -> Result<()> {
        let rows = batch.num_rows();
        let written = self.file.as_ref().map_or(0, |file| file.rows);
        let in_file = written.saturating_add(self.buffer_rows as u64);
        let limits = self.limits();
        let mut room = limits.rows.saturating_sub(self.buffer_rows);
        if self.spec.max_records > 0 {
            let left = self.spec.max_records.saturating_sub(in_file);
            room = room.min(usize::try_from(left).unwrap_or(usize::MAX));
        }
        let per_row = (slice_bytes(&batch, &self.spec.inputs) / rows).max(1);
        let by_size = limits.bytes.saturating_sub(self.buffer_bytes) / per_row;
        let mut take = rows.min(room.max(1)).min(by_size.max(1));
        if !self.spec.partitions.is_empty() {
            let same = match &self.key {
                Some(key) => partition::prefix(&batch, &self.spec.partitions, key, take)?,
                None => 0,
            };
            if same == 0 {
                // Lần sau gom tiếp với bộ đếm của partition mới
                self.switch(&batch)?;
                self.current = Some(batch);
                return Ok(());
            }
            take = same;
        }
        let head = batch.slice(0, take);
        if take < rows {
            self.current = Some(batch.slice(take, rows - take));
        }
        self.buffer_bytes = self
            .buffer_bytes
            .saturating_add(slice_bytes(&head, &self.spec.inputs));
        self.buffer_rows += take;
        self.buffer.push(head);

        let file_full = self.spec.max_records > 0
            && written.saturating_add(self.buffer_rows as u64) >= self.spec.max_records;
        // Cần chỗ cho dữ liệu đang gom, bản mã hoá, bloom filter và phần chưa trả
        let needed = self
            .buffer_bytes
            .saturating_mul(2)
            .saturating_add(self.spec.bloom_bytes)
            .saturating_add(self.queued_bytes);
        let reserved = self.reserve(needed);
        if (!reserved && self.buffer_bytes >= limits.least)
            || file_full
            || self.buffer_bytes >= limits.bytes
            || self.buffer_rows >= limits.rows
        {
            self.flush_row_group()?;
            if file_full {
                self.finish_file()?;
            }
        }
        Ok(())
    }

    fn limits(&self) -> Limits {
        let spec = &self.spec;
        let groups = self.file.as_ref().map_or(0, |file| file.groups);
        if groups < CROWDED_GROUPS {
            Limits {
                rows: spec.block_rows,
                bytes: spec.block_size,
                least: 0,
            }
        } else {
            Limits {
                rows: usize::MAX,
                bytes: spec.block_size.max(CROWDED_BYTES),
                least: CROWDED_BYTES,
            }
        }
    }

    fn reserve(&mut self, bytes: usize) -> bool {
        let rounded = bytes.div_ceil(STEP).saturating_mul(STEP);
        rounded == self.reservation.size() || self.reservation.try_resize(rounded)
    }

    fn open(&mut self) -> Result<OpenFile> {
        let writer = SerializedFileWriter::new(
            Vec::new(),
            Arc::clone(&self.spec.parquet_schema),
            Arc::clone(&self.spec.properties),
        )
        .map_err(EngineError::internal)?;
        self.files = self
            .files
            .checked_add(1)
            .ok_or_else(|| EngineError::internal("quá nhiều file trong một task"))?;
        Ok(OpenFile {
            writer,
            rows: 0,
            groups: 0,
        })
    }

    fn flush_row_group(&mut self) -> Result<()> {
        if self.buffer_rows == 0 {
            return Ok(());
        }
        let mut file = match self.file.take() {
            Some(file) => file,
            None => self.open()?,
        };
        let spec = Arc::clone(&self.spec);
        let mut group = file
            .writer
            .next_row_group()
            .map_err(EngineError::internal)?;
        let mut leaf = 0;
        for (column, &input) in spec.columns.iter().zip(&spec.inputs) {
            self.cancelled()?;
            let pieces = self
                .buffer
                .iter()
                .map(|batch| column.shred(batch.column(input)))
                .collect::<Result<Vec<_>>>()?;
            for (offset, encode) in column.encodes().into_iter().enumerate() {
                let parts: Vec<&Piece> = pieces.iter().map(|piece| &piece[offset]).collect();
                write_chunk(&mut group, &spec, leaf, encode, &parts)?;
                leaf += 1;
            }
        }
        group.close().map_err(EngineError::internal)?;
        file.rows = file.rows.saturating_add(self.buffer_rows as u64);
        file.groups += 1;
        self.buffer.clear();
        self.buffer_rows = 0;
        self.buffer_bytes = 0;
        // Phải đẩy hết bộ đệm trong writer trước khi lấy byte ra
        file.writer.flush().map_err(EngineError::internal)?;
        let data = std::mem::take(file.writer.inner_mut());
        self.enqueue(data, STATUS_CHUNK, 0);
        self.file = Some(file);
        Ok(())
    }

    /// Ghi footer của file đang mở.
    fn finish_file(&mut self) -> Result<()> {
        let Some(mut file) = self.file.take() else {
            return Ok(());
        };
        file.writer.finish().map_err(EngineError::internal)?;
        let data = std::mem::take(file.writer.inner_mut());
        let rows = i64::try_from(file.rows).map_err(EngineError::internal)?;
        self.enqueue(data, STATUS_LAST, rows);
        Ok(())
    }

    /// Cắt data thành các khúc, chỉ khúc cuối mang status và rows đã cho.
    fn enqueue(&mut self, data: Vec<u8>, status: i32, rows: i64) {
        let mut data = Bytes::from(data);
        self.queued_bytes = self.queued_bytes.saturating_add(data.len());
        while data.len() > CHUNK {
            self.output.push_back(Chunk {
                file: self.files - 1,
                data: data.split_to(CHUNK),
                rows: 0,
                status: STATUS_CHUNK,
                keys: None,
            });
        }
        if !data.is_empty() || status == STATUS_LAST {
            self.output.push_back(Chunk {
                file: self.files - 1,
                data,
                rows,
                status,
                keys: None,
            });
        }
    }

    /// Hết đầu vào. Không chia partition mà không có dòng vẫn ra file chỉ có schema như Spark.
    fn finish(&mut self) -> Result<()> {
        self.flush_row_group()?;
        if self.files == 0 && self.spec.partitions.is_empty() {
            self.file = Some(self.open()?);
        }
        self.finish_file()
    }

    fn emit(&mut self, chunk: Chunk) -> Result<RecordBatch> {
        self.queued_bytes = self.queued_bytes.saturating_sub(chunk.data.len());
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![chunk.file])),
            Arc::new(BinaryArray::from_vec(vec![chunk.data.as_ref()])),
            Arc::new(Int64Array::from(vec![chunk.rows])),
            Arc::new(Int32Array::from(vec![chunk.status])),
        ];
        match chunk.keys {
            Some(keys) => columns.extend(keys),
            None => columns.extend(
                self.spec.schema.fields()[4..]
                    .iter()
                    .map(|field| new_null_array(field.data_type(), 1)),
            ),
        }
        Ok(RecordBatch::try_new(
            Arc::clone(&self.spec.schema),
            columns,
        )?)
    }
}

impl Stream for WriteStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let time = this.metrics.elapsed_compute().clone();
        loop {
            if let Some(chunk) = this.output.pop_front() {
                return match this.emit(chunk) {
                    Ok(batch) => Poll::Ready(Some(Ok(batch.record_output(&this.metrics)))),
                    Err(error) => {
                        this.stop();
                        Poll::Ready(Some(Err(error.into())))
                    }
                };
            }
            if this.input.is_none() && this.current.is_none() {
                this.reservation.free();
                return Poll::Ready(None);
            }
            if let Err(error) = this.cancelled() {
                this.stop();
                return Poll::Ready(Some(Err(error.into())));
            }
            let result = if let Some(batch) = this.current.take() {
                let timer = time.timer();
                let result = this.step(batch);
                timer.done();
                result
            } else if let Some(input) = this.input.as_mut() {
                match ready!(input.poll_next_unpin(cx)) {
                    Some(Ok(batch)) => {
                        let timer = time.timer();
                        this.accept(batch);
                        timer.done();
                        Ok(())
                    }
                    Some(Err(error)) => {
                        this.stop();
                        return Poll::Ready(Some(Err(error)));
                    }
                    None => {
                        this.input = None;
                        let timer = time.timer();
                        let result = this.finish();
                        timer.done();
                        result
                    }
                }
            } else {
                Ok(())
            };
            if let Err(error) = result {
                this.stop();
                return Poll::Ready(Some(Err(error.into())));
            }
        }
    }
}

impl RecordBatchStream for WriteStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.spec.schema)
    }
}

impl DisplayAs for ParquetWriteExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "ParquetWriteExec: columns={}, partitions={}",
            self.spec.columns.len(),
            self.spec.partitions.len()
        )
    }
}

impl ExecutionPlan for ParquetWriteExec {
    fn name(&self) -> &str {
        "ParquetWriteExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(input), true) => Ok(Arc::new(Self::new(input, &self.write, self.schema())?)),
            _ => Err(EngineError::internal("ParquetWriteExec cần đúng một toán tử con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let reservation = TaskMemory::of(&context).reservation();
        let cancellation = context.session_config().get_extension();
        let input = self.input.execute(partition, context)?;
        Ok(Box::pin(WriteStream {
            spec: Arc::clone(&self.spec),
            input: Some(input),
            current: None,
            buffer: Vec::new(),
            buffer_rows: 0,
            buffer_bytes: 0,
            key: None,
            file: None,
            files: 0,
            output: VecDeque::new(),
            queued_bytes: 0,
            reservation,
            cancellation,
            metrics: BaselineMetrics::new(&self.metrics, partition),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use ::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use ::parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
    use arrow::array::{Date32Array, Float64Array, ListArray, RecordBatchIterator};
    use arrow::datatypes::{Field, Schema};
    use futures::FutureExt;

    use super::*;
    use crate::exec::InputExec;

    fn output_schema(partitions: &[DataType]) -> SchemaRef {
        let mut fields = vec![
            Field::new("file", DataType::Int32, true),
            Field::new("data", DataType::Binary, true),
            Field::new("rows", DataType::Int64, true),
            Field::new("status", DataType::Int32, true),
        ];
        fields.extend(
            partitions
                .iter()
                .map(|data_type| Field::new("p", data_type.clone(), true)),
        );
        Arc::new(Schema::new(fields))
    }

    fn column(name: &str, nullable: bool) -> proto::ParquetWriteColumn {
        proto::ParquetWriteColumn {
            name: name.to_string(),
            nullable,
            ..Default::default()
        }
    }

    fn request(nullable: bool) -> proto::ParquetWrite {
        proto::ParquetWrite {
            columns: vec![column("a", nullable)],
            block_size: 1 << 20,
            block_rows: 1000,
            page_size: 1 << 20,
            page_rows: 1000,
            dictionary_page_size: 1 << 20,
            dictionary: true,
            ..Default::default()
        }
    }

    /// Chạy toán tử, trả các batch đầu ra một dòng.
    fn execute(
        write: &proto::ParquetWrite,
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        output: SchemaRef,
    ) -> Vec<RecordBatch> {
        let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), Arc::clone(&schema));
        let input = Arc::new(InputExec::new(0, Box::new(reader), schema).unwrap());
        let plan = ParquetWriteExec::new(input, write, output).unwrap();
        let stream = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
        let items: Vec<_> = stream.collect::<Vec<_>>().now_or_never().unwrap();
        items.into_iter().map(|item| item.unwrap()).collect()
    }

    fn row(batch: &RecordBatch) -> (i32, Vec<u8>, i64, i32) {
        (
            batch.column(0).as_primitive::<Int32Type>().value(0),
            batch.column(1).as_binary::<i32>().value(0).to_vec(),
            batch.column(2).as_primitive::<Int64Type>().value(0),
            batch.column(3).as_primitive::<Int32Type>().value(0),
        )
    }

    /// Chạy toán tử trên một cột, trả các dòng (file, data, rows, status).
    fn run(write: &proto::ParquetWrite, arrays: Vec<ArrayRef>) -> Vec<(i32, Vec<u8>, i64, i32)> {
        let data_type = arrays
            .first()
            .map_or(DataType::Int32, |a| a.data_type().clone());
        let schema = Arc::new(Schema::new(vec![Field::new("a", data_type, true)]));
        let batches = arrays
            .into_iter()
            .map(|a| RecordBatch::try_new(Arc::clone(&schema), vec![a]).unwrap())
            .collect();
        execute(write, schema, batches, output_schema(&[]))
            .iter()
            .map(row)
            .collect()
    }

    /// Ghép các khúc theo file rồi đọc lại bằng bộ đọc của parquet.
    fn read(chunks: &[(i32, Vec<u8>, i64, i32)]) -> Vec<Vec<Option<i32>>> {
        let mut files = Vec::new();
        let mut bytes = Vec::new();
        for (file, data, rows, status) in chunks {
            if *status == STATUS_PARTITION {
                continue;
            }
            assert_eq!(*file as usize, files.len());
            bytes.extend_from_slice(data);
            if *status == STATUS_LAST {
                let content = Bytes::from(std::mem::take(&mut bytes));
                let reader = ParquetRecordBatchReaderBuilder::try_new(content)
                    .unwrap()
                    .build()
                    .unwrap();
                let values: Vec<Option<i32>> = reader
                    .flat_map(|batch| {
                        let batch = batch.unwrap();
                        batch
                            .column(0)
                            .as_primitive::<Int32Type>()
                            .iter()
                            .collect::<Vec<_>>()
                    })
                    .collect();
                assert_eq!(values.len() as i64, *rows);
                files.push(values);
            }
        }
        assert!(bytes.is_empty());
        files
    }

    /// Nội dung file duy nhất mà toán tử sinh ra, kèm metadata.
    fn content(write: &proto::ParquetWrite, arrays: Vec<ArrayRef>) -> (Bytes, ParquetMetaData) {
        let bytes: Vec<u8> = run(write, arrays)
            .into_iter()
            .flat_map(|(_, data, _, _)| data)
            .collect();
        let bytes = Bytes::from(bytes);
        let metadata = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes)
            .unwrap();
        (bytes, metadata)
    }

    fn setting(dictionary: Option<bool>, ndv: Option<u64>) -> proto::ParquetColumnSetting {
        proto::ParquetColumnSetting {
            path: "a".to_string(),
            dictionary,
            bloom_filter: ndv.map(|_| true),
            bloom_ndv: ndv,
            ..Default::default()
        }
    }

    #[test]
    fn ngay_julian_nhu_date_time_utils() {
        // DateTimeUtils.toJulianDay: mốc 1970 là ngày Julian 2440588
        assert_eq!(julian(0), [0, 0, 2_440_588]);
        let nanos = 86_399_999_999_000_u64;
        assert_eq!(julian(-1), [nanos as u32, (nanos >> 32) as u32, 2_440_587]);
    }

    #[test]
    fn row_group_qua_nho_van_khong_vuot_so_luong_toi_da() {
        let write = proto::ParquetWrite {
            block_rows: 1,
            ..request(true)
        };
        let values: Vec<Option<i32>> = (0..40_000).map(Some).collect();
        let column: ArrayRef = Arc::new(Int32Array::from(values.clone()));
        let chunks = run(&write, vec![column]);
        assert_eq!(read(&chunks), [values]);
    }

    #[test]
    fn so_byte_decimal_nhu_spark() {
        // Decimal.minBytesForPrecision
        let cases = [(1, 1), (2, 1), (9, 4), (10, 5), (18, 8), (19, 9), (38, 16)];
        for (precision, bytes) in cases {
            assert_eq!(decimal_bytes(precision), bytes, "precision {precision}");
        }
    }

    #[test]
    fn chia_file_theo_max_records() {
        // SingleDirectoryDataWriter chỉ mở file mới khi còn dòng
        let mut write = request(true);
        write.max_records_per_file = 2;
        let first: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        let second: ArrayRef = Arc::new(Int32Array::from(vec![Some(4)]));
        let files = read(&run(&write, vec![first, second]));
        assert_eq!(files, vec![vec![Some(1), None], vec![Some(3), Some(4)]]);
    }

    #[test]
    fn moi_partition_mot_file_va_gia_tri_di_truoc() {
        // DynamicPartitionDataSingleWriter đổi writer khi giá trị partition đổi
        let mut write = request(true);
        write.data_columns = vec![1];
        write.partition_columns = vec![0];
        write.max_records_per_file = 2;
        let schema = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Binary, true),
            Field::new("a", DataType::Int32, true),
        ]));
        let batch = |names: Vec<Option<&[u8]>>, values: Vec<i32>| {
            let columns: Vec<ArrayRef> = vec![
                Arc::new(BinaryArray::from_opt_vec(names)),
                Arc::new(Int32Array::from(values)),
            ];
            RecordBatch::try_new(Arc::clone(&schema), columns).unwrap()
        };
        let batches = vec![
            batch(vec![Some(b"x"), Some(b"x"), Some(b"x")], vec![1, 2, 3]),
            batch(vec![Some(b"x"), None], vec![4, 5]),
        ];
        let output = execute(&write, schema, batches, output_schema(&[DataType::Binary]));
        let keys: Vec<Option<Vec<u8>>> = output
            .iter()
            .filter(|batch| row(batch).3 == STATUS_PARTITION)
            .map(|batch| {
                let key = batch.column(4).as_binary::<i32>();
                key.is_valid(0).then(|| key.value(0).to_vec())
            })
            .collect();
        assert_eq!(keys, vec![Some(b"x".to_vec()), None]);
        let files = read(&output.iter().map(row).collect::<Vec<_>>());
        let expected = vec![
            vec![Some(1), Some(2)],
            vec![Some(3), Some(4)],
            vec![Some(5)],
        ];
        assert_eq!(files, expected);
    }

    #[test]
    fn partition_khong_co_dong_thi_khong_co_file() {
        // DynamicPartitionDataSingleWriter chỉ mở file khi có dòng
        let mut write = request(true);
        write.data_columns = vec![1];
        write.partition_columns = vec![0];
        let schema = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
        ]));
        let output = execute(&write, schema, vec![], output_schema(&[DataType::Int32]));
        assert!(output.is_empty());
    }

    #[test]
    fn mang_long_nhau_doc_lai_duoc() {
        // ParquetWriteSupport.makeArrayWriter, dạng chuẩn list rồi element
        let mut write = request(true);
        write.columns[0].children = vec![column("element", true)];
        write.block_rows = 2;
        let lists: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), None]),
            Some(vec![]),
            None,
            Some(vec![Some(4)]),
        ]));
        let bytes: Vec<u8> = run(&write, vec![Arc::clone(&lists)])
            .into_iter()
            .flat_map(|(_, data, _, _)| data)
            .collect();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes)).unwrap();
        let read: Vec<Option<Vec<Option<i32>>>> = reader
            .build()
            .unwrap()
            .flat_map(|batch| {
                let batch = batch.unwrap();
                batch
                    .column(0)
                    .as_list::<i32>()
                    .iter()
                    .map(|list| list.map(|l| l.as_primitive::<Int32Type>().iter().collect()))
                    .collect::<Vec<_>>()
            })
            .collect();
        let expected = vec![
            Some(vec![Some(1), None]),
            Some(vec![]),
            None,
            Some(vec![Some(4)]),
        ];
        assert_eq!(read, expected);
    }

    #[test]
    fn khuc_co_nan_khong_kem_thong_ke() {
        // Double.compare của Java coi NaN lớn nhất, min max thiếu NaN sẽ làm mất dòng
        let mut write = request(true);
        write.block_rows = 2;
        let values: ArrayRef = Arc::new(Float64Array::from(vec![1.0, f64::NAN, 3.0, 4.0]));
        let bytes: Vec<u8> = run(&write, vec![values])
            .into_iter()
            .flat_map(|(_, data, _, _)| data)
            .collect();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes)).unwrap();
        let statistics: Vec<_> = reader
            .metadata()
            .row_groups()
            .iter()
            .map(|group| group.column(0).statistics().is_some())
            .collect();
        assert_eq!(statistics, vec![false, true]);
        let batches: Vec<_> = reader.build().unwrap().map(|b| b.unwrap()).collect();
        let read: Vec<f64> = batches
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Float64Type>().values().to_vec())
            .collect();
        assert_eq!(read.len(), 4);
        assert!(read[1].is_nan());
        assert_eq!((read[0], read[2], read[3]), (1.0, 3.0, 4.0));
    }

    #[test]
    fn khong_co_dong_van_ra_mot_file() {
        let files = read(&run(&request(true), vec![]));
        assert_eq!(files, vec![Vec::<Option<i32>>::new()]);
    }

    #[test]
    fn ngay_co_bao_loi_rebase() {
        // DataSourceUtils.createDateRebaseFuncInWrite, mốc lastSwitchGregorianDay
        let mut write = request(true);
        write.min_date = Some(-141_427);
        let dates: ArrayRef = Arc::new(Date32Array::from(vec![-141_427, -141_428]));
        let chunks = run(&write, vec![dates]);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].3, STATUS_REBASE);
    }

    #[test]
    fn null_o_cot_khong_cho_null() {
        // ParquetWriteSupport gọi notNullAssertViolation
        let values: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
        let chunks = run(&request(false), vec![values]);
        assert_eq!(chunks.len(), 1);
        assert_eq!((chunks[0].2, chunks[0].3), (0, STATUS_NOT_NULL));
        assert_eq!(chunks[0].1, b"a");
    }

    #[test]
    fn bloom_filter_theo_cau_hinh_tung_cot() {
        // ColumnWriterBase của parquet-java tạo bộ lọc theo ndv của cột
        let mut write = request(true);
        write.column_settings = vec![setting(None, Some(1000))];
        let values: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        let (bytes, metadata) = content(&write, vec![values]);
        let chunk = metadata.row_group(0).column(0);
        let filter = Sbbf::read_from_column_chunk(chunk, &bytes)
            .unwrap()
            .unwrap();
        assert_eq!(filter.num_blocks() * 32, 2048);
        assert!(filter.check(&1_i32) && filter.check(&3_i32));
        assert!(!filter.check(&2_i32));
    }

    #[test]
    fn khuc_giu_tu_dien_khong_kem_bloom_filter() {
        // ParquetFileWriter chỉ ghi bộ lọc khi có trang không mã hoá từ điển
        let written = |distinct: i64| {
            let mut write = request(true);
            write.bloom_filter = true;
            let values = Int64Array::from_iter_values((0..5000).map(|i| i % distinct));
            let (_, metadata) = content(&write, vec![Arc::new(values)]);
            metadata
                .row_group(0)
                .column(0)
                .bloom_filter_offset()
                .is_some()
        };
        assert!(!written(10));
        assert!(written(5000));
    }

    #[test]
    fn khuc_co_nan_khong_kem_bloom_filter() {
        // XxHash của parquet-java chuẩn hoá NaN còn byte ghi ra thì không
        let mut write = request(true);
        write.block_rows = 2;
        write.bloom_filter = true;
        let values: ArrayRef = Arc::new(Float64Array::from(vec![1.0, f64::NAN, 3.0, 4.0]));
        let (_, metadata) = content(&write, vec![values]);
        let written: Vec<bool> = metadata
            .row_groups()
            .iter()
            .map(|group| group.column(0).bloom_filter_offset().is_some())
            .collect();
        assert_eq!(written, vec![false, true]);
    }

    #[test]
    fn field_id_va_tu_dien_theo_cot() {
        // SparkToParquetSchemaConverter.convertField gắn id, ColumnConfigParser tắt từ điển
        let written = |dictionary: Option<bool>| {
            let mut write = request(true);
            write.column_settings = vec![setting(dictionary, None)];
            write.field_ids = vec![proto::ParquetFieldId {
                path: vec![0],
                id: 7,
            }];
            let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 1, 1]));
            content(&write, vec![values]).1
        };
        let metadata = written(None);
        let root = metadata.file_metadata().schema_descr().root_schema();
        assert_eq!(root.get_fields()[0].get_basic_info().id(), 7);
        let column = metadata.row_group(0).column(0);
        assert!(column.dictionary_page_offset().is_some());
        let metadata = written(Some(false));
        let column = metadata.row_group(0).column(0);
        assert!(column.dictionary_page_offset().is_none());
    }
}
