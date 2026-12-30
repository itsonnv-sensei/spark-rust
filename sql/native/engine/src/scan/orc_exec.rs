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

//! Đọc một đoạn file ORC. Mọi điều không chắc giống Spark được phát hiện lúc mở file.

use std::fmt;
use std::sync::Arc;

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, ListArray, MapArray, RecordBatch, StructArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{
    DataType, FieldRef, Int64Type, SchemaRef, TimeUnit, TimestampMicrosecondType,
};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

use super::orc::{
    safe_dates, Calendar, Condition, OrcFile, OrcKind, OrcType, Projection, StripeReader,
    CUTOVER_DAY,
};
use super::{ScanFile, ScanInput};
use crate::error::{EngineError, Result};
use crate::exec::{batch_with_rows, plan_properties};
use crate::expr::TimeZone;
use crate::memory::{Reservation, TaskMemory};
use crate::proto;
use crate::proto::column_predicate::Op;
use crate::proto::literal::Value;
use crate::types::literal_array;

/// Kích thước ước lượng tối đa của một batch.
const BATCH_BYTES: usize = 64 * 1024 * 1024;
/// Bộ nhớ được xin theo bước này.
const MEMORY_STEP: usize = 1024 * 1024;
const DAY_MILLIS: i64 = 86_400_000;
/// Ngày 1900-01-02, trước đó múi giờ kiểu cũ và kiểu mới của Java có thể lệch nhau.
const FIRST_ZONED_MILLIS: i64 = -2_208_902_400_000;
/// Ngày 9999-12-31.
const LAST_MILLIS: i64 = 253_402_214_400_000;
/// Số giây của 2015-01-01 00:00, gốc thời gian của TIMESTAMP trong ORC.
const ORC_EPOCH: i64 = 1_420_070_400;
/// Tên cột gốc của file ORC giao dịch do Hive ghi.
const ACID_COLUMNS: [&str; 6] = [
    "operation",
    "originalTransaction",
    "bucket",
    "rowId",
    "currentTransaction",
    "row",
];

fn unsupported(reason: impl Into<String>) -> EngineError {
    EngineError::UnsupportedFile(reason.into())
}

/// JVM chỉ đọc lại bằng Spark lúc mở, nên sau đó lỗi này thành lỗi file.
fn late(error: EngineError) -> EngineError {
    match error {
        EngineError::UnsupportedFile(reason) => EngineError::File(reason),
        other => other,
    }
}

fn reader(file: &ScanFile) -> impl Fn(u64, &mut [u8]) -> Result<()> + '_ {
    move |offset, buffer| {
        file.source
            .read_at(offset, buffer)
            .map_err(|e| file.error(e))
    }
}

/// Vị trí của trường tên `wanted`, None khi file không có.
fn find(names: &[String], wanted: &str, case_sensitive: bool) -> Result<Option<usize>> {
    // Cách đổi hoa thường ngoài ASCII của Java có thể khác nên để Spark
    if !case_sensitive && !(wanted.is_ascii() && names.iter().all(|name| name.is_ascii())) {
        return Err(unsupported(
            "tên cột ngoài ASCII khi không phân biệt hoa thường",
        ));
    }
    let mut found = names.iter().enumerate().filter(|(_, name)| {
        if case_sensitive {
            name.as_str() == wanted
        } else {
            name.eq_ignore_ascii_case(wanted)
        }
    });
    let first = found.next().map(|(index, _)| index);
    if found.next().is_some() {
        return Err(unsupported(format!("nhiều cột cùng tên {wanted}")));
    }
    Ok(first)
}

/// Kiểu mà bộ đọc trả về. TIMESTAMP_NTZ được Spark ghi thành LONG.
fn file_type(target: &DataType) -> DataType {
    let field = |f: &FieldRef| {
        let data_type = file_type(f.data_type());
        Arc::new(f.as_ref().clone().with_data_type(data_type))
    };
    match target {
        DataType::Timestamp(_, None) => DataType::Int64,
        DataType::List(element) => DataType::List(field(element)),
        DataType::Map(entries, sorted) => DataType::Map(field(entries), *sorted),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(field).collect()),
        other => other.clone(),
    }
}

fn has_timestamp(data_type: &DataType) -> bool {
    match data_type {
        DataType::Timestamp(_, _) => true,
        DataType::List(field) | DataType::Map(field, _) => has_timestamp(field.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| has_timestamp(f.data_type())),
        _ => false,
    }
}

fn has_struct(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(field) => has_struct(field.data_type()),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(pair) => pair.iter().any(|f| has_struct(f.data_type())),
            _ => true,
        },
        DataType::Struct(_) => true,
        _ => false,
    }
}

/// DECIMAL của file đọc được thành DECIMAL(precision, scale). `widen` cho phép đích rộng hơn
/// cả phần nguyên lẫn phần thập phân nên không giá trị nào đổi.
fn decimal_fits(node: &OrcType, precision: u8, scale: i8, widen: bool) -> bool {
    let (precision, scale) = (i64::from(precision), i64::from(scale));
    let (from, digits) = (i64::from(node.precision), i64::from(node.scale));
    if widen {
        scale >= digits && precision - scale >= from - digits
    } else {
        precision == from && scale == digits
    }
}

/// Đối chiếu kiểu của file với kiểu của kế hoạch, chỉ nhận cặp đọc ra giống Spark.
struct Mapper<'a> {
    types: &'a [OrcType],
    case_sensitive: bool,
    /// Cột ngoài cùng đang ghép có nằm trong điều kiện lọc mà Spark đẩy xuống ORC.
    filtered: bool,
    /// Cột lá DATE cần kiểm tra lịch.
    dates: Vec<u32>,
    /// Cột lá TIMESTAMP cần kiểm tra lịch và múi giờ.
    times: Vec<u32>,
    /// Cột lá số thực có điều kiện lọc, cần kiểm tra NaN và -0.0.
    floats: Vec<u32>,
}

impl Mapper<'_> {
    fn project(
        &mut self,
        column: u32,
        wanted: &proto::OrcColumn,
        target: &DataType,
    ) -> Result<Projection> {
        let types = self.types;
        let mismatch = || unsupported(format!("cột {column} của file khác kiểu {target}"));
        let node = types.get(column as usize).ok_or_else(mismatch)?;
        let mut children = Vec::new();
        match (target, &node.kind) {
            (DataType::Boolean, OrcKind::Boolean)
            | (DataType::Int8, OrcKind::Byte)
            | (DataType::Int16, OrcKind::Short)
            | (DataType::Int32, OrcKind::Int)
            | (DataType::Int64, OrcKind::Long)
            | (DataType::Timestamp(_, None), OrcKind::Long) => {}
            // Mở rộng số nguyên như bộ đọc vector của Spark
            (DataType::Int16, OrcKind::Byte)
            | (DataType::Int32, OrcKind::Byte | OrcKind::Short)
            | (DataType::Int64, OrcKind::Byte | OrcKind::Short | OrcKind::Int)
                if wanted.widen => {}
            (DataType::Float32, OrcKind::Float) | (DataType::Float64, OrcKind::Double) => {
                if self.filtered {
                    self.floats.push(column);
                }
            }
            (DataType::Binary, OrcKind::Binary) if wanted.binary => {}
            (DataType::Binary, OrcKind::String | OrcKind::Varchar) if !wanted.binary => {}
            // ORC lọc theo giá trị còn dấu cách, khác giá trị Spark đọc được
            (DataType::Binary, OrcKind::Char) if !wanted.binary && !self.filtered => {}
            (DataType::Decimal128(precision, scale), OrcKind::Decimal)
                if decimal_fits(node, *precision, *scale, wanted.widen) => {}
            (DataType::Date32, OrcKind::Date) => self.dates.push(column),
            (DataType::Timestamp(_, Some(_)), OrcKind::Timestamp) => self.times.push(column),
            (DataType::List(element), OrcKind::List) => {
                let ([id], [want]) = (&node.children[..], &wanted.children[..]) else {
                    return Err(mismatch());
                };
                children.push(Some(self.project(*id, want, element.data_type())?));
            }
            (DataType::Map(entries, _), OrcKind::Map) => {
                let DataType::Struct(pair) = entries.data_type() else {
                    return Err(mismatch());
                };
                if pair.len() != 2 || node.children.len() != 2 || wanted.children.len() != 2 {
                    return Err(mismatch());
                }
                for ((field, &id), want) in pair.iter().zip(&node.children).zip(&wanted.children) {
                    children.push(Some(self.project(id, want, field.data_type())?));
                }
            }
            (DataType::Struct(fields), OrcKind::Struct) => {
                if fields.len() != wanted.children.len() || node.names.len() != node.children.len()
                {
                    return Err(mismatch());
                }
                for (field, want) in fields.iter().zip(&wanted.children) {
                    let found = find(&node.names, &want.name, self.case_sensitive)?;
                    let child = found
                        .map(|at| self.project(node.children[at], want, field.data_type()))
                        .transpose()?;
                    children.push(child);
                }
            }
            _ => return Err(mismatch()),
        }
        Ok(Projection {
            column,
            data_type: file_type(target),
            children,
        })
    }
}

/// Những đặc điểm làm Spark báo lỗi hoặc đọc khác, xét trên cả file.
fn check_file_types(types: &[OrcType]) -> Result<()> {
    for node in types {
        let supported = match node.kind {
            OrcKind::Union | OrcKind::TimestampInstant => false,
            // Có ngoặc là timestamp nano giây, ví dụ timestamp_ltz(9)
            OrcKind::Timestamp => !node.catalyst.as_deref().is_some_and(|t| t.contains('(')),
            OrcKind::Decimal => (1..=38).contains(&node.precision) && node.scale <= node.precision,
            _ => true,
        };
        if !supported {
            return Err(unsupported("file có kiểu cần Spark đọc"));
        }
    }
    Ok(())
}

/// Spark báo lỗi khi file và bảng khác loại TIMESTAMP ở cùng vị trí, kể cả cột không đọc.
fn check_times(types: &[OrcType], column: u32, data: &proto::OrcColumn) -> Result<()> {
    let Some(node) = types.get(column as usize) else {
        return Err(unsupported("cây kiểu của file không hợp lệ"));
    };
    // 1 là TIMESTAMP nhưng LONG có thể là TIMESTAMP_NTZ, 2 là TIMESTAMP_NTZ
    let conflict = match data.time {
        1 => matches!(node.kind, OrcKind::Long),
        2 => matches!(node.kind, OrcKind::Timestamp),
        _ => false,
    };
    if conflict {
        return Err(unsupported("loại TIMESTAMP của file khác bảng"));
    }
    for (&child, data) in node.children.iter().zip(&data.children) {
        check_times(types, child, data)?;
    }
    Ok(())
}

/// Như `safe_dates` cho mili giây. `zoned`: múi giờ có đổi giờ.
fn safe_times(min: i64, max: i64, zoned: bool) -> bool {
    let first = if zoned {
        FIRST_ZONED_MILLIS
    } else {
        CUTOVER_DAY * DAY_MILLIS + DAY_MILLIS
    };
    min >= first && max <= LAST_MILLIS
}

fn same_zone(file: &str, jvm: &str) -> bool {
    let utc = |zone: &str| matches!(zone, "UTC" | "GMT" | "Etc/UTC" | "Etc/GMT");
    !file.is_empty() && (file == jvm || (utc(file) && utc(jvm)))
}

/// NaN và -0.0 được ORC so khác Spark.
fn special(value: f64) -> bool {
    value.is_nan() || (value == 0.0 && value.is_sign_negative())
}

/// Đổi mảng bộ đọc trả về thành kiểu của kế hoạch.
fn finish(array: &ArrayRef, target: &DataType) -> Option<ArrayRef> {
    if !has_timestamp(target) {
        return Some(Arc::clone(array));
    }
    Some(match target {
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            let values: TimestampMicrosecondArray = match zone {
                Some(_) => array
                    .as_primitive_opt::<TimestampMicrosecondType>()?
                    .clone(),
                None => {
                    let longs = array.as_primitive_opt::<Int64Type>()?;
                    TimestampMicrosecondArray::new(longs.values().clone(), longs.nulls().cloned())
                }
            };
            Arc::new(values.with_data_type(target.clone()))
        }
        DataType::List(field) => {
            let list = array.as_list_opt::<i32>()?;
            let values = finish(list.values(), field.data_type())?;
            let offsets = list.offsets().clone();
            let nulls = list.nulls().cloned();
            Arc::new(ListArray::try_new(Arc::clone(field), offsets, values, nulls).ok()?)
        }
        DataType::Struct(fields) => {
            let parts = array.as_struct_opt()?;
            let columns = parts
                .columns()
                .iter()
                .zip(fields)
                .map(|(column, field)| finish(column, field.data_type()))
                .collect::<Option<Vec<_>>>()?;
            let nulls = parts.nulls().cloned();
            Arc::new(StructArray::try_new(fields.clone(), columns, nulls).ok()?)
        }
        DataType::Map(entries, sorted) => {
            let map = array.as_map_opt()?;
            let pairs: ArrayRef = Arc::new(map.entries().clone());
            let pairs = finish(&pairs, entries.data_type())?;
            let pairs = pairs.as_struct_opt()?.clone();
            let offsets = map.offsets().clone();
            let nulls = map.nulls().cloned();
            let field = Arc::clone(entries);
            Arc::new(MapArray::try_new(field, offsets, pairs, nulls, *sorted).ok()?)
        }
        _ => return None,
    })
}

/// Nguồn của một cột đầu ra.
enum Source {
    /// Vị trí trong các mảng bộ đọc trả về.
    Read(usize),
    /// Cột không có trong file.
    Null,
    /// Cột phân vùng hoặc giá trị mặc định của cột thêm sau.
    Constant(proto::Literal),
}

/// Kết quả kiểm tra file lúc mở.
struct Scan {
    file: ScanFile,
    orc: OrcFile,
    schema: SchemaRef,
    columns: Vec<Source>,
    projections: Vec<Projection>,
    /// Stripe phải đọc, theo thứ tự trong file.
    stripes: Vec<usize>,
    batch_size: usize,
    /// Giây của 2015-01-01 00:00 theo múi giờ lúc ghi, gốc của cột TIMESTAMP.
    base: i64,
    /// Điều kiện dùng để bỏ row group.
    conditions: Vec<Condition>,
    /// Số đo `skipped_row_groups`, còn tăng khi đang đọc.
    skipped_groups: Count,
}

/// Các phần của kế hoạch đã gắn với một file cụ thể.
#[derive(Default)]
struct Mapping {
    columns: Vec<Source>,
    projections: Vec<Projection>,
    dates: Vec<u32>,
    times: Vec<u32>,
    floats: Vec<u32>,
}

fn map_columns(
    plan: &proto::OrcScan,
    types: &[OrcType],
    fields: &[FieldRef],
) -> Result<Option<Mapping>> {
    let root = types
        .first()
        .filter(|root| matches!(root.kind, OrcKind::Struct))
        .filter(|root| root.names.len() == root.children.len())
        .ok_or_else(|| unsupported("gốc của file không phải STRUCT"))?;
    if root.children.is_empty() {
        return Ok(None);
    }
    check_file_types(types)?;
    if root.names == ACID_COLUMNS {
        return Err(unsupported("file giao dịch của Hive"));
    }
    for (&column, data) in root.children.iter().zip(&plan.data_columns) {
        check_times(types, column, data)?;
    }

    // Ghép theo vị trí như OrcUtils.requestedColumnIds
    let positional =
        plan.force_positional || root.names.iter().all(|name| name.starts_with("_col"));
    if positional {
        let hive = |name: &String| {
            name.strip_prefix("_col")
                .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        };
        if !plan.force_positional && !root.names.iter().all(hive) {
            return Err(unsupported("tên cột nửa theo vị trí"));
        }
        if root.children.len() > plan.data_columns.len() {
            return Err(unsupported("file nhiều cột hơn bảng"));
        }
    }

    let mut mapper = Mapper {
        types,
        case_sensitive: plan.case_sensitive,
        filtered: false,
        dates: Vec::new(),
        times: Vec::new(),
        floats: Vec::new(),
    };
    let mut columns = Vec::with_capacity(fields.len());
    let mut projections = Vec::new();
    let wanted = plan.columns.iter().zip(&plan.data_indexes);
    for (field, (want, &index)) in fields.iter().zip(wanted) {
        let found = if positional {
            if has_struct(field.data_type()) {
                return Err(unsupported("STRUCT trong file ghép theo vị trí"));
            }
            Some(index as usize).filter(|&at| at < root.children.len())
        } else {
            find(&root.names, &want.name, plan.case_sensitive)?
        };
        columns.push(match found {
            Some(at) => {
                let column = root.children[at];
                mapper.filtered = want.filtered;
                projections.push(mapper.project(column, want, field.data_type())?);
                Source::Read(projections.len() - 1)
            }
            // Cột thiếu nhận giá trị mặc định lúc thêm cột, không có thì null
            None => match &want.missing_value {
                Some(value) => {
                    literal_array(value, field.data_type(), 1)?;
                    Source::Constant(value.clone())
                }
                None => Source::Null,
            },
        });
    }
    Ok(Some(Mapping {
        columns,
        projections,
        dates: mapper.dates,
        times: mapper.times,
        floats: mapper.floats,
    }))
}

/// Điều kiện dùng để bỏ qua dữ liệu, đổi từ cột của kế hoạch sang cột ORC.
fn push_down(
    plan: &proto::OrcScan,
    mapping: &Mapping,
    types: &[OrcType],
) -> Result<Vec<Condition>> {
    let mut conditions = Vec::with_capacity(plan.predicates.len());
    for predicate in &plan.predicates {
        // Cột không đọc từ file thì không bỏ qua gì
        let Some(Source::Read(position)) = mapping.columns.get(predicate.column as usize) else {
            continue;
        };
        let Some(column) = mapping.projections.get(*position).map(|p| p.column) else {
            continue;
        };
        let values: Option<Vec<Value>> = predicate.values.iter().map(|v| v.value.clone()).collect();
        let (Some(node), Some(values), Ok(op)) = (
            types.get(column as usize),
            values,
            Op::try_from(predicate.op),
        ) else {
            continue;
        };
        let odd = values.iter().any(|value| match value {
            Value::Float(number) => special(f64::from(*number)),
            Value::Double(number) => special(*number),
            _ => false,
        });
        if odd {
            return Err(unsupported("điều kiện so sánh với NaN hoặc -0.0"));
        }
        conditions.push(Condition {
            column,
            kind: node.kind,
            op,
            values,
        });
    }
    Ok(conditions)
}

/// Spark bỏ row group theo thống kê của ORC, sai khác khi file có NaN hoặc -0.0.
fn check_floats(orc: &OrcFile, stripes: &[usize], floats: &[u32]) -> Result<()> {
    let plain = |value: f64| !special(value);
    for &stripe in stripes {
        for &column in floats {
            let safe = orc.stripe_statistics(stripe, column).is_some_and(|s| {
                s.number_of_values == Some(0)
                    || s.double_statistics.as_ref().is_some_and(|d| {
                        d.sum.is_some_and(|sum| !sum.is_nan())
                            && d.minimum.is_some_and(plain)
                            && d.maximum.is_some_and(plain)
                    })
            });
            if !safe {
                return Err(unsupported(
                    "cột số thực có NaN hoặc -0.0 mà có điều kiện lọc",
                ));
            }
        }
    }
    Ok(())
}

/// Kiểm tra lịch và múi giờ của các stripe được đọc, trả gốc thời gian của TIMESTAMP.
fn check_datetime(
    plan: &proto::OrcScan,
    file: &ScanFile,
    orc: &OrcFile,
    stripes: &[usize],
    mapping: &Mapping,
) -> Result<i64> {
    let proleptic = matches!(orc.calendar(), Calendar::Proleptic);
    let (mut base, mut zoned) = (ORC_EPOCH, false);
    if !mapping.times.is_empty() {
        let rules = plan
            .zone
            .as_ref()
            .ok_or_else(|| unsupported("không có quy tắc múi giờ"))?;
        zoned = rules.offsets.windows(2).any(|w| w[0] != w[1]);
        base = TimeZone::new(rules)?.local_to_utc(ORC_EPOCH);
    }
    let read = reader(file);
    for &stripe in stripes {
        if !mapping.times.is_empty() {
            let zone = orc.stripe_time_zone(&read, stripe)?;
            if !same_zone(&zone, &plan.jvm_time_zone) {
                return Err(unsupported(format!("múi giờ {zone} khác múi giờ của JVM")));
            }
        }
        for &column in &mapping.dates {
            let safe = orc.stripe_statistics(stripe, column).is_some_and(|s| {
                let range = s
                    .date_statistics
                    .as_ref()
                    .and_then(|d| Some((i64::from(d.minimum?), i64::from(d.maximum?))));
                s.number_of_values == Some(0)
                    || range.is_some_and(|(min, max)| safe_dates(min, max, proleptic))
            });
            if !safe {
                return Err(unsupported("ngày cổ hoặc thiếu thống kê ngày"));
            }
        }
        for &column in &mapping.times {
            let safe = orc.stripe_statistics(stripe, column).is_some_and(|s| {
                let range = s.timestamp_statistics.as_ref().and_then(|t| {
                    Some((t.minimum_utc.or(t.minimum)?, t.maximum_utc.or(t.maximum)?))
                });
                s.number_of_values == Some(0)
                    || range.is_some_and(|(min, max)| safe_times(min, max, zoned))
            });
            if !safe {
                return Err(unsupported("thời điểm cổ hoặc thiếu thống kê thời gian"));
            }
        }
    }
    Ok(base)
}

impl Scan {
    /// Trả về kèm số row group thuộc các stripe bị bỏ nhờ thống kê.
    fn open(
        plan: &proto::OrcScan,
        input: ScanInput,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<(Self, usize)> {
        let ScanInput { split, source } = input;
        let (start, end, size) = match (
            u64::try_from(split.start),
            u64::try_from(split.length),
            u64::try_from(split.file_size),
        ) {
            (Ok(start), Ok(length), Ok(size))
                if start.checked_add(length).is_some_and(|end| end <= size) =>
            {
                (start, start + length, size)
            }
            _ => {
                return Err(EngineError::internal(format!(
                    "đoạn file không hợp lệ: {}+{} trên {}",
                    split.start, split.length, split.file_size
                )))
            }
        };
        let file = ScanFile {
            source,
            path: split.path,
            size,
        };
        let file_columns = plan.file_columns as usize;
        let fields = schema.fields();
        if fields.len().checked_sub(file_columns) != Some(split.partition_values.len())
            || plan.columns.len() != file_columns
            || plan.data_indexes.len() != file_columns
        {
            return Err(EngineError::internal(format!(
                "OrcScan có {} cột, {file_columns} cột từ file, {} giá trị phân vùng",
                fields.len(),
                split.partition_values.len()
            )));
        }
        for (field, value) in fields
            .iter()
            .skip(file_columns)
            .zip(&split.partition_values)
        {
            literal_array(value, field.data_type(), 1)?;
        }

        let orc = OrcFile::open(&reader(&file), size)?;
        // Chỉ các cột đầu của schema đọc từ file
        let mapped = map_columns(plan, orc.types(), &fields[..file_columns])?;
        // File có lược đồ rỗng thì Spark không trả dòng nào
        let (mapping, mut stripes) = match mapped {
            Some(mapping) => {
                // Stripe thuộc đoạn chứa điểm bắt đầu của nó, như RecordReaderImpl của ORC
                let stripes: Vec<usize> = orc
                    .stripes()
                    .iter()
                    .enumerate()
                    .filter(|(_, stripe)| (start..end).contains(&stripe.offset))
                    .map(|(index, _)| index)
                    .collect();
                (mapping, stripes)
            }
            None => (Mapping::default(), Vec::new()),
        };
        check_floats(&orc, &stripes, &mapping.floats)?;
        let conditions = push_down(plan, &mapping, orc.types())?;
        let proleptic = matches!(orc.calendar(), Calendar::Proleptic);
        let mut skipped = 0_usize;
        stripes.retain(|&stripe| {
            let matched = conditions.iter().all(|condition| {
                let statistics = orc.stripe_statistics(stripe, condition.column);
                condition.may_match(proleptic, statistics.as_ref())
            });
            if !matched {
                skipped = skipped.saturating_add(orc.row_groups(stripe));
            }
            matched
        });
        let base = check_datetime(plan, &file, &orc, &stripes, &mapping)?;
        let mut columns = mapping.columns;
        columns.extend(split.partition_values.into_iter().map(Source::Constant));
        log::debug!(
            "mở {}: đọc {} stripe, bỏ {skipped} row group",
            file.path,
            stripes.len()
        );
        let scan = Self {
            file,
            orc,
            schema: Arc::clone(&schema),
            columns,
            projections: mapping.projections,
            stripes,
            batch_size,
            base,
            conditions,
            skipped_groups: Count::new(),
        };
        Ok((scan, skipped))
    }

    /// Ghép cột đọc được, cột thiếu và cột phân vùng thành batch đầu ra.
    fn assemble(&self, read: &[ArrayRef], rows: usize) -> Result<RecordBatch> {
        let columns = self
            .schema
            .fields()
            .iter()
            .zip(&self.columns)
            .map(|(field, source)| match source {
                Source::Read(position) => read
                    .get(*position)
                    .filter(|array| array.len() == rows)
                    .and_then(|array| finish(array, field.data_type()))
                    .ok_or_else(|| {
                        self.file
                            .error(format!("cột {} giải mã ra sai kiểu", field.name()))
                    }),
                Source::Null => Ok(new_null_array(field.data_type(), rows)),
                Source::Constant(value) => literal_array(value, field.data_type(), rows),
            })
            .collect::<Result<Vec<_>>>()?;
        batch_with_rows(&self.schema, columns, rows)
    }

    /// Số byte mỗi dòng của các chuỗi hằng, không nằm trong file.
    fn constant_bytes(&self) -> usize {
        self.columns
            .iter()
            .map(|source| match source {
                Source::Constant(proto::Literal {
                    value: Some(Value::Bytes(bytes)),
                }) => bytes.len(),
                _ => 0,
            })
            .fold(0, usize::saturating_add)
    }
}

/// Stripe đang đọc.
struct Stripe {
    reader: StripeReader,
    batch_rows: usize,
}

struct Cursor {
    scan: Arc<Scan>,
    next: usize,
    stripe: Option<Stripe>,
    reservation: Reservation,
}

impl Cursor {
    fn reserve(&mut self, bytes: usize) -> Result<()> {
        let bytes = bytes
            .checked_next_multiple_of(MEMORY_STEP)
            .unwrap_or(usize::MAX);
        self.reservation.resize(bytes)
    }

    fn open_stripe(&self, index: usize) -> Result<Stripe> {
        let scan = &self.scan;
        let read = reader(&scan.file);
        let reader = scan
            .orc
            .read_matching(&read, index, &scan.projections, scan.base, &scan.conditions)
            .map_err(late)?;
        scan.skipped_groups.add(reader.skipped_groups());
        // Số dòng của cả stripe vì phần đang giữ gồm cả row group bị bỏ
        let rows = scan.orc.stripes().get(index).map_or(1, |s| s.rows);
        let rows = usize::try_from(rows).unwrap_or(usize::MAX).max(1);
        // Chuỗi theo từ điển giải ra lớn hơn phần đang giữ nên nhân thêm
        let per_row = (reader.memory() / rows)
            .saturating_mul(4)
            .max(8 * scan.columns.len())
            .saturating_add(scan.constant_bytes())
            .max(1);
        let batch_rows = (BATCH_BYTES / per_row).clamp(1, scan.batch_size.max(1));
        Ok(Stripe { reader, batch_rows })
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        let scan = Arc::clone(&self.scan);
        loop {
            if scan.file.source.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            if let Some(stripe) = self.stripe.as_mut().filter(|s| s.reader.remaining() > 0) {
                let before = stripe.reader.remaining();
                // Bộ đọc có thể trả ít dòng hơn khi batch quá lớn
                let read = stripe.reader.next(stripe.batch_rows).map_err(late)?;
                let rows = before - stripe.reader.remaining();
                if rows == 0 {
                    return Err(scan.file.error("stripe không đọc thêm được dòng nào"));
                }
                let held = stripe.reader.memory();
                self.reserve(held)?;
                return scan.assemble(&read, rows).map(Some);
            }
            // Giải phóng stripe cũ trước khi tải stripe mới
            self.stripe = None;
            self.reservation.free();
            let Some(&index) = scan.stripes.get(self.next) else {
                return Ok(None);
            };
            self.next += 1;
            let stripe = self.open_stripe(index)?;
            self.reserve(stripe.reader.memory())?;
            self.stripe = Some(stripe);
        }
    }
}

/// Toán tử lá đọc đúng một đoạn file ORC.
pub struct OrcScanExec {
    scan: Arc<Scan>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl OrcScanExec {
    /// `schema` gồm các cột đọc từ file rồi tới các cột phân vùng.
    pub fn new(
        plan: &proto::OrcScan,
        input: ScanInput,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        let (mut scan, skipped) = Scan::open(plan, input, schema, batch_size)?;
        let metrics = ExecutionPlanMetricsSet::new();
        scan.skipped_groups = MetricBuilder::new(&metrics).counter("skipped_row_groups", 0);
        scan.skipped_groups.add(skipped);
        Ok(Self {
            properties: plan_properties(Arc::clone(&scan.schema)),
            scan: Arc::new(scan),
            metrics,
        })
    }
}

impl fmt::Debug for OrcScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrcScanExec")
            .field("path", &self.scan.file.path)
            .field("stripes", &self.scan.stripes)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for OrcScanExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "OrcScanExec: path={}", self.scan.file.path)
    }
}

impl ExecutionPlan for OrcScanExec {
    fn name(&self) -> &str {
        "OrcScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(EngineError::internal("OrcScanExec không nhận toán tử con").into());
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        if partition != 0 {
            let message = format!("OrcScanExec không có partition {partition}");
            return Err(EngineError::internal(message).into());
        }
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let mut cursor = Some(Cursor {
            scan: Arc::clone(&self.scan),
            next: 0,
            stripe: None,
            reservation: TaskMemory::of(&context).reservation(),
        });
        let batches = std::iter::from_fn(move || {
            let timer = metrics.elapsed_compute().timer();
            let item = cursor.as_mut()?.next_batch();
            timer.done();
            match item {
                Ok(Some(batch)) => Some(Ok(batch.record_output(&metrics))),
                Ok(None) => {
                    cursor = None;
                    None
                }
                Err(error) => {
                    cursor = None;
                    Some(Err(error.into()))
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.scan.schema),
            futures::stream::iter(batches),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int64Array, TimestampMicrosecondArray};
    use arrow::datatypes::Field;

    use super::*;
    use crate::types::{list_type, struct_type};

    fn names(values: &[&str]) -> Vec<String> {
        values.iter().map(|v| v.to_string()).collect()
    }

    fn node(kind: OrcKind, children: Vec<u32>, fields: &[&str]) -> OrcType {
        OrcType {
            kind,
            children,
            names: names(fields),
            precision: 10,
            scale: 2,
            length: 0,
            catalyst: None,
        }
    }

    /// Theo `OrcUtils.requestedColumnIds`, trùng tên khi không phân biệt hoa thường là lỗi.
    #[test]
    fn tim_cot_theo_ten() {
        let fields = names(&["Ab", "aB", "c"]);
        assert_eq!(find(&fields, "aB", true).unwrap(), Some(1));
        assert_eq!(find(&fields, "C", false).unwrap(), Some(2));
        assert_eq!(find(&fields, "d", false).unwrap(), None);
        assert!(find(&fields, "ab", false).is_err());
        assert!(find(&fields, "cột", false).is_err());
    }

    // Cột thêm sau lấy giá trị mặc định như `OrcColumnarBatchReader`, số được mở rộng theo
    // `ReadSchemaTest`.
    #[test]
    fn cot_mo_rong_va_gia_tri_mac_dinh() {
        let types = [
            node(OrcKind::Struct, vec![1, 2], &["a", "d"]),
            node(OrcKind::Int, vec![], &[]),
            node(OrcKind::Decimal, vec![], &[]),
        ];
        let column = |name: &str, widen| proto::OrcColumn {
            name: name.to_string(),
            widen,
            ..Default::default()
        };
        let seven = proto::Literal {
            value: Some(Value::Integral(7)),
        };
        let mut added = column("moi", true);
        added.missing_value = Some(seven);
        let mut plan = proto::OrcScan {
            file_columns: 3,
            case_sensitive: true,
            columns: vec![column("a", true), column("d", true), added],
            data_indexes: vec![0, 1, 2],
            ..Default::default()
        };
        let field = |name: &str, data_type| Arc::new(Field::new(name, data_type, true));
        let fields = [
            field("a", DataType::Int64),
            field("d", DataType::Decimal128(12, 3)),
            field("moi", DataType::Int32),
        ];
        let mapping = map_columns(&plan, &types, &fields).unwrap().unwrap();
        assert!(matches!(mapping.columns[2], Source::Constant(_)));
        assert_eq!(mapping.projections.len(), 2);

        plan.predicates = vec![proto::ColumnPredicate {
            column: 0,
            op: Op::Equal.into(),
            values: vec![proto::Literal {
                value: Some(Value::Integral(1)),
            }],
        }];
        let conditions = push_down(&plan, &mapping, &types).unwrap();
        assert_eq!(
            (conditions[0].column, conditions[0].kind),
            (1, OrcKind::Int)
        );

        plan.columns[0].widen = false;
        assert!(map_columns(&plan, &types, &fields).is_err());

        let exact = &types[2];
        assert!(decimal_fits(exact, 10, 2, false) && decimal_fits(exact, 12, 4, true));
        assert!(!decimal_fits(exact, 10, 3, true) && !decimal_fits(exact, 12, 1, true));
        assert!(!decimal_fits(exact, 12, 4, false));
    }

    #[test]
    fn so_thuc_dac_biet() {
        assert!(special(f64::NAN) && special(-0.0));
        assert!(!special(0.0) && !special(-1.0) && !special(f64::INFINITY));
    }

    /// Mốc 1900-01-02 cho múi giờ có đổi giờ.
    #[test]
    fn gio_co_can_spark() {
        assert!(safe_times(-DAY_MILLIS, DAY_MILLIS, true));
        assert!(!safe_times(FIRST_ZONED_MILLIS - 1, 0, true));
        assert!(!safe_times(0, LAST_MILLIS + 1, false));
    }

    #[test]
    fn mui_gio_cua_stripe() {
        assert!(same_zone("Asia/Ho_Chi_Minh", "Asia/Ho_Chi_Minh"));
        assert!(same_zone("GMT", "Etc/UTC"));
        assert!(!same_zone("", ""));
        assert!(!same_zone("Asia/Bangkok", "Asia/Ho_Chi_Minh"));
    }

    #[test]
    fn doi_kieu_thoi_gian_long_nhau() {
        let ltz = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let ntz = DataType::Timestamp(TimeUnit::Microsecond, None);
        let target = struct_type(vec![ltz.clone(), list_type(ntz)]);
        let read = struct_type(vec![ltz.clone(), list_type(DataType::Int64)]);
        assert_eq!(file_type(&target), read);

        let array: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![Some(10), None]));
        let zoned = finish(&array, &ltz).unwrap();
        let expected = TimestampMicrosecondArray::from(vec![Some(10), None]).with_timezone("UTC");
        assert_eq!(zoned.as_primitive::<TimestampMicrosecondType>(), &expected);

        let longs: ArrayRef = Arc::new(Int64Array::from(vec![Some(10), None]));
        let local = DataType::Timestamp(TimeUnit::Microsecond, None);
        let local = finish(&longs, &local).unwrap();
        let expected = TimestampMicrosecondArray::from(vec![Some(10), None]);
        assert_eq!(local.as_primitive::<TimestampMicrosecondType>(), &expected);
    }
}
