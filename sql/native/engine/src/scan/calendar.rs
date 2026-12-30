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

//! Đổi đơn vị và đổi lịch cho cột ngày giờ của Parquet, theo `ParquetVectorUpdaterFactory`.
//! Giá trị không chắc đổi được thì từ chối file ngay lúc mở.

use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::compute::{max, min};
use arrow::datatypes::{
    DataType, Date32Type, FieldRef, Int32Type, Int64Type, TimeUnit, TimestampMicrosecondType,
};
use parquet::basic::Type as PhysicalType;
use parquet::basic::{ConvertedType, LogicalType, TimeUnit as ParquetTimeUnit};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;
use parquet::schema::types::Type;

use super::schema::{self, Mapping, Shape};
use super::{guard, Scan, Source};
use crate::error::{EngineError, Result};
use crate::proto;
use crate::rebase::{FileCalendar, Rebase, Rules, ZONE_REQUEST};

const MICROS_PER_DAY: i64 = 86_400_000_000;
const MICROS_PER_MILLI: i64 = 1000;

/// Cách file lưu một cột ngày giờ.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stored {
    /// INT32 số ngày.
    Date,
    /// INT64 micro giây theo UTC.
    Micros,
    /// INT64 mili giây, `utc` false là TIMESTAMP_NTZ nên không đổi lịch.
    Millis { utc: bool },
    /// INT96, crate đã đổi sang micro giây.
    Int96,
}

/// Một lá ngày giờ cùng cách đổi lịch của file đang đọc.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Datetime {
    stored: Stored,
    rebase: Rebase,
    /// `lastSwitchJulianTs`.
    last_switch: i64,
}

impl Datetime {
    /// Lá giữ nguyên lịch.
    fn plain(stored: Stored) -> Self {
        Self {
            stored,
            rebase: Rebase::Corrected,
            last_switch: i64::MIN,
        }
    }

    fn new(stored: Stored, rules: &Rules) -> Self {
        let rebase = match stored {
            Stored::Date | Stored::Micros | Stored::Millis { utc: true } => rules.datetime.clone(),
            Stored::Millis { utc: false } => Rebase::Corrected,
            Stored::Int96 => rules.int96.clone(),
        };
        Self {
            stored,
            rebase,
            last_switch: rules.last_switch,
        }
    }

    /// Số micro giây ứng với một đơn vị của giá trị đọc được.
    fn scale(&self) -> i64 {
        match self.stored {
            Stored::Millis { .. } => MICROS_PER_MILLI,
            _ => 1,
        }
    }

    /// Đổi mảng kiểu vật lý sang kiểu của kế hoạch, None khi không đổi được.
    pub(super) fn convert(&self, array: &ArrayRef, target: &DataType) -> Option<ArrayRef> {
        match (self.stored, target) {
            (Stored::Date, DataType::Date32) => {
                let days = array
                    .as_primitive_opt::<Int32Type>()?
                    .try_unary::<_, Date32Type, _>(|day| self.rebase.days(day).ok_or(()))
                    .ok()?;
                Some(Arc::new(days))
            }
            (Stored::Date, DataType::Timestamp(TimeUnit::Microsecond, None)) => {
                let micros = array
                    .as_primitive_opt::<Int32Type>()?
                    .try_unary::<_, TimestampMicrosecondType, ()>(|day| {
                        let day = self.rebase.days(day).ok_or(())?;
                        i64::from(day).checked_mul(MICROS_PER_DAY).ok_or(())
                    })
                    .ok()?;
                Some(Arc::new(micros))
            }
            (_, DataType::Timestamp(TimeUnit::Microsecond, zone)) => {
                let scale = self.scale();
                let shift = |value: i64| -> Result<i64, ()> {
                    let micros = value.checked_mul(scale).ok_or(())?;
                    self.rebase.micros(micros, self.last_switch).ok_or(())
                };
                let micros = match array.as_primitive_opt::<Int64Type>() {
                    Some(values) => values.try_unary::<_, TimestampMicrosecondType, _>(shift),
                    None => array
                        .as_primitive_opt::<TimestampMicrosecondType>()?
                        .try_unary::<_, TimestampMicrosecondType, _>(shift),
                };
                Some(Arc::new(micros.ok()?.with_timezone_opt(zone.clone())))
            }
            _ => None,
        }
    }
}

fn is_millis(field: &Type) -> bool {
    let info = field.get_basic_info();
    match info.logical_type_ref() {
        Some(LogicalType::Timestamp { unit, .. }) => matches!(unit, ParquetTimeUnit::MILLIS),
        _ => info.converted_type() == ConvertedType::TIMESTAMP_MILLIS,
    }
}

/// Cách lưu của một trường lá, None khi không phải ngày giờ hoặc đọc nguyên giá trị.
fn stored(field: &Type, target: &DataType) -> Option<Stored> {
    match (field.get_physical_type(), target) {
        (PhysicalType::INT32, DataType::Date32 | DataType::Timestamp(..)) => Some(Stored::Date),
        (PhysicalType::INT96, DataType::Timestamp(..)) => Some(Stored::Int96),
        (PhysicalType::INT64, DataType::Timestamp(_, zone)) => {
            let utc = zone.is_some();
            if is_millis(field) {
                Some(Stored::Millis { utc })
            } else {
                utc.then_some(Stored::Micros)
            }
        }
        _ => None,
    }
}

/// Cách ghép một trường lá đã qua kiểm tra kiểu.
pub(super) fn shape(field: &Type, target: &DataType) -> Shape {
    match stored(field, target) {
        Some(stored) => Shape::Datetime(Datetime::plain(stored)),
        None => Shape::Leaf,
    }
}

/// Gắn cách đổi lịch của file vào mọi lá ngày giờ.
fn apply(shape: &mut Shape, rules: &Rules) {
    match shape {
        Shape::Datetime(datetime) => {
            let applied = Datetime::new(datetime.stored, rules);
            let millis = matches!(applied.stored, Stored::Millis { .. });
            // Không phải đổi gì thì đi đường lá như trước để khỏi chép mảng
            *shape = if applied.rebase == Rebase::Corrected && !millis {
                Shape::Leaf
            } else {
                Shape::Datetime(applied)
            };
        }
        Shape::List(element) => apply(element, rules),
        Shape::Map(key, value) => {
            apply(key, rules);
            apply(value, rules);
        }
        Shape::Struct(children) => children
            .iter_mut()
            .for_each(|(_, child)| apply(child, rules)),
        Shape::Wrap(inner) => apply(inner, rules),
        _ => {}
    }
}

/// Phần đổi lịch của một lần mở file.
pub(super) struct Calendar {
    /// Cột lá phải kiểm tra giá trị trước khi trả dòng đầu tiên.
    checks: Vec<(usize, Datetime)>,
    /// Các cột của kế hoạch có thống kê theo lịch cũ.
    shifted: Vec<usize>,
    /// Múi giờ ghi trong file, rỗng là múi giờ mặc định của JVM.
    zone: String,
}

/// Chọn cách đổi lịch theo metadata của file và gắn vào `mapping`.
pub(super) fn prepare(
    metadata: &ParquetMetaData,
    plan: &proto::ParquetScan,
    mapping: &mut Mapping,
    fields: &[FieldRef],
) -> Result<Calendar> {
    let file = metadata.file_metadata();
    let lookup = |key: &str| {
        file.key_value_metadata()
            .and_then(|pairs| pairs.iter().rev().find(|pair| pair.key == key))
            .and_then(|pair| pair.value.as_deref())
    };
    let zone = lookup("org.apache.spark.timeZone");
    let rules = match &plan.rebase {
        None => {
            // Kế hoạch không kèm chế độ thì từ chối mọi file lịch cũ
            schema::check_calendar(metadata, plan, &mapping.leaves, fields)?;
            None
        }
        Some(read) => {
            let calendar = FileCalendar {
                version: lookup("org.apache.spark.version"),
                legacy_datetime: lookup("org.apache.spark.legacyDateTime").is_some(),
                legacy_int96: lookup("org.apache.spark.legacyINT96").is_some(),
                zone,
            };
            let rules = Rules::new(read, &calendar)
                .ok_or_else(|| unsupported("không xác định được lịch của file"))?;
            Some(rules)
        }
    };
    if let Some(rules) = &rules {
        for shape in mapping.shapes.iter_mut().flatten() {
            apply(shape, rules);
        }
    }
    let mut checks = Vec::new();
    let mut shifted = Vec::new();
    for leaf in &mapping.leaves {
        let column = file.schema_descr().column(leaf.index);
        let Some(stored) = stored(column.self_type(), &leaf.data_type) else {
            continue;
        };
        let datetime = match &rules {
            Some(rules) => Datetime::new(stored, rules),
            None => Datetime::plain(stored),
        };
        let rebased = datetime.rebase != Rebase::Corrected;
        if rebased {
            shifted.push(leaf.column);
        }
        // Mili giây còn phải kiểm tra tràn số
        if rebased || matches!(stored, Stored::Millis { .. }) {
            checks.push((leaf.index, datetime));
        }
    }
    Ok(Calendar {
        checks,
        shifted,
        zone: zone.unwrap_or_default().to_string(),
    })
}

/// Nhỏ nhất và lớn nhất của một cột lá trên các row group phải đọc.
/// None khi thiếu thống kê, Some(None) khi không có giá trị nào.
fn leaf_bounds(scan: &Scan, leaf: usize) -> Option<Option<(i64, i64)>> {
    let mut bounds: Option<(i64, i64)> = None;
    for &index in &scan.groups {
        let column = scan.metadata.metadata().row_group(index).column(leaf);
        let statistics = column.statistics()?;
        let nulls = statistics.null_count_opt();
        if nulls.is_some() && nulls == u64::try_from(column.num_values()).ok() {
            continue;
        }
        let (low, high) = match statistics {
            Statistics::Int32(s) => (i64::from(*s.min_opt()?), i64::from(*s.max_opt()?)),
            Statistics::Int64(s) => (*s.min_opt()?, *s.max_opt()?),
            _ => return None,
        };
        bounds = Some(bounds.map_or((low, high), |(a, b)| (a.min(low), b.max(high))));
    }
    Some(bounds)
}

/// Như `leaf_bounds` nhưng trên một mảng đã giải mã, None khi mảng sai kiểu.
fn array_bounds(array: &ArrayRef) -> Option<Option<(i64, i64)>> {
    match array.data_type() {
        DataType::Int32 => {
            let values = array.as_primitive_opt::<Int32Type>()?;
            let bounds = min(values).zip(max(values));
            Some(bounds.map(|(low, high)| (i64::from(low), i64::from(high))))
        }
        DataType::Int64 => {
            let values = array.as_primitive_opt::<Int64Type>()?;
            Some(min(values).zip(max(values)))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let values = array.as_primitive_opt::<TimestampMicrosecondType>()?;
            Some(min(values).zip(max(values)))
        }
        _ => None,
    }
}

fn unsupported(reason: impl Into<String>) -> EngineError {
    EngineError::UnsupportedFile(reason.into())
}

impl Calendar {
    /// Thống kê theo lịch cũ không so được với hằng số của kế hoạch nên bỏ điều kiện.
    pub(super) fn prunable<'a>(&self, plan: &'a proto::ParquetScan) -> Cow<'a, proto::ParquetScan> {
        if self.shifted.is_empty() {
            return Cow::Borrowed(plan);
        }
        let mut plan = plan.clone();
        plan.predicates
            .retain(|predicate| !self.shifted.contains(&(predicate.column as usize)));
        Cow::Owned(plan)
    }

    /// Mọi giá trị từ `low` tới `high`, theo đơn vị của file, đều phải đổi được.
    fn accept(&self, datetime: &Datetime, low: i64, high: i64) -> Result<()> {
        let accepted = match datetime.stored {
            Stored::Date => i32::try_from(low)
                .ok()
                .and_then(|day| datetime.rebase.days(day))
                .is_some(),
            Stored::Micros | Stored::Millis { .. } | Stored::Int96 => {
                let scale = datetime.scale();
                match (low.checked_mul(scale), high.checked_mul(scale)) {
                    (Some(low), Some(_)) => {
                        if datetime.rebase.needs_table(low, datetime.last_switch) {
                            return Err(unsupported(format!("{ZONE_REQUEST}{}", self.zone)));
                        }
                        datetime.rebase.micros(low, datetime.last_switch).is_some()
                    }
                    _ => false,
                }
            }
        };
        if accepted {
            Ok(())
        } else {
            Err(unsupported("ngày giờ theo lịch cũ không đổi được"))
        }
    }

    /// Duyệt mảng song song với cách ghép để kiểm tra từng lá ngày giờ.
    fn walk(&self, scan: &Scan, array: &ArrayRef, shape: &Shape) -> Result<()> {
        let wrong = || scan.file.error("cột giải mã ra sai kiểu");
        match shape {
            Shape::Datetime(datetime) => {
                if let Some((low, high)) = array_bounds(array).ok_or_else(wrong)? {
                    self.accept(datetime, low, high)?;
                }
            }
            Shape::List(element) => {
                let list = array.as_list_opt::<i32>().ok_or_else(wrong)?;
                self.walk(scan, list.values(), element)?;
            }
            Shape::Map(key, value) => {
                let map = array.as_map_opt().ok_or_else(wrong)?;
                self.walk(scan, map.keys(), key)?;
                self.walk(scan, map.values(), value)?;
            }
            Shape::Struct(children) => {
                let read = array.as_struct_opt().ok_or_else(wrong)?;
                for (position, child) in children {
                    if let Some(position) = position {
                        let array = read.columns().get(*position).ok_or_else(wrong)?;
                        self.walk(scan, array, child)?;
                    }
                }
            }
            Shape::Wrap(inner) => self.walk(scan, array, inner)?,
            _ => {}
        }
        Ok(())
    }

    /// Lỗi giữa chừng không giao lại cho Spark được nên kiểm tra mọi giá trị ngay lúc mở.
    pub(super) fn verify(&self, scan: &Scan) -> Result<()> {
        let mut decode = false;
        for (leaf, datetime) in &self.checks {
            match leaf_bounds(scan, *leaf) {
                Some(Some((low, high))) => self.accept(datetime, low, high)?,
                Some(None) => {}
                None => decode = true,
            }
        }
        if !decode {
            return Ok(());
        }
        // Thiếu thống kê, ví dụ INT96, thì giải mã thử cả đoạn
        for &index in &scan.groups {
            let mut cursor = scan.open_group(index)?;
            let Some(reader) = cursor.reader.as_mut() else {
                continue;
            };
            loop {
                if scan.file.source.is_cancelled() {
                    return Err(EngineError::Cancelled);
                }
                let batch = guard(|| reader.next().transpose()).map_err(|e| scan.file.error(e))?;
                let Some(batch) = batch else {
                    break;
                };
                for source in &scan.columns {
                    if let Source::Read(position, shape) = source {
                        let array = batch
                            .columns()
                            .get(*position)
                            .ok_or_else(|| EngineError::internal("thiếu cột đã đọc"))?;
                        self.walk(scan, array, shape)?;
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{
        Date32Array, Int32Array, Int64Array, RecordBatch, TimestampMicrosecondArray,
        TimestampMillisecondArray,
    };
    use arrow::compute::concat_batches;
    use arrow::datatypes::{Field, Schema, SchemaRef};
    use datafusion_execution::TaskContext;
    use datafusion_physical_plan::ExecutionPlan;
    use futures::{FutureExt, StreamExt};
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use parquet::schema::parser::parse_message_type;

    use super::*;
    use crate::scan::{ByteSource, ParquetScanExec, ScanInput};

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

    fn file(column: ArrayRef, metadata: &[(&str, &str)], statistics: EnabledStatistics) -> Vec<u8> {
        let batch = RecordBatch::try_from_iter_with_nullable([("c", column, true)]).unwrap();
        let pairs = metadata
            .iter()
            .map(|(key, value)| KeyValue::new(key.to_string(), value.to_string()))
            .collect();
        let properties = WriterProperties::builder()
            .set_key_value_metadata(Some(pairs))
            .set_statistics_enabled(statistics)
            .build();
        let mut data = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut data, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        data
    }

    /// Đọc cột duy nhất, chế độ cấu hình là EXCEPTION và mốc thời điểm là 0.
    fn read(
        data: Vec<u8>,
        data_type: DataType,
        table: Option<proto::RebaseTable>,
    ) -> Result<ArrayRef> {
        let plan = proto::ParquetScan {
            file_columns: 1,
            case_sensitive: true,
            rebase: Some(proto::RebaseRead {
                datetime_mode: proto::RebaseMode::Exception.into(),
                int96_mode: proto::RebaseMode::Exception.into(),
                last_switch_micros: 0,
                table,
            }),
            ..Default::default()
        };
        let size = data.len() as i64;
        let split = proto::FileSplit {
            path: "t.parquet".to_string(),
            file_size: size,
            start: 0,
            length: size,
            partition_values: vec![],
            compression: 0,
        };
        let input = ScanInput {
            split,
            source: Arc::new(Memory(data)),
        };
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("c", data_type, true)]));
        let exec = ParquetScanExec::new(&plan, input, Arc::clone(&schema), 4096)?;
        let stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
        let batches = stream
            .collect::<Vec<_>>()
            .now_or_never()
            .unwrap()
            .into_iter()
            .map(|item| item.map_err(EngineError::from))
            .collect::<Result<Vec<_>>>()?;
        let batch = concat_batches(&schema, &batches).unwrap();
        Ok(Arc::clone(batch.column(0)))
    }

    fn utc() -> DataType {
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    }

    fn micros(values: Vec<Option<i64>>) -> ArrayRef {
        Arc::new(TimestampMicrosecondArray::from(values).with_timezone("UTC"))
    }

    const SPARK_2_4: (&str, &str) = ("org.apache.spark.version", "2.4.8");

    /// File của Spark 2.4 luôn theo lịch cũ, ví dụ ở `localRebaseJulianToGregorianDays`.
    #[test]
    fn ngay_cua_spark_2_4_duoc_doi_lich() {
        let column: ArrayRef = Arc::new(Date32Array::from(vec![Some(-141_704), Some(0), None]));
        let expected = Date32Array::from(vec![Some(-141_714), Some(0), None]);
        for statistics in [EnabledStatistics::Chunk, EnabledStatistics::None] {
            let data = file(Arc::clone(&column), &[SPARK_2_4], statistics);
            let output = read(data, DataType::Date32, None).unwrap();
            assert_eq!(output.as_primitive::<Date32Type>(), &expected);
        }
    }

    /// Ví dụ ở `rebaseJulianToGregorianMicros` cho America/Los_Angeles.
    #[test]
    fn thieu_bang_mui_gio_thi_yeu_cau_jvm() {
        let zone = "America/Los_Angeles";
        let metadata = [SPARK_2_4, ("org.apache.spark.timeZone", zone)];
        let column = micros(vec![Some(-12_243_196_799_876_544), None, Some(5)]);
        for statistics in [EnabledStatistics::Chunk, EnabledStatistics::None] {
            let data = file(Arc::clone(&column), &metadata, statistics);
            let missing = read(data.clone(), utc(), None);
            assert_eq!(
                missing.unwrap_err(),
                EngineError::UnsupportedFile(format!("rebase-zone:{zone}"))
            );
            let table = proto::RebaseTable {
                zone: zone.to_string(),
                switches: vec![-13_000_000_000_000_000, -12_000_000_000_000_000],
                diffs: vec![-864_422_000_000, 0],
            };
            let output = read(data.clone(), utc(), Some(table.clone())).unwrap();
            let expected = micros(vec![Some(-12_244_061_221_876_544), None, Some(5)]);
            assert_eq!(output.as_ref(), expected.as_ref());
            // Giá trị trước mốc đầu của bảng thì để Spark
            let late = proto::RebaseTable {
                switches: vec![-12_000_000_000_000_000],
                diffs: vec![0],
                ..table
            };
            let refused = read(data, utc(), Some(late));
            assert!(matches!(refused, Err(EngineError::UnsupportedFile(_))));
        }
    }

    /// Chế độ EXCEPTION: Spark ném lỗi với ngày trước 1582-10-15 nên engine giao file.
    #[test]
    fn che_do_exception_giao_file_cho_spark() {
        for (day, accepted) in [(-141_427, true), (-141_428, false)] {
            let column: ArrayRef = Arc::new(Date32Array::from(vec![day]));
            let data = file(column, &[], EnabledStatistics::Chunk);
            let result = read(data, DataType::Date32, None);
            assert_eq!(result.is_ok(), accepted, "{day}");
        }
    }

    /// `DateTimeUtils.millisToMicros`: nhân 1000, tràn số là lỗi.
    #[test]
    fn mili_giay_doi_sang_micro_giay() {
        let millis = |values: Vec<Option<i64>>| -> ArrayRef {
            Arc::new(TimestampMillisecondArray::from(values).with_timezone("UTC"))
        };
        let spark = [("org.apache.spark.version", "5.0.0")];
        let column = millis(vec![Some(1), None, Some(-1)]);
        let data = file(column, &spark, EnabledStatistics::Chunk);
        let output = read(data, utc(), None).unwrap();
        let expected = micros(vec![Some(1000), None, Some(-1000)]);
        assert_eq!(output.as_ref(), expected.as_ref());

        let data = file(
            millis(vec![Some(i64::MAX)]),
            &spark,
            EnabledStatistics::Chunk,
        );
        let result = read(data, utc(), None);
        assert!(matches!(result, Err(EngineError::UnsupportedFile(_))));
    }

    #[test]
    fn chi_la_ngay_gio_moi_co_cach_ghep_rieng() {
        let shape_of = |declaration: &str, target: DataType| {
            let message = format!("message m {{ optional {declaration}; }}");
            let schema = parse_message_type(&message).unwrap();
            shape(&schema.get_fields()[0], &target)
        };
        let local = DataType::Timestamp(TimeUnit::Microsecond, None);
        let datetime = |stored| Shape::Datetime(Datetime::plain(stored));
        assert_eq!(
            shape_of("int32 c (DATE)", DataType::Date32),
            datetime(Stored::Date)
        );
        assert_eq!(
            shape_of("int64 c (TIMESTAMP(MILLIS,false))", local.clone()),
            datetime(Stored::Millis { utc: false })
        );
        assert_eq!(
            shape_of("int64 c (TIMESTAMP(MICROS,true))", utc()),
            datetime(Stored::Micros)
        );
        assert_eq!(shape_of("int96 c", utc()), datetime(Stored::Int96));
        assert_eq!(
            shape_of("int64 c (TIMESTAMP(MICROS,false))", local),
            Shape::Leaf
        );
        assert_eq!(shape_of("int32 c", DataType::Int32), Shape::Leaf);
    }

    /// Đổi mảng INT32 và INT64 theo từng cách đổi lịch.
    #[test]
    fn doi_mang_theo_lich() {
        let legacy = |stored| Datetime {
            stored,
            rebase: Rebase::Legacy(None),
            last_switch: i64::MIN,
        };
        let days: ArrayRef = Arc::new(Int32Array::from(vec![Some(-141_704), None]));
        let local = DataType::Timestamp(TimeUnit::Microsecond, None);
        let output = legacy(Stored::Date).convert(&days, &local).unwrap();
        let expected = TimestampMicrosecondArray::from(vec![Some(-141_714 * MICROS_PER_DAY), None]);
        assert_eq!(output.as_primitive::<TimestampMicrosecondType>(), &expected);

        let longs: ArrayRef = Arc::new(Int64Array::from(vec![i64::MAX]));
        let millis = Datetime::plain(Stored::Millis { utc: true });
        assert!(millis.convert(&longs, &utc()).is_none());
    }

    #[test]
    fn dieu_kien_cua_cot_lich_cu_bi_bo() {
        let predicate = |column| proto::ColumnPredicate {
            column,
            op: proto::column_predicate::Op::IsNotNull.into(),
            values: vec![],
        };
        let plan = proto::ParquetScan {
            predicates: vec![predicate(0), predicate(1)],
            ..Default::default()
        };
        let calendar = Calendar {
            checks: vec![],
            shifted: vec![0],
            zone: String::new(),
        };
        assert_eq!(calendar.prunable(&plan).predicates, [predicate(1)]);
    }
}
