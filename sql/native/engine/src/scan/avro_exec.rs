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

//! Toán tử đọc một đoạn file Avro.

use std::fmt;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Fields, SchemaRef};
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

use super::avro::container::{self, Block, Codec};
use super::avro::decode::{decode_record, Column, Context, Input, Step};
use super::avro::schema::{self, Node};
use super::avro::Mapper;
use super::avro_calendar;
use super::{ScanFile, ScanInput};
use crate::error::{EngineError, Result};
use crate::exec::{batch_with_rows, plan_properties};
use crate::memory::{Reservation, TaskMemory};
use crate::proto;
use crate::rebase::Rebase;
use crate::types::literal_array;

/// Batch dừng nhận thêm dòng khi đã đủ số byte này.
const BATCH_BYTES: usize = 64 * 1024 * 1024;
/// Bộ nhớ được xin theo bước này.
const MEMORY_STEP: usize = 1024 * 1024;
/// Số dòng giữa hai lần kiểm tra huỷ.
const CANCEL_ROWS: usize = 1024;

/// Kết quả kiểm tra file lúc mở.
struct Scan {
    file: ScanFile,
    schema: SchemaRef,
    /// Số cột đầu của schema đọc từ file.
    file_columns: usize,
    constants: Vec<proto::Literal>,
    steps: Vec<Step>,
    missing: Vec<usize>,
    codec: Codec,
    /// Khối thuộc đoạn này, theo thứ tự trong file.
    blocks: Vec<Block>,
    seed: Option<i32>,
    batch_size: usize,
}

/// Cách đọc một file đã gắn với schema của nó.
struct Opened {
    steps: Vec<Step>,
    missing: Vec<usize>,
    codec: Codec,
    blocks: Vec<Block>,
}

/// File cần đổi lịch hoặc phải báo lỗi lịch thì để Spark, theo `datetimeRebaseSpec`.
fn needs_rebase(header: &container::Header, corrected_by_config: bool) -> bool {
    match header.meta("org.apache.spark.version") {
        Some(version) => {
            version < b"3.0.0".as_slice()
                || header.meta("org.apache.spark.legacyDateTime").is_some()
        }
        None => !corrected_by_config,
    }
}

fn open_file(
    plan: &proto::AvroScan,
    file: &ScanFile,
    fields: &Fields,
    start: u64,
    stop: u64,
) -> Result<Opened> {
    let header = container::read_header(file)?;
    let codec = header.codec()?;
    let unsupported = |reason: &str| EngineError::UnsupportedFile(format!("Avro: {reason}"));
    let json = header
        .meta("avro.schema")
        .ok_or_else(|| unsupported("thiếu schema"))?;
    let root = schema::parse(json).map_err(unsupported)?;
    let Node::Record(declared) = &*root else {
        return Err(unsupported("gốc của schema không phải record"));
    };
    let rules = avro_calendar::file_rules(plan, &header)?;
    let mut mapper = Mapper {
        case_sensitive: plan.case_sensitive,
        maps: plan.map_hash_seed.is_some(),
        calendar: false,
        rebase: rules
            .as_ref()
            .map_or(Rebase::Corrected, |rules| rules.datetime.clone()),
        last_switch: rules.as_ref().map_or(i64::MIN, |rules| rules.last_switch),
    };
    let (steps, missing) = mapper.record(declared, fields, &plan.columns)?;
    if rules.is_none() && mapper.calendar && needs_rebase(&header, plan.rebase_corrected) {
        return Err(unsupported("ngày giờ theo lịch cũ"));
    }
    let blocks = container::blocks(file, &header, codec, start, stop)?;
    if mapper.calendar && mapper.rebase != Rebase::Corrected {
        let record = (steps.as_slice(), missing.as_slice());
        avro_calendar::check_values(file, &header, &blocks, record, fields, plan.map_hash_seed)?;
    }
    Ok(Opened {
        steps,
        missing,
        codec,
        blocks,
    })
}

impl Scan {
    fn open(
        plan: &proto::AvroScan,
        input: ScanInput,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        let ScanInput { split, source } = input;
        let (start, stop, size) = match (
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
        {
            return Err(EngineError::internal(format!(
                "AvroScan có {} cột, {file_columns} cột từ file, {} giá trị phân vùng",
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
        // Spark bỏ qua file không có đuôi .avro khi ignoreExtension tắt
        let opened = if !plan.ignore_extension && !file.path.ends_with(".avro") {
            Opened {
                steps: Vec::new(),
                missing: Vec::new(),
                codec: Codec::Null,
                blocks: Vec::new(),
            }
        } else {
            let read: Fields = fields.iter().take(file_columns).cloned().collect();
            open_file(plan, &file, &read, start, stop)?
        };
        log::debug!("mở {}: đọc {} khối", file.path, opened.blocks.len());
        Ok(Self {
            file,
            schema: Arc::clone(&schema),
            file_columns,
            constants: split.partition_values,
            steps: opened.steps,
            missing: opened.missing,
            codec: opened.codec,
            blocks: opened.blocks,
            seed: plan.map_hash_seed,
            batch_size,
        })
    }

    fn columns(&self) -> Result<Vec<Column>> {
        self.schema
            .fields()
            .iter()
            .take(self.file_columns)
            .map(|field| {
                let data_type: &DataType = field.data_type();
                Column::new(data_type).map_err(|e| self.file.error(e))
            })
            .collect()
    }

    fn assemble(&self, columns: Vec<Column>, rows: usize) -> Result<RecordBatch> {
        let mut arrays = columns
            .into_iter()
            .map(|column| {
                column
                    .finish()
                    .ok_or_else(|| self.file.error("cột giải mã ra sai kiểu"))
            })
            .collect::<Result<Vec<_>>>()?;
        let constants = self.schema.fields().iter().skip(self.file_columns);
        for (field, value) in constants.zip(&self.constants) {
            arrays.push(literal_array(value, field.data_type(), rows)?);
        }
        batch_with_rows(&self.schema, arrays, rows)
    }
}

/// Khối đã giải nén đang đọc dở.
struct Current {
    data: Vec<u8>,
    position: usize,
    remaining: u64,
}

struct Cursor {
    scan: Arc<Scan>,
    next: usize,
    current: Option<Current>,
    reservation: Reservation,
}

impl Cursor {
    fn reserve(&mut self, bytes: usize) -> Result<()> {
        let bytes = bytes
            .checked_next_multiple_of(MEMORY_STEP)
            .unwrap_or(usize::MAX);
        self.reservation.resize(bytes)
    }

    fn load(&mut self, block: Block) -> Result<()> {
        let file = &self.scan.file;
        let data = file.read(block.offset, block.length)?;
        let data = container::decompress(self.scan.codec, data).map_err(|e| file.error(e))?;
        self.reserve(data.len())?;
        self.current = Some(Current {
            data,
            position: 0,
            remaining: block.records,
        });
        Ok(())
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        let scan = Arc::clone(&self.scan);
        let mut columns = scan.columns()?;
        let mut context = Context {
            seed: scan.seed,
            used: 0,
        };
        let limit = scan.batch_size.max(1);
        let mut rows = 0;
        while rows < limit && context.used < BATCH_BYTES {
            if scan.file.source.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            let Some(current) = self.current.as_mut() else {
                let Some(&block) = scan.blocks.get(self.next) else {
                    break;
                };
                self.next += 1;
                self.load(block)?;
                continue;
            };
            let mut input = Input::new(&current.data);
            input
                .take(current.position)
                .map_err(|e| scan.file.error(e))?;
            let mut done = 0;
            while current.remaining > 0
                && rows < limit
                && context.used < BATCH_BYTES
                && done < CANCEL_ROWS
            {
                decode_record(
                    &scan.steps,
                    &scan.missing,
                    &mut input,
                    &mut columns,
                    &mut context,
                )
                .map_err(|e| scan.file.error(e))?;
                current.remaining -= 1;
                rows += 1;
                done += 1;
            }
            current.position = input.position();
            if current.remaining == 0 {
                // Java báo lỗi khi khối còn byte thừa
                if current.position != current.data.len() {
                    return Err(scan.file.error("khối đọc chưa hết dữ liệu"));
                }
                self.current = None;
            }
        }
        if rows == 0 {
            self.reservation.free();
            return Ok(None);
        }
        let held = self
            .current
            .as_ref()
            .map_or(0, |current| current.data.len());
        self.reserve(held.saturating_add(context.used))?;
        scan.assemble(columns, rows).map(Some)
    }
}

/// Toán tử lá đọc đúng một đoạn file Avro.
pub struct AvroScanExec {
    scan: Arc<Scan>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl AvroScanExec {
    /// `schema` gồm các cột đọc từ file rồi tới các cột phân vùng.
    pub fn new(
        plan: &proto::AvroScan,
        input: ScanInput,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        let scan = Scan::open(plan, input, schema, batch_size)?;
        Ok(Self {
            properties: plan_properties(Arc::clone(&scan.schema)),
            scan: Arc::new(scan),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl fmt::Debug for AvroScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AvroScanExec")
            .field("path", &self.scan.file.path)
            .field("blocks", &self.scan.blocks.len())
            .finish_non_exhaustive()
    }
}

impl DisplayAs for AvroScanExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "AvroScanExec: path={}", self.scan.file.path)
    }
}

impl ExecutionPlan for AvroScanExec {
    fn name(&self) -> &str {
        "AvroScanExec"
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
            return Err(EngineError::internal("AvroScanExec không nhận toán tử con").into());
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        if partition != 0 {
            let message = format!("AvroScanExec không có partition {partition}");
            return Err(EngineError::internal(message).into());
        }
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let mut cursor = Some(Cursor {
            scan: Arc::clone(&self.scan),
            next: 0,
            current: None,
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
    use super::*;

    /// Theo `getRebaseSpec` của `DataSourceUtils`: có phiên bản thì bỏ qua cấu hình.
    #[test]
    fn lich_theo_phien_ban_ghi_file() {
        let header = |version: Option<&str>| container::Header {
            metadata: version
                .map(|v| (b"org.apache.spark.version".to_vec(), v.as_bytes().to_vec()))
                .into_iter()
                .collect(),
            sync: [0; container::SYNC],
        };
        assert!(needs_rebase(&header(Some("2.4.8")), true));
        assert!(!needs_rebase(&header(Some("3.5.0")), false));
        assert!(needs_rebase(&header(None), false));
        assert!(!needs_rebase(&header(None), true));
    }
}
