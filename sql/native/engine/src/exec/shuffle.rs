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

//! Chia dòng theo partition đích và mã hoá thành thông điệp Arrow IPC cho shuffle.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, Int32Array, Int64Array, RecordBatch};
use arrow::compute::concat;
use arrow::datatypes::{DataType, Int32Type, Int64Type, SchemaRef};
use arrow::ipc::writer::{
    write_message, CompressionContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions,
};
use arrow::ipc::MetadataVersion;
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};

use super::sort::{batch_bytes, chunk_end, gather, reserve};
use super::{batch_with_rows, plan_properties, Cancellation};
use crate::error::{EngineError, Result};
use crate::expr::{evaluate_prefix, ExprRef, Prefix};
use crate::memory::{Reservation, TaskMemory};

/// Giới hạn của một payload: số dòng và số byte chuỗi.
const PAYLOAD_ROWS: usize = 8192;
const PAYLOAD_BYTES: usize = 1 << 20;
/// Một batch ra dừng khi tổng payload đạt mức này.
const OUTPUT_BYTES: usize = 4 << 20;
/// Khoảng của ngưỡng gom dữ liệu trước khi trả ra.
const MIN_BUFFER: usize = 8 << 20;
const MAX_BUFFER: usize = 128 << 20;

#[derive(Debug)]
struct Spec {
    partitions: u32,
    /// Không có thì mọi dòng về partition 0.
    partition_id: Option<ExprRef>,
    /// Băm của từng dòng để tính checksum, không có thì checksum bằng 0.
    row_hash: Option<ExprRef>,
    schema: SchemaRef,
    batch_size: usize,
}

/// Đầu ra là bốn cột: partition INT, payload BINARY, checksum_xor và checksum_sum LONG.
#[derive(Debug)]
pub struct ShuffleWriteExec {
    input: Arc<dyn ExecutionPlan>,
    spec: Arc<Spec>,
    /// Chia xoay vòng theo thứ tự đến, JVM tự cộng vị trí bắt đầu của task.
    round_robin: bool,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl ShuffleWriteExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        partitions: u32,
        partition_id: Option<ExprRef>,
        row_hash: Option<ExprRef>,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        let types: Vec<_> = schema.fields().iter().map(|f| f.data_type()).collect();
        let expected = [
            &DataType::Int32,
            &DataType::Binary,
            &DataType::Int64,
            &DataType::Int64,
        ];
        if types != expected {
            return Err(EngineError::internal(
                "đầu ra của ShuffleWrite phải là INT, BINARY, LONG, LONG",
            ));
        }
        if let Some(expression) = &partition_id {
            if expression.data_type() != &DataType::Int32 || partitions == 0 {
                return Err(EngineError::internal(
                    "ShuffleWrite cần partition_id kiểu INT và số partition lớn hơn 0",
                ));
            }
        }
        if row_hash
            .as_ref()
            .is_some_and(|e| e.data_type() != &DataType::Int64)
        {
            return Err(EngineError::internal("row_hash phải có kiểu LONG"));
        }
        if batch_size == 0 {
            return Err(EngineError::internal("batch_size phải lớn hơn 0"));
        }
        let spec = Spec {
            partitions,
            partition_id,
            row_hash,
            schema: Arc::clone(&schema),
            batch_size,
        };
        Ok(Self {
            input,
            spec: Arc::new(spec),
            round_robin: false,
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Dòng thứ k tính từ 1 về partition k chia dư số partition.
    pub fn with_round_robin(mut self) -> Result<Self> {
        if self.spec.partition_id.is_some() || self.spec.partitions == 0 {
            return Err(EngineError::internal(
                "shuffle xoay vòng không nhận partition_id và cần ít nhất một partition",
            ));
        }
        self.round_robin = true;
        Ok(self)
    }
}

/// Tính biểu thức cho cả batch, lỗi ở dòng nào thì dừng cả task.
fn evaluate_all(expression: &ExprRef, batch: &RecordBatch) -> Result<ArrayRef> {
    let rows = batch.num_rows();
    match evaluate_prefix(batch, |rows| expression.evaluate(rows)) {
        Ok(Prefix { value, error: None }) => Ok(value),
        Ok(Prefix {
            error: Some(error), ..
        }) => Err(error),
        // Kết quả chỉ là một cột số nên ghép lại được, phần quá lớn nằm ở bước trung gian
        Err(EngineError::BatchTooLarge) if rows > 1 => {
            let half = rows / 2;
            let head = evaluate_all(expression, &batch.slice(0, half))?;
            let tail = evaluate_all(expression, &batch.slice(half, rows - half))
                .map_err(|error| error.after(half))?;
            Ok(concat(&[head.as_ref(), tail.as_ref()])?)
        }
        Err(error) => Err(error),
    }
}

impl Spec {
    /// Partition đích của từng dòng.
    fn partition_ids(&self, batch: &RecordBatch) -> Result<Vec<u32>> {
        let Some(expression) = &self.partition_id else {
            return Ok(vec![0; batch.num_rows()]);
        };
        let values = evaluate_all(expression, batch)?;
        let ids = values
            .as_primitive_opt::<Int32Type>()
            .filter(|ids| ids.null_count() == 0)
            .ok_or_else(|| EngineError::internal("partition_id phải là INT khác null"))?;
        ids.values()
            .iter()
            .map(|&id| {
                u32::try_from(id)
                    .ok()
                    .filter(|&id| id < self.partitions)
                    .ok_or_else(|| EngineError::internal(format!("partition {id} ngoài phạm vi")))
            })
            .collect()
    }

    fn row_hashes(&self, batch: &RecordBatch) -> Result<Option<Int64Array>> {
        let Some(expression) = &self.row_hash else {
            return Ok(None);
        };
        let values = evaluate_all(expression, batch)?;
        values
            .as_primitive_opt::<Int64Type>()
            .filter(|hashes| hashes.null_count() == 0)
            .map(|hashes| Some(hashes.clone()))
            .ok_or_else(|| EngineError::internal("row_hash phải là LONG khác null"))
    }
}

/// Các dòng đang gom.
#[derive(Default)]
struct Buffer {
    batches: Vec<RecordBatch>,
    /// Băm dòng theo từng batch, rỗng khi không có row_hash.
    hashes: Vec<Int64Array>,
    /// (partition, batch, dòng) của từng dòng.
    entries: Vec<(u32, u32, u32)>,
    bytes: usize,
}

/// Phần đã gom xong, đang được mã hoá dần.
struct Flush {
    batches: Vec<RecordBatch>,
    hashes: Vec<Int64Array>,
    /// (batch, dòng) xếp theo partition, trong partition theo thứ tự đến.
    picks: Vec<(u32, u32)>,
    /// (partition, vị trí sau dòng cuối trong picks).
    parts: Vec<(u32, usize)>,
    at: usize,
    part: usize,
}

impl Flush {
    fn new(mut buffer: Buffer) -> Self {
        // Cặp (batch, dòng) tăng dần theo thứ tự đến nên sắp không ổn định vẫn giữ thứ tự.
        buffer.entries.sort_unstable();
        let mut picks = Vec::with_capacity(buffer.entries.len());
        let mut parts: Vec<(u32, usize)> = Vec::new();
        for (partition, batch, row) in buffer.entries {
            picks.push((batch, row));
            match parts.last_mut() {
                Some(last) if last.0 == partition => last.1 = picks.len(),
                _ => parts.push((partition, picks.len())),
            }
        }
        Self {
            batches: buffer.batches,
            hashes: buffer.hashes,
            picks,
            parts,
            at: 0,
            part: 0,
        }
    }
}

/// XOR và tổng quay vòng của băm các dòng, không phụ thuộc thứ tự và cách chia payload.
fn checksum(hashes: &[Int64Array], picks: &[(u32, u32)]) -> (i64, i64) {
    if hashes.is_empty() {
        return (0, 0);
    }
    picks.iter().fold((0, 0), |(xor, sum), &(batch, row)| {
        let hash = hashes[batch as usize].value(row as usize);
        (xor ^ hash, sum.wrapping_add(hash))
    })
}

/// Một thông điệp RecordBatch có khung đầy đủ, căn 8 byte, không kèm schema.
fn encode(batch: &RecordBatch, options: &IpcWriteOptions) -> Result<Vec<u8>> {
    let mut tracker = DictionaryTracker::new(false);
    let mut compression = CompressionContext::default();
    let (_, message) =
        IpcDataGenerator::default().encode(batch, &mut tracker, options, &mut compression)?;
    let mut payload = Vec::new();
    write_message(&mut payload, message, options)?;
    Ok(payload)
}

/// Partition xoay vòng của `rows` dòng kế tiếp. `turn` là partition của dòng liền trước.
fn take_turns(turn: &mut u32, partitions: u32, rows: usize) -> Vec<u32> {
    (0..rows)
        .map(|_| {
            // turn luôn nhỏ hơn partitions nên phép cộng không tràn.
            *turn = (*turn + 1) % partitions;
            *turn
        })
        .collect()
}

struct ShuffleStream {
    spec: Arc<Spec>,
    input_schema: SchemaRef,
    /// Thành None khi đã đọc hết hoặc đã có lỗi.
    input: Option<SendableRecordBatchStream>,
    /// Có mặt khi chia xoay vòng.
    turn: Option<u32>,
    buffer: Buffer,
    flush: Option<Flush>,
    threshold: usize,
    options: IpcWriteOptions,
    reservation: Reservation,
    cancellation: Option<Arc<Cancellation>>,
    metrics: BaselineMetrics,
}

impl ShuffleStream {
    fn absorb(&mut self, batch: RecordBatch) -> Result<()> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        let ids = match self.turn.as_mut() {
            Some(turn) => take_turns(turn, self.spec.partitions, rows),
            None => self.spec.partition_ids(&batch)?,
        };
        let hashes = self.spec.row_hashes(&batch)?;
        let index = self.buffer.batches.len() as u32;
        self.buffer
            .entries
            .extend((0..).zip(ids).map(|(row, id)| (id, index, row)));
        let mut per_row = size_of::<(u32, u32, u32)>() + size_of::<(u32, u32)>();
        if let Some(hashes) = hashes {
            per_row += size_of::<i64>();
            self.buffer.hashes.push(hashes);
        }
        self.buffer.bytes = self
            .buffer
            .bytes
            .saturating_add(batch_bytes(&batch))
            .saturating_add(rows.saturating_mul(per_row));
        self.buffer.batches.push(batch);
        // Không xin được thêm bộ nhớ thì trả ra sớm.
        if !reserve(&mut self.reservation, self.buffer.bytes) || self.buffer.bytes >= self.threshold
        {
            self.flush = Some(Flush::new(std::mem::take(&mut self.buffer)));
        }
        Ok(())
    }

    /// Batch ra kế tiếp của phần đang trả, None khi đã hết.
    fn produce(&mut self) -> Result<Option<RecordBatch>> {
        let Some(flush) = self.flush.as_mut() else {
            return Ok(None);
        };
        let mut ids = Vec::new();
        let mut payloads: Vec<Vec<u8>> = Vec::new();
        let mut xors = Vec::new();
        let mut sums = Vec::new();
        let mut bytes = 0_usize;
        while bytes < OUTPUT_BYTES && ids.len() < self.spec.batch_size {
            let Some(&(partition, end)) = flush.parts.get(flush.part) else {
                break;
            };
            let rest = &flush.picks[flush.at..end];
            let count = chunk_end(&flush.batches, rest, PAYLOAD_ROWS, PAYLOAD_BYTES);
            let picks = &rest[..count];
            let chunk = gather(&self.input_schema, &flush.batches, picks)?;
            let payload = encode(&chunk, &self.options)?;
            // Cột BINARY dùng offset 32 bit.
            if payload.len() > i32::MAX as usize - OUTPUT_BYTES {
                return Err(EngineError::internal("một dòng quá lớn để shuffle"));
            }
            let (xor, sum) = checksum(&flush.hashes, picks);
            bytes += payload.len();
            ids.push(partition as i32);
            payloads.push(payload);
            xors.push(xor);
            sums.push(sum);
            flush.at += count;
            if flush.at == end {
                flush.part += 1;
            }
        }
        if ids.is_empty() {
            self.flush = None;
            self.reservation.free();
            return Ok(None);
        }
        let rows = ids.len();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(BinaryArray::from_iter_values(payloads.iter())),
            Arc::new(Int64Array::from(xors)),
            Arc::new(Int64Array::from(sums)),
        ];
        batch_with_rows(&self.spec.schema, columns, rows).map(Some)
    }

    fn stop(&mut self) {
        self.input = None;
        self.flush = None;
        self.buffer = Buffer::default();
        self.reservation.free();
    }
}

impl Stream for ShuffleStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let time = this.metrics.elapsed_compute().clone();
        loop {
            let has_work =
                this.input.is_some() || this.flush.is_some() || !this.buffer.batches.is_empty();
            if !has_work {
                return Poll::Ready(None);
            }
            // Nhiều batch vào có thể chưa sinh batch ra nào nên kiểm tra huỷ ở đây.
            if this.cancellation.as_ref().is_some_and(|c| (c.0)()) {
                this.stop();
                return Poll::Ready(Some(Err(EngineError::Cancelled.into())));
            }
            let result = if this.flush.is_some() {
                let timer = time.timer();
                let produced = this.produce();
                timer.done();
                produced
            } else if let Some(input) = this.input.as_mut() {
                match ready!(input.poll_next_unpin(cx)) {
                    Some(Ok(batch)) => {
                        let timer = time.timer();
                        let absorbed = this.absorb(batch);
                        timer.done();
                        absorbed.map(|()| None)
                    }
                    Some(Err(error)) => {
                        this.stop();
                        return Poll::Ready(Some(Err(error)));
                    }
                    None => {
                        this.input = None;
                        Ok(None)
                    }
                }
            } else {
                this.flush = Some(Flush::new(std::mem::take(&mut this.buffer)));
                Ok(None)
            };
            match result {
                Ok(Some(batch)) => {
                    return Poll::Ready(Some(Ok(batch.record_output(&this.metrics))));
                }
                Ok(None) => {}
                Err(error) => {
                    this.stop();
                    return Poll::Ready(Some(Err(error.into())));
                }
            }
        }
    }
}

impl RecordBatchStream for ShuffleStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.spec.schema)
    }
}

impl DisplayAs for ShuffleWriteExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ShuffleWriteExec: partitions={}", self.spec.partitions)
    }
}

impl ExecutionPlan for ShuffleWriteExec {
    fn name(&self) -> &str {
        "ShuffleWriteExec"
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
            (Some(input), true) => {
                let mut plan = Self::new(
                    input,
                    self.spec.partitions,
                    self.spec.partition_id.clone(),
                    self.spec.row_hash.clone(),
                    self.schema(),
                    self.spec.batch_size,
                )?;
                plan.round_robin = self.round_robin;
                Ok(Arc::new(plan))
            }
            _ => Err(EngineError::internal("ShuffleWriteExec cần đúng một toán tử con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let options =
            IpcWriteOptions::try_new(8, false, MetadataVersion::V5).map_err(EngineError::from)?;
        // Mỗi partition khoảng 1 MB, trong khoảng cho phép.
        let threshold = (self.spec.partitions as usize)
            .saturating_mul(PAYLOAD_BYTES)
            .clamp(MIN_BUFFER, MAX_BUFFER);
        let reservation = TaskMemory::of(&context).reservation();
        let cancellation = context.session_config().get_extension();
        let input = self.input.execute(partition, context)?;
        Ok(Box::pin(ShuffleStream {
            spec: Arc::clone(&self.spec),
            input_schema: self.input.schema(),
            input: Some(input),
            turn: self.round_robin.then_some(0),
            buffer: Buffer::default(),
            flush: None,
            threshold,
            options,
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
    use std::io::Cursor;

    use arrow::datatypes::{Field, Schema};
    use arrow::ipc::reader::StreamReader;
    use arrow::ipc::writer::StreamWriter;
    use datafusion_execution::config::SessionConfig;
    use futures::FutureExt;

    use super::*;
    use crate::exec::testing::{int_batch, int_schema, narrow, source};
    use crate::expr::SparkExpr;

    /// Partition là phần dư của cột đầu cho 3.
    #[derive(Debug)]
    struct Modulo;

    impl SparkExpr for Modulo {
        fn data_type(&self) -> &DataType {
            &DataType::Int32
        }

        fn can_raise(&self) -> bool {
            false
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            let values = batch.column(0).as_primitive::<Int32Type>();
            Ok(Arc::new(values.unary::<_, Int32Type>(|v| v % 3)))
        }
    }

    /// Băm giả đủ lớn để tổng bị tràn.
    fn hash_of(value: i32) -> i64 {
        i64::from(value).wrapping_mul(0x5851_f42d_4c95_7f2d)
    }

    #[derive(Debug)]
    struct Hash;

    impl SparkExpr for Hash {
        fn data_type(&self) -> &DataType {
            &DataType::Int64
        }

        fn can_raise(&self) -> bool {
            false
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            let values = batch.column(0).as_primitive::<Int32Type>();
            Ok(Arc::new(values.unary::<_, Int64Type>(hash_of)))
        }
    }

    fn output_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("partition", DataType::Int32, true),
            Field::new("payload", DataType::Binary, true),
            Field::new("checksum_xor", DataType::Int64, true),
            Field::new("checksum_sum", DataType::Int64, true),
        ]))
    }

    /// Đọc lại payload bằng cách ghép sau thông điệp schema.
    fn decode(payload: &[u8]) -> Vec<i32> {
        let options = IpcWriteOptions::try_new(8, false, MetadataVersion::V5).unwrap();
        let writer =
            StreamWriter::try_new_with_options(Vec::new(), &int_schema(), options).unwrap();
        let mut bytes = writer.get_ref().clone();
        bytes.extend_from_slice(payload);
        StreamReader::try_new(Cursor::new(bytes), None)
            .unwrap()
            .flat_map(|batch| {
                let batch = batch.unwrap();
                batch
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    /// Giá trị và checksum cộng dồn của từng partition trong 3 partition.
    fn collect(plan: ShuffleWriteExec, limit: Option<usize>) -> Vec<(Vec<i32>, i64, i64)> {
        let mut config = SessionConfig::new();
        if let Some(limit) = limit {
            config = config.with_extension(TaskMemory::limited(limit));
        }
        let context = TaskContext::default().with_session_config(config);
        let stream = plan.execute(0, Arc::new(context)).unwrap();
        let mut partitions = vec![(Vec::new(), 0_i64, 0_i64); 3];
        for batch in stream.collect::<Vec<_>>().now_or_never().unwrap() {
            let batch = batch.unwrap();
            let ids = batch.column(0).as_primitive::<Int32Type>();
            let payloads = batch.column(1).as_binary::<i32>();
            let xors = batch.column(2).as_primitive::<Int64Type>();
            let sums = batch.column(3).as_primitive::<Int64Type>();
            for row in 0..batch.num_rows() {
                assert_eq!(payloads.value(row).len() % 8, 0);
                let partition = &mut partitions[ids.value(row) as usize];
                partition.0.extend(decode(payloads.value(row)));
                partition.1 ^= xors.value(row);
                partition.2 = partition.2.wrapping_add(sums.value(row));
            }
        }
        partitions
    }

    fn run(limit: Option<usize>, id: ExprRef) -> Vec<(Vec<i32>, i64, i64)> {
        let batches = (0..10)
            .map(|b| int_batch((b * 30..(b + 1) * 30).map(Some).collect()).slice(1, 29))
            .collect();
        let input = source(int_schema(), batches);
        let plan = ShuffleWriteExec::new(
            input,
            3,
            Some(id),
            Some(Arc::new(Hash)),
            output_schema(),
            4096,
        )
        .unwrap();
        collect(plan, limit)
    }

    #[test]
    fn giu_thu_tu_va_checksum_ke_ca_khi_thieu_bo_nho() {
        let expected: Vec<(Vec<i32>, i64, i64)> = (0..3)
            .map(|p| {
                let values: Vec<i32> = (0..300).filter(|v| v % 30 != 0 && v % 3 == p).collect();
                let xor = values.iter().fold(0, |a, &v| a ^ hash_of(v));
                let sum = values
                    .iter()
                    .fold(0_i64, |a, &v| a.wrapping_add(hash_of(v)));
                (values, xor, sum)
            })
            .collect();
        assert_eq!(run(None, Arc::new(Modulo)), expected);
        assert_eq!(run(Some(64), Arc::new(Modulo)), expected);
        // Biểu thức quá lớn thì tính từng phần của batch
        assert_eq!(run(None, narrow(Arc::new(Modulo), 4)), expected);
    }

    #[test]
    fn xoay_vong_noi_tiep_qua_cac_batch() {
        let batches = vec![
            int_batch(vec![Some(0), Some(1), Some(2), Some(3)]),
            int_batch(vec![Some(4), Some(5), Some(6)]),
        ];
        let input = source(int_schema(), batches);
        let plan = ShuffleWriteExec::new(input, 3, None, None, output_schema(), 4096)
            .and_then(ShuffleWriteExec::with_round_robin)
            .unwrap();
        let values: Vec<Vec<i32>> = collect(plan, None).into_iter().map(|p| p.0).collect();
        assert_eq!(values, [vec![2, 5], vec![0, 3, 6], vec![1, 4]]);
    }
}
