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

//! Mọi bước của `HashAggregateExec` và `SortAggregateExec`. Bước một phần có thể lặp khoá.

mod accumulator;
mod bitmap;
mod bloom;
mod collation_extreme;
mod collect;
mod collect_union;
mod count_min;
mod hash_set;
mod histogram;
mod host;
mod hyperloglog;
mod mode;
mod nested_slots;
mod ordered_list;
mod percentile;
mod quantile;
mod top_by;
mod try_sum;
mod unsafe_format;
mod variant_schema;
mod vector_sum;
mod window_set;

pub(crate) use self::accumulator::{add_comoment, add_moment};
pub use self::collect::buffer_result;
pub(crate) use self::histogram::read as query_histogram;
pub(super) use self::host::next_state;
pub(crate) use self::quantile::query as query_quantiles;
pub(crate) use self::window_set::ScalaSet;

use std::collections::VecDeque;
use std::fmt;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, UInt32Array};
use arrow::compute::{filter, take};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::aggregates::group_values::{new_group_values, GroupValues};
use datafusion_physical_plan::aggregates::order::GroupOrdering;
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};

use self::accumulator::{new_accumulator, Accumulator};
use super::{batch_with_rows, plan_properties, Cancellation};
use crate::error::{EngineError, Result, RowError};
use crate::expr::{evaluate_prefix, evaluate_where, ExprRef, Prefix, SparkExpr};
use crate::memory::{Reservation, TaskMemory};
use crate::proto;
use crate::proto::aggregate_call::Function;
use crate::spill::{SpillDirectory, SpillFile, SpillWriter};

/// Bước một phần vượt mức này thì trả hết các nhóm đang có rồi làm lại từ đầu.
const MEMORY_LIMIT: usize = 128 << 20;
/// Bước cần khoá duy nhất vượt mức này thì đổ ra file, giữ offset chuỗi i32 không tràn.
const UNIQUE_LIMIT: usize = 1 << 30;
/// Xin bộ nhớ theo bước để ít gọi sang JVM.
const RESERVE_STEP: usize = 1 << 20;
/// Số phần khi chia trạng thái theo băm của khoá.
const PARTITIONS: usize = 16;
/// Bộ đệm của các file đang mở, mỗi file 64 KB.
const SPILL_OVERHEAD: usize = PARTITIONS * (64 << 10);
/// Số tầng chia lại tối đa.
const MAX_DEPTH: u32 = 4;
/// Vùng đệm mà các nhóm mới của một lần gộp được chiếm thêm, tính cho hàm có vùng đệm lớn.
const STEP_BYTES: usize = 128 << 20;
/// Số dòng tối đa của một lần ghi file tạm.
const SPILL_ROWS: usize = 1 << 16;

/// Một hàm gộp cùng các đối số đã dựng.
#[derive(Debug, Clone)]
pub struct AggregateCall {
    pub function: Function,
    /// ANSI: SUM số nguyên báo tràn; SUM, AVG trên DECIMAL báo tràn lúc trả kết quả.
    pub mode: proto::EvalMode,
    pub args: Vec<ExprRef>,
    /// Biểu thức Spark dùng để tạo lỗi tràn.
    pub expression_id: u32,
    /// Mệnh đề FILTER, chỉ gộp dòng có điều kiện true.
    pub filter: Option<ExprRef>,
    /// FIRST và LAST bỏ qua null.
    pub ignore_nulls: bool,
    /// SUM và AVG trên DECIMAL chỉ kiểm tra tràn ở cuối.
    pub late_overflow: bool,
    /// Đối số là các cột vùng đệm, gộp vùng đệm thay vì gộp dòng.
    pub merge: bool,
    /// Số bit địa chỉ thanh ghi của HyperLogLog++, chỉ dùng cho đếm gần đúng.
    pub hll_precision: u32,
    /// SUM và AVG trên INTERVAL, tràn luôn báo lỗi.
    pub interval: bool,
    /// Kiểu giá trị trong vùng đệm BINARY của hàm gom, hoặc kiểu kết quả mà JVM trả luôn.
    pub value_type: Option<DataType>,
    /// COLLECT_SET gộp cả tập một lần, bảng chỉ nới theo cỡ của tập được gộp.
    pub bulk_merge: bool,
}

/// Gom đầu vào theo khoá rồi trả vùng đệm.
#[derive(Debug)]
pub struct AggregateExec {
    input: Arc<dyn ExecutionPlan>,
    keys: Vec<ExprRef>,
    calls: Vec<AggregateCall>,
    batch_size: usize,
    memory_limit: usize,
    /// Mỗi khoá chỉ được ra một lần.
    unique_keys: bool,
    /// Đầu vào đã xếp theo khoá, nhóm mới tới thì trả nhóm cũ.
    sorted_input: bool,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl AggregateExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        keys: Vec<ExprRef>,
        calls: Vec<AggregateCall>,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        let mut types = Vec::with_capacity(schema.fields().len());
        for key in &keys {
            if !is_key_type(key.data_type()) {
                return Err(EngineError::internal(format!(
                    "không gộp được theo khoá kiểu {}",
                    key.data_type()
                )));
            }
            types.push(key.data_type().clone());
        }
        for call in &calls {
            if let Some(filter) = &call.filter {
                if filter.data_type() != &DataType::Boolean {
                    return Err(EngineError::internal(format!(
                        "điều kiện FILTER phải là BOOLEAN nhưng là {}",
                        filter.data_type()
                    )));
                }
            }
            types.extend(output_types(call)?);
        }
        let matches = types.len() == schema.fields().len()
            && types
                .iter()
                .zip(schema.fields())
                .all(|(data_type, field)| data_type == field.data_type());
        if !matches {
            return Err(EngineError::internal(format!(
                "cột đầu ra của HashAggregate không khớp khoá và vùng đệm {types:?}"
            )));
        }
        Ok(Self {
            input,
            keys,
            calls,
            batch_size: batch_size.max(1),
            memory_limit: MEMORY_LIMIT,
            unique_keys: false,
            sorted_input: false,
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Bật khi mỗi khoá chỉ được ra một lần.
    pub fn with_unique_keys(mut self, unique_keys: bool) -> Self {
        self.unique_keys = unique_keys;
        // Đối tượng do JVM giữ nằm trên heap nên không được để lớn
        let hosted = self
            .calls
            .iter()
            .any(|call| call.function == Function::Host);
        self.memory_limit = if unique_keys && !hosted {
            UNIQUE_LIMIT
        } else {
            MEMORY_LIMIT
        };
        self
    }

    /// Bật khi các dòng cùng khoá của đầu vào nằm liền nhau.
    pub fn with_sorted_input(mut self, sorted_input: bool) -> Self {
        self.sorted_input = sorted_input;
        self
    }
}

/// Kiểu các cột mà hàm trả ra ngoài, chỉ khác kiểu vùng đệm khi JVM trả luôn kết quả.
fn output_types(call: &AggregateCall) -> Result<Vec<DataType>> {
    match &call.value_type {
        Some(result) if call.function == Function::Host => Ok(vec![result.clone()]),
        _ => Ok(new_accumulator(call)?.1),
    }
}

/// Các khoá rồi tới vùng đệm của mọi hàm, là dạng được đổ ra file tạm.
fn state_schema(output: &SchemaRef, keys: usize, calls: &[AggregateCall]) -> Result<SchemaRef> {
    let mut fields: Vec<_> = output.fields().iter().take(keys).cloned().collect();
    for call in calls {
        for data_type in new_accumulator(call)?.1 {
            let name = format!("s{}", fields.len());
            fields.push(Arc::new(Field::new(name, data_type, true)));
        }
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// Khoá được so theo từng bit, nên JVM chỉ gửi FLOAT và DOUBLE đã chuẩn hoá NaN và số 0 âm.
fn is_key_type(data_type: &DataType) -> bool {
    // ARRAY và STRUCT chứa số thực cũng đã được Spark chuẩn hoá trước
    if crate::types::is_nested(data_type) {
        return crate::expr::keys::KeyEncoder::new(data_type).is_ok();
    }
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Date32
            | DataType::Timestamp(TimeUnit::Microsecond, _)
            | DataType::Binary
    )
}

/// Cột của batch trạng thái đọc lại từ file tạm.
#[derive(Debug)]
struct StateColumn {
    index: usize,
    data_type: DataType,
}

impl SparkExpr for StateColumn {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        false
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        Ok(Arc::clone(batch.column(self.index)))
    }
}

fn evaluate_all(expressions: &[ExprRef], batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
    expressions
        .iter()
        .map(|expression| expression.evaluate(batch))
        .collect()
}

/// Điều kiện FILTER (nếu có) rồi các đối số. Đối số chỉ được tính ở dòng thoả điều kiện.
fn call_inputs(call: &AggregateCall, batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
    let Some(filter) = &call.filter else {
        return evaluate_all(&call.args, batch);
    };
    let condition = filter.evaluate(batch)?;
    let condition = condition
        .as_boolean_opt()
        .ok_or_else(|| EngineError::internal("điều kiện FILTER không phải BOOLEAN"))?;
    // Null cũng là không thoả.
    let mask = match condition.nulls() {
        Some(nulls) => condition.values() & nulls.inner(),
        None => condition.values().clone(),
    };
    let mut inputs: Vec<ArrayRef> = vec![Arc::new(BooleanArray::new(mask.clone(), None))];
    for arg in &call.args {
        inputs.push(evaluate_where(arg.as_ref(), batch, || mask.clone())?);
    }
    Ok(inputs)
}

/// Bỏ các dòng không thoả FILTER trước khi cập nhật. `inputs` bắt đầu bằng mặt nạ không null.
fn update_filtered(
    accumulator: &mut dyn Accumulator,
    inputs: &[ArrayRef],
    ids: Option<&[usize]>,
    rows: usize,
) -> Result<Option<RowError>> {
    let Some((mask, args)) = inputs.split_first() else {
        return Err(EngineError::internal("thiếu điều kiện FILTER"));
    };
    let mask = mask.as_boolean();
    let selected = mask.values().count_set_bits();
    if selected == 0 {
        return Ok(None);
    }
    if selected == rows {
        return accumulator.update(args, ids, rows);
    }
    let args = args
        .iter()
        .map(|arg| filter(arg.as_ref(), mask))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let ids: Option<Vec<usize>> =
        ids.map(|ids| mask.values().set_indices().map(|row| ids[row]).collect());
    let error = accumulator.update(&args, ids.as_deref(), selected)?;
    // Đổi vị trí sau khi lọc về vị trí trong batch.
    Ok(error.map(|error| RowError {
        row: mask
            .values()
            .set_indices()
            .nth(error.row)
            .unwrap_or(error.row),
        ..error
    }))
}

/// Bảng khoá và vùng đệm của một lần chạy.
struct Grouping {
    /// Các khoá và vùng đệm.
    state: SchemaRef,
    /// Dạng trả ra ngoài.
    output: SchemaRef,
    keys: Vec<ExprRef>,
    calls: Vec<AggregateCall>,
    /// Vị trí điều kiện FILTER và đối số của từng hàm trong các cột đã tính.
    ranges: Vec<Range<usize>>,
    /// None khi không có GROUP BY.
    groups: Option<Box<dyn GroupValues>>,
    accumulators: Vec<Box<dyn Accumulator>>,
    /// Số thứ tự nhóm của từng dòng, dùng lại giữa các batch.
    ids: Vec<usize>,
    batch_size: usize,
}

impl Grouping {
    fn new(
        output: SchemaRef,
        keys: Vec<ExprRef>,
        calls: Vec<AggregateCall>,
        batch_size: usize,
    ) -> Result<Self> {
        let state = state_schema(&output, keys.len(), &calls)?;
        let mut ranges = Vec::with_capacity(calls.len());
        let mut start = keys.len();
        for call in &calls {
            let end = start + usize::from(call.filter.is_some()) + call.args.len();
            ranges.push(start..end);
            start = end;
        }
        let mut grouping = Self {
            state,
            output,
            keys,
            calls,
            ranges,
            groups: None,
            accumulators: Vec::new(),
            ids: Vec::new(),
            batch_size,
        };
        grouping.reset()?;
        Ok(grouping)
    }

    /// Phép gộp lại các batch trạng thái do chính `self` trả ra.
    fn merging(&self) -> Result<Self> {
        let fields = self.state.fields();
        let column = |index: usize| -> Result<ExprRef> {
            let field = fields
                .get(index)
                .ok_or_else(|| EngineError::internal("thiếu cột vùng đệm"))?;
            Ok(Arc::new(StateColumn {
                index,
                data_type: field.data_type().clone(),
            }))
        };
        let keys = (0..self.keys.len())
            .map(column)
            .collect::<Result<Vec<_>>>()?;
        let mut start = keys.len();
        let mut calls = Vec::with_capacity(self.calls.len());
        for call in &self.calls {
            let end = start + new_accumulator(call)?.1.len();
            calls.push(AggregateCall {
                args: (start..end).map(column).collect::<Result<_>>()?,
                filter: None,
                merge: true,
                ..call.clone()
            });
            start = end;
        }
        Self::new(Arc::clone(&self.output), keys, calls, self.batch_size)
    }

    /// Bỏ toàn bộ nhóm, giải phóng bộ nhớ.
    fn reset(&mut self) -> Result<()> {
        self.accumulators = self
            .calls
            .iter()
            .map(|call| Ok(new_accumulator(call)?.0))
            .collect::<Result<_>>()?;
        self.ids = Vec::new();
        if self.keys.is_empty() {
            // Không có GROUP BY thì luôn có đúng một nhóm.
            for accumulator in &mut self.accumulators {
                accumulator.resize(1);
            }
        } else {
            let fields = self.state.fields()[..self.keys.len()].to_vec();
            let schema = Arc::new(Schema::new(fields));
            self.groups = Some(new_group_values(schema, &GroupOrdering::None)?);
        }
        Ok(())
    }

    /// Số nhóm theo khoá, 0 khi không có GROUP BY.
    fn len(&self) -> usize {
        self.groups.as_ref().map_or(0, |groups| groups.len())
    }

    /// Số dòng gộp mỗi lần, để các nhóm mới không vượt `STEP_BYTES` trước khi xét bộ nhớ.
    fn step_rows(&self) -> usize {
        let bytes: usize = self.accumulators.iter().map(|a| a.group_bytes()).sum();
        STEP_BYTES
            .checked_div(bytes)
            .map_or(usize::MAX, |rows| rows.max(1))
    }

    /// Bộ nhớ của các nhóm, 0 khi chưa có nhóm nào.
    fn state_bytes(&self) -> usize {
        match &self.groups {
            Some(groups) if !groups.is_empty() => {
                let state: usize = self.accumulators.iter().map(|a| a.size()).sum();
                groups.size() + state
            }
            _ => 0,
        }
    }

    /// Các khoá rồi tới đầu vào của từng hàm, đúng thứ tự Spark tính.
    fn inputs(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
        let mut columns = evaluate_all(&self.keys, batch)?;
        for call in &self.calls {
            columns.extend(call_inputs(call, batch)?);
        }
        Ok(columns)
    }

    /// Gộp một batch. Lỗi trả ra là lỗi Spark gặp đầu tiên khi đi từng dòng.
    fn consume(&mut self, batch: &RecordBatch) -> Result<()> {
        let evaluated = evaluate_prefix(batch, |part| Ok((part.num_rows(), self.inputs(part)?)));
        let Prefix {
            value: (rows, columns),
            error,
        } = match evaluated {
            // Chưa gộp dòng nào nên tính lại được từng nửa
            Err(EngineError::BatchTooLarge) if batch.num_rows() > 1 => {
                let half = batch.num_rows() / 2;
                self.consume(&batch.slice(0, half))?;
                return self
                    .consume(&batch.slice(half, batch.num_rows() - half))
                    .map_err(|error| error.after(half));
            }
            other => other?,
        };
        // Tràn ở các dòng trước dòng lỗi phải được báo trước.
        self.accumulate(&columns, rows, self.calls.len())?;
        let Some(error) = error else {
            return Ok(());
        };
        // Ở chính dòng lỗi, Spark đã cộng xong các hàm đứng trước biểu thức bị lỗi.
        let row = batch.slice(rows, 1);
        if let Ok(mut columns) = evaluate_all(&self.keys, &row) {
            let mut done = 0;
            for call in &self.calls {
                let Ok(inputs) = call_inputs(call, &row) else {
                    break;
                };
                columns.extend(inputs);
                done += 1;
            }
            if done > 0 {
                self.accumulate(&columns, 1, done)
                    .map_err(|error| error.after(rows))?;
            }
        }
        Err(error)
    }

    /// `columns` gồm các khoá và đầu vào của `calls` hàm đầu tiên.
    fn accumulate(&mut self, columns: &[ArrayRef], rows: usize, calls: usize) -> Result<()> {
        if rows == 0 {
            return Ok(());
        }
        let ids = match self.groups.as_mut() {
            Some(groups) => {
                groups.intern(&columns[..self.keys.len()], &mut self.ids)?;
                let len = groups.len();
                for accumulator in &mut self.accumulators {
                    accumulator.resize(len);
                }
                Some(self.ids.as_slice())
            }
            None => None,
        };
        let mut first: Option<RowError> = None;
        // Trên mỗi dòng Spark cập nhật hàm dùng đối tượng JVM sau các hàm khác
        for hosted in [false, true] {
            let functions = self
                .accumulators
                .iter_mut()
                .zip(&self.calls)
                .zip(&self.ranges)
                .take(calls)
                .filter(|((_, call), _)| (call.function == Function::Host) == hosted);
            for ((accumulator, call), range) in functions {
                let inputs = &columns[range.clone()];
                let error = if call.filter.is_some() {
                    update_filtered(accumulator.as_mut(), inputs, ids, rows)?
                } else {
                    accumulator.update(inputs, ids, rows)?
                };
                if let Some(error) = error {
                    // Cùng một dòng thì giữ lỗi của hàm bên trái.
                    if first.as_ref().is_none_or(|found| error.row < found.row) {
                        first = Some(error);
                    }
                }
            }
        }
        first.map_or(Ok(()), |error| Err(EngineError::Row(error)))
    }

    /// Mọi nhóm dưới dạng khoá và vùng đệm, để đổ ra file tạm.
    fn emit_state(&mut self) -> Result<Option<RecordBatch>> {
        self.take(false)
    }

    /// Mọi nhóm trong một batch, None khi chưa có nhóm nào. Sau đó phải `reset` mới gộp tiếp được.
    fn take(&mut self, results: bool) -> Result<Option<RecordBatch>> {
        let (mut columns, rows) = match self.groups.as_mut() {
            Some(groups) => {
                let rows = groups.len();
                // Trả None khi chưa có nhóm nào. Lấy đủ `rows` nhóm tức là lấy tất cả.
                let Some(all) = GroupOrdering::None.oom_emit_to(rows) else {
                    return Ok(None);
                };
                (groups.emit(all)?, rows)
            }
            None => (Vec::new(), 1),
        };
        for accumulator in &mut self.accumulators {
            columns.extend(if results {
                accumulator.finish_results()?
            } else {
                accumulator.finish()?
            });
        }
        let schema = if results { &self.output } else { &self.state };
        Ok(Some(batch_with_rows(schema, columns, rows)?))
    }

    /// Kết quả cắt theo `batch_size`. Có nhóm tràn thì chỉ trả các nhóm trước nó kèm lỗi.
    fn emit(&mut self) -> Result<(Vec<RecordBatch>, Option<EngineError>)> {
        // Cùng một nhóm thì lỗi của hàm bên trái được giữ.
        let failure = self
            .accumulators
            .iter()
            .filter_map(|accumulator| accumulator.failure())
            .min_by_key(|error| error.row);
        let Some(batch) = self.take(true)? else {
            return Ok((Vec::new(), None));
        };
        let rows = failure
            .as_ref()
            .map_or(batch.num_rows(), |error| error.row.min(batch.num_rows()));
        let batches = (0..rows)
            .step_by(self.batch_size)
            .map(|offset| batch.slice(offset, self.batch_size.min(rows - offset)))
            .collect();
        Ok((batches, failure.map(EngineError::Row)))
    }
}

/// Các file tạm đang ghi, mỗi phần băm một file.
struct Buckets {
    writers: Vec<Option<SpillWriter>>,
    /// Tầng chia, cũng là mầm của hàm băm.
    depth: u32,
    _reservation: Reservation,
}

impl Buckets {
    fn new(memory: &Arc<TaskMemory>, depth: u32) -> Result<Self> {
        let mut reservation = memory.reservation();
        // Không có bộ đệm ghi thì không tiến được nữa nên báo hết bộ nhớ.
        reservation.resize(SPILL_OVERHEAD)?;
        Ok(Self {
            writers: (0..PARTITIONS).map(|_| None).collect(),
            depth,
            _reservation: reservation,
        })
    }

    /// Chia các dòng trạng thái theo băm của `keys` cột đầu, giữ thứ tự trong từng phần.
    fn add(
        &mut self,
        state: &RecordBatch,
        keys: usize,
        chunk_rows: usize,
        directory: &SpillDirectory,
    ) -> Result<()> {
        let columns = &state.columns()[..keys];
        let fields = columns
            .iter()
            .map(|column| SortField::new(column.data_type().clone()))
            .collect();
        let rows = RowConverter::new(fields)?.convert_columns(columns)?;
        let mut parts = vec![Vec::new(); PARTITIONS];
        for (index, row) in (0_u32..).zip(rows.iter()) {
            let mut hasher = DefaultHasher::new();
            self.depth.hash(&mut hasher);
            row.as_ref().hash(&mut hasher);
            parts[(hasher.finish() % PARTITIONS as u64) as usize].push(index);
        }
        for (writer, indices) in self.writers.iter_mut().zip(parts) {
            for chunk in indices.chunks(chunk_rows) {
                let picked = UInt32Array::from(chunk.to_vec());
                let columns = state
                    .columns()
                    .iter()
                    .map(|column| take(column.as_ref(), &picked, None))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                let batch = batch_with_rows(&state.schema(), columns, chunk.len())?;
                let writer = match writer {
                    Some(writer) => writer,
                    None => writer.insert(directory.writer(state.schema())?),
                };
                writer.write(&batch)?;
            }
        }
        Ok(())
    }

    /// Các phần có dữ liệu cùng tầng của chúng, phần cuối đứng đầu để `pop` lấy đúng thứ tự.
    fn finish(self) -> Result<Vec<(SpillFile, u32)>> {
        let depth = self.depth + 1;
        self.writers
            .into_iter()
            .rev()
            .flatten()
            .map(|writer| Ok((writer.finish()?, depth)))
            .collect()
    }
}

fn round_up(bytes: usize) -> usize {
    bytes.div_ceil(RESERVE_STEP).saturating_mul(RESERVE_STEP)
}

/// Khoá của nhóm đang mở khi đầu vào đã xếp theo khoá.
struct Sorted {
    converter: RowConverter,
    open: Option<OwnedRow>,
}

struct AggregateStream {
    schema: SchemaRef,
    /// Thành None khi đã hết dữ liệu hoặc đã có lỗi.
    input: Option<SendableRecordBatchStream>,
    /// Phần chưa gộp của batch đang xử lý.
    rest: Option<RecordBatch>,
    grouping: Grouping,
    sorted: Option<Sorted>,
    unique_keys: bool,
    memory_limit: usize,
    memory: Arc<TaskMemory>,
    reservation: Reservation,
    directory: Arc<SpillDirectory>,
    cancellation: Option<Arc<Cancellation>>,
    buckets: Option<Buckets>,
    /// Các phần chờ gộp lại, lấy từ cuối.
    partitions: Vec<(SpillFile, u32)>,
    ready: VecDeque<RecordBatch>,
    /// Lỗi báo sau khi trả hết `ready`.
    pending: Option<EngineError>,
    metrics: BaselineMetrics,
}

impl AggregateStream {
    /// Cắt lấy số dòng gộp được trong một lần, phần còn lại để dành trong `rest`.
    fn cut(&mut self, batch: RecordBatch) -> RecordBatch {
        let step = self.grouping.step_rows();
        if batch.num_rows() <= step {
            return batch;
        }
        self.rest = Some(batch.slice(step, batch.num_rows() - step));
        batch.slice(0, step)
    }

    /// Gộp một batch của toán tử con.
    fn absorb(&mut self, batch: &RecordBatch) -> Result<()> {
        // Không có GROUP BY thì trạng thái chỉ một dòng, không đổ ra file.
        if self.grouping.keys.is_empty() {
            self.grouping.consume(batch)?;
            // Hàm gom danh sách vẫn giữ mọi dòng nên phải xin bộ nhớ
            let states = self.grouping.accumulators.iter();
            let state: usize = states.map(|a| a.size()).sum();
            if state > RESERVE_STEP {
                self.reservation.resize(round_up(state))?;
            }
            return Ok(());
        }
        if let Some(mut sorted) = self.sorted.take() {
            let result = self.absorb_sorted(&mut sorted, batch);
            self.sorted = Some(sorted);
            return result;
        }
        if self.unique_keys && self.grouping.len() > 0 {
            // Xin trước cho trường hợp mỗi dòng là một nhóm mới.
            let growth = batch
                .num_rows()
                .saturating_mul(16 * self.schema.fields().len());
            let needed = self.grouping.state_bytes().saturating_add(growth);
            if !self.reservation.try_resize(round_up(needed)) {
                self.spill(0)?;
            }
        }
        self.grouping.consume(batch)?;
        let state = self.grouping.state_bytes();
        let fits = self.reservation.try_resize(round_up(state));
        if state <= self.memory_limit && fits {
            return Ok(());
        }
        if self.unique_keys {
            return self.spill(0);
        }
        log::debug!(
            "HashAggregate trả sớm {} nhóm do đầy bộ nhớ",
            self.grouping.len()
        );
        self.emit()?;
        self.reservation.free();
        Ok(())
    }

    /// Đầu vào đã xếp: mọi nhóm trước khoá cuối của batch đã đủ dòng nên trả ngay.
    fn absorb_sorted(&mut self, sorted: &mut Sorted, batch: &RecordBatch) -> Result<()> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        // Khoá lỗi thì để consume báo đúng lỗi của dòng đầu tiên.
        let Ok(keys) = evaluate_all(&self.grouping.keys, batch) else {
            return self.grouping.consume(batch);
        };
        let encoded = sorted.converter.convert_columns(&keys)?;
        let last = encoded.row(rows - 1);
        let mut start = rows - 1;
        while start > 0 && encoded.row(start - 1) == last {
            start -= 1;
        }
        // Nhóm đang mở kết thúc ngay khi dòng đầu mang khoá khác.
        let closes = sorted
            .open
            .as_ref()
            .is_some_and(|open| open.row() != encoded.row(0));
        if start > 0 {
            if let Err(error) = self.grouping.consume(&batch.slice(0, start)) {
                let EngineError::Row(error) = error else {
                    return Err(error);
                };
                let end = error.row.min(start - 1);
                let changes = (1..=end)
                    .filter(|&i| encoded.row(i) != encoded.row(i - 1))
                    .count();
                return self.emit_complete(usize::from(closes) + changes, error);
            }
        }
        if start > 0 || closes {
            self.emit()?;
            if self.pending.is_some() {
                return Ok(());
            }
        }
        self.grouping.consume(&batch.slice(start, rows - start))?;
        sorted.open = Some(last.owned());
        let state = self.grouping.state_bytes();
        self.reservation.resize(round_up(state))?;
        Ok(())
    }

    /// Trả `complete` nhóm đứng trước dòng lỗi rồi báo lỗi, như Spark trả từng nhóm một.
    fn emit_complete(&mut self, complete: usize, error: RowError) -> Result<()> {
        let (batches, failure) = self.grouping.emit()?;
        let mut left = complete;
        for batch in batches {
            if left == 0 {
                break;
            }
            let rows = left.min(batch.num_rows());
            self.ready.push_back(batch.slice(0, rows));
            left -= rows;
        }
        // Nhóm tràn đứng trước dòng lỗi thì lỗi của nó được báo.
        Err(failure
            .filter(|_| left > 0)
            .unwrap_or(EngineError::Row(error)))
    }

    /// Chuyển mọi nhóm đang giữ ra file tạm.
    fn spill(&mut self, depth: u32) -> Result<()> {
        let Some(state) = self.grouping.emit_state()? else {
            return Ok(());
        };
        self.grouping.reset()?;
        // Trả trước để có chỗ cho bộ đệm ghi.
        self.reservation.free();
        let mut buckets = match self.buckets.take() {
            Some(buckets) => buckets,
            None => Buckets::new(&self.memory, depth)?,
        };
        let chunk_rows = SPILL_ROWS.min(self.grouping.step_rows());
        buckets.add(
            &state,
            self.grouping.keys.len(),
            chunk_rows,
            &self.directory,
        )?;
        self.buckets = Some(buckets);
        Ok(())
    }

    /// Đưa kết quả vào hàng chờ rồi bắt đầu lại.
    fn emit(&mut self) -> Result<()> {
        let (batches, error) = self.grouping.emit()?;
        self.ready.extend(batches);
        self.pending = error;
        self.grouping.reset()
    }

    fn finish_input(&mut self) -> Result<()> {
        if self.buckets.is_none() {
            self.emit()?;
            self.reservation.free();
            return Ok(());
        }
        self.spill(0)?;
        if let Some(buckets) = self.buckets.take() {
            self.partitions = buckets.finish()?;
        }
        self.grouping = self.grouping.merging()?;
        Ok(())
    }

    /// Gộp lại một phần, không đủ chỗ thì chia tiếp.
    fn merge_partition(&mut self, file: SpillFile, depth: u32) -> Result<()> {
        for batch in file.open()? {
            if self.cancellation.as_ref().is_some_and(|c| (c.0)()) {
                return Err(EngineError::Cancelled);
            }
            // Mỗi batch của file tạm không quá `step_rows` dòng
            self.grouping.consume(&batch?)?;
            let state = self.grouping.state_bytes();
            let fits = self.reservation.try_resize(round_up(state));
            let full = state > self.memory_limit || !fits;
            if full && depth < MAX_DEPTH && self.grouping.len() > 1 {
                self.spill(depth)?;
            } else if !fits {
                self.reservation.resize(round_up(state))?;
            }
        }
        if self.buckets.is_some() {
            self.spill(depth)?;
            if let Some(buckets) = self.buckets.take() {
                self.partitions.extend(buckets.finish()?);
            }
        } else {
            self.emit()?;
            self.reservation.free();
        }
        Ok(())
    }

    /// Bỏ mọi trạng thái sau khi lỗi.
    fn stop(&mut self) {
        self.input = None;
        self.rest = None;
        self.buckets = None;
        self.partitions.clear();
        self.reservation.free();
    }
}

impl Stream for AggregateStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(batch) = this.ready.pop_front() {
                return Poll::Ready(Some(Ok(batch.record_output(&this.metrics))));
            }
            if let Some(error) = this.pending.take() {
                this.stop();
                return Poll::Ready(Some(Err(error.into())));
            }
            let next = match (this.rest.take(), this.input.as_mut()) {
                (Some(batch), _) => Some(Some(Ok(batch))),
                (None, Some(input)) => Some(ready!(input.poll_next_unpin(cx))),
                (None, None) => None,
            };
            // Chỉ đo phần tính của toán tử này, không gồm thời gian đọc toán tử con.
            let elapsed = this.metrics.elapsed_compute().clone();
            let timer = elapsed.timer();
            let result = match next {
                Some(Some(Ok(batch))) => {
                    let part = this.cut(batch);
                    this.absorb(&part)
                }
                Some(Some(Err(error))) => {
                    this.stop();
                    return Poll::Ready(Some(Err(error)));
                }
                Some(None) => {
                    this.input = None;
                    this.finish_input()
                }
                None => match this.partitions.pop() {
                    Some((file, depth)) => this.merge_partition(file, depth),
                    None => return Poll::Ready(None),
                },
            };
            timer.done();
            if let Err(error) = result {
                this.pending = Some(error);
            }
        }
    }
}

impl RecordBatchStream for AggregateStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl DisplayAs for AggregateExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "AggregateExec: keys={}, calls={}, unique_keys={}, sorted_input={}",
            self.keys.len(),
            self.calls.len(),
            self.unique_keys,
            self.sorted_input
        )
    }
}

impl ExecutionPlan for AggregateExec {
    fn name(&self) -> &str {
        "AggregateExec"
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
            (Some(input), true) => Ok(Arc::new(
                Self::new(
                    input,
                    self.keys.clone(),
                    self.calls.clone(),
                    self.schema(),
                    self.batch_size,
                )?
                .with_unique_keys(self.unique_keys)
                .with_sorted_input(self.sorted_input),
            )),
            _ => Err(EngineError::internal("AggregateExec cần đúng một toán tử con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let memory = TaskMemory::of(&context);
        let grouping = Grouping::new(
            self.schema(),
            self.keys.clone(),
            self.calls.clone(),
            self.batch_size,
        )?;
        let sorted = if self.sorted_input && !self.keys.is_empty() {
            let fields = self
                .keys
                .iter()
                .map(|key| SortField::new(key.data_type().clone()))
                .collect();
            Some(Sorted {
                converter: RowConverter::new(fields)?,
                open: None,
            })
        } else {
            None
        };
        Ok(Box::pin(AggregateStream {
            schema: self.schema(),
            grouping,
            sorted,
            unique_keys: self.unique_keys,
            memory_limit: self.memory_limit,
            reservation: memory.reservation(),
            memory,
            directory: SpillDirectory::of(&context),
            cancellation: context.session_config().get_extension(),
            input: Some(self.input.execute(partition, context)?),
            rest: None,
            buckets: None,
            partitions: Vec::new(),
            ready: VecDeque::new(),
            pending: None,
            metrics: BaselineMetrics::new(&self.metrics, partition),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{
        Array, AsArray, BinaryArray, BooleanArray, Decimal128Array, Float64Array, Int32Array,
        Int64Array,
    };
    use arrow::datatypes::{Decimal128Type, Field, Float64Type, Int32Type, Int64Type};

    use super::*;
    use crate::exec::testing::{narrow, run, source};
    use crate::proto::literal::Value;

    /// Đọc một cột, tuỳ chọn báo lỗi ở dòng âm đầu tiên của cột INT.
    #[derive(Debug)]
    struct TestColumn {
        index: usize,
        data_type: DataType,
        fail_negative: bool,
    }

    impl SparkExpr for TestColumn {
        fn data_type(&self) -> &DataType {
            &self.data_type
        }

        fn can_raise(&self) -> bool {
            self.fail_negative
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            let column = batch.column(self.index);
            if self.fail_negative {
                let values = column.as_primitive::<Int32Type>();
                let failed = (0..values.len()).find(|&i| values.is_valid(i) && values.value(i) < 0);
                if let Some(row) = failed {
                    return Err(EngineError::at_row(9, row, &[column]));
                }
            }
            Ok(Arc::clone(column))
        }
    }

    fn column(index: usize, data_type: DataType) -> ExprRef {
        Arc::new(TestColumn {
            index,
            data_type,
            fail_negative: false,
        })
    }

    fn call(function: Function, args: Vec<ExprRef>) -> AggregateCall {
        AggregateCall {
            function,
            mode: proto::EvalMode::Ansi,
            args,
            expression_id: 5,
            filter: None,
            ignore_nulls: false,
            late_overflow: false,
            merge: false,
            hll_precision: 0,
            interval: false,
            bulk_merge: false,
            value_type: None,
        }
    }

    fn doubles(values: Vec<Option<f64>>) -> ArrayRef {
        Arc::new(Float64Array::from(values))
    }

    /// Chạy một batch không GROUP BY và lấy batch kết quả.
    fn single(input: RecordBatch, calls: Vec<AggregateCall>, output: &[DataType]) -> RecordBatch {
        collect(aggregate(vec![input], vec![], calls, output))
            .remove(0)
            .unwrap()
    }

    fn schema(types: &[DataType]) -> SchemaRef {
        let fields: Vec<_> = types
            .iter()
            .enumerate()
            .map(|(i, t)| Field::new(format!("c{i}"), t.clone(), true))
            .collect();
        Arc::new(Schema::new(fields))
    }

    fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
        let types: Vec<_> = columns.iter().map(|c| c.data_type().clone()).collect();
        RecordBatch::try_new(schema(&types), columns).unwrap()
    }

    fn aggregate(
        batches: Vec<RecordBatch>,
        keys: Vec<ExprRef>,
        calls: Vec<AggregateCall>,
        output: &[DataType],
    ) -> AggregateExec {
        let input = source(batches[0].schema(), batches);
        AggregateExec::new(input, keys, calls, schema(output), 1024).unwrap()
    }

    fn collect(plan: AggregateExec) -> Vec<Result<RecordBatch>> {
        let plan: Arc<dyn ExecutionPlan> = Arc::new(plan);
        run(&plan)
    }

    fn ints(values: Vec<Option<i32>>) -> ArrayRef {
        Arc::new(Int32Array::from(values))
    }

    fn longs(values: Vec<Option<i64>>) -> ArrayRef {
        Arc::new(Int64Array::from(values))
    }

    fn texts(values: Vec<Option<&[u8]>>) -> ArrayRef {
        Arc::new(BinaryArray::from(values))
    }

    fn long_column(batch: &RecordBatch, index: usize) -> Vec<Option<i64>> {
        batch
            .column(index)
            .as_primitive::<Int64Type>()
            .iter()
            .collect()
    }

    fn decimals(values: Vec<Option<i128>>) -> ArrayRef {
        let values = Decimal128Array::from(values);
        Arc::new(values.with_precision_and_scale(38, 0).unwrap())
    }

    #[test]
    fn gop_theo_khoa_co_null() {
        use DataType::{Float64, Int32, Int64};
        let input = batch(vec![
            ints(vec![Some(1), None, Some(1), None, Some(2)]),
            ints(vec![Some(4), Some(5), None, Some(7), None]),
        ]);
        let value = || vec![column(1, Int32)];
        let calls = vec![
            call(Function::Count, value()),
            call(Function::Sum, value()),
            call(Function::Min, value()),
            call(Function::Max, value()),
            call(Function::Avg, value()),
            call(Function::Count, vec![]),
        ];
        let output = [Int32, Int64, Int64, Int32, Int32, Float64, Int64, Int64];
        let plan = aggregate(vec![input], vec![column(0, Int32)], calls, &output);
        let result = collect(plan).remove(0).unwrap();
        let expected = batch(vec![
            ints(vec![Some(1), None, Some(2)]),
            longs(vec![Some(1), Some(2), Some(0)]),
            longs(vec![Some(4), Some(12), None]),
            ints(vec![Some(4), Some(5), None]),
            ints(vec![Some(4), Some(7), None]),
            Arc::new(Float64Array::from(vec![4.0, 12.0, 0.0])),
            longs(vec![Some(1), Some(2), Some(0)]),
            longs(vec![Some(2), Some(2), Some(1)]),
        ]);
        assert_eq!(result.columns(), expected.columns());
    }

    #[test]
    fn khong_group_by_thi_dau_vao_rong_van_co_mot_dong() {
        use DataType::{Int32, Int64};
        let input = batch(vec![ints(vec![])]);
        let calls = vec![
            call(Function::Count, vec![]),
            call(Function::Sum, vec![column(0, Int32)]),
        ];
        let plan = aggregate(vec![input], vec![], calls, &[Int64, Int64]);
        let result = collect(plan).remove(0).unwrap();
        assert_eq!(long_column(&result, 0), vec![Some(0)]);
        assert_eq!(long_column(&result, 1), vec![None]);
    }

    #[test]
    fn co_group_by_thi_dau_vao_rong_khong_co_dong() {
        let input = batch(vec![ints(vec![])]);
        let keys = vec![column(0, DataType::Int32)];
        let plan = aggregate(vec![input], keys, vec![], &[DataType::Int32]);
        assert!(collect(plan).is_empty());
    }

    fn overflow_plan(mode: proto::EvalMode) -> AggregateExec {
        let input = batch(vec![longs(vec![Some(i64::MAX), Some(1)])]);
        let sum = AggregateCall {
            mode,
            ..call(Function::Sum, vec![column(0, DataType::Int64)])
        };
        aggregate(vec![input], vec![], vec![sum], &[DataType::Int64])
    }

    #[test]
    fn sum_tran_quay_vong_hoac_bao_loi() {
        let legacy = collect(overflow_plan(proto::EvalMode::Legacy))
            .remove(0)
            .unwrap();
        assert_eq!(long_column(&legacy, 0), vec![Some(i64::MIN)]);

        let operand = |v| proto::Literal {
            value: Some(Value::Integral(v)),
        };
        let expected = EngineError::Row(RowError {
            row: 1,
            expression_id: 5,
            operands: vec![operand(i64::MAX), operand(1)],
        });
        let ansi = collect(overflow_plan(proto::EvalMode::Ansi));
        assert_eq!(ansi, vec![Err(expected)]);
    }

    #[test]
    fn tran_cua_ham_truoc_duoc_bao_thay_loi_doi_so_cung_dong() {
        use DataType::{Int32, Int64};
        let input = batch(vec![
            longs(vec![Some(i64::MAX), Some(1)]),
            ints(vec![Some(1), Some(-1)]),
        ]);
        let failing: ExprRef = Arc::new(TestColumn {
            index: 1,
            data_type: Int32,
            fail_negative: true,
        });
        let calls = vec![
            call(Function::Sum, vec![column(0, Int64)]),
            call(Function::Count, vec![failing]),
        ];
        let plan = aggregate(vec![input], vec![], calls, &[Int64, Int64]);
        let result = collect(plan);
        assert!(matches!(&result[..], [Err(EngineError::Row(e))] if e.expression_id == 5));
    }

    fn legacy(function: Function, args: Vec<ExprRef>) -> AggregateCall {
        AggregateCall {
            mode: proto::EvalMode::Legacy,
            ..call(function, args)
        }
    }

    #[test]
    fn sum_decimal_tran_thanh_null_va_giu_null() {
        let max = 10_i128.pow(38) - 1;
        let decimal = DataType::Decimal128(38, 0);
        let values = [max, 1, -max, 3].map(Some).to_vec();
        let input = batch(vec![
            ints(vec![Some(1), Some(1), Some(1), Some(2)]),
            decimals(values),
        ]);
        let calls = vec![legacy(Function::Sum, vec![column(1, decimal.clone())])];
        let keys = vec![column(0, DataType::Int32)];
        let output = [DataType::Int32, decimal, DataType::Boolean];
        let plan = aggregate(vec![input], keys, calls, &output);
        let result = collect(plan).remove(0).unwrap();
        let sums = result.column(1).as_primitive::<Decimal128Type>();
        assert!(sums.is_null(0));
        assert_eq!(sums.value(1), 3);
        let empty: ArrayRef = Arc::new(BooleanArray::from(vec![false, false]));
        assert_eq!(result.column(2), &empty);
    }

    #[test]
    fn sum_decimal_kiem_tra_tran_o_cuoi() {
        let max = 10_i128.pow(38) - 1;
        let decimal = DataType::Decimal128(38, 0);
        // Tổng trung gian vượt cả i128, chỉ tổng cuối cùng mới quyết định null.
        for (values, expected) in [
            (vec![max, max, -max], Some(max)),
            (vec![max, 1], None),
            (vec![-max, -max, -max, max, max], Some(-max)),
        ] {
            let values = decimals(values.into_iter().map(Some).collect());
            let sum = AggregateCall {
                late_overflow: true,
                ..legacy(Function::Sum, vec![column(0, decimal.clone())])
            };
            let output = [decimal.clone(), DataType::Boolean];
            let plan = aggregate(vec![batch(vec![values])], vec![], vec![sum], &output);
            let result = collect(plan).remove(0).unwrap();
            let sums = result.column(0).as_primitive::<Decimal128Type>();
            assert_eq!(sums.iter().next().unwrap(), expected);
            assert!(!result.column(1).as_boolean().value(0));
        }
    }

    #[test]
    fn gop_vung_dem_decimal_bao_tran_sau_cac_nhom_truoc() {
        let max = 10_i128.pow(38) - 1;
        let decimal = DataType::Decimal128(38, 0);
        // Khoá 1 rỗng, khoá 2 có giá trị, khoá 3 đã tràn ở bước trước.
        let input = batch(vec![
            ints(vec![Some(1), Some(2), Some(3), Some(2)]),
            decimals(vec![Some(0), Some(max - 1), None, Some(1)]),
            Arc::new(BooleanArray::from(vec![true, false, false, false])),
        ]);
        let sum = AggregateCall {
            merge: true,
            ..call(
                Function::Sum,
                vec![column(1, decimal.clone()), column(2, DataType::Boolean)],
            )
        };
        let output = [DataType::Int32, decimal, DataType::Boolean];
        let keys = vec![column(0, DataType::Int32)];
        let plan = aggregate(vec![input], keys, vec![sum], &output).with_unique_keys(true);
        let mut result = collect(plan);
        let failed = result.pop().unwrap().unwrap_err();
        assert_eq!(
            failed,
            EngineError::Row(RowError {
                row: 2,
                expression_id: 5,
                operands: vec![proto::Literal { value: None }],
            })
        );
        let first = result.remove(0).unwrap();
        assert_eq!(first.num_rows(), 2);
        assert_eq!(first.column(1), &decimals(vec![Some(0), Some(max)]));
    }

    #[test]
    fn gop_vung_dem_giong_gop_mot_buoc() {
        use DataType::{Boolean, Float64, Int32, Int64};
        // Vùng đệm của hai phần [1, 2] và [3] cùng một khoá.
        let parts = batch(vec![
            longs(vec![Some(2), Some(1)]),
            doubles(vec![Some(3.0), Some(3.0)]),
            longs(vec![Some(2), Some(1)]),
            ints(vec![Some(1), Some(3)]),
            Arc::new(BooleanArray::from(vec![true, true])),
            doubles(vec![Some(2.0), Some(1.0)]),
            doubles(vec![Some(1.5), Some(3.0)]),
            doubles(vec![Some(0.5), Some(0.0)]),
        ]);
        let merging = |function, args: Vec<(usize, DataType)>| AggregateCall {
            merge: true,
            ..call(
                function,
                args.into_iter().map(|(i, t)| column(i, t)).collect(),
            )
        };
        let calls = vec![
            merging(Function::Count, vec![(0, Int64)]),
            merging(Function::Avg, vec![(1, Float64), (2, Int64)]),
            merging(Function::First, vec![(3, Int32), (4, Boolean)]),
            merging(Function::Last, vec![(3, Int32), (4, Boolean)]),
            merging(
                Function::CentralMoment2,
                vec![(5, Float64), (6, Float64), (7, Float64)],
            ),
        ];
        let output = [
            Int64, Float64, Int64, Int32, Boolean, Int32, Boolean, Float64, Float64, Float64,
        ];
        let result = single(parts, calls, &output);
        assert_eq!(long_column(&result, 0), vec![Some(3)]);
        assert_eq!(result.column(1), &doubles(vec![Some(6.0)]));
        assert_eq!(long_column(&result, 2), vec![Some(3)]);
        assert_eq!(result.column(3), &ints(vec![Some(1)]));
        assert_eq!(result.column(5), &ints(vec![Some(3)]));
        for (index, value) in [(7, 3.0), (8, 2.0), (9, 2.0)] {
            assert_eq!(result.column(index), &doubles(vec![Some(value)]));
        }
    }

    #[test]
    fn do_ra_file_van_tra_moi_khoa_mot_lan() {
        use DataType::{Int32, Int64};
        let input = |from: i32| batch(vec![ints((from..from + 50).map(Some).collect())]);
        let keys = vec![column(0, Int32)];
        let calls = vec![
            call(Function::Count, vec![]),
            call(Function::Sum, vec![column(0, Int32)]),
        ];
        let output = [Int32, Int64, Int64];
        let batches = vec![input(0), input(25), input(0)];
        let mut plan = aggregate(batches, keys, calls, &output).with_unique_keys(true);
        plan.memory_limit = 0;
        let mut rows = Vec::new();
        for result in collect(plan) {
            let batch = result.unwrap();
            let key = batch.column(0).as_primitive::<Int32Type>();
            let count = long_column(&batch, 1);
            let sum = long_column(&batch, 2);
            for i in 0..batch.num_rows() {
                rows.push((key.value(i), count[i], sum[i]));
            }
        }
        rows.sort_unstable();
        let expected: Vec<_> = (0..75)
            .map(|key| {
                let count = match key {
                    0..25 => 2,
                    25..50 => 3,
                    _ => 1,
                };
                (key, Some(count), Some(count * i64::from(key)))
            })
            .collect();
        assert_eq!(rows, expected);
    }

    #[test]
    fn doi_so_qua_lon_thi_gop_tung_phan_cua_batch() {
        use DataType::{Int32, Int64};
        let values = vec![Some(1), Some(2), None, Some(4), Some(5), Some(-6), Some(-7)];
        let sum = |fails: bool| {
            let column = TestColumn {
                index: 0,
                data_type: Int32,
                fail_negative: fails,
            };
            vec![call(Function::Sum, vec![narrow(Arc::new(column), 2)])]
        };
        let input = || batch(vec![ints(values.clone())]);
        let result = single(input(), sum(false), &[Int64]);
        assert_eq!(long_column(&result, 0), [Some(-1)]);
        // Lỗi nằm ở phần sau vẫn mang đúng vị trí trong batch
        let error = collect(aggregate(vec![input()], vec![], sum(true), &[Int64]))
            .remove(0)
            .unwrap_err();
        assert!(matches!(error, EngineError::Row(e) if e.row == 5));
    }

    #[test]
    fn vung_dem_lon_thi_chia_nho_batch() {
        use DataType::{Binary, Int32};
        const ROWS: i32 = 40;
        // Một hàng 2^20 ô, mỗi nhóm chiếm 8 MB kể cả khi không có giá trị
        let sketch = AggregateCall {
            hll_precision: (1 << 24) | (1 << 20),
            ..call(Function::CountMinSketch, vec![column(1, Int32)])
        };
        let columns = vec![
            ints((0..ROWS).map(Some).collect()),
            ints(vec![None; ROWS as usize]),
        ];
        for unique in [false, true] {
            let keys = vec![column(0, Int32)];
            let calls = vec![sketch.clone()];
            let input = vec![batch(columns.clone())];
            let plan = aggregate(input, keys, calls, &[Int32, Binary]).with_unique_keys(unique);
            let batches: Vec<_> = collect(plan).into_iter().map(|b| b.unwrap()).collect();
            // Bước gộp một phần trả sớm nên không batch nào giữ đủ mọi nhóm
            assert_eq!(batches.len() == 1, unique);
            let mut keys: Vec<i32> = batches
                .iter()
                .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
                .collect();
            keys.sort_unstable();
            assert_eq!(keys, (0..ROWS).collect::<Vec<_>>());
        }
    }

    #[test]
    fn min_max_so_thuc_theo_thu_tu_cua_spark() {
        let values: ArrayRef = Arc::new(Float64Array::from(vec![0.0, -0.0, f64::NAN, 1.0]));
        let value = || vec![column(0, DataType::Float64)];
        let calls = vec![call(Function::Min, value()), call(Function::Max, value())];
        let output = [DataType::Float64, DataType::Float64];
        let plan = aggregate(vec![batch(vec![values])], vec![], calls, &output);
        let result = collect(plan).remove(0).unwrap();
        let min = result.column(0).as_primitive::<Float64Type>().value(0);
        // -0.0 bằng 0.0 nên giữ giá trị đến trước.
        assert_eq!(min.to_bits(), 0.0_f64.to_bits());
        assert!(result
            .column(1)
            .as_primitive::<Float64Type>()
            .value(0)
            .is_nan());
    }

    #[test]
    fn day_bo_nho_thi_tra_som_va_khoa_lap_lai() {
        let input = || batch(vec![ints(vec![Some(1), Some(2)])]);
        let keys = vec![column(0, DataType::Int32)];
        let calls = vec![call(Function::Count, vec![])];
        let output = [DataType::Int32, DataType::Int64];
        let mut plan = aggregate(vec![input(), input()], keys, calls, &output);
        plan.memory_limit = 0;
        plan.batch_size = 1;
        let rows: Vec<_> = collect(plan)
            .into_iter()
            .map(|result| {
                let batch = result.unwrap();
                let key = batch.column(0).as_primitive::<Int32Type>().value(0);
                (key, long_column(&batch, 1))
            })
            .collect();
        let one = vec![Some(1)];
        assert_eq!(
            rows,
            vec![
                (1, one.clone()),
                (2, one.clone()),
                (1, one.clone()),
                (2, one)
            ]
        );
    }

    #[test]
    fn khoa_so_thuc_gop_nan_va_null_rieng() {
        let keys = [Some(f64::NAN), None, Some(0.0), Some(f64::NAN), None];
        let keys: ArrayRef = Arc::new(Float64Array::from(keys.to_vec()));
        let output = [DataType::Float64, DataType::Int64];
        let result = collect(aggregate(
            vec![batch(vec![keys])],
            vec![column(0, DataType::Float64)],
            vec![call(Function::Count, vec![])],
            &output,
        ));
        let counts = long_column(result[0].as_ref().unwrap(), 1);
        assert_eq!(counts, vec![Some(2), Some(2), Some(1)]);
    }

    #[test]
    fn filter_loai_dong_va_khong_bao_loi_o_dong_bi_loai() {
        use DataType::{Boolean, Int32, Int64};
        let condition = BooleanArray::from(vec![Some(true), Some(false), None, Some(true)]);
        let input = batch(vec![
            ints(vec![Some(1), Some(-1), Some(-1), Some(4)]),
            Arc::new(condition),
        ]);
        let failing: ExprRef = Arc::new(TestColumn {
            index: 0,
            data_type: Int32,
            fail_negative: true,
        });
        let sum = AggregateCall {
            filter: Some(column(1, Boolean)),
            ..call(Function::Sum, vec![failing])
        };
        let result = single(input, vec![sum], &[Int64]);
        assert_eq!(long_column(&result, 0), vec![Some(5)]);
    }

    #[test]
    fn first_va_last_xu_ly_null() {
        use DataType::{Boolean, Int32};
        let input = batch(vec![ints(vec![None, Some(2), Some(3), None])]);
        let pick = |function, ignore_nulls| AggregateCall {
            ignore_nulls,
            ..call(function, vec![column(0, Int32)])
        };
        let calls = vec![
            pick(Function::First, false),
            pick(Function::Last, false),
            pick(Function::First, true),
            pick(Function::Last, true),
        ];
        let output = [
            Int32, Boolean, Int32, Boolean, Int32, Boolean, Int32, Boolean,
        ];
        let result = single(input, calls, &output);
        let set: ArrayRef = Arc::new(BooleanArray::from(vec![true]));
        for (index, value) in [None, None, Some(2), Some(3)].into_iter().enumerate() {
            assert_eq!(result.column(2 * index), &ints(vec![value]));
            assert_eq!(result.column(2 * index + 1), &set);
        }
    }

    #[test]
    fn phep_bit_va_max_by_min_by() {
        use DataType::Int32;
        let input = batch(vec![
            ints(vec![Some(6), Some(3), None, None]),
            ints(vec![Some(10), Some(20), Some(30), Some(40)]),
            ints(vec![Some(1), Some(5), Some(5), None]),
        ]);
        let bit = |function| call(function, vec![column(0, Int32)]);
        let by = |function| call(function, vec![column(1, Int32), column(2, Int32)]);
        let calls = vec![
            bit(Function::BitAnd),
            bit(Function::BitOr),
            bit(Function::BitXor),
            by(Function::MaxBy),
            by(Function::MinBy),
        ];
        let result = single(input, calls, &vec![Int32; 7]);
        let values = [2, 7, 5, 30, 5, 10, 1];
        for (index, value) in values.into_iter().enumerate() {
            assert_eq!(result.column(index), &ints(vec![Some(value)]));
        }
    }

    #[test]
    fn moment_va_tuong_quan() {
        use DataType::Float64;
        let input = batch(vec![
            doubles(vec![Some(1.0), None, Some(2.0), Some(3.0)]),
            doubles(vec![Some(2.0), Some(9.0), Some(4.0), Some(6.0)]),
        ]);
        let calls = vec![
            call(Function::CentralMoment4, vec![column(0, Float64)]),
            call(
                Function::Correlation,
                vec![column(0, Float64), column(1, Float64)],
            ),
        ];
        let result = single(input, calls, &vec![Float64; 11]);
        let expected = [3.0, 2.0, 2.0, 0.0, 2.0, 3.0, 2.0, 4.0, 4.0, 2.0, 8.0];
        for (index, value) in expected.into_iter().enumerate() {
            assert_eq!(result.column(index), &doubles(vec![Some(value)]));
        }
    }

    #[test]
    fn hoi_quy_chi_tinh_cap_khac_null() {
        use DataType::Float64;
        let input = batch(vec![
            doubles(vec![Some(1.0), Some(7.0), Some(2.0), None, Some(3.0)]),
            doubles(vec![Some(2.0), None, Some(4.0), Some(9.0), Some(6.0)]),
        ]);
        let calls = vec![call(
            Function::Regression,
            vec![column(0, Float64), column(1, Float64)],
        )];
        let result = single(input, calls, &vec![Float64; 7]);
        let expected = [3.0, 2.0, 4.0, 4.0, 3.0, 2.0, 2.0];
        for (index, value) in expected.into_iter().enumerate() {
            assert_eq!(result.column(index), &doubles(vec![Some(value)]));
        }
    }

    #[test]
    fn gop_chuoi_so_theo_byte_khong_dau() {
        use DataType::{Binary, Boolean, Int32};
        let input = batch(vec![
            texts(vec![Some(b"ab"), None, Some(b"\xff"), Some(b"a")]),
            ints(vec![Some(2), Some(9), Some(1), Some(2)]),
        ]);
        let value = || vec![column(0, Binary)];
        let calls = vec![
            call(Function::Min, value()),
            call(Function::Max, value()),
            call(Function::First, value()),
            call(Function::MaxBy, vec![column(1, Int32), column(0, Binary)]),
            call(Function::MinBy, vec![column(0, Binary), column(1, Int32)]),
        ];
        let output = [
            Binary, Binary, Binary, Boolean, Int32, Binary, Binary, Int32,
        ];
        let result = single(input, calls, &output);
        assert_eq!(result.column(0), &texts(vec![Some(b"a")]));
        assert_eq!(result.column(1), &texts(vec![Some(b"\xff")]));
        assert_eq!(result.column(2), &texts(vec![Some(b"ab")]));
        assert_eq!(result.column(4), &ints(vec![Some(1)]));
        assert_eq!(result.column(5), &texts(vec![Some(b"\xff")]));
        assert_eq!(result.column(6), &texts(vec![Some(b"\xff")]));
    }

    #[test]
    fn chuoi_do_ra_file_van_dung() {
        use DataType::{Binary, Int32};
        let input = |value: &'static [u8]| {
            batch(vec![
                ints(vec![Some(1), Some(2)]),
                texts(vec![Some(value), None]),
            ])
        };
        let calls = vec![call(Function::Max, vec![column(1, Binary)])];
        let batches = vec![input(b"b"), input(b"c"), input(b"a")];
        let keys = vec![column(0, Int32)];
        let mut plan = aggregate(batches, keys, calls, &[Int32, Binary]).with_unique_keys(true);
        plan.memory_limit = 0;
        let mut rows = Vec::new();
        for result in collect(plan) {
            let batch = result.unwrap();
            let key = batch.column(0).as_primitive::<Int32Type>();
            let value = batch.column(1).as_binary::<i32>();
            for i in 0..batch.num_rows() {
                let value = value.is_valid(i).then(|| value.value(i).to_vec());
                rows.push((key.value(i), value));
            }
        }
        rows.sort_unstable();
        assert_eq!(rows, vec![(1, Some(b"c".to_vec())), (2, None)]);
    }

    #[test]
    fn dau_vao_da_xep_tra_tung_nhom_dung_thu_tu() {
        use DataType::{Int32, Int64};
        let input = |values: &[i32]| batch(vec![ints(values.iter().copied().map(Some).collect())]);
        let batches = vec![
            input(&[1, 1, 2]),
            input(&[2, 3, 3]),
            input(&[3]),
            input(&[4]),
        ];
        let calls = vec![call(Function::Count, vec![])];
        let keys = vec![column(0, Int32)];
        let plan = aggregate(batches, keys, calls, &[Int32, Int64]).with_sorted_input(true);
        let mut rows = Vec::new();
        for result in collect(plan) {
            let batch = result.unwrap();
            let key = batch.column(0).as_primitive::<Int32Type>();
            let count = long_column(&batch, 1);
            rows.extend(key.values().iter().copied().zip(count));
        }
        let expected = vec![(1, Some(2)), (2, Some(2)), (3, Some(3)), (4, Some(1))];
        assert_eq!(rows, expected);
    }

    #[test]
    fn dau_vao_da_xep_tra_nhom_truoc_dong_loi() {
        use DataType::{Int32, Int64};
        let input = batch(vec![
            ints(vec![Some(1), Some(2), Some(3)]),
            ints(vec![Some(1), Some(-1), Some(1)]),
        ]);
        let failing: ExprRef = Arc::new(TestColumn {
            index: 1,
            data_type: Int32,
            fail_negative: true,
        });
        let calls = vec![call(Function::Count, vec![failing])];
        let keys = vec![column(0, Int32)];
        let plan = aggregate(vec![input], keys, calls, &[Int32, Int64]).with_sorted_input(true);
        let result = collect(plan);
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].as_ref().unwrap().num_rows(), 1);
        assert!(result[1].is_err());
    }

    #[test]
    fn kieu_khong_hop_le_bi_tu_choi() {
        let build = |keys, calls, output: &[DataType]| {
            let input = source(schema(&[DataType::Null, DataType::Float64]), vec![]);
            AggregateExec::new(input, keys, calls, schema(output), 10).is_err()
        };
        assert!(build(
            vec![column(0, DataType::Null)],
            vec![],
            &[DataType::Null]
        ));
        let double = column(1, DataType::Float64);
        assert!(build(vec![double], vec![], &[DataType::Float32]));
        let count = vec![call(Function::Count, vec![])];
        assert!(build(vec![], count, &[DataType::Int32]));
        let sum = vec![call(Function::Sum, vec![])];
        assert!(build(vec![], sum, &[DataType::Float64]));
    }
}
