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

//! Toán tử sinh nhiều dòng từ một dòng, tương ứng `GenerateExec` của Spark.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, Int32Array, Int64Array, RecordBatch, UInt32Array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::{interleave, take};
use arrow::datatypes::{DataType, Int64Type, SchemaRef};
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};

use super::{batch_with_rows, plan_properties, Cancellation};
use crate::error::{EngineError, Result};
use crate::expr::{evaluate_prefix, ExprRef};
use crate::proto;
use crate::types::{dynamic_bytes, is_nested};

/// Byte chuỗi và phần tử lồng nhau tối đa của một batch ra, trừ khi một dòng đã lớn hơn.
const OUTPUT_BYTES: usize = 64 << 20;

/// Loại generator của Spark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Generator {
    /// explode và posexplode trên ARRAY.
    Elements,
    /// explode và posexplode trên MAP.
    Entries,
    /// inline trên ARRAY của STRUCT.
    Fields,
    /// stack với số dòng ra của mỗi dòng vào.
    Stack { rows: u32 },
    /// ReplicateRows, biểu thức đầu là số lần lặp.
    Replicate,
    /// json_tuple, biểu thức đầu là chuỗi JSON.
    JsonTuple,
}

impl Generator {
    fn is_collection(self) -> bool {
        matches!(self, Self::Elements | Self::Entries | Self::Fields)
    }
}

/// Phần của toán tử lấy từ kế hoạch.
#[derive(Debug, Clone)]
pub struct GenerateSpec {
    pub generator: Generator,
    /// Một biểu thức ARRAY hoặc MAP, hoặc các đối số của stack và ReplicateRows.
    pub expressions: Vec<ExprRef>,
    /// Vị trí các cột con được giữ lại, đứng đầu đầu ra.
    pub required: Vec<usize>,
    pub outer: bool,
    /// Thêm cột vị trí của posexplode.
    pub position: bool,
}

impl GenerateSpec {
    pub fn from_proto(generate: &proto::Generate, expressions: Vec<ExprRef>) -> Result<Self> {
        use proto::generate::Form;
        let generator = match generate.form() {
            Form::Elements => Generator::Elements,
            Form::Entries => Generator::Entries,
            Form::Fields => Generator::Fields,
            Form::Stack => Generator::Stack {
                rows: generate.stack_rows,
            },
            Form::Replicate => Generator::Replicate,
            Form::JsonTuple => Generator::JsonTuple,
            Form::Unspecified => return Err(EngineError::internal("Generate thiếu dạng")),
        };
        Ok(Self {
            generator,
            expressions,
            required: generate
                .required_columns
                .iter()
                .map(|&i| i as usize)
                .collect(),
            outer: generate.outer,
            position: generate.position,
        })
    }

    /// Kiểu các cột do generator sinh ra, không tính cột vị trí.
    fn generated_types(&self) -> Result<Vec<DataType>> {
        let invalid = || EngineError::internal("biểu thức của Generate không hợp lệ");
        let types: Vec<&DataType> = self.expressions.iter().map(|e| e.data_type()).collect();
        if self.generator.is_collection() {
            let [collection] = types[..] else {
                return Err(invalid());
            };
            return match (self.generator, collection) {
                (Generator::Elements, DataType::List(element)) => {
                    Ok(vec![element.data_type().clone()])
                }
                (Generator::Entries, DataType::Map(entries, _)) => {
                    struct_types(entries.data_type())
                }
                (Generator::Fields, DataType::List(element)) => struct_types(element.data_type()),
                _ => Err(invalid()),
            };
        }
        match self.generator {
            Generator::Stack { rows } if rows > 0 && !types.is_empty() => {
                let width = types.len().div_ceil(rows as usize);
                let same = (width..types.len()).all(|i| types[i] == types[i % width]);
                if !same {
                    return Err(invalid());
                }
                Ok(types[..width].iter().copied().cloned().collect())
            }
            Generator::JsonTuple
                if types.len() > 1 && types.iter().all(|t| **t == DataType::Binary) =>
            {
                Ok(vec![DataType::Binary; types.len() - 1])
            }
            Generator::Replicate if types.first() == Some(&&DataType::Int64) => {
                Ok(types[1..].iter().copied().cloned().collect())
            }
            _ => Err(invalid()),
        }
    }
}

fn struct_types(data_type: &DataType) -> Result<Vec<DataType>> {
    match data_type {
        DataType::Struct(fields) => Ok(fields.iter().map(|f| f.data_type().clone()).collect()),
        other => Err(EngineError::internal(format!(
            "Generate cần STRUCT nhưng nhận {other}"
        ))),
    }
}

/// Giá trị generator của một đoạn dòng vào.
enum Values {
    Collection {
        /// Mảng ARRAY hoặc MAP, chỉ dùng để biết dòng null.
        array: ArrayRef,
        offsets: OffsetBuffer<i32>,
        /// Phần tử của ARRAY hoặc các cặp của MAP, dùng để đo byte.
        items: ArrayRef,
        columns: Vec<ArrayRef>,
        /// Phần tử STRUCT null của inline, mọi trường của nó là null.
        item_nulls: Option<NullBuffer>,
        /// Mảng hằng một dòng dùng cho mọi dòng vào.
        single: bool,
    },
    Stack {
        values: Vec<ArrayRef>,
        width: usize,
        rows: usize,
    },
    Replicate {
        counts: Int64Array,
        values: Vec<ArrayRef>,
    },
}

impl Values {
    fn collection(generator: Generator, array: ArrayRef, single: bool) -> Result<Self> {
        let invalid = || EngineError::internal("Generate nhận sai kiểu ARRAY hoặc MAP");
        let (offsets, items, columns, item_nulls) = if generator == Generator::Entries {
            let map = array.as_map_opt().ok_or_else(invalid)?;
            let entries: ArrayRef = Arc::new(map.entries().clone());
            let columns = map.entries().columns().to_vec();
            (map.offsets().clone(), entries, columns, None)
        } else {
            let list = array.as_list_opt::<i32>().ok_or_else(invalid)?;
            let items = Arc::clone(list.values());
            let (columns, nulls) = if generator == Generator::Fields {
                let fields = items.as_struct_opt().ok_or_else(invalid)?;
                (fields.columns().to_vec(), fields.nulls().cloned())
            } else {
                (vec![Arc::clone(&items)], None)
            };
            (list.offsets().clone(), items, columns, nulls)
        };
        Ok(Self::Collection {
            array,
            offsets,
            items,
            columns,
            item_nulls,
            single,
        })
    }

    /// Số dòng ra của dòng vào `row`, chưa tính outer.
    fn count(&self, row: usize) -> usize {
        match self {
            Self::Collection {
                array,
                offsets,
                single,
                ..
            } => {
                let row = if *single { 0 } else { row };
                // Dòng null có thể vẫn mang khoảng offset rác
                if array.is_null(row) {
                    0
                } else {
                    (offsets[row + 1] - offsets[row]) as usize
                }
            }
            Self::Stack { rows, .. } => *rows,
            Self::Replicate { counts, .. } => {
                if counts.is_null(row) {
                    0
                } else {
                    usize::try_from(counts.value(row)).unwrap_or(0)
                }
            }
        }
    }

    /// Định danh của dòng ra thứ `k`: vị trí phần tử, số thứ tự dòng của stack, hoặc 0.
    fn item(&self, row: usize, k: usize) -> u32 {
        match self {
            Self::Collection {
                offsets, single, ..
            } => (offsets[if *single { 0 } else { row }] as usize + k) as u32,
            Self::Stack { .. } => k as u32,
            Self::Replicate { .. } => 0,
        }
    }

    /// Byte động mà một dòng ra chép từ phần generator.
    fn bytes(&self, row: usize, item: u32) -> usize {
        match self {
            Self::Collection { items, .. } => dynamic_bytes(items.as_ref(), item as usize),
            Self::Stack { values, width, .. } => {
                let start = (item as usize).saturating_mul(*width).min(values.len());
                let end = start.saturating_add(*width).min(values.len());
                total_bytes(values[start..end].iter(), row)
            }
            Self::Replicate { values, .. } => total_bytes(values.iter(), row),
        }
    }

    /// Các cột sinh ra. `items` là None ở dòng bù của outer.
    fn columns(&self, rows: &UInt32Array, items: &[Option<u32>]) -> Result<Vec<ArrayRef>> {
        match self {
            Self::Collection {
                columns,
                item_nulls,
                ..
            } => {
                let valid = |i: u32| item_nulls.as_ref().is_none_or(|n| n.is_valid(i as usize));
                let indices: UInt32Array = items
                    .iter()
                    .map(|item| item.filter(|&i| valid(i)))
                    .collect();
                columns.iter().map(|c| select(c, &indices)).collect()
            }
            Self::Stack { values, width, .. } => (0..*width)
                .map(|column| stack_column(values, *width, column, rows, items))
                .collect(),
            Self::Replicate { values, .. } => {
                let indices: UInt32Array = rows
                    .values()
                    .iter()
                    .zip(items)
                    .map(|(&row, item)| item.map(|_| row))
                    .collect();
                values.iter().map(|v| select(v, &indices)).collect()
            }
        }
    }
}

/// Tổng byte động của một dòng trên nhiều cột.
fn total_bytes<'a>(columns: impl Iterator<Item = &'a ArrayRef>, row: usize) -> usize {
    columns.fold(0, |total, column| {
        total.saturating_add(dynamic_bytes(column.as_ref(), row))
    })
}

/// Cột `column` của stack: dòng thứ k lấy đối số k * width + column, thiếu thì null.
fn stack_column(
    values: &[ArrayRef],
    width: usize,
    column: usize,
    rows: &UInt32Array,
    items: &[Option<u32>],
) -> Result<ArrayRef> {
    let data_type = values
        .get(column)
        .ok_or_else(|| EngineError::internal("stack thiếu đối số"))?
        .data_type();
    let null = new_null_array(data_type, 1);
    let mut sources: Vec<&dyn Array> = vec![null.as_ref()];
    sources.extend(
        values
            .iter()
            .skip(column)
            .step_by(width)
            .map(|v| v.as_ref()),
    );
    let picks: Vec<(usize, usize)> = rows
        .values()
        .iter()
        .zip(items)
        .map(|(&row, item)| match item {
            Some(k) if (*k as usize) < sources.len() - 1 => (*k as usize + 1, row as usize),
            _ => (0, 0),
        })
        .collect();
    Ok(interleave(&sources, &picks)?)
}

/// Lấy các phần tử theo vị trí, vị trí null cho ra null. Đoạn liền nhau thì chỉ cắt, không chép.
fn select(array: &ArrayRef, indices: &UInt32Array) -> Result<ArrayRef> {
    let positions = indices.values();
    let contiguous = indices.null_count() == 0
        && positions
            .windows(2)
            .all(|pair| pair[0].checked_add(1) == Some(pair[1]));
    match positions.first() {
        Some(&first) if contiguous => Ok(array.slice(first as usize, positions.len())),
        _ => Ok(take(array.as_ref(), indices, None)?),
    }
}

/// Phần dùng chung giữa toán tử và stream.
#[derive(Debug)]
struct Program {
    spec: GenerateSpec,
    schema: SchemaRef,
    batch_size: usize,
    output_bytes: usize,
    /// Có cột độ rộng thay đổi nên phải đo byte từng dòng.
    measured: bool,
}

/// Một đoạn dòng vào đang được trả ra dần.
struct Chunk {
    rows: RecordBatch,
    values: Values,
    /// Dòng vào đang xử lý.
    row: usize,
    /// Số dòng ra đã phát của dòng vào đó.
    done: usize,
}

impl Program {
    /// Tính generator cho một đoạn. Lỗi trả kèm thuộc dòng ngay sau các dòng của đoạn.
    fn start(&self, part: &RecordBatch) -> Result<(Chunk, Option<EngineError>)> {
        let generator = self.spec.generator;
        let constant = match &self.spec.expressions[..] {
            [expression] if generator.is_collection() => expression.constant(),
            _ => None,
        };
        let (mut rows, values, mut error) = if let Some(array) = constant {
            let values = Values::collection(generator, Arc::clone(array), true)?;
            (part.num_rows(), values, None)
        } else {
            let prefix = evaluate_prefix(part, |batch| {
                let arrays = self
                    .spec
                    .expressions
                    .iter()
                    .map(|expression| expression.evaluate(batch))
                    .collect::<Result<Vec<_>>>()?;
                Ok((batch.num_rows(), arrays))
            })?;
            let (rows, arrays) = prefix.value;
            (rows, self.values(arrays)?, prefix.error)
        };
        // Range của Scala không chứa quá Int.MaxValue phần tử nên Spark cũng lỗi ở dòng này
        if let Values::Replicate { counts, .. } = &values {
            let too_many =
                |row: &usize| counts.is_valid(*row) && counts.value(*row) > i32::MAX.into();
            if let Some(row) = (0..rows).find(too_many) {
                rows = row;
                error = Some(EngineError::internal(
                    "ReplicateRows không sinh được quá 2147483647 dòng",
                ));
            }
        }
        let chunk = Chunk {
            rows: part.slice(0, rows),
            values,
            row: 0,
            done: 0,
        };
        Ok((chunk, error))
    }

    fn values(&self, mut arrays: Vec<ArrayRef>) -> Result<Values> {
        let missing = || EngineError::internal("Generate thiếu biểu thức");
        Ok(match self.spec.generator {
            Generator::Stack { rows } => Values::Stack {
                width: arrays.len().div_ceil(rows.max(1) as usize),
                rows: rows as usize,
                values: arrays,
            },
            Generator::Replicate => {
                if arrays.is_empty() {
                    return Err(missing());
                }
                let values = arrays.split_off(1);
                let counts = arrays[0]
                    .as_primitive_opt::<Int64Type>()
                    .ok_or_else(missing)?
                    .clone();
                Values::Replicate { counts, values }
            }
            Generator::JsonTuple => {
                let values = crate::expr::json_tuple(&arrays)?;
                Values::Stack {
                    width: values.len(),
                    rows: 1,
                    values,
                }
            }
            generator => Values::collection(generator, arrays.pop().ok_or_else(missing)?, false)?,
        })
    }

    /// Batch ra kế tiếp. Có thể rỗng khi các dòng còn lại không sinh dòng nào.
    fn emit(&self, chunk: &mut Chunk) -> Result<RecordBatch> {
        let mut rows: Vec<u32> = Vec::new();
        let mut items: Vec<Option<u32>> = Vec::new();
        let mut positions: Vec<Option<i32>> = Vec::new();
        let mut bytes = 0_usize;
        'rows: while rows.len() < self.batch_size && chunk.row < chunk.rows.num_rows() {
            let row = chunk.row;
            let count = chunk.values.count(row);
            let padded = count == 0 && self.spec.outer;
            let total = if padded { 1 } else { count };
            let kept = if self.measured {
                let columns = self.spec.required.iter();
                total_bytes(columns.map(|&column| chunk.rows.column(column)), row)
            } else {
                0
            };
            while chunk.done < total && rows.len() < self.batch_size {
                let item = (!padded).then(|| chunk.values.item(row, chunk.done));
                if self.measured {
                    let generated = item.map_or(0, |item| chunk.values.bytes(row, item));
                    let cost = kept.saturating_add(generated);
                    if !rows.is_empty() && bytes.saturating_add(cost) > self.output_bytes {
                        break 'rows;
                    }
                    bytes = bytes.saturating_add(cost);
                }
                // Số dòng của đoạn không quá i32::MAX
                rows.push(row as u32);
                items.push(item);
                if self.spec.position {
                    positions.push((!padded).then_some(chunk.done as i32));
                }
                chunk.done += 1;
            }
            if chunk.done >= total {
                chunk.row += 1;
                chunk.done = 0;
            }
        }
        let len = rows.len();
        if len == 0 {
            return Ok(RecordBatch::new_empty(Arc::clone(&self.schema)));
        }
        let rows = UInt32Array::from(rows);
        let mut columns = self
            .spec
            .required
            .iter()
            .map(|&column| select(chunk.rows.column(column), &rows))
            .collect::<Result<Vec<_>>>()?;
        if self.spec.position {
            columns.push(Arc::new(Int32Array::from(positions)));
        }
        columns.extend(chunk.values.columns(&rows, &items)?);
        batch_with_rows(&self.schema, columns, len)
    }
}

/// Mỗi dòng vào sinh ra không, một hoặc nhiều dòng.
#[derive(Debug)]
pub struct GenerateExec {
    input: Arc<dyn ExecutionPlan>,
    program: Arc<Program>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl GenerateExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        spec: GenerateSpec,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        let child = input.schema();
        if spec.position && !matches!(spec.generator, Generator::Elements | Generator::Entries) {
            return Err(EngineError::internal("chỉ posexplode có cột vị trí"));
        }
        let mut types = Vec::new();
        for &column in &spec.required {
            let field = child.fields().get(column).ok_or_else(|| {
                EngineError::internal(format!("Generate không có cột con {column}"))
            })?;
            types.push(field.data_type().clone());
        }
        if spec.position {
            types.push(DataType::Int32);
        }
        let generated = spec.generated_types()?;
        let measured = types
            .iter()
            .chain(&generated)
            .any(|t| t == &DataType::Binary || is_nested(t));
        types.extend(generated);
        if !schema.fields().iter().map(|f| f.data_type()).eq(&types) {
            return Err(EngineError::internal(
                "cột đầu ra của Generate không khớp generator",
            ));
        }
        let program = Program {
            spec,
            schema: Arc::clone(&schema),
            batch_size: batch_size.max(1),
            output_bytes: OUTPUT_BYTES,
            measured,
        };
        Ok(Self {
            input,
            program: Arc::new(program),
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for GenerateExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "GenerateExec: generator={:?}, outer={}",
            self.program.spec.generator, self.program.spec.outer
        )
    }
}

impl ExecutionPlan for GenerateExec {
    fn name(&self) -> &str {
        "GenerateExec"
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
            (Some(input), true) => Ok(Arc::new(Self::new(
                input,
                self.program.spec.clone(),
                self.schema(),
                self.program.batch_size,
            )?)),
            _ => Err(EngineError::internal("GenerateExec cần đúng một toán tử con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let cancellation = context.session_config().get_extension();
        Ok(Box::pin(GenerateStream {
            program: Arc::clone(&self.program),
            input: Some(self.input.execute(partition, context)?),
            parts: Vec::new(),
            chunk: None,
            pending: None,
            cancellation,
            metrics: BaselineMetrics::new(&self.metrics, partition),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

struct GenerateStream {
    program: Arc<Program>,
    /// Thành None khi đã hết dữ liệu hoặc đã có lỗi.
    input: Option<SendableRecordBatchStream>,
    /// Các phần của batch bị cắt đôi vì kết quả quá lớn, phần đứng trước nằm cuối.
    parts: Vec<RecordBatch>,
    chunk: Option<Chunk>,
    /// Lỗi phải báo sau khi đã trả hết các dòng đứng trước.
    pending: Option<EngineError>,
    cancellation: Option<Arc<Cancellation>>,
    metrics: BaselineMetrics,
}

impl GenerateStream {
    /// Dừng stream sau lỗi.
    fn fail(&mut self, error: EngineError) -> Poll<Option<datafusion_common::Result<RecordBatch>>> {
        self.input = None;
        self.parts.clear();
        self.chunk = None;
        self.pending = None;
        Poll::Ready(Some(Err(error.into())))
    }
}

impl Stream for GenerateStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(chunk) = this.chunk.as_mut() {
                if chunk.row < chunk.rows.num_rows() {
                    // Một mảng rất dài sinh nhiều batch mà không đọc thêm đầu vào
                    if this.cancellation.as_ref().is_some_and(|c| (c.0)()) {
                        return this.fail(EngineError::Cancelled);
                    }
                    let timer = this.metrics.elapsed_compute().timer();
                    let result = this.program.emit(chunk);
                    timer.done();
                    match result {
                        Ok(batch) if batch.num_rows() == 0 => continue,
                        Ok(batch) => {
                            return Poll::Ready(Some(Ok(batch.record_output(&this.metrics))));
                        }
                        Err(error) => return this.fail(error),
                    }
                }
                this.chunk = None;
            }
            if let Some(error) = this.pending.take() {
                return this.fail(error);
            }
            let part = match this.parts.pop() {
                Some(part) => part,
                None => {
                    let Some(input) = this.input.as_mut() else {
                        return Poll::Ready(None);
                    };
                    match ready!(input.poll_next_unpin(cx)) {
                        Some(Ok(batch)) => batch,
                        other => {
                            this.input = None;
                            return Poll::Ready(other);
                        }
                    }
                }
            };
            let timer = this.metrics.elapsed_compute().timer();
            let result = this.program.start(&part);
            timer.done();
            match result {
                Ok((chunk, error)) => {
                    if error.is_some() {
                        this.input = None;
                        this.parts.clear();
                        this.pending = error;
                    }
                    this.chunk = Some(chunk);
                }
                Err(EngineError::BatchTooLarge) if part.num_rows() > 1 => {
                    let half = part.num_rows() / 2;
                    this.parts.push(part.slice(half, part.num_rows() - half));
                    this.parts.push(part.slice(0, half));
                }
                Err(error) => return this.fail(error),
            }
        }
    }
}

impl RecordBatchStream for GenerateStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.program.schema)
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{BinaryArray, ListArray, MapArray, StructArray};
    use arrow::datatypes::{Field, Int32Type, Schema};
    use datafusion_execution::config::SessionConfig;
    use futures::FutureExt;

    use super::*;
    use crate::exec::testing::{run, source};
    use crate::expr::SparkExpr;
    use crate::types::{list_type, map_type, struct_type};

    type Row = (Option<i32>, Option<i32>, Option<i32>);

    #[derive(Debug)]
    struct Column(usize, DataType);

    impl SparkExpr for Column {
        fn data_type(&self) -> &DataType {
            &self.1
        }

        fn can_raise(&self) -> bool {
            false
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            Ok(Arc::clone(batch.column(self.0)))
        }
    }

    /// Trả cột 1, báo lỗi ở dòng đầu tiên có cột 0 âm.
    #[derive(Debug)]
    struct FailOnNegativeId(DataType);

    impl SparkExpr for FailOnNegativeId {
        fn data_type(&self) -> &DataType {
            &self.0
        }

        fn can_raise(&self) -> bool {
            true
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            let ids = batch.column(0).as_primitive::<Int32Type>();
            match (0..ids.len()).find(|&i| ids.is_valid(i) && ids.value(i) < 0) {
                Some(row) => Err(EngineError::at_row(9, row, &[batch.column(0)])),
                None => Ok(Arc::clone(batch.column(1))),
            }
        }
    }

    /// Báo kết quả quá lớn khi batch có hơn một dòng.
    #[derive(Debug)]
    struct OneRowAtATime(DataType);

    impl SparkExpr for OneRowAtATime {
        fn data_type(&self) -> &DataType {
            &self.0
        }

        fn can_raise(&self) -> bool {
            false
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            if batch.num_rows() > 1 {
                return Err(EngineError::BatchTooLarge);
            }
            Ok(Arc::clone(batch.column(1)))
        }
    }

    #[derive(Debug)]
    struct Constant(ArrayRef);

    impl SparkExpr for Constant {
        fn data_type(&self) -> &DataType {
            self.0.data_type()
        }

        fn can_raise(&self) -> bool {
            false
        }

        fn evaluate(&self, _: &RecordBatch) -> Result<ArrayRef> {
            Err(EngineError::internal("hằng không được tính lại"))
        }

        fn constant(&self) -> Option<&ArrayRef> {
            Some(&self.0)
        }
    }

    fn ints(values: Vec<Option<i32>>) -> ArrayRef {
        Arc::new(Int32Array::from(values))
    }

    fn schema_of(types: &[DataType]) -> SchemaRef {
        let fields = types.iter().enumerate();
        let fields: Vec<_> = fields
            .map(|(i, t)| Field::new(format!("c{i}"), t.clone(), true))
            .collect();
        Arc::new(Schema::new(fields))
    }

    fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
        let types: Vec<_> = columns.iter().map(|c| c.data_type().clone()).collect();
        RecordBatch::try_new(schema_of(&types), columns).unwrap()
    }

    fn list(values: ArrayRef, lengths: &[usize], valid: Option<Vec<bool>>) -> ArrayRef {
        let field = Arc::new(Field::new("element", values.data_type().clone(), true));
        let offsets = OffsetBuffer::from_lengths(lengths.iter().copied());
        let nulls = valid.map(NullBuffer::from);
        Arc::new(ListArray::new(field, offsets, values, nulls))
    }

    /// id và mảng: [10, null], [], null (còn khoảng rác), [30].
    fn sample() -> RecordBatch {
        let values = ints(vec![Some(10), None, Some(98), Some(99), Some(30)]);
        let valid = Some(vec![true, true, false, true]);
        batch(vec![
            ints(vec![Some(1), Some(2), Some(3), Some(4)]),
            list(values, &[2, 0, 2, 1], valid),
        ])
    }

    fn spec(generator: Generator, expressions: Vec<ExprRef>) -> GenerateSpec {
        GenerateSpec {
            generator,
            expressions,
            required: vec![0],
            outer: false,
            position: false,
        }
    }

    fn plan(
        input: Vec<RecordBatch>,
        spec: GenerateSpec,
        output: &[DataType],
        batch_size: usize,
    ) -> Arc<dyn ExecutionPlan> {
        let input = source(input[0].schema(), input);
        Arc::new(GenerateExec::new(input, spec, schema_of(output), batch_size).unwrap())
    }

    fn explode(input: Vec<RecordBatch>, outer: bool, batch_size: usize) -> Arc<dyn ExecutionPlan> {
        let expression: ExprRef = Arc::new(Column(1, list_type(DataType::Int32)));
        let spec = GenerateSpec {
            outer,
            position: true,
            ..spec(Generator::Elements, vec![expression])
        };
        let output = [DataType::Int32, DataType::Int32, DataType::Int32];
        plan(input, spec, &output, batch_size)
    }

    fn rows(batches: &[RecordBatch]) -> Vec<Row> {
        let mut output = Vec::new();
        for batch in batches {
            let column = |i: usize| batch.column(i).as_primitive::<Int32Type>();
            let (a, b, c) = (column(0), column(1), column(2));
            let zipped = a.iter().zip(b.iter()).zip(c.iter());
            output.extend(zipped.map(|((a, b), c)| (a, b, c)));
        }
        output
    }

    fn ok(plan: &Arc<dyn ExecutionPlan>) -> Vec<RecordBatch> {
        run(plan).into_iter().map(Result::unwrap).collect()
    }

    const INNER: [Row; 3] = [
        (Some(1), Some(0), Some(10)),
        (Some(1), Some(1), None),
        (Some(4), Some(0), Some(30)),
    ];

    #[test]
    fn mang_null_va_rong_khong_sinh_dong_nao_khi_khong_outer() {
        for batch_size in [1, 2, 3, 1024] {
            let output = ok(&explode(vec![sample()], false, batch_size));
            assert!(output
                .iter()
                .all(|b| (1..=batch_size).contains(&b.num_rows())));
            assert_eq!(rows(&output), INNER);
        }
    }

    #[test]
    fn outer_cho_mot_dong_null_voi_mang_null_hoac_rong() {
        for batch_size in [1, 3, 1024] {
            let output = ok(&explode(vec![sample()], true, batch_size));
            let expected = vec![
                INNER[0],
                INNER[1],
                (Some(2), None, None),
                (Some(3), None, None),
                INNER[2],
            ];
            assert_eq!(rows(&output), expected);
        }
    }

    #[test]
    fn mang_va_batch_bi_slice() {
        let output = ok(&explode(vec![sample().slice(2, 2)], true, 1024));
        assert_eq!(rows(&output), [(Some(3), None, None), INNER[2]]);
        let output = ok(&explode(vec![sample().slice(3, 1)], false, 1024));
        assert_eq!(rows(&output), [INNER[2]]);
    }

    #[test]
    fn batch_khong_sinh_dong_nao_thi_khong_phat_gi() {
        assert!(run(&explode(vec![sample().slice(1, 2)], false, 4)).is_empty());
    }

    #[test]
    fn mang_rat_dai_bi_cat_giua_chung() {
        let values: ArrayRef = Arc::new(Int32Array::from_iter_values(0..10));
        let input = batch(vec![ints(vec![Some(7)]), list(values, &[10], None)]);
        let output = ok(&explode(vec![input], false, 3));
        let sizes: Vec<_> = output.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(sizes, [3, 3, 3, 1]);
        let expected: Vec<Row> = (0..10).map(|i| (Some(7), Some(i), Some(i))).collect();
        assert_eq!(rows(&output), expected);
    }

    #[test]
    fn cat_theo_so_byte_nhung_luon_co_it_nhat_mot_dong() {
        let text: ArrayRef = Arc::new(BinaryArray::from(vec![&[1_u8; 40][..]]));
        let values: ArrayRef = Arc::new(Int32Array::from_iter_values(0..5));
        let input = batch(vec![text, list(values, &[5], None)]);
        let expression: ExprRef = Arc::new(Column(1, list_type(DataType::Int32)));
        let output = schema_of(&[DataType::Binary, DataType::Int32]);
        let spec = spec(Generator::Elements, vec![expression]);
        for (limit, expected) in [(100, vec![2, 2, 1]), (1, vec![1; 5])] {
            // Nguồn chỉ đọc được một lần nên mỗi lượt dựng lại
            let child = source(input.schema(), vec![input.clone()]);
            let mut exec =
                GenerateExec::new(child, spec.clone(), Arc::clone(&output), 1024).unwrap();
            Arc::get_mut(&mut exec.program).unwrap().output_bytes = limit;
            let exec: Arc<dyn ExecutionPlan> = Arc::new(exec);
            let sizes: Vec<_> = ok(&exec).iter().map(RecordBatch::num_rows).collect();
            assert_eq!(sizes, expected);
        }
    }

    #[test]
    fn loi_bieu_thuc_bao_sau_cac_dong_dung_truoc() {
        let values = ints(vec![Some(5), Some(6), Some(7)]);
        let input = batch(vec![
            ints(vec![Some(1), Some(-2), Some(3)]),
            list(values, &[1, 1, 1], None),
        ]);
        let expression: ExprRef = Arc::new(FailOnNegativeId(list_type(DataType::Int32)));
        let spec = spec(Generator::Elements, vec![expression]);
        let output = [DataType::Int32, DataType::Int32];
        let result = run(&plan(vec![input.clone(), input], spec, &output, 1024));
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].as_ref().unwrap().num_rows(), 1);
        assert!(matches!(&result[1], Err(EngineError::Row(e)) if e.expression_id == 9));
    }

    #[test]
    fn ket_qua_qua_lon_thi_cat_doi_batch() {
        let expression: ExprRef = Arc::new(OneRowAtATime(list_type(DataType::Int32)));
        let spec = spec(Generator::Elements, vec![expression]);
        let output = [DataType::Int32, DataType::Int32];
        let output = ok(&plan(vec![sample()], spec, &output, 1024));
        let total: usize = output.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 3);
    }

    #[test]
    fn mang_hang_dung_cho_moi_dong() {
        let constant = list(ints(vec![Some(8), Some(9)]), &[2], None);
        let expression: ExprRef = Arc::new(Constant(constant));
        let spec = spec(Generator::Elements, vec![expression]);
        let output = [DataType::Int32, DataType::Int32];
        let output = ok(&plan(vec![sample()], spec, &output, 3));
        let total: usize = output.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 8);
        assert_eq!(output[1].column(1).as_primitive::<Int32Type>().value(0), 9);
    }

    #[test]
    fn inline_struct_null_cho_moi_truong_null() {
        let element = struct_type(vec![DataType::Int32, DataType::Int32]);
        let DataType::Struct(fields) = element.clone() else {
            unreachable!()
        };
        let columns = vec![ints(vec![Some(1), Some(77)]), ints(vec![Some(2), Some(88)])];
        let valid = Some(NullBuffer::from(vec![true, false]));
        let structs: ArrayRef = Arc::new(StructArray::new(fields, columns, valid));
        let input = batch(vec![ints(vec![Some(5)]), list(structs, &[2], None)]);
        let expression: ExprRef = Arc::new(Column(1, list_type(element)));
        let spec = spec(Generator::Fields, vec![expression]);
        let output = [DataType::Int32, DataType::Int32, DataType::Int32];
        let output = ok(&plan(vec![input], spec, &output, 1024));
        let expected = [(Some(5), Some(1), Some(2)), (Some(5), None, None)];
        assert_eq!(rows(&output), expected);
    }

    #[test]
    fn explode_map_ra_khoa_va_gia_tri() {
        let data_type = map_type(DataType::Int32, DataType::Int32);
        let DataType::Map(entries, _) = data_type.clone() else {
            unreachable!()
        };
        let DataType::Struct(fields) = entries.data_type().clone() else {
            unreachable!()
        };
        let columns = vec![ints(vec![Some(1), Some(2)]), ints(vec![None, Some(4)])];
        let pairs = StructArray::new(fields, columns, None);
        let offsets = OffsetBuffer::from_lengths([2, 0]);
        let map: ArrayRef = Arc::new(MapArray::new(entries, offsets, pairs, None, false));
        let input = batch(vec![ints(vec![Some(9), Some(8)]), map]);
        let expression: ExprRef = Arc::new(Column(1, data_type));
        let spec = GenerateSpec {
            outer: true,
            ..spec(Generator::Entries, vec![expression])
        };
        let output = [DataType::Int32, DataType::Int32, DataType::Int32];
        let output = ok(&plan(vec![input], spec, &output, 2));
        let expected = [
            (Some(9), Some(1), None),
            (Some(9), Some(2), Some(4)),
            (Some(8), None, None),
        ];
        assert_eq!(rows(&output), expected);
    }

    #[test]
    fn stack_chia_theo_dong_va_bu_null() {
        let input = batch(vec![
            ints(vec![Some(1), Some(2)]),
            ints(vec![Some(10), Some(20)]),
            ints(vec![Some(11), None]),
            ints(vec![Some(12), Some(22)]),
        ]);
        let expressions: Vec<ExprRef> = (1..4)
            .map(|i| Arc::new(Column(i, DataType::Int32)) as ExprRef)
            .collect();
        let spec = spec(Generator::Stack { rows: 2 }, expressions);
        let output = [DataType::Int32, DataType::Int32, DataType::Int32];
        let output = ok(&plan(vec![input], spec, &output, 3));
        let expected = [
            (Some(1), Some(10), Some(11)),
            (Some(1), Some(12), None),
            (Some(2), Some(20), None),
            (Some(2), Some(22), None),
        ];
        assert_eq!(rows(&output), expected);
    }

    #[test]
    fn replicate_rows_bo_so_khong_duong_va_loi_khi_qua_lon() {
        let counts: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(2),
            Some(0),
            None,
            Some(-1),
            Some(1),
            Some(i64::MAX),
        ]));
        let input = batch(vec![
            ints((1..=6).map(Some).collect()),
            counts,
            ints((11..=16).map(Some).collect()),
        ]);
        let expressions: Vec<ExprRef> = vec![
            Arc::new(Column(1, DataType::Int64)),
            Arc::new(Column(2, DataType::Int32)),
        ];
        let spec = spec(Generator::Replicate, expressions);
        let output = [DataType::Int32, DataType::Int32];
        let result = run(&plan(vec![input], spec, &output, 1024));
        assert_eq!(result.len(), 2);
        let first = result[0].as_ref().unwrap();
        let ids = first.column(0).as_primitive::<Int32Type>();
        assert_eq!(ids.values().to_vec(), [1, 1, 5]);
        assert!(matches!(result[1], Err(EngineError::Internal(_))));
    }

    #[test]
    fn task_bi_huy_thi_dung() {
        let cancellation = Cancellation(Box::new(|| true));
        let config = SessionConfig::new().with_extension(Arc::new(cancellation));
        let context = Arc::new(TaskContext::default().with_session_config(config));
        let stream = explode(vec![sample()], false, 1)
            .execute(0, context)
            .unwrap();
        let items: Vec<_> = stream.collect::<Vec<_>>().now_or_never().unwrap();
        let items: Vec<_> = items
            .into_iter()
            .map(|item| item.map_err(EngineError::from))
            .collect();
        assert_eq!(items, [Err(EngineError::Cancelled)]);
    }

    #[test]
    fn ke_hoach_sai_bi_tu_choi() {
        let column = || -> ExprRef { Arc::new(Column(0, DataType::Int32)) };
        let cases = [
            spec(Generator::Elements, vec![column()]),
            spec(Generator::Stack { rows: 0 }, vec![column()]),
            spec(Generator::Replicate, vec![column()]),
            spec(Generator::Stack { rows: 1 }, vec![]),
        ];
        for case in cases {
            let input = source(sample().schema(), vec![]);
            let output = schema_of(&[DataType::Int32, DataType::Int32]);
            let result = GenerateExec::new(input, case, output, 8);
            assert!(matches!(result, Err(EngineError::Internal(_))));
        }
    }
}
