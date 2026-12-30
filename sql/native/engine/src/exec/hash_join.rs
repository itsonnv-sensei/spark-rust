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

//! Broadcast join: kết quả theo thứ tự dòng quét rồi tới dòng dựng. Nối lồng dùng khoá hằng.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion_execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};

use super::join_table::{row_bytes, widest_row, JoinTable, NO_ROW};
use super::loop_join::stopping_mask;
use super::{batch_with_rows, plan_properties, Cancellation};
use crate::error::{EngineError, Result};
use crate::expr::{evaluate_prefix, ExprRef, Prefix};
use crate::proto::hash_join::Type as JoinType;

/// Byte chuỗi của một batch ra. Một dòng khớp nhiều lần có thể nhân chuỗi lên quá 2 GiB.
const OUTPUT_BYTES: usize = 64 << 20;

/// Phần của phép nối lấy từ kế hoạch.
#[derive(Debug, Clone)]
pub struct JoinSpec {
    pub join_type: JoinType,
    /// Khoá tính trên bên quét.
    pub keys: Vec<ExprRef>,
    /// Cột bên dựng đứng trước, chỉ có nghĩa với INNER và OUTER.
    pub build_first: bool,
    /// Điều kiện phụ trên các cột của `JoinTable::pair_schema`.
    pub condition: Option<ExprRef>,
}

#[derive(Debug)]
struct Join {
    table: Arc<JoinTable>,
    spec: JoinSpec,
    pair_schema: SchemaRef,
    schema: SchemaRef,
    batch_size: usize,
    output_bytes: usize,
    /// Anti join của NOT IN: null ở một trong hai bên làm dòng bị loại.
    null_aware: bool,
    /// Left single join: mã lỗi khi một dòng quét khớp quá một dòng.
    single: Option<u32>,
}

/// Con duy nhất là bên quét.
#[derive(Debug)]
pub struct HashJoinExec {
    input: Arc<dyn ExecutionPlan>,
    join: Arc<Join>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl HashJoinExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        table: Arc<JoinTable>,
        spec: JoinSpec,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        let probe = input.schema();
        if batch_size == 0 {
            return Err(EngineError::internal(
                "batch_size của HashJoin phải lớn hơn 0",
            ));
        }
        let key_types = spec.keys.iter().map(|key| key.data_type());
        if spec.keys.len() != table.key_types().len() || !key_types.eq(table.key_types()) {
            return Err(EngineError::internal(
                "khoá bên quét không khớp số lượng hoặc kiểu khoá của bảng",
            ));
        }
        if let Some(condition) = &spec.condition {
            if condition.data_type() != &DataType::Boolean {
                return Err(EngineError::internal(format!(
                    "điều kiện của HashJoin có kiểu {} thay vì Boolean",
                    condition.data_type()
                )));
            }
        }
        check_output(spec.join_type, spec.build_first, &probe, &table, &schema)?;
        let pair_schema = table.pair_schema(&probe);
        Ok(Self {
            input,
            properties: plan_properties(Arc::clone(&schema)),
            join: Arc::new(Join {
                table,
                spec,
                pair_schema,
                schema,
                batch_size,
                output_bytes: OUTPUT_BYTES,
                null_aware: false,
                single: None,
            }),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Bật ngữ nghĩa NOT IN. Chỉ hợp lệ cho ANTI một khoá không có điều kiện phụ.
    pub fn with_null_aware(mut self, null_aware: bool) -> Result<Self> {
        if !null_aware {
            return Ok(self);
        }
        let spec = &self.join.spec;
        if spec.join_type != JoinType::Anti || spec.keys.len() != 1 || spec.condition.is_some() {
            return Err(EngineError::internal(
                "null aware chỉ dùng cho ANTI một khoá không điều kiện",
            ));
        }
        Arc::get_mut(&mut self.join)
            .ok_or_else(|| EngineError::internal("HashJoinExec đã chạy"))?
            .null_aware = true;
        Ok(self)
    }

    /// Left single join: cặp khớp thứ hai của một dòng quét là lỗi.
    pub fn with_single(mut self, expression_id: Option<u32>) -> Result<Self> {
        if expression_id.is_some() && self.join.spec.join_type != JoinType::Outer {
            return Err(EngineError::internal("left single join phải là OUTER"));
        }
        Arc::get_mut(&mut self.join)
            .ok_or_else(|| EngineError::internal("HashJoinExec đã chạy"))?
            .single = expression_id;
        Ok(self)
    }
}

/// Kiểu các cột đầu ra phải đúng theo loại nối.
fn check_output(
    join_type: JoinType,
    build_first: bool,
    probe: &SchemaRef,
    table: &JoinTable,
    schema: &SchemaRef,
) -> Result<()> {
    fn types(schema: &Schema) -> impl Iterator<Item = &DataType> {
        schema.fields().iter().map(|field| field.data_type())
    }
    let build = table.schema();
    let expected: Vec<&DataType> = match join_type {
        JoinType::Inner | JoinType::Outer if build_first => {
            types(build).chain(types(probe)).collect()
        }
        JoinType::Inner | JoinType::Outer => types(probe).chain(types(build)).collect(),
        JoinType::Semi | JoinType::Anti => types(probe).collect(),
        JoinType::Existence => types(probe).chain([&DataType::Boolean]).collect(),
        JoinType::Unspecified => return Err(EngineError::internal("loại nối rỗng")),
    };
    if !types(schema).eq(expected) {
        return Err(EngineError::internal(
            "cột đầu ra của HashJoin không khớp hai bên",
        ));
    }
    Ok(())
}

/// Trạng thái của batch bên quét đang xử lý.
struct Probe {
    /// Đã cắt bỏ từ dòng lỗi khoá trở đi.
    batch: RecordBatch,
    /// Dòng khớp đầu tiên của từng dòng quét.
    heads: Vec<u32>,
    /// Một batch ra đủ dòng có thể vượt giới hạn byte nên phải đo từng cặp.
    measured: bool,
    row: usize,
    /// Dòng dựng kế tiếp của `row`, NO_ROW khi chưa bắt đầu.
    cursor: u32,
    /// `row` đã có cặp thoả điều kiện.
    matched: bool,
    /// Lỗi khoá, báo sau khi trả hết kết quả của các dòng trước.
    error: Option<EngineError>,
}

impl Probe {
    /// Batch không cần tính khoá nên không phải đo byte và không có lỗi.
    fn without_keys(batch: RecordBatch, heads: Vec<u32>) -> Self {
        Self {
            batch,
            heads,
            measured: false,
            row: 0,
            cursor: NO_ROW,
            matched: false,
            error: None,
        }
    }
}

/// Các dòng kết quả đang gom.
#[derive(Default)]
struct Selected {
    probe: Vec<u32>,
    /// NO_ROW cho cột bên dựng null. Chỉ dùng cho INNER và OUTER.
    build: Vec<u32>,
    /// Chỉ dùng cho EXISTENCE.
    exists: Vec<bool>,
}

impl Selected {
    fn pair(&mut self, probe: u32, build: u32) {
        self.probe.push(probe);
        self.build.push(build);
    }

    /// Phần kết quả chỉ biết được sau khi đã xét hết các cặp của dòng quét.
    fn finish_row(&mut self, join_type: JoinType, row: u32, matched: bool) {
        match join_type {
            JoinType::Outer if !matched => self.pair(row, NO_ROW),
            JoinType::Semi if matched => self.probe.push(row),
            JoinType::Anti if !matched => self.probe.push(row),
            JoinType::Existence => {
                self.probe.push(row);
                self.exists.push(matched);
            }
            _ => {}
        }
    }
}

impl Join {
    /// Tính khoá và tìm trong bảng cho cả batch bên quét.
    fn prepare(&self, batch: &RecordBatch) -> Result<Probe> {
        // Bên dựng của NOT IN có null thì không dòng nào ra và Spark không tính khoá
        if self.null_aware && self.table.has_null_key() {
            return Ok(Probe::without_keys(batch.slice(0, 0), Vec::new()));
        }
        // Spark không tính khoá trong trường hợp này nên khoá lỗi cũng không được báo.
        let skips_keys = matches!(
            self.spec.join_type,
            JoinType::Inner | JoinType::Semi | JoinType::Anti
        );
        if skips_keys && self.table.known_empty() {
            let heads = vec![NO_ROW; batch.num_rows()];
            return Ok(Probe::without_keys(batch.clone(), heads));
        }
        let prefix = evaluate_prefix(batch, |rows| {
            let columns = self
                .spec
                .keys
                .iter()
                .map(|key| key.evaluate(rows))
                .collect::<Result<Vec<_>>>()?;
            Ok((rows.num_rows(), columns))
        })?;
        let (rows, columns) = prefix.value;
        let widest = self.table.widest().saturating_add(widest_row(batch));
        let mut heads = self.table.lookup(&columns, rows)?;
        if self.null_aware {
            // Khoá null bên quét không bao giờ ra nên đánh dấu như đã khớp
            if let Some(nulls) = columns.first().and_then(|column| column.logical_nulls()) {
                for (row, head) in heads.iter_mut().enumerate() {
                    if nulls.is_null(row) {
                        *head = 0;
                    }
                }
            }
        }
        Ok(Probe {
            batch: batch.slice(0, rows),
            heads,
            measured: widest.saturating_mul(self.batch_size) > self.output_bytes,
            row: 0,
            cursor: NO_ROW,
            matched: false,
            error: prefix.error,
        })
    }

    /// Sinh batch kết quả kế tiếp, kèm lỗi điều kiện nếu gặp.
    fn step(&self, probe: &mut Probe) -> Result<Prefix<RecordBatch>> {
        let join_type = self.spec.join_type;
        let pairs_output = matches!(join_type, JoinType::Inner | JoinType::Outer);
        let mut selected = Selected::default();
        let mut error = None;
        match &self.spec.condition {
            // Chỉ cần biết có khớp hay không nên không sinh cặp.
            None if !pairs_output => {
                for (row, &head) in (0..).zip(&probe.heads) {
                    selected.finish_row(join_type, row, head != NO_ROW);
                }
                probe.row = probe.heads.len();
            }
            None => {
                let (mut rows, mut builds) = self.candidates(probe);
                if let Some(id) = self.single {
                    for index in 0..rows.len() {
                        let build = builds[index];
                        if build != NO_ROW && probe.matched {
                            error = Some(EngineError::at_row(id, rows[index] as usize, &[]));
                            rows.truncate(index);
                            builds.truncate(index);
                            break;
                        }
                        probe.matched = build != NO_ROW && self.table.next_row(build) != NO_ROW;
                    }
                }
                (selected.probe, selected.build) = (rows, builds);
            }
            Some(condition) => {
                let (rows, builds) = self.candidates(probe);
                let (pair_rows, pair_builds): (Vec<u32>, Vec<u32>) = rows
                    .iter()
                    .zip(&builds)
                    .filter(|(_, &build)| build != NO_ROW)
                    .map(|(&row, &build)| (row, build))
                    .unzip();
                let mut columns = take_probe(&probe.batch, &pair_rows)?;
                columns.extend(self.table.take(&pair_builds)?);
                let pairs = batch_with_rows(&self.pair_schema, columns, pair_rows.len())?;
                let prefix = if pairs_output {
                    evaluate_prefix(&pairs, |pairs| condition.evaluate(pairs))?
                } else {
                    stopping_mask(&pairs, condition, &pair_rows, false)?
                };
                let mask = prefix.value.as_boolean_opt().ok_or_else(|| {
                    EngineError::internal("điều kiện của HashJoin không trả về Boolean")
                })?;
                error = prefix.error;

                let mut evaluated = 0;
                for (&row, &build) in rows.iter().zip(&builds) {
                    let mut pass = false;
                    if build != NO_ROW {
                        // Dừng ở cặp lỗi.
                        if evaluated == mask.len() {
                            break;
                        }
                        pass = mask.is_valid(evaluated) && mask.value(evaluated);
                        evaluated += 1;
                    }
                    if pass && probe.matched {
                        if let Some(id) = self.single {
                            error = Some(EngineError::at_row(id, row as usize, &[]));
                            break;
                        }
                    }
                    if pass && pairs_output {
                        selected.pair(row, build);
                    }
                    probe.matched |= pass;
                    if build == NO_ROW || self.table.next_row(build) == NO_ROW {
                        selected.finish_row(join_type, row, probe.matched);
                        probe.matched = false;
                    }
                }
                // Dòng đã khớp thì SEMI, ANTI, EXISTENCE không cần xét các cặp còn lại.
                if !pairs_output && probe.matched && probe.cursor != NO_ROW {
                    selected.finish_row(join_type, probe.row as u32, true);
                    probe.matched = false;
                    probe.cursor = NO_ROW;
                    probe.row += 1;
                }
            }
        }
        Ok(Prefix {
            value: self.output(&probe.batch, selected)?,
            error,
        })
    }

    /// Tối đa `batch_size` cặp kế tiếp, dừng sớm khi các chuỗi của chúng quá lớn.
    /// Trừ INNER, dòng không khớp khoá góp một cặp NO_ROW.
    fn candidates(&self, probe: &mut Probe) -> (Vec<u32>, Vec<u32>) {
        let keep_unmatched = self.spec.join_type != JoinType::Inner;
        let mut rows = Vec::new();
        let mut builds = Vec::new();
        let mut bytes = 0_usize;
        while rows.len() < self.batch_size && bytes < self.output_bytes {
            let Some(&head) = probe.heads.get(probe.row) else {
                break;
            };
            let current = if probe.cursor == NO_ROW {
                head
            } else {
                probe.cursor
            };
            if current != NO_ROW || keep_unmatched {
                rows.push(probe.row as u32);
                builds.push(current);
                if probe.measured {
                    bytes += row_bytes(&probe.batch, probe.row) + self.table.row_bytes(current);
                }
            }
            probe.cursor = if current == NO_ROW {
                NO_ROW
            } else {
                self.table.next_row(current)
            };
            if probe.cursor == NO_ROW {
                probe.row += 1;
            }
        }
        (rows, builds)
    }

    fn output(&self, batch: &RecordBatch, selected: Selected) -> Result<RecordBatch> {
        let rows = selected.probe.len();
        let mut columns = take_probe(batch, &selected.probe)?;
        match self.spec.join_type {
            JoinType::Inner | JoinType::Outer => {
                let mut build = self.table.take(&selected.build)?;
                if self.spec.build_first {
                    build.append(&mut columns);
                    columns = build;
                } else {
                    columns.append(&mut build);
                }
            }
            JoinType::Existence => columns.push(Arc::new(BooleanArray::from(selected.exists))),
            _ => {}
        }
        batch_with_rows(&self.schema, columns, rows)
    }
}

/// Lấy cột bên quét. Các dòng liền nhau thì chỉ cắt, không chép.
fn take_probe(batch: &RecordBatch, rows: &[u32]) -> Result<Vec<ArrayRef>> {
    if let Some(&first) = rows.first() {
        if rows.windows(2).all(|pair| pair[1] == pair[0] + 1) {
            let columns = batch.columns().iter();
            return Ok(columns
                .map(|column| column.slice(first as usize, rows.len()))
                .collect());
        }
    }
    let indices = UInt32Array::from(rows.to_vec());
    batch
        .columns()
        .iter()
        .map(|column| Ok(take(column.as_ref(), &indices, None)?))
        .collect()
}

struct JoinStream {
    join: Arc<Join>,
    /// Thành None khi đã hết dữ liệu hoặc đã có lỗi.
    input: Option<SendableRecordBatchStream>,
    probe: Option<Probe>,
    pending: Option<EngineError>,
    cancellation: Option<Arc<Cancellation>>,
    metrics: BaselineMetrics,
}

impl Stream for JoinStream {
    type Item = datafusion_common::Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(error) = this.pending.take() {
                this.input = None;
                this.probe = None;
                return Poll::Ready(Some(Err(error.into())));
            }
            if let Some(probe) = this.probe.as_mut() {
                if probe.row >= probe.heads.len() {
                    this.pending = probe.error.take();
                    this.probe = None;
                    continue;
                }
                // Một batch bên quét có thể sinh rất nhiều cặp mà toán tử phía trên bỏ hết.
                if this.cancellation.as_ref().is_some_and(|c| (c.0)()) {
                    this.pending = Some(EngineError::Cancelled);
                    continue;
                }
                let timer = this.metrics.elapsed_compute().timer();
                let result = this.join.step(probe);
                timer.done();
                match result {
                    Ok(Prefix { value, error }) => {
                        if error.is_some() {
                            this.input = None;
                            this.probe = None;
                            this.pending = error;
                        }
                        if value.num_rows() > 0 {
                            return Poll::Ready(Some(Ok(value.record_output(&this.metrics))));
                        }
                    }
                    Err(error) => this.pending = Some(error),
                }
                continue;
            }
            let Some(input) = this.input.as_mut() else {
                return Poll::Ready(None);
            };
            let batch = match ready!(input.poll_next_unpin(cx)) {
                Some(Ok(batch)) => batch,
                other => {
                    this.input = None;
                    return Poll::Ready(other);
                }
            };
            let timer = this.metrics.elapsed_compute().timer();
            let prepared = this.join.prepare(&batch);
            timer.done();
            match prepared {
                Ok(probe) => this.probe = Some(probe),
                Err(error) => this.pending = Some(error),
            }
        }
    }
}

impl RecordBatchStream for JoinStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.join.schema)
    }
}

impl DisplayAs for HashJoinExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "HashJoinExec: type={:?}", self.join.spec.join_type)
    }
}

impl ExecutionPlan for HashJoinExec {
    fn name(&self) -> &str {
        "HashJoinExec"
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
                let plan = Self::new(
                    input,
                    Arc::clone(&self.join.table),
                    self.join.spec.clone(),
                    Arc::clone(&self.join.schema),
                    self.join.batch_size,
                )?;
                let plan = plan.with_null_aware(self.join.null_aware)?;
                Ok(Arc::new(plan.with_single(self.join.single)?))
            }
            _ => Err(EngineError::internal("HashJoinExec cần đúng một toán tử con").into()),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let cancellation = context.session_config().get_extension();
        Ok(Box::pin(JoinStream {
            join: Arc::clone(&self.join),
            cancellation,
            input: Some(self.input.execute(partition, context)?),
            probe: None,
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
    use arrow::array::{BinaryArray, Int32Array, RecordBatchIterator};
    use arrow::datatypes::{Field, Int32Type};

    use super::*;
    use crate::exec::testing::{int_batch, int_schema, run, source};
    use crate::expr::SparkExpr;
    use crate::proto;

    const TYPES: [JoinType; 5] = [
        JoinType::Inner,
        JoinType::Outer,
        JoinType::Semi,
        JoinType::Anti,
        JoinType::Existence,
    ];

    /// Khoá là cột 0, báo lỗi ở giá trị âm.
    #[derive(Debug)]
    struct Key;

    impl SparkExpr for Key {
        fn data_type(&self) -> &DataType {
            &DataType::Int32
        }

        fn can_raise(&self) -> bool {
            true
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            let column = batch.column(0);
            let values = column.as_primitive::<Int32Type>();
            match (0..values.len()).find(|&i| values.is_valid(i) && values.value(i) < 0) {
                Some(row) => Err(EngineError::at_row(1, row, &[column])),
                None => Ok(Arc::clone(column)),
            }
        }
    }

    /// Giá trị bên dựng phải dương, null cho null, âm thì lỗi.
    #[derive(Debug)]
    struct Positive;

    impl SparkExpr for Positive {
        fn data_type(&self) -> &DataType {
            &DataType::Boolean
        }

        fn can_raise(&self) -> bool {
            true
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            let column = batch.column(2);
            let values = column.as_primitive::<Int32Type>();
            if let Some(row) =
                (0..values.len()).find(|&i| values.is_valid(i) && values.value(i) < 0)
            {
                return Err(EngineError::at_row(2, row, &[column]));
            }
            let result: BooleanArray = values.iter().map(|v| v.map(|v| v > 0)).collect();
            Ok(Arc::new(result))
        }
    }

    fn int_type() -> Option<proto::DataType> {
        let kind = proto::data_type::Kind::Primitive(proto::PrimitiveType::Int.into());
        Some(proto::DataType { kind: Some(kind) })
    }

    /// Bảng hai cột INT, khoá là cột đầu.
    fn table(rows: &[(Option<i32>, Option<i32>)]) -> Arc<JoinTable> {
        build_table(rows, false)
    }

    fn build_table(rows: &[(Option<i32>, Option<i32>)], known_empty: bool) -> Arc<JoinTable> {
        marked_table(rows, known_empty, false)
    }

    fn marked_table(
        rows: &[(Option<i32>, Option<i32>)],
        known_empty: bool,
        has_null_key: bool,
    ) -> Arc<JoinTable> {
        let field = proto::Field {
            name: "b".to_string(),
            r#type: int_type(),
            nullable: true,
        };
        let definition = proto::JoinTable {
            version: crate::PLAN_VERSION,
            session_time_zone: "UTC".to_string(),
            output: vec![field.clone(), field],
            keys: vec![proto::Expression {
                id: 1,
                r#type: int_type(),
                kind: Some(proto::expression::Kind::Column(0)),
            }],
            time_zone_rules: None,
            known_empty,
            has_null_key,
        };
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("v", DataType::Int32, true),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(rows.iter().map(|row| row.0).collect::<Int32Array>()),
            Arc::new(rows.iter().map(|row| row.1).collect::<Int32Array>()),
        ];
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns);
        let reader = RecordBatchIterator::new(vec![batch], schema);
        Arc::new(JoinTable::build(&definition, Box::new(reader)).unwrap())
    }

    type Row = Vec<Option<i32>>;

    /// Chạy phép nối, đổi Boolean thành 0 hoặc 1 và trả dòng kết quả cùng lỗi.
    fn join(
        join_type: JoinType,
        table: &Arc<JoinTable>,
        probe: &[Option<i32>],
        condition: bool,
    ) -> (Vec<Row>, Option<u32>) {
        run_join(join_type, table, probe, condition, false)
    }

    fn run_join(
        join_type: JoinType,
        table: &Arc<JoinTable>,
        probe: &[Option<i32>],
        condition: bool,
        null_aware: bool,
    ) -> (Vec<Row>, Option<u32>) {
        let input = source(int_schema(), vec![int_batch(probe.to_vec())]);
        let mut fields: Vec<_> = int_schema().fields().iter().cloned().collect();
        match join_type {
            JoinType::Inner | JoinType::Outer => {
                fields.extend(table.schema().fields().iter().cloned());
            }
            JoinType::Existence => {
                fields.push(Arc::new(Field::new("e", DataType::Boolean, true)));
            }
            _ => {}
        }
        let spec = JoinSpec {
            join_type,
            keys: vec![Arc::new(Key)],
            build_first: false,
            condition: condition.then(|| Arc::new(Positive) as ExprRef),
        };
        let schema = Arc::new(Schema::new(fields));
        let join = HashJoinExec::new(input, Arc::clone(table), spec, schema, 2).unwrap();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(join.with_null_aware(null_aware).unwrap());
        let mut rows = Vec::new();
        for item in run(&plan) {
            match item {
                Ok(batch) => {
                    for row in 0..batch.num_rows() {
                        rows.push(
                            batch
                                .columns()
                                .iter()
                                .map(|column| match column.as_boolean_opt() {
                                    Some(flags) => Some(i32::from(flags.value(row))),
                                    None => column
                                        .is_valid(row)
                                        .then(|| column.as_primitive::<Int32Type>().value(row)),
                                })
                                .collect(),
                        );
                    }
                }
                Err(EngineError::Row(error)) => return (rows, Some(error.expression_id)),
                Err(other) => panic!("lỗi lạ {other}"),
            }
        }
        (rows, None)
    }

    /// Số 0 trong test nghĩa là null.
    fn row(values: &[i32]) -> Row {
        values.iter().map(|&v| (v != 0).then_some(v)).collect()
    }

    #[test]
    fn khoa_null_va_dong_khop_nhieu_hon_batch() {
        let table = table(&[
            (Some(1), Some(10)),
            (None, Some(20)),
            (Some(1), Some(30)),
            (Some(1), Some(40)),
        ]);
        let probe = [None, Some(1), Some(2)];
        let matches = [row(&[1, 1, 10]), row(&[1, 1, 30]), row(&[1, 1, 40])];

        let (inner, _) = join(JoinType::Inner, &table, &probe, false);
        assert_eq!(inner, matches);

        let (outer, _) = join(JoinType::Outer, &table, &probe, false);
        let mut expected = vec![row(&[0, 0, 0])];
        expected.extend(matches);
        expected.push(row(&[2, 0, 0]));
        assert_eq!(outer, expected);

        let (semi, _) = join(JoinType::Semi, &table, &probe, false);
        assert_eq!(semi, [row(&[1])]);
        let (anti, _) = join(JoinType::Anti, &table, &probe, false);
        assert_eq!(anti, [row(&[0]), row(&[2])]);
        let (exists, _) = join(JoinType::Existence, &table, &probe, false);
        let flags: Vec<_> = exists.iter().map(|row| row[1]).collect();
        assert_eq!(flags, [Some(0), Some(1), Some(0)]);
    }

    #[test]
    fn null_aware_anti_join_theo_not_in() {
        let probe = [Some(1), None, Some(2)];
        let filled = table(&[(Some(1), Some(10))]);
        let (rows, _) = run_join(JoinType::Anti, &filled, &probe, false, true);
        assert_eq!(rows, [row(&[2])]);
        let (rows, error) = run_join(JoinType::Anti, &filled, &[Some(2), Some(-5)], false, true);
        assert_eq!((rows, error), (vec![row(&[2])], Some(1)));

        // Bên dựng rỗng giữ cả dòng khoá null
        let empty = build_table(&[], true);
        let (rows, _) = run_join(JoinType::Anti, &empty, &probe, false, true);
        assert_eq!(rows, [row(&[1]), row(&[0]), row(&[2])]);

        // Bên dựng có null thì không dòng nào ra và khoá lỗi không được tính
        let nulls = marked_table(&[], false, true);
        let (rows, error) = run_join(JoinType::Anti, &nulls, &[Some(-5), Some(2)], false, true);
        assert!(rows.is_empty() && error.is_none());
    }

    #[test]
    fn chuoi_nhan_ban_thi_batch_dung_som() {
        // Ba dòng dựng cùng khoá có chuỗi 10, 0 và 30 byte.
        let field = |name: &str, kind| proto::Field {
            name: name.to_string(),
            r#type: Some(proto::DataType {
                kind: Some(proto::data_type::Kind::Primitive(i32::from(kind))),
            }),
            nullable: true,
        };
        let definition = proto::JoinTable {
            version: crate::PLAN_VERSION,
            session_time_zone: "UTC".to_string(),
            output: vec![
                field("k", proto::PrimitiveType::Int),
                field("s", proto::PrimitiveType::String),
            ],
            keys: vec![proto::Expression {
                id: 1,
                r#type: int_type(),
                kind: Some(proto::expression::Kind::Column(0)),
            }],
            time_zone_rules: None,
            known_empty: false,
            has_null_key: false,
        };
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("s", DataType::Binary, true),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![1; 3])),
            Arc::new(BinaryArray::from(vec![&[0; 10][..], &[], &[0; 30]])),
        ];
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns);
        let reader = RecordBatchIterator::new(vec![batch], Arc::clone(&schema));
        let table = JoinTable::build(&definition, Box::new(reader)).unwrap();
        assert_eq!(table.widest(), 30);

        let probe = int_batch(vec![Some(1), Some(2), Some(1)]);
        let input = int_schema();
        let fields: Vec<_> = input
            .fields()
            .iter()
            .chain(schema.fields())
            .cloned()
            .collect();
        let mut join = Join {
            pair_schema: table.pair_schema(&input),
            table: Arc::new(table),
            spec: JoinSpec {
                join_type: JoinType::Outer,
                keys: vec![Arc::new(Key)],
                build_first: false,
                condition: None,
            },
            schema: Arc::new(Schema::new(fields)),
            batch_size: 100,
            output_bytes: 35,
            null_aware: false,
            single: None,
        };
        let sizes = |join: &Join| {
            let mut state = join.prepare(&probe).unwrap();
            let mut sizes = Vec::new();
            while state.row < state.heads.len() {
                sizes.push(join.step(&mut state).unwrap().value.num_rows());
            }
            sizes
        };
        // Batch dừng ngay sau cặp làm tổng số byte chạm giới hạn.
        assert_eq!(sizes(&join), [3, 4]);
        join.output_bytes = 5;
        assert_eq!(sizes(&join), [1, 2, 2, 2]);
        join.output_bytes = OUTPUT_BYTES;
        assert_eq!(sizes(&join), [7]);
    }

    #[test]
    fn task_bi_huy_thi_dung_giua_chung() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use datafusion_execution::config::SessionConfig;
        use futures::FutureExt;

        // Mỗi bước sinh hai cặp và không cặp nào thoả điều kiện.
        let table = table(&[(Some(1), None); 100]);
        let spec = JoinSpec {
            join_type: JoinType::Semi,
            keys: vec![Arc::new(Key)],
            build_first: false,
            condition: Some(Arc::new(Positive)),
        };
        let input = source(int_schema(), vec![int_batch(vec![Some(1)])]);
        let plan = HashJoinExec::new(input, table, spec, int_schema(), 2).unwrap();
        let asked = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&asked);
        let cancellation = Cancellation(Box::new(move || {
            counter.fetch_add(1, Ordering::Relaxed) == 3
        }));
        let config = SessionConfig::new().with_extension(Arc::new(cancellation));
        let context = TaskContext::default().with_session_config(config);
        let stream = plan.execute(0, Arc::new(context)).unwrap();
        let mut items = stream.collect::<Vec<_>>().now_or_never().unwrap();
        let error = items.pop().unwrap().unwrap_err();
        assert_eq!(EngineError::from(error), EngineError::Cancelled);
        assert!(items.is_empty());
        assert_eq!(asked.load(Ordering::Relaxed), 4);
    }

    #[test]
    fn dieu_kien_phu_giu_dong_null_dung_vi_tri() {
        let table = table(&[
            (Some(1), None),
            (Some(1), Some(0)),
            (Some(1), Some(5)),
            (Some(2), None),
            (Some(2), Some(0)),
            (Some(2), None),
        ]);
        let probe = [Some(2), Some(1), Some(3)];
        let (outer, _) = join(JoinType::Outer, &table, &probe, true);
        assert_eq!(outer, [row(&[2, 0, 0]), row(&[1, 1, 5]), row(&[3, 0, 0])]);
        let (semi, _) = join(JoinType::Semi, &table, &probe, true);
        assert_eq!(semi, [row(&[1])]);
        let (anti, _) = join(JoinType::Anti, &table, &probe, true);
        assert_eq!(anti, [row(&[2]), row(&[3])]);
        let (exists, _) = join(JoinType::Existence, &table, &probe, true);
        let flags: Vec<_> = exists.iter().map(|row| row[1]).collect();
        assert_eq!(flags, [Some(0), Some(1), Some(0)]);
    }

    #[test]
    fn bang_rong_va_batch_rong() {
        let table = table(&[]);
        for join_type in TYPES {
            let (rows, error) = join(join_type, &table, &[], false);
            assert!(rows.is_empty() && error.is_none());
            let (rows, _) = join(join_type, &table, &[Some(1)], false);
            let kept = !matches!(join_type, JoinType::Inner | JoinType::Semi);
            assert_eq!(rows.len(), usize::from(kept));
        }
    }

    #[test]
    fn bang_biet_truoc_la_rong_thi_khong_tinh_khoa() {
        let probe = [Some(1), Some(-5), None];
        for join_type in TYPES {
            // Không biết trước thì khoá luôn được tính.
            let (_, error) = join(join_type, &build_table(&[], false), &probe, false);
            assert_eq!(error, Some(1), "{join_type:?}");
            let (rows, error) = join(join_type, &build_table(&[], true), &probe, false);
            let (expected, raised) = match join_type {
                JoinType::Inner | JoinType::Semi => (0, None),
                JoinType::Anti => (3, None),
                _ => (1, Some(1)),
            };
            assert_eq!((rows.len(), error), (expected, raised), "{join_type:?}");
        }
    }

    #[test]
    fn loi_khoa_va_loi_dieu_kien_dung_thu_tu() {
        let table = table(&[
            (Some(1), Some(10)),
            (Some(2), Some(20)),
            (Some(2), Some(-1)),
        ]);
        // Lỗi khoá ở giữa batch: các dòng trước vẫn được trả ra.
        let (rows, error) = join(JoinType::Inner, &table, &[Some(1), Some(-5)], false);
        assert_eq!((rows, error), (vec![row(&[1, 1, 10])], Some(1)));
        let (rows, error) = join(JoinType::Anti, &table, &[Some(3), Some(-5)], false);
        assert_eq!((rows, error), (vec![row(&[3])], Some(1)));
        // Lỗi điều kiện ở dòng quét nhỏ hơn được báo trước lỗi khoá.
        let probe = [Some(1), Some(2), Some(-5)];
        let (rows, error) = join(JoinType::Inner, &table, &probe, true);
        assert_eq!(rows, [row(&[1, 1, 10]), row(&[2, 2, 20])]);
        assert_eq!(error, Some(2));
    }
}
