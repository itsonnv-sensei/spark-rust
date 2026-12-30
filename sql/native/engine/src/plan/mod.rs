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

//! Giải mã `PlanFragment` và dựng cây toán tử.

use std::sync::Arc;

use arrow::array::RecordBatchReader;
use arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion_physical_plan::ExecutionPlan;
use prost::Message;

use crate::error::{EngineError, Result};
use crate::exec::{
    share_expressions, sort_by_row_bytes, AggregateCall, AggregateExec, AsofJoinExec, AsofSpec,
    BuildMatchedExec, CartesianExec, ExpandExec, FilterExec, GenerateExec, GenerateSpec,
    GroupLimit, HashJoinExec, InputExec, JoinSpec, JoinTable, LimitExec, ProjectExec,
    RangePartitionId, RangeSourceExec, SampleExec, ShuffleWriteExec, ShuffledHashJoinExec,
    ShuffledJoinSpec, SortKey, SortMergeJoinExec, UpdatingSessionsExec, WindowCall, WindowExec,
    WindowGroupLimitExec,
};
use crate::expr::{compile, uses_position, CompileContext, ExprRef, Positions, TimeZone};
use crate::proto;
use crate::scan::{AvroScanExec, OrcScanExec, ParquetScanExec, ScanInput, TextScanExec};
use crate::sink::{AvroWriteExec, OrcWriteExec, ParquetWriteExec, TextWriteExec};
use crate::types::to_arrow_type;

/// Luồng Arrow do JVM đưa vào.
pub type InputReader = Box<dyn RecordBatchReader + Send>;

/// Giải mã và kiểm tra phiên bản với `PLAN_VERSION`.
pub fn decode(bytes: &[u8]) -> Result<proto::PlanFragment> {
    let fragment = proto::PlanFragment::decode(bytes)
        .map_err(|e| EngineError::internal(format!("không giải mã được kế hoạch: {e}")))?;
    if fragment.version != crate::PLAN_VERSION {
        return Err(EngineError::internal(format!(
            "kế hoạch phiên bản {} nhưng engine chỉ hiểu phiên bản {}",
            fragment.version,
            crate::PLAN_VERSION
        )));
    }
    Ok(fragment)
}

type Child = Arc<dyn ExecutionPlan>;

/// Những thứ dùng chung khi dựng các toán tử.
struct BuildContext<'a> {
    time_zone: &'a str,
    zone: Option<Arc<TimeZone>>,
    batch_size: usize,
    inputs: Vec<Option<InputReader>>,
    /// Thành None khi ParquetScan đã nhận.
    scan: Option<ScanInput>,
    /// Bảng băm của các phép nối, theo `HashJoin.table`.
    tables: Vec<Arc<JoinTable>>,
    /// Số thứ tự partition của RDD, cho hàm theo vị trí.
    partition: i64,
}

impl BuildContext<'_> {
    /// Dựng các biểu thức đọc từ đầu ra của `child`.
    fn compile_all(
        &self,
        expressions: &[proto::Expression],
        child: &Arc<dyn ExecutionPlan>,
    ) -> Result<Vec<ExprRef>> {
        self.compile_over(expressions, &child.schema())
    }

    fn compile_over(
        &self,
        expressions: &[proto::Expression],
        input: &SchemaRef,
    ) -> Result<Vec<ExprRef>> {
        let context = CompileContext {
            input,
            time_zone: self.time_zone,
            zone: self.zone.as_ref(),
        };
        expressions
            .iter()
            .map(|expression| compile(expression, &context))
            .collect()
    }

    fn sort_keys(
        &self,
        keys: &[proto::SortKey],
        child: &Arc<dyn ExecutionPlan>,
    ) -> Result<Vec<SortKey>> {
        keys.iter()
            .map(|key| {
                let expr = self
                    .compile_all(key.expression.as_slice(), child)?
                    .pop()
                    .ok_or_else(|| EngineError::internal("khoá sắp xếp thiếu biểu thức"))?;
                Ok(SortKey {
                    expr,
                    descending: key.descending,
                    nulls_first: key.nulls_first,
                })
            })
            .collect()
    }

    /// Các khoá mà đầu vào đã xếp sẵn theo, nên không cần chiều xếp.
    fn sorted_columns(
        &self,
        keys: &[proto::SortKey],
        child: &Arc<dyn ExecutionPlan>,
    ) -> Result<Vec<ExprRef>> {
        let keys = self.sort_keys(keys, child)?;
        Ok(keys.into_iter().map(|key| key.expr).collect())
    }

    /// Hai con của phép nối cùng khoá và điều kiện. Điều kiện đọc mọi cột trái rồi mọi cột phải.
    fn join_pair(
        &self,
        children: Vec<Child>,
        join_type: proto::JoinType,
        left_keys: &[proto::Expression],
        right_keys: &[proto::Expression],
        condition: Option<&proto::Expression>,
    ) -> Result<(Child, Child, ShuffledJoinSpec)> {
        let (left, right) = two_children(children)?;
        let (left_schema, right_schema) = (left.schema(), right.schema());
        let fields: Vec<_> = left_schema
            .fields()
            .iter()
            .chain(right_schema.fields())
            .cloned()
            .collect();
        let pairs = Arc::new(Schema::new(fields));
        let spec = ShuffledJoinSpec {
            join_type,
            left_keys: self.compile_all(left_keys, &left)?,
            right_keys: self.compile_all(right_keys, &right)?,
            condition: condition
                .map(|condition| self.compile_over(std::slice::from_ref(condition), &pairs))
                .transpose()?
                .and_then(|mut compiled| compiled.pop()),
        };
        Ok((left, right, spec))
    }
}

/// Dựng cây toán tử. Mỗi phần tử của `inputs` được dùng đúng một lần, theo `Input.index`.
/// `scan` phải có khi và chỉ khi kế hoạch có ParquetScan.
pub fn build(
    fragment: &proto::PlanFragment,
    inputs: Vec<InputReader>,
    scan: Option<ScanInput>,
    tables: Vec<Arc<JoinTable>>,
    partition: i64,
) -> Result<Arc<dyn ExecutionPlan>> {
    let root = fragment
        .root
        .as_ref()
        .ok_or_else(|| EngineError::internal("kế hoạch không có toán tử gốc"))?;
    let mut context = BuildContext {
        time_zone: &fragment.session_time_zone,
        zone: fragment
            .time_zone_rules
            .as_ref()
            .map(|rules| TimeZone::new(rules).map(Arc::new))
            .transpose()?,
        batch_size: fragment.batch_size as usize,
        inputs: inputs.into_iter().map(Some).collect(),
        scan,
        tables,
        partition,
    };
    let plan = build_operator(root, None, &mut context)?;
    if context.scan.is_some() {
        return Err(EngineError::internal(
            "có FileSplit nhưng kế hoạch không có ParquetScan",
        ));
    }
    if let Some(index) = context.inputs.iter().position(Option::is_some) {
        return Err(EngineError::internal(format!(
            "đầu vào {index} không được kế hoạch dùng tới"
        )));
    }
    Ok(plan)
}

/// Mọi field đều nullable để dữ liệu có null ở cột ghi nullable=false không làm hỏng batch.
fn output_schema(fields: &[proto::Field], time_zone: &str) -> Result<SchemaRef> {
    let fields = fields
        .iter()
        .map(|field| {
            let data_type = to_arrow_type(field.r#type.as_ref(), time_zone)?;
            Ok(Field::new(&field.name, data_type, true))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

/// Chỉ hàm này đệ quy và nó rất nhỏ. Hàm nhiều nhánh có khung stack lớn nên gọi sau khi con đã dựng.
fn build_operator(
    operator: &proto::Operator,
    limit: Option<GroupLimit>,
    context: &mut BuildContext,
) -> Result<Child> {
    let mut children = Vec::with_capacity(operator.children.len());
    for child in &operator.children {
        let limit = group_limit(operator, child);
        children.push(build_operator(child, limit, context)?);
    }
    build_node(operator, children, limit, context)
}

/// Giới hạn dòng mỗi nhóm mà Sort `child` tự làm được thay cho toán tử cha.
fn group_limit(parent: &proto::Operator, child: &proto::Operator) -> Option<GroupLimit> {
    use proto::operator::Kind;
    let (Some(Kind::WindowGroupLimit(limit)), Some(Kind::Sort(sort))) = (&parent.kind, &child.kind)
    else {
        return None;
    };
    same_keys(sort, limit).then(|| GroupLimit {
        partition_keys: limit.partition_keys.len(),
        rank: limit.rank(),
        limit: limit.limit,
    })
}

#[inline(never)]
fn build_node(
    operator: &proto::Operator,
    children: Vec<Child>,
    limit: Option<GroupLimit>,
    context: &mut BuildContext,
) -> Result<Child> {
    use proto::operator::Kind;
    let kind = operator
        .kind
        .as_ref()
        .ok_or_else(|| EngineError::internal("toán tử rỗng hoặc chưa được hỗ trợ"))?;
    let time_zone = context.time_zone;
    let schema = output_schema(&operator.output, time_zone)?;
    log::debug!("dựng toán tử với {} cột đầu ra", schema.fields().len());
    match kind {
        Kind::AvroWrite(write) => {
            let child = only_child(children)?;
            Ok(Arc::new(AvroWriteExec::new(child, write, schema)?))
        }
        Kind::OrcWrite(write) => {
            let child = only_child(children)?;
            Ok(Arc::new(OrcWriteExec::new(child, write, schema)?))
        }
        Kind::TextWrite(write) => {
            let child = only_child(children)?;
            Ok(Arc::new(TextWriteExec::new(child, write, schema)?))
        }
        Kind::ParquetWrite(write) => {
            let child = only_child(children)?;
            Ok(Arc::new(ParquetWriteExec::new(child, write, schema)?))
        }
        Kind::Input(input) => {
            if !children.is_empty() {
                return Err(EngineError::internal("toán tử Input không được có con"));
            }
            let index = input.index;
            let reader = context
                .inputs
                .get_mut(index as usize)
                .ok_or_else(|| EngineError::internal(format!("không có đầu vào {index}")))?
                .take()
                .ok_or_else(|| EngineError::internal(format!("đầu vào {index} bị dùng hai lần")))?;
            Ok(Arc::new(InputExec::new(index, reader, schema)?))
        }
        Kind::Project(project) => {
            let child = only_child(children)?;
            if !project.expressions.iter().any(uses_position) {
                let expressions = context.compile_all(&project.expressions, &child)?;
                return Ok(Arc::new(ProjectExec::new(child, expressions, schema)?));
            }
            let positions = Positions::new(context.partition, &child.schema());
            let expressions = context.compile_over(&project.expressions, positions.schema())?;
            let plan = ProjectExec::new(child, expressions, schema)?;
            Ok(Arc::new(plan.with_positions(positions)))
        }
        Kind::Filter(filter) => {
            let child = only_child(children)?;
            let condition = context
                .compile_all(filter.condition.as_slice(), &child)?
                .pop()
                .ok_or_else(|| EngineError::internal("toán tử Filter thiếu điều kiện"))?;
            Ok(Arc::new(FilterExec::new(child, condition, schema)?))
        }
        Kind::HashAggregate(aggregate) => {
            let child = only_child(children)?;
            let keys = context.compile_all(&aggregate.keys, &child)?;
            let calls = aggregate
                .calls
                .iter()
                .map(|call| {
                    Ok(AggregateCall {
                        function: call.function(),
                        mode: call.mode(),
                        args: context.compile_all(&call.args, &child)?,
                        expression_id: call.expression_id,
                        filter: context.compile_all(call.filter.as_slice(), &child)?.pop(),
                        ignore_nulls: call.ignore_nulls,
                        late_overflow: call.late_overflow,
                        merge: call.merge,
                        hll_precision: call.hll_precision,
                        interval: call.interval,
                        bulk_merge: call.bulk_merge,
                        value_type: call
                            .value_type
                            .as_ref()
                            .map(|t| to_arrow_type(Some(t), context.time_zone))
                            .transpose()?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let batch_size = context.batch_size;
            let plan = AggregateExec::new(child, keys, calls, schema, batch_size)?;
            let plan = plan.with_unique_keys(aggregate.unique_keys);
            Ok(Arc::new(plan.with_sorted_input(aggregate.sorted_input)))
        }
        Kind::HashJoin(join) => {
            let child = only_child(children)?;
            let index = join.table;
            let table = context
                .tables
                .get(index as usize)
                .cloned()
                .ok_or_else(|| EngineError::internal(format!("không có bảng băm {index}")))?;
            let pairs = table.pair_schema(&child.schema());
            if join.build_matched {
                let condition = context
                    .compile_over(join.condition.as_slice(), &pairs)?
                    .pop();
                let batch_size = context.batch_size;
                return Ok(Arc::new(BuildMatchedExec::new(
                    child, table, condition, schema, batch_size,
                )?));
            }
            let spec = JoinSpec {
                join_type: join.r#type(),
                keys: context.compile_all(&join.keys, &child)?,
                build_first: join.build_first,
                condition: context
                    .compile_over(join.condition.as_slice(), &pairs)?
                    .pop(),
            };
            let batch_size = context.batch_size;
            let plan = HashJoinExec::new(child, table, spec, schema, batch_size)?;
            let plan = plan.with_null_aware(join.null_aware)?;
            Ok(Arc::new(plan.with_single(join.single_error_id)?))
        }
        Kind::Expand(expand) => {
            let child = only_child(children)?;
            let (unique, lists) = share_expressions(&expand.projections);
            let expressions = context.compile_all(&unique, &child)?;
            let batch_size = context.batch_size;
            Ok(Arc::new(ExpandExec::new(
                child,
                expressions,
                lists,
                expand.keep_order,
                schema,
                batch_size,
            )?))
        }
        Kind::Generate(generate) => {
            let child = only_child(children)?;
            let expressions = context.compile_all(&generate.expressions, &child)?;
            let spec = GenerateSpec::from_proto(generate, expressions)?;
            let batch_size = context.batch_size;
            Ok(Arc::new(GenerateExec::new(
                child, spec, schema, batch_size,
            )?))
        }
        Kind::Sort(sort) => {
            let child = only_child(children)?;
            let keys = context.sort_keys(&sort.keys, &child)?;
            let (rows, swap_nulls) = (sort.rows, sort.swap_nulls);
            let batch_size = context.batch_size;
            crate::exec::sort_operator(child, keys, rows, swap_nulls, limit, schema, batch_size)
        }
        Kind::Limit(limit) => {
            let child = only_child(children)?;
            Ok(Arc::new(LimitExec::new(
                child,
                limit.offset,
                limit.rows,
                schema,
            )?))
        }
        Kind::ShuffleWrite(write) => {
            let mut child = only_child(children)?;
            if write.sort_rows {
                child = sort_by_row_bytes(child, context.batch_size)?;
            }
            let mut partition_id = context
                .compile_all(write.partition_id.as_slice(), &child)?
                .pop();
            if let Some(range) = &write.range {
                if partition_id.is_some() {
                    return Err(EngineError::internal(
                        "ShuffleWrite có cả partition_id lẫn range",
                    ));
                }
                let keys = context.sort_keys(&range.keys, &child)?;
                let bounds = range.bounds.iter();
                let bounds: Vec<&[proto::Literal]> =
                    bounds.map(|bound| bound.values.as_slice()).collect();
                let id: ExprRef = Arc::new(RangePartitionId::new(keys, &bounds)?);
                partition_id = Some(id);
            }
            let row_hash = context
                .compile_all(write.row_hash.as_slice(), &child)?
                .pop();
            let batch_size = context.batch_size;
            let plan = ShuffleWriteExec::new(
                child,
                write.partitions,
                partition_id,
                row_hash,
                schema,
                batch_size,
            )?;
            Ok(Arc::new(if write.round_robin {
                plan.with_round_robin()?
            } else {
                plan
            }))
        }
        Kind::SortMergeJoin(join) => {
            let (left, right, spec) = context.join_pair(
                children,
                join.r#type(),
                &join.left_keys,
                &join.right_keys,
                join.condition.as_ref(),
            )?;
            let batch_size = context.batch_size;
            Ok(Arc::new(SortMergeJoinExec::new(
                left, right, spec, schema, batch_size,
            )?))
        }
        Kind::ShuffledHashJoin(join) => {
            let (left, right, spec) = context.join_pair(
                children,
                join.r#type(),
                &join.left_keys,
                &join.right_keys,
                join.condition.as_ref(),
            )?;
            let batch_size = context.batch_size;
            let build_left = join.build_left;
            let plan =
                ShuffledHashJoinExec::new(left, right, spec, build_left, schema, batch_size)?;
            Ok(Arc::new(plan.with_single(join.single_error_id)?))
        }
        Kind::CartesianProduct(join) => {
            let (left, right) = two_children(children)?;
            let (first, second) = (left.schema(), right.schema());
            let fields: Vec<_> = first
                .fields()
                .iter()
                .chain(second.fields())
                .cloned()
                .collect();
            let pairs = Arc::new(Schema::new(fields));
            let condition = context
                .compile_over(join.condition.as_slice(), &pairs)?
                .pop();
            let batch_size = context.batch_size;
            Ok(Arc::new(CartesianExec::new(
                left, right, condition, schema, batch_size,
            )?))
        }
        Kind::Window(window) => {
            let child = only_child(children)?;
            let partition = context.compile_all(&window.partition_keys, &child)?;
            let order = context.sorted_columns(&window.order_keys, &child)?;
            let calls = window
                .calls
                .iter()
                .map(|call| {
                    Ok(WindowCall {
                        function: call.function(),
                        args: context.compile_all(&call.args, &child)?,
                        offset: call.offset,
                        ignore_nulls: call.ignore_nulls,
                        frame: call.frame,
                        mode: call.mode(),
                        expression_id: call.expression_id,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let batch_size = context.batch_size;
            let exec = WindowExec::new(child, partition, order, calls, schema, batch_size)?;
            Ok(Arc::new(exec.with_zone(context.zone.clone())))
        }
        Kind::WindowGroupLimit(limit) => {
            let child = only_child(children)?;
            let partition = context.compile_all(&limit.partition_keys, &child)?;
            let order = context.sorted_columns(&limit.order_keys, &child)?;
            Ok(Arc::new(WindowGroupLimitExec::new(
                child,
                partition,
                order,
                limit.rank(),
                limit.limit,
                schema,
            )?))
        }
        Kind::AsofJoin(join) => {
            let (left, right) = two_children(children)?;
            let fields: Vec<_> = left
                .schema()
                .fields()
                .iter()
                .chain(right.schema().fields())
                .cloned()
                .collect();
            let pairs = Arc::new(Schema::new(fields));
            let spec = AsofSpec {
                left_outer: join.left_outer,
                left_keys: context.compile_all(&join.left_keys, &left)?,
                right_keys: context.compile_all(&join.right_keys, &right)?,
                direction: join.direction(),
                comparison: join.comparison(),
                left_as_of: context
                    .compile_all(join.left_as_of.as_slice(), &left)?
                    .pop(),
                right_as_of: context
                    .compile_all(join.right_as_of.as_slice(), &right)?
                    .pop(),
                as_of_condition: context
                    .compile_over(join.as_of_condition.as_slice(), &pairs)?
                    .pop(),
                condition: context
                    .compile_over(join.condition.as_slice(), &pairs)?
                    .pop(),
            };
            let batch_size = context.batch_size;
            Ok(Arc::new(AsofJoinExec::new(
                left, right, spec, schema, batch_size,
            )?))
        }
        Kind::UpdatingSessions(sessions) => {
            let child = only_child(children)?;
            Ok(Arc::new(UpdatingSessionsExec::new(
                child,
                sessions.keys.clone(),
                sessions.session,
                schema,
            )?))
        }
        Kind::Sample(sample) => {
            let child = only_child(children)?;
            // Như Spark: hạt giống cộng số thứ tự partition
            let seed = sample.seed.wrapping_add(context.partition);
            let (lower, upper) = (sample.lower, sample.upper);
            Ok(Arc::new(SampleExec::new(
                child, lower, upper, seed, schema,
            )?))
        }
        Kind::RangeSource(range) => {
            if !children.is_empty() {
                return Err(EngineError::internal("toán tử Range không được có con"));
            }
            let (partition, batch_size) = (context.partition, context.batch_size);
            let plan = RangeSourceExec::new(range, partition, batch_size, schema)?;
            Ok(Arc::new(plan))
        }
        Kind::OrcScan(scan) => {
            if !children.is_empty() {
                return Err(EngineError::internal("toán tử OrcScan không được có con"));
            }
            let input = context
                .scan
                .take()
                .ok_or_else(|| EngineError::internal("OrcScan cần đúng một FileSplit"))?;
            let batch_size = context.batch_size;
            Ok(Arc::new(OrcScanExec::new(scan, input, schema, batch_size)?))
        }
        Kind::AvroScan(scan) => {
            if !children.is_empty() {
                return Err(EngineError::internal("toán tử AvroScan không được có con"));
            }
            let input = context
                .scan
                .take()
                .ok_or_else(|| EngineError::internal("AvroScan cần đúng một FileSplit"))?;
            let batch_size = context.batch_size;
            Ok(Arc::new(AvroScanExec::new(
                scan, input, schema, batch_size,
            )?))
        }
        Kind::TextScan(scan) => {
            if !children.is_empty() {
                return Err(EngineError::internal("toán tử TextScan không được có con"));
            }
            let input = context
                .scan
                .take()
                .ok_or_else(|| EngineError::internal("TextScan cần đúng một FileSplit"))?;
            // Cùng đoạn file do Spark đọc, dùng khi gặp dòng khó
            let fallback = context.inputs.first_mut().and_then(Option::take);
            let batch_size = context.batch_size;
            Ok(Arc::new(TextScanExec::new(
                scan, input, schema, batch_size, fallback,
            )?))
        }
        Kind::ParquetScan(scan) => {
            if !children.is_empty() {
                return Err(EngineError::internal(
                    "toán tử ParquetScan không được có con",
                ));
            }
            let input = context
                .scan
                .take()
                .ok_or_else(|| EngineError::internal("ParquetScan cần đúng một FileSplit"))?;
            // ParquetScan cần nullable của kế hoạch để từ chối file thiếu cột NOT NULL.
            let fields = schema
                .fields()
                .iter()
                .zip(&operator.output)
                .map(|(field, output)| field.as_ref().clone().with_nullable(output.nullable))
                .collect::<Vec<_>>();
            let declared = Arc::new(Schema::new(fields));
            let batch_size = context.batch_size;
            Ok(Arc::new(ParquetScanExec::new(
                scan, input, declared, batch_size,
            )?))
        }
    }
}

/// Sort xếp đúng theo các cột khoá nhóm rồi tới các cột khoá thứ tự, không thừa không thiếu.
fn same_keys(sort: &proto::Sort, limit: &proto::WindowGroupLimit) -> bool {
    let column = |expression: &proto::Expression| match expression.kind {
        Some(proto::expression::Kind::Column(index)) => Some(index),
        _ => None,
    };
    let sorted = sort.keys.iter().map(|key| key.expression.as_ref());
    let order = limit.order_keys.iter().map(|key| key.expression.as_ref());
    let wanted = limit.partition_keys.iter().map(Some).chain(order);
    sort.keys.len() == limit.partition_keys.len() + limit.order_keys.len()
        && sorted.zip(wanted).all(|(a, b)| {
            let index = a.and_then(column);
            index.is_some() && index == b.and_then(column)
        })
}

/// Con duy nhất của toán tử một con.
fn only_child(children: Vec<Child>) -> Result<Child> {
    let [child] = <[Child; 1]>::try_from(children).map_err(|children| {
        let count = children.len();
        EngineError::internal(format!("toán tử cần đúng một con nhưng có {count}"))
    })?;
    Ok(child)
}

/// Hai con của phép nối.
fn two_children(children: Vec<Child>) -> Result<(Child, Child)> {
    let [left, right] = <[Child; 2]>::try_from(children).map_err(|children| {
        let count = children.len();
        EngineError::internal(format!("phép nối cần đúng hai con nhưng có {count}"))
    })?;
    Ok((left, right))
}

#[cfg(test)]
mod tests {
    use arrow::array::RecordBatchIterator;
    use arrow::datatypes::DataType;

    use super::*;
    use crate::proto::operator::Kind;
    use crate::proto::PrimitiveType;

    fn data_type(primitive: PrimitiveType) -> Option<proto::DataType> {
        let kind = proto::data_type::Kind::Primitive(primitive.into());
        Some(proto::DataType { kind: Some(kind) })
    }

    fn operator(
        kind: Kind,
        children: Vec<proto::Operator>,
        types: &[PrimitiveType],
    ) -> proto::Operator {
        let output = types
            .iter()
            .map(|primitive| proto::Field {
                name: "a".to_string(),
                r#type: data_type(*primitive),
                nullable: false,
            })
            .collect();
        proto::Operator {
            children,
            output,
            kind: Some(kind),
        }
    }

    fn input(index: u32) -> proto::Operator {
        let kind = Kind::Input(proto::Input { index });
        operator(kind, vec![], &[PrimitiveType::Int])
    }

    fn column(primitive: PrimitiveType) -> proto::Expression {
        proto::Expression {
            id: 1,
            r#type: data_type(primitive),
            kind: Some(proto::expression::Kind::Column(0)),
        }
    }

    fn project(children: Vec<proto::Operator>, output: PrimitiveType) -> proto::Operator {
        let kind = Kind::Project(proto::Project {
            expressions: vec![column(PrimitiveType::Int)],
        });
        operator(kind, children, &[output])
    }

    fn filter(condition: Option<proto::Expression>) -> proto::Operator {
        let kind = Kind::Filter(proto::Filter { condition });
        operator(kind, vec![input(0)], &[PrimitiveType::Int])
    }

    fn fragment(root: proto::Operator) -> proto::PlanFragment {
        proto::PlanFragment {
            version: crate::PLAN_VERSION,
            root: Some(root),
            session_time_zone: "UTC".to_string(),
            batch_size: 1024,
            time_zone_rules: None,
        }
    }

    fn readers(count: usize) -> Vec<InputReader> {
        (0..count)
            .map(|_| {
                let fields = vec![Field::new("a", DataType::Int32, true)];
                let schema = Arc::new(Schema::new(fields));
                Box::new(RecordBatchIterator::new(Vec::new(), schema)) as InputReader
            })
            .collect()
    }

    #[test]
    fn ke_hoach_dung_duoc_dung() {
        let root = project(vec![input(0)], PrimitiveType::Int);
        let bytes = fragment(root).encode_to_vec();
        let plan = build(&decode(&bytes).unwrap(), readers(1), None, vec![], 0).unwrap();
        assert_eq!(plan.name(), "ProjectExec");
        assert_eq!(plan.children()[0].name(), "InputExec");
    }

    #[test]
    fn ke_hoach_sai_bi_tu_choi() {
        let int = PrimitiveType::Int;
        let empty_project = proto::Operator {
            kind: None,
            ..input(0)
        };
        let mut input_with_child = input(0);
        input_with_child.children = vec![input(0)];
        let cases = [
            (empty_project, 1),
            (input_with_child, 1),
            (project(vec![], int), 0),
            (project(vec![input(0), input(1)], int), 2),
            // Kiểu biểu thức khác kiểu cột đầu ra.
            (project(vec![input(0)], PrimitiveType::Long), 1),
            // Điều kiện không phải Boolean.
            (filter(Some(column(int))), 1),
            // Kiểu ghi trong biểu thức khác kiểu cột đầu vào.
            (filter(Some(column(PrimitiveType::Boolean))), 1),
            (filter(None), 1),
            // Index ngoài phạm vi.
            (input(1), 1),
            // Thừa đầu vào.
            (input(0), 2),
        ];
        for (number, (root, inputs)) in cases.into_iter().enumerate() {
            let result = build(&fragment(root), readers(inputs), None, vec![], 0);
            assert!(
                matches!(result, Err(EngineError::Internal(_))),
                "trường hợp {number}"
            );
        }
    }

    /// Luồng task của JVM chỉ có 1 MB stack, tính cả phần JVM đã dùng.
    #[test]
    fn cay_sau_khong_tran_stack() {
        let build_deep = || {
            let int = PrimitiveType::Int;
            let root = (0..60).fold(input(0), |child, _| project(vec![child], int));
            let bytes = fragment(root).encode_to_vec();
            build(&decode(&bytes).unwrap(), readers(1), None, vec![], 0).map(|plan| plan.schema())
        };
        let thread = std::thread::Builder::new().stack_size(512 * 1024);
        let schema = thread.spawn(build_deep).unwrap().join().unwrap();
        assert_eq!(schema.unwrap().fields().len(), 1);
    }

    #[test]
    fn dau_vao_bi_dung_hai_lan_bi_tu_choi() {
        let mut context = BuildContext {
            time_zone: "UTC",
            zone: None,
            batch_size: 1024,
            inputs: readers(1).into_iter().map(Some).collect(),
            scan: None,
            tables: vec![],
            partition: 0,
        };
        assert!(build_operator(&input(0), None, &mut context).is_ok());
        assert!(build_operator(&input(0), None, &mut context).is_err());
    }

    #[test]
    fn sai_phien_ban_va_byte_rac_bi_tu_choi() {
        let mut wrong = fragment(input(0));
        wrong.version += 1;
        assert!(decode(&wrong.encode_to_vec()).is_err());
        assert!(decode(&[0xff, 0xff, 0xff]).is_err());
    }
}
