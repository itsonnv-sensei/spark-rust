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
use crate::exec::{FilterExec, InputExec, ProjectExec};
use crate::expr::{compile, CompileContext};
use crate::proto;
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

/// Dựng cây toán tử. Mỗi phần tử của `inputs` được dùng đúng một lần, theo `Input.index`.
pub fn build(
    fragment: &proto::PlanFragment,
    inputs: Vec<InputReader>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let root = fragment
        .root
        .as_ref()
        .ok_or_else(|| EngineError::internal("kế hoạch không có toán tử gốc"))?;
    let mut inputs: Vec<Option<InputReader>> = inputs.into_iter().map(Some).collect();
    let plan = build_operator(root, &fragment.session_time_zone, &mut inputs)?;
    if let Some(index) = inputs.iter().position(Option::is_some) {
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

fn build_operator(
    operator: &proto::Operator,
    time_zone: &str,
    inputs: &mut [Option<InputReader>],
) -> Result<Arc<dyn ExecutionPlan>> {
    use proto::operator::Kind;
    let kind = operator
        .kind
        .as_ref()
        .ok_or_else(|| EngineError::internal("toán tử rỗng hoặc chưa được hỗ trợ"))?;
    let schema = output_schema(&operator.output, time_zone)?;
    log::debug!("dựng toán tử với {} cột đầu ra", schema.fields().len());
    match kind {
        Kind::Input(input) => {
            if !operator.children.is_empty() {
                return Err(EngineError::internal("toán tử Input không được có con"));
            }
            let index = input.index;
            let reader = inputs
                .get_mut(index as usize)
                .ok_or_else(|| EngineError::internal(format!("không có đầu vào {index}")))?
                .take()
                .ok_or_else(|| EngineError::internal(format!("đầu vào {index} bị dùng hai lần")))?;
            Ok(Arc::new(InputExec::new(index, reader, schema)?))
        }
        Kind::Project(project) => {
            let child = build_child(operator, time_zone, inputs)?;
            let child_schema = child.schema();
            let context = CompileContext {
                input: &child_schema,
                time_zone,
            };
            let expressions = project
                .expressions
                .iter()
                .map(|expression| compile(expression, &context))
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(ProjectExec::new(child, expressions, schema)?))
        }
        Kind::Filter(filter) => {
            let child = build_child(operator, time_zone, inputs)?;
            let child_schema = child.schema();
            let context = CompileContext {
                input: &child_schema,
                time_zone,
            };
            let condition = filter
                .condition
                .as_ref()
                .ok_or_else(|| EngineError::internal("toán tử Filter thiếu điều kiện"))?;
            let condition = compile(condition, &context)?;
            Ok(Arc::new(FilterExec::new(child, condition, schema)?))
        }
    }
}

/// Dựng con duy nhất của toán tử một con.
fn build_child(
    operator: &proto::Operator,
    time_zone: &str,
    inputs: &mut [Option<InputReader>],
) -> Result<Arc<dyn ExecutionPlan>> {
    match operator.children.as_slice() {
        [child] => build_operator(child, time_zone, inputs),
        children => Err(EngineError::internal(format!(
            "toán tử cần đúng một con nhưng có {}",
            children.len()
        ))),
    }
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
        let plan = build(&decode(&bytes).unwrap(), readers(1)).unwrap();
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
            let result = build(&fragment(root), readers(inputs));
            assert!(
                matches!(result, Err(EngineError::Internal(_))),
                "trường hợp {number}"
            );
        }
    }

    #[test]
    fn dau_vao_bi_dung_hai_lan_bi_tu_choi() {
        let mut inputs: Vec<_> = readers(1).into_iter().map(Some).collect();
        assert!(build_operator(&input(0), "UTC", &mut inputs).is_ok());
        assert!(build_operator(&input(0), "UTC", &mut inputs).is_err());
    }

    #[test]
    fn sai_phien_ban_va_byte_rac_bi_tu_choi() {
        let mut wrong = fragment(input(0));
        wrong.version += 1;
        assert!(decode(&wrong.encode_to_vec()).is_err());
        assert!(decode(&[0xff, 0xff, 0xff]).is_err());
    }
}
