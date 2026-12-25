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

//! Lỗi của engine và cách đổi sang `EngineError` trong protobuf.

use std::fmt;

use arrow::array::ArrayRef;
use arrow::error::ArrowError;
use datafusion_common::DataFusionError;

use crate::proto;
use crate::types::literal_at;

pub type Result<T, E = EngineError> = std::result::Result<T, E>;

/// Lỗi của một biểu thức tại một dòng. JVM tính lại dòng này để ném đúng lỗi của Spark.
#[derive(Debug, Clone, PartialEq)]
pub struct RowError {
    /// Vị trí dòng trong batch đưa vào `evaluate`.
    pub row: usize,
    pub expression_id: u32,
    /// Giá trị của các biểu thức con tại dòng lỗi, đúng thứ tự con.
    pub operands: Vec<proto::Literal>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum EngineError {
    Row(RowError),
    /// Luồng đầu vào ở vị trí này báo lỗi.
    Input(u32),
    OutOfMemory {
        requested: i64,
        granted: i64,
    },
    Cancelled,
    Internal(String),
}

impl EngineError {
    pub fn internal(message: impl fmt::Display) -> Self {
        Self::Internal(message.to_string())
    }

    /// Tạo lỗi tại `row`, lấy giá trị con từ chính các mảng đang tính.
    pub fn at_row(expression_id: u32, row: usize, operands: &[&ArrayRef]) -> Self {
        let operands = operands
            .iter()
            .map(|array| literal_at(array, row))
            .collect();
        match operands {
            Ok(operands) => Self::Row(RowError {
                row,
                expression_id,
                operands,
            }),
            Err(e) => e,
        }
    }

    pub fn to_proto(&self) -> proto::EngineError {
        use proto::engine_error::Kind;
        let kind = match self {
            Self::Row(e) => Kind::Expression(proto::ExpressionError {
                expression_id: e.expression_id,
                operands: e.operands.clone(),
            }),
            Self::Input(index) => Kind::Input(proto::InputError { index: *index }),
            Self::OutOfMemory { requested, granted } => {
                Kind::OutOfMemory(proto::OutOfMemoryError {
                    requested_bytes: *requested,
                    granted_bytes: *granted,
                })
            }
            Self::Cancelled => Kind::Cancelled(proto::Cancelled {}),
            Self::Internal(message) => Kind::Internal(message.clone()),
        };
        proto::EngineError { kind: Some(kind) }
    }
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Row(e) => write!(f, "biểu thức {} lỗi ở dòng {}", e.expression_id, e.row),
            Self::Input(index) => write!(f, "luồng đầu vào {index} báo lỗi"),
            Self::OutOfMemory { requested, granted } => {
                write!(f, "xin {requested} byte bộ nhớ nhưng chỉ được {granted}")
            }
            Self::Cancelled => write!(f, "task đã bị huỷ"),
            Self::Internal(message) => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for EngineError {}

impl From<ArrowError> for EngineError {
    fn from(e: ArrowError) -> Self {
        match e {
            ArrowError::ExternalError(inner) => match inner.downcast::<EngineError>() {
                Ok(engine) => *engine,
                Err(other) => Self::internal(other),
            },
            other => Self::internal(other),
        }
    }
}

impl From<EngineError> for DataFusionError {
    fn from(e: EngineError) -> Self {
        DataFusionError::External(Box::new(e))
    }
}

impl From<DataFusionError> for EngineError {
    /// Lấy lại lỗi gốc của engine, dù DataFusion đã bọc thêm ngữ cảnh.
    fn from(e: DataFusionError) -> Self {
        match e {
            DataFusionError::External(inner) => match inner.downcast::<EngineError>() {
                Ok(engine) => *engine,
                Err(other) => Self::internal(other),
            },
            DataFusionError::ArrowError(inner, _) => (*inner).into(),
            DataFusionError::Context(_, inner) => (*inner).into(),
            other => Self::internal(other),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loi_engine_giu_nguyen_khi_di_qua_datafusion() {
        let error = EngineError::OutOfMemory {
            requested: 10,
            granted: 3,
        };
        let wrapped = DataFusionError::from(error.clone()).context("đang lọc");
        assert_eq!(EngineError::from(wrapped), error);

        let arrow = ArrowError::ExternalError(Box::new(EngineError::Cancelled));
        assert_eq!(EngineError::from(arrow), EngineError::Cancelled);
    }
}
