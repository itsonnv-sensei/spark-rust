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

//! Biểu thức chưa có bản Rust: gửi các cột đối số sang JVM và nhận lại cột kết quả.

use arrow::array::{new_empty_array, ArrayRef, RecordBatch};
use arrow::datatypes::DataType;

use super::{compile, CompileContext, ExprRef, SparkExpr};
use crate::error::Result;
use crate::proto;

#[derive(Debug)]
struct HostCallExpr {
    id: u32,
    args: Vec<ExprRef>,
    data_type: DataType,
}

pub(super) fn host_call(
    id: u32,
    data_type: DataType,
    call: &proto::HostCall,
    context: &CompileContext,
) -> Result<ExprRef> {
    let args = call
        .args
        .iter()
        .map(|arg| compile(arg, context))
        .collect::<Result<_>>()?;
    Ok(std::sync::Arc::new(HostCallExpr {
        id,
        args,
        data_type,
    }))
}

impl SparkExpr for HostCallExpr {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    // Không biết trước nên coi như có thể lỗi, nhờ vậy chỉ gửi những dòng Spark cũng tính
    fn can_raise(&self) -> bool {
        true
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(new_empty_array(&self.data_type));
        }
        let columns = self
            .args
            .iter()
            .map(|arg| arg.evaluate(batch))
            .collect::<Result<Vec<_>>>()?;
        crate::ffi::evaluate_on_host(self.id, &columns, rows, &self.data_type)
    }
}
