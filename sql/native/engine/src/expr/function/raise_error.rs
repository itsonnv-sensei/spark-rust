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

//! `raise_error` của Spark: dòng nào tới được đây cũng báo lỗi.

use std::sync::Arc;

use arrow::array::{new_null_array, ArrayRef, RecordBatch};
use arrow::datatypes::DataType;

use super::Call;
use crate::error::{EngineError, Result};
use crate::expr::{ExprRef, SparkExpr};

pub(super) fn compile(call: Call) -> Result<ExprRef> {
    if call.args.len() != 2 {
        return Err(call.unsupported());
    }
    Ok(Arc::new(RaiseError {
        id: call.id,
        data_type: call.data_type,
        args: call.args,
    }))
}

#[derive(Debug)]
struct RaiseError {
    id: u32,
    data_type: DataType,
    args: Vec<ExprRef>,
}

impl SparkExpr for RaiseError {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn can_raise(&self) -> bool {
        true
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        if batch.num_rows() == 0 {
            return Ok(new_null_array(&self.data_type, 0));
        }
        // Spark dừng ở dòng đầu tiên nên chỉ cần đối số của dòng đó
        let first = batch.slice(0, 1);
        let operands = self
            .args
            .iter()
            .map(|arg| arg.evaluate(&first))
            .collect::<Result<Vec<_>>>()?;
        let operands: Vec<&ArrayRef> = operands.iter().collect();
        Err(EngineError::at_row(self.id, 0, &operands))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::Int32Array;

    use super::*;

    /// Theo RaiseError.eval trong misc.scala: có dòng là lỗi, không dòng thì không.
    #[test]
    fn chi_loi_khi_co_dong() {
        let expression = RaiseError {
            id: 9,
            data_type: DataType::Boolean,
            args: Vec::new(),
        };
        let column: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
        let batch = RecordBatch::try_from_iter([("c", column)]).unwrap();
        let empty = expression.evaluate(&batch.slice(0, 0)).unwrap();
        assert_eq!(empty.len(), 0);
        let error = expression.evaluate(&batch);
        assert!(matches!(error, Err(EngineError::Row(e)) if e.expression_id == 9));
    }
}
