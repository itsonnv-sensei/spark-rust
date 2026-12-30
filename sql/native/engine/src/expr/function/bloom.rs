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

//! `might_contain` của `BloomFilterMightContain`: bộ lọc là hằng, chỉ giải mã một lần.

use std::sync::Arc;

use arrow::array::{new_null_array, Array, ArrayRef, AsArray, BooleanArray, RecordBatch};
use arrow::buffer::BooleanBuffer;
use arrow::datatypes::{DataType, Int64Type};

use super::Call;
use crate::bloom::BloomFilter;
use crate::error::{EngineError, Result};
use crate::expr::{ExprRef, SparkExpr};

#[derive(Debug)]
struct MightContain {
    /// None khi bộ lọc null.
    filter: Option<BloomFilter>,
    value: ExprRef,
}

/// Đối số đầu là hằng BINARY, đối số sau là BIGINT.
pub(super) fn compile(call: Call) -> Result<ExprRef> {
    let types = call.arg_types();
    if !matches!(types.as_slice(), [DataType::Binary, DataType::Int64])
        || call.data_type != DataType::Boolean
    {
        return Err(call.unsupported());
    }
    let constant = call.args[0]
        .single_value()
        .and_then(|array| array.as_binary_opt::<i32>());
    let Some(constant) = constant else {
        return Err(call.unsupported());
    };
    let filter = if constant.is_null(0) {
        None
    } else {
        let parsed = BloomFilter::parse(constant.value(0));
        Some(parsed.ok_or_else(|| EngineError::internal("bộ lọc bloom không đọc được"))?)
    };
    let value = Arc::clone(&call.args[1]);
    Ok(Arc::new(MightContain { filter, value }))
}

impl SparkExpr for MightContain {
    fn data_type(&self) -> &DataType {
        &DataType::Boolean
    }

    fn can_raise(&self) -> bool {
        self.filter.is_some() && self.value.can_raise()
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        // Bộ lọc null thì Spark không tính giá trị
        let Some(filter) = &self.filter else {
            return Ok(new_null_array(&DataType::Boolean, batch.num_rows()));
        };
        let values = self.value.evaluate(batch)?;
        let values = values
            .as_primitive_opt::<Int64Type>()
            .ok_or_else(|| EngineError::internal("might_contain cần giá trị BIGINT"))?;
        let found = BooleanBuffer::collect_bool(values.len(), |row| {
            values.is_valid(row) && filter.might_contain_long(values.value(row))
        });
        Ok(Arc::new(BooleanArray::new(found, values.nulls().cloned())))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int64Array, RecordBatchOptions};
    use arrow::datatypes::Schema;

    use super::*;
    use crate::bloom::BloomShape;

    #[derive(Debug)]
    struct Values(ArrayRef);

    impl SparkExpr for Values {
        fn data_type(&self) -> &DataType {
            self.0.data_type()
        }

        fn can_raise(&self) -> bool {
            false
        }

        fn evaluate(&self, _: &RecordBatch) -> Result<ArrayRef> {
            Ok(Arc::clone(&self.0))
        }
    }

    fn batch(rows: usize) -> RecordBatch {
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap()
    }

    // BloomFilterMightContain.eval: bộ lọc null hoặc giá trị null cho null
    #[test]
    fn null_cua_bo_loc_va_gia_tri() {
        let mut filter = BloomFilter::new(BloomShape {
            version: 3,
            hashes: 3,
            words: 4,
        });
        filter.put_long(1);
        let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));
        let value: ExprRef = Arc::new(Values(values));
        let found = MightContain {
            filter: Some(filter),
            value: Arc::clone(&value),
        };
        let result = found.evaluate(&batch(2)).unwrap();
        let expected = BooleanArray::from(vec![Some(true), None]);
        assert_eq!(result.as_boolean(), &expected);
        let empty = MightContain {
            filter: None,
            value,
        };
        assert_eq!(empty.evaluate(&batch(2)).unwrap().null_count(), 2);
    }
}
