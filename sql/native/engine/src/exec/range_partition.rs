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

//! `RangePartitioner` của Spark: partition đích là số dòng biên đứng trước khoá của dòng.

use std::sync::Arc;

use arrow::array::{new_empty_array, Array, ArrayRef, Int32Array, RecordBatch};
use arrow::compute::{concat, SortOptions};
use arrow::datatypes::DataType;
use arrow::row::OwnedRow;

use super::sort::{normalize, SortKey};
use crate::error::{EngineError, Result};
use crate::expr::nested_compare::KeyRows;
use crate::expr::SparkExpr;
use crate::proto;
use crate::types::literal_array;

/// Biểu thức INT cho partition đích, dùng làm partition_id của ShuffleWrite.
#[derive(Debug)]
pub struct RangePartitionId {
    keys: Vec<SortKey>,
    /// So khoá bằng byte, cùng cách với SortExec nên NaN và -0.0 giống Spark.
    converter: KeyRows,
    /// Các dòng biên, tăng dần hẳn theo thứ tự sắp xếp.
    bounds: Vec<OwnedRow>,
}

impl RangePartitionId {
    /// Mỗi phần tử của `bounds` là giá trị các khoá của một dòng biên.
    pub fn new(keys: Vec<SortKey>, bounds: &[&[proto::Literal]]) -> Result<Self> {
        if keys.is_empty() || bounds.iter().any(|bound| bound.len() != keys.len()) {
            return Err(EngineError::internal(
                "dòng biên của shuffle theo khoảng không khớp khoá",
            ));
        }
        // Số partition phải vừa kiểu INT.
        if bounds.len() >= i32::MAX as usize {
            return Err(EngineError::internal("quá nhiều dòng biên"));
        }
        let fields: Vec<_> = keys
            .iter()
            .map(|key| {
                let options = SortOptions {
                    descending: key.descending,
                    nulls_first: key.nulls_first,
                };
                (key.expr.data_type().clone(), options)
            })
            .collect();
        let converter = KeyRows::new(&fields)?;
        let columns = keys
            .iter()
            .enumerate()
            .map(|(index, key)| bound_column(key.expr.data_type(), bounds, index))
            .collect::<Result<Vec<_>>>()?;
        let rows = converter.convert_columns(&columns)?;
        let bounds: Vec<OwnedRow> = (0..rows.num_rows()).map(|i| rows.row(i).owned()).collect();
        if bounds.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(EngineError::internal("các dòng biên không tăng dần"));
        }
        Ok(Self {
            keys,
            converter,
            bounds,
        })
    }
}

/// Cột khoá thứ `index` của mọi dòng biên.
fn bound_column(
    data_type: &DataType,
    bounds: &[&[proto::Literal]],
    index: usize,
) -> Result<ArrayRef> {
    if bounds.is_empty() {
        return Ok(new_empty_array(data_type));
    }
    let values = bounds
        .iter()
        .map(|bound| literal_array(&bound[index], data_type, 1))
        .collect::<Result<Vec<_>>>()?;
    let values: Vec<&dyn Array> = values.iter().map(|value| value.as_ref()).collect();
    Ok(normalize(concat(&values)?))
}

impl SparkExpr for RangePartitionId {
    fn data_type(&self) -> &DataType {
        &DataType::Int32
    }

    fn can_raise(&self) -> bool {
        self.keys.iter().any(|key| key.expr.can_raise())
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let columns = self
            .keys
            .iter()
            .map(|key| Ok(normalize(key.expr.evaluate(batch)?)))
            .collect::<Result<Vec<_>>>()?;
        let rows = self.converter.convert_columns(&columns)?;
        // Khoá bằng dòng biên thì thuộc partition của biên đó.
        let ids = Int32Array::from_iter_values((0..batch.num_rows()).map(|i| {
            let row = rows.row(i);
            self.bounds.partition_point(|bound| bound.row() < row) as i32
        }));
        Ok(Arc::new(ids))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{AsArray, Float64Array};
    use arrow::datatypes::{Field, Int32Type, Schema};

    use super::*;
    use crate::expr::ExprRef;
    use crate::proto::literal::Value;

    #[derive(Debug)]
    struct First(DataType);

    impl SparkExpr for First {
        fn data_type(&self) -> &DataType {
            &self.0
        }

        fn can_raise(&self) -> bool {
            false
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
            Ok(Arc::clone(batch.column(0)))
        }
    }

    fn partitions(values: ArrayRef, descending: bool, bounds: Vec<Value>) -> Vec<i32> {
        let data_type = values.data_type().clone();
        let expr: ExprRef = Arc::new(First(data_type.clone()));
        let key = SortKey {
            expr,
            descending,
            nulls_first: !descending,
        };
        let literals: Vec<Vec<proto::Literal>> = bounds
            .into_iter()
            .map(|value| vec![proto::Literal { value: Some(value) }])
            .collect();
        let slices: Vec<&[proto::Literal]> = literals.iter().map(Vec::as_slice).collect();
        let id = RangePartitionId::new(vec![key], &slices).unwrap();
        let schema = Schema::new(vec![Field::new("a", data_type, true)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![values]).unwrap();
        let result = id.evaluate(&batch).unwrap();
        result.as_primitive::<Int32Type>().values().to_vec()
    }

    #[test]
    fn khoa_bang_bien_thuoc_partition_cua_bien() {
        let values = || -> ArrayRef {
            Arc::new(Int32Array::from(vec![
                None,
                Some(5),
                Some(10),
                Some(11),
                Some(20),
                Some(21),
            ]))
        };
        let bounds = vec![Value::Integral(10), Value::Integral(20)];
        assert_eq!(partitions(values(), false, bounds), [0, 0, 0, 1, 1, 2]);
        let bounds = vec![Value::Integral(20), Value::Integral(10)];
        assert_eq!(partitions(values(), true, bounds), [2, 2, 1, 1, 0, 0]);
    }

    #[test]
    fn so_thuc_so_nhu_spark() {
        let values: ArrayRef = Arc::new(Float64Array::from(vec![
            -0.0,
            0.0,
            1.0,
            f64::INFINITY,
            -f64::NAN,
        ]));
        let bounds = vec![Value::Double(0.0), Value::Double(f64::INFINITY)];
        assert_eq!(partitions(values, false, bounds), [0, 0, 1, 1, 2]);
    }
}
