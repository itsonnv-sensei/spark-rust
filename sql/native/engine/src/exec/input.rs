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

//! Toán tử lá đọc luồng Arrow do JVM đưa vào.

use std::fmt;
use std::sync::{Arc, Mutex};

use arrow::array::{ArrayData, RecordBatch};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::error::ArrowError;
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet, RecordOutput,
};
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};

use super::{batch_with_rows, plan_properties};
use crate::error::{EngineError, Result};
use crate::plan::InputReader;
use crate::types::{relabel, relabel_array};

/// Đọc một `InputReader` đúng một lần, trên chính luồng đang poll stream.
pub struct InputExec {
    index: u32,
    reader: Mutex<Option<InputReader>>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl InputExec {
    /// `schema` là schema bên trong engine. Schema của `reader` phải khớp sau khi đổi nhãn.
    pub fn new(index: u32, reader: InputReader, schema: SchemaRef) -> Result<Self> {
        let actual = reader.schema();
        check_types(
            index,
            &schema,
            actual.fields().iter().map(|f| f.data_type()),
        )?;
        Ok(Self {
            index,
            reader: Mutex::new(Some(reader)),
            properties: plan_properties(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

/// So số cột và kiểu của dữ liệu đầu vào với kế hoạch.
fn check_types<'a>(
    index: u32,
    schema: &SchemaRef,
    actual: impl ExactSizeIterator<Item = &'a DataType>,
) -> Result<()> {
    if actual.len() != schema.fields().len() {
        return Err(EngineError::internal(format!(
            "đầu vào {index} có {} cột nhưng kế hoạch ghi {}",
            actual.len(),
            schema.fields().len()
        )));
    }
    for (position, (data_type, field)) in actual.zip(schema.fields()).enumerate() {
        // Đổi nhãn một mảng rỗng là đủ biết hai kiểu có cùng bố trí hay không.
        if relabel(ArrayData::new_empty(data_type), field.data_type()).is_err() {
            return Err(EngineError::internal(format!(
                "đầu vào {index}, cột {position} ({}) có kiểu {data_type} nhưng kế hoạch ghi {}",
                field.name(),
                field.data_type()
            )));
        }
    }
    Ok(())
}

/// Đổi nhãn từng cột về kiểu của engine mà không chép dữ liệu.
fn convert(index: u32, schema: &SchemaRef, batch: &RecordBatch) -> Result<RecordBatch> {
    if batch.num_columns() != schema.fields().len() {
        return Err(EngineError::internal(format!(
            "batch của đầu vào {index} có {} cột nhưng kế hoạch ghi {}",
            batch.num_columns(),
            schema.fields().len()
        )));
    }
    let columns = batch.columns().iter().zip(schema.fields());
    let columns = columns
        .map(|(column, field)| relabel_array(column, field.data_type()))
        .collect::<Result<Vec<_>>>()?;
    batch_with_rows(schema, columns, batch.num_rows())
}

/// Batch kế tiếp của đầu vào `index`, None khi hết.
pub(crate) fn next_input(
    index: u32,
    schema: &SchemaRef,
    reader: &mut InputReader,
) -> Option<Result<RecordBatch>> {
    reader.next().map(|item| match item {
        Ok(batch) => convert(index, schema, &batch),
        Err(ArrowError::ExternalError(error)) => Err(EngineError::internal(error)),
        Err(error) => Err(EngineError::Input {
            index,
            message: error.to_string(),
        }),
    })
}

impl fmt::Debug for InputExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InputExec")
            .field("index", &self.index)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for InputExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "InputExec: index={}", self.index)
    }
}

impl ExecutionPlan for InputExec {
    fn name(&self) -> &str {
        "InputExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(EngineError::internal("InputExec không nhận toán tử con").into());
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        if partition != 0 {
            let message = format!("InputExec không có partition {partition}");
            return Err(EngineError::internal(message).into());
        }
        let index = self.index;
        let reader = self
            .reader
            .lock()
            .map_err(|_| EngineError::internal("khoá của đầu vào đã hỏng"))?
            .take()
            .ok_or_else(|| EngineError::internal(format!("đầu vào {index} đã được đọc")))?;
        let schema = self.schema();
        let output_schema = Arc::clone(&schema);
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let mut reader = Some(reader);
        let batches = std::iter::from_fn(move || {
            let timer = metrics.elapsed_compute().timer();
            let item = next_input(index, &schema, reader.as_mut()?);
            timer.done();
            // Hết dữ liệu hoặc lỗi thì giải phóng reader và kết thúc stream.
            if !matches!(item, Some(Ok(_))) {
                reader = None;
            }
            item.map(|result| match result {
                Ok(batch) => Ok(batch.record_output(&metrics)),
                Err(error) => Err(error.into()),
            })
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            output_schema,
            futures::stream::iter(batches),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, AsArray, Int32Array, RecordBatchIterator};
    use arrow::array::{RecordBatchOptions, StringArray};
    use arrow::buffer::{Buffer, OffsetBuffer};
    use arrow::datatypes::{Field, Schema};
    use datafusion_physical_plan::metrics::MetricValue;

    use super::*;
    use crate::exec::testing::{int_batch, int_schema, run, source};

    fn schema_of(data_type: DataType) -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("a", data_type, true)]))
    }

    fn empty_reader(schema: SchemaRef) -> InputReader {
        Box::new(RecordBatchIterator::new(Vec::new(), schema))
    }

    #[test]
    fn dung_schema_thi_du_lieu_di_qua_va_co_so_do() {
        let batch = int_batch(vec![Some(1), None]);
        let plan = source(int_schema(), vec![batch.clone(), batch.clone()]);
        assert_eq!(run(&plan), vec![Ok(batch.clone()), Ok(batch)]);
        let metrics = plan.metrics().unwrap();
        assert_eq!(metrics.output_rows(), Some(4));
        let batches = metrics.sum(|m| matches!(m.value(), MetricValue::OutputBatches(_)));
        assert_eq!(batches.map(|v| v.as_usize()), Some(2));
    }

    #[test]
    fn sai_kieu_hoac_sai_so_cot_bi_tu_choi() {
        let wrong_type = InputExec::new(0, empty_reader(int_schema()), schema_of(DataType::Int64));
        assert!(wrong_type.unwrap_err().to_string().contains("cột 0"));
        let empty = Arc::new(Schema::empty());
        assert!(InputExec::new(0, empty_reader(int_schema()), empty).is_err());
    }

    #[test]
    fn batch_lech_voi_schema_cua_reader_bi_bao_loi() {
        let schema = schema_of(DataType::Int64);
        let batches = vec![Ok(int_batch(vec![Some(1)]))];
        let reader = RecordBatchIterator::new(batches, Arc::clone(&schema));
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(InputExec::new(0, Box::new(reader), schema).unwrap());
        assert!(matches!(run(&plan)[..], [Err(EngineError::Internal(_))]));
    }

    #[test]
    fn utf8_khong_hop_le_di_qua_nguyen_ven() {
        let offsets = OffsetBuffer::new(vec![0, 2].into());
        let values = Buffer::from_vec(vec![0xff_u8, 0xc3]);
        // SAFETY: offset hợp lệ. Byte sai UTF-8 là chủ ý và không bao giờ được đọc như str.
        let strings = unsafe { StringArray::new_unchecked(offsets, values, None) };
        let input_schema = schema_of(DataType::Utf8);
        let column: ArrayRef = Arc::new(strings);
        let batch = RecordBatch::try_new(Arc::clone(&input_schema), vec![column]).unwrap();
        let reader = RecordBatchIterator::new(vec![Ok(batch)], input_schema);
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(InputExec::new(0, Box::new(reader), schema_of(DataType::Binary)).unwrap());
        let output = run(&plan).remove(0).unwrap();
        assert_eq!(output.column(0).as_binary::<i32>().value(0), [0xff, 0xc3]);
    }

    #[test]
    fn batch_khong_cot_giu_dung_so_dong() {
        let schema: SchemaRef = Arc::new(Schema::empty());
        let options = RecordBatchOptions::new().with_row_count(Some(3));
        let batch = RecordBatch::try_new_with_options(Arc::clone(&schema), vec![], &options);
        let plan = source(schema, vec![batch.unwrap()]);
        assert_eq!(run(&plan).remove(0).unwrap().num_rows(), 3);
    }

    #[test]
    fn reader_loi_giua_chung_bao_dung_dau_vao_va_dung_lai() {
        let column: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        let batch = RecordBatch::try_new(int_schema(), vec![column]).unwrap();
        let items = vec![
            Ok(batch.clone()),
            Err(ArrowError::ComputeError("hỏng".to_string())),
            Ok(batch.clone()),
        ];
        let reader = RecordBatchIterator::new(items, int_schema());
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(InputExec::new(5, Box::new(reader), int_schema()).unwrap());
        let message = ArrowError::ComputeError("hỏng".to_string()).to_string();
        let error = EngineError::Input { index: 5, message };
        assert_eq!(run(&plan), vec![Ok(batch), Err(error)]);
        // Lần chạy thứ hai phải bị từ chối.
        assert!(plan.execute(0, Arc::new(TaskContext::default())).is_err());
    }
}
