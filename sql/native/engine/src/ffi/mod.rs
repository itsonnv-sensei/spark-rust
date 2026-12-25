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

//! Cài đặt các hàm C trong `include/engine.h`.
//!
//! Mọi thân hàm đều chạy trong `catch_unwind`, vì panic không được vượt qua giao diện C.

mod host;
mod stream;

use std::any::Any;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::slice;
use std::sync::Arc;

use arrow::ffi_stream::FFI_ArrowArrayStream;
use datafusion_physical_plan::metrics::MetricValue;
use datafusion_physical_plan::ExecutionPlan;
use prost::Message;

pub use host::{SparkEngineHost, SparkEngineSink};

use crate::error::{EngineError, Result};
use crate::plan::InputReader;
use crate::proto;
use stream::{Execution, ImportedReader};

/// Phải khớp `SPARK_ENGINE_ABI_VERSION` trong `engine.h`.
const ABI_VERSION: i32 = 1;

/// Mã trả về khi hàm lỗi.
const FAILURE: i32 = 1;

/// Tham số của `spark_engine_open`, cùng bố trí bộ nhớ với struct trong `engine.h`.
#[repr(C)]
#[derive(Debug)]
pub struct SparkEngineOpenInfo {
    pub plan: *const u8,
    pub plan_length: i64,
    pub inputs: *mut *mut FFI_ArrowArrayStream,
    pub n_inputs: i64,
    pub task: i64,
    pub partition: i64,
}

/// Chạy `body` và đổi panic thành lỗi internal.
fn catch<T>(body: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(body)).unwrap_or_else(|payload| {
        let message = panic_message(payload.as_ref());
        Err(EngineError::Internal(format!("engine bị panic: {message}")))
    })
}

fn panic_message(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("không rõ nguyên nhân")
}

/// Đổi kết quả thành mã trả về, gửi `EngineError` vào sink khi lỗi.
fn report(result: Result<()>, sink: SparkEngineSink, arg: i64) -> i32 {
    let Err(error) = result else {
        return 0;
    };
    let sent = catch(|| host::send(sink, arg, &error.to_proto().encode_to_vec()));
    if let Err(send_error) = sent {
        log::error!("không gửi được lỗi ({error}): {send_error}");
    }
    FAILURE
}

#[no_mangle]
pub extern "C" fn spark_engine_abi_version() -> i32 {
    ABI_VERSION
}

/// # Safety
///
/// `host` là NULL hoặc trỏ tới struct hợp lệ. Các hàm trong đó và `error_sink` phải gọi được.
#[no_mangle]
pub unsafe extern "C" fn spark_engine_init(
    host: *const SparkEngineHost,
    error_sink: SparkEngineSink,
    error_arg: i64,
) -> i32 {
    let result = catch(|| {
        // SAFETY: người gọi bảo đảm host là NULL hoặc trỏ tới struct hợp lệ.
        let host = unsafe { host.as_ref() }
            .ok_or_else(|| EngineError::internal("con trỏ host là NULL"))?;
        host::register(*host)
    });
    report(result, error_sink, error_arg)
}

/// # Safety
///
/// Các con trỏ là NULL hoặc hợp lệ theo mô tả trong `engine.h`.
#[no_mangle]
pub unsafe extern "C" fn spark_engine_open(
    info: *const SparkEngineOpenInfo,
    out_handle: *mut i64,
    out_stream: *mut FFI_ArrowArrayStream,
    error_sink: SparkEngineSink,
    error_arg: i64,
) -> i32 {
    // SAFETY: các con trỏ được chuyển nguyên từ người gọi, cùng điều kiện an toàn.
    let result = catch(|| unsafe { open(info, out_handle, out_stream) });
    report(result, error_sink, error_arg)
}

/// # Safety
///
/// Như [`spark_engine_open`].
unsafe fn open(
    info: *const SparkEngineOpenInfo,
    out_handle: *mut i64,
    out_stream: *mut FFI_ArrowArrayStream,
) -> Result<()> {
    // SAFETY: người gọi bảo đảm info là NULL hoặc trỏ tới struct hợp lệ.
    let info =
        unsafe { info.as_ref() }.ok_or_else(|| EngineError::internal("con trỏ info là NULL"))?;
    // Phải nhận quyền sở hữu mọi luồng trước khi làm việc khác có thể lỗi.
    // SAFETY: info hợp lệ theo điều kiện của hàm.
    let streams = unsafe { take_inputs(info) }?;
    if out_handle.is_null() || out_stream.is_null() {
        return Err(EngineError::internal("con trỏ đầu ra là NULL"));
    }
    let length = usize::try_from(info.plan_length)
        .map_err(|_| EngineError::internal("độ dài kế hoạch bị âm"))?;
    let plan = match (info.plan.is_null(), length) {
        (_, 0) => &[][..],
        (true, _) => return Err(EngineError::internal("con trỏ kế hoạch là NULL")),
        // SAFETY: plan khác NULL và có đúng plan_length byte trong suốt lời gọi.
        (false, _) => unsafe { slice::from_raw_parts(info.plan, length) },
    };
    let readers = streams
        .into_iter()
        .zip(0u32..)
        .map(|(stream, index)| match ImportedReader::new(stream) {
            Ok(reader) => Ok(Box::new(reader) as InputReader),
            Err(error) => {
                log::warn!("không đọc được schema của đầu vào {index}: {error}");
                Err(EngineError::Input(index))
            }
        })
        .collect::<Result<Vec<_>>>()?;
    log::debug!("mở task {} partition {}", info.task, info.partition);
    let (execution, stream) = stream::start(plan, readers, info.task)?;
    // SAFETY: out_handle khác NULL.
    unsafe { out_handle.write(into_handle(execution)) };
    // SAFETY: out_stream khác NULL và là vùng nhớ trống do người gọi cấp.
    unsafe { out_stream.write(stream) };
    Ok(())
}

/// Chuyển quyền sở hữu mọi luồng đầu vào, đặt release của struct phía JVM thành NULL.
///
/// # Safety
///
/// `info.inputs` phải trỏ tới `info.n_inputs` con trỏ, mỗi con trỏ là NULL hoặc một luồng hợp lệ.
unsafe fn take_inputs(info: &SparkEngineOpenInfo) -> Result<Vec<FFI_ArrowArrayStream>> {
    let count =
        usize::try_from(info.n_inputs).map_err(|_| EngineError::internal("số đầu vào bị âm"))?;
    if count > 0 && info.inputs.is_null() {
        return Err(EngineError::internal("con trỏ mảng đầu vào là NULL"));
    }
    let mut streams = Vec::new();
    let mut missing = None;
    for index in 0..count {
        // SAFETY: index nằm trong mảng có n_inputs phần tử.
        let pointer = unsafe { *info.inputs.add(index) };
        if pointer.is_null() {
            missing.get_or_insert(index);
            continue;
        }
        // SAFETY: con trỏ khác NULL trỏ tới luồng hợp lệ, from_raw để lại release NULL.
        streams.push(unsafe { FFI_ArrowArrayStream::from_raw(pointer) });
    }
    match missing {
        Some(index) => Err(EngineError::internal(format!("đầu vào {index} là NULL"))),
        None => Ok(streams),
    }
}

fn into_handle(execution: Arc<Execution>) -> i64 {
    Arc::into_raw(execution) as usize as i64
}

/// # Safety
///
/// `handle` là 0 hoặc handle từ `spark_engine_open` chưa bị đóng.
unsafe fn execution_of<'a>(handle: i64) -> Result<&'a Execution> {
    let pointer = handle as usize as *const Execution;
    // SAFETY: handle khác 0 là con trỏ từ Arc::into_raw và Arc còn sống tới khi close.
    unsafe { pointer.as_ref() }.ok_or_else(|| EngineError::internal("handle là 0"))
}

/// # Safety
///
/// `handle` là 0 hoặc handle chưa đóng, `sink` phải gọi được.
#[no_mangle]
pub unsafe extern "C" fn spark_engine_last_error(
    handle: i64,
    sink: SparkEngineSink,
    arg: i64,
) -> i32 {
    let result = catch(|| {
        // SAFETY: người gọi bảo đảm handle chưa đóng.
        let execution = unsafe { execution_of(handle) }?;
        match execution.error() {
            Some(error) => host::send(sink, arg, &error.to_proto().encode_to_vec()),
            None => Ok(()),
        }
    });
    status(result)
}

/// # Safety
///
/// `handle` là 0 hoặc handle chưa đóng, `sink` phải gọi được.
#[no_mangle]
pub unsafe extern "C" fn spark_engine_metrics(handle: i64, sink: SparkEngineSink, arg: i64) -> i32 {
    let result = catch(|| {
        // SAFETY: người gọi bảo đảm handle chưa đóng.
        let execution = unsafe { execution_of(handle) }?;
        let mut operators = Vec::new();
        collect_metrics(execution.plan(), &mut operators);
        let metrics = proto::Metrics { operators };
        host::send(sink, arg, &metrics.encode_to_vec())
    });
    status(result)
}

/// Mã trả về của các hàm đọc, sink chỉ dùng cho dữ liệu nên lỗi được ghi log.
fn status(result: Result<()>) -> i32 {
    match result {
        Ok(()) => 0,
        Err(error) => {
            log::error!("không đọc được trạng thái của lần chạy: {error}");
            FAILURE
        }
    }
}

/// Duyệt trước cây toán tử, mỗi toán tử một phần tử.
fn collect_metrics(plan: &Arc<dyn ExecutionPlan>, operators: &mut Vec<proto::OperatorMetrics>) {
    let metrics = plan.metrics().unwrap_or_default();
    let to_i64 = |value: Option<usize>| i64::try_from(value.unwrap_or(0)).unwrap_or(i64::MAX);
    // sum_by_name không tính loại OutputBatches nên phải lọc theo biến thể.
    let batches = metrics
        .sum(|metric| matches!(metric.value(), MetricValue::OutputBatches(_)))
        .map(|value| value.as_usize());
    operators.push(proto::OperatorMetrics {
        output_rows: to_i64(metrics.output_rows()),
        output_batches: to_i64(batches),
        elapsed_nanos: to_i64(metrics.elapsed_compute()),
    });
    for child in plan.children() {
        collect_metrics(child, operators);
    }
}

/// # Safety
///
/// `handle` là 0 hoặc handle chưa đóng. Sau lời gọi này không được dùng lại handle.
#[no_mangle]
pub unsafe extern "C" fn spark_engine_close(handle: i64) {
    if handle == 0 {
        return;
    }
    let result = catch(|| {
        let pointer = handle as usize as *const Execution;
        // SAFETY: handle lấy từ Arc::into_raw và chỉ được đóng một lần.
        drop(unsafe { Arc::from_raw(pointer) });
        Ok(())
    });
    if let Err(error) = result {
        log::warn!("lỗi khi đóng handle: {error}");
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::ffi::{c_char, c_int, c_void};
    use std::ptr;
    use std::sync::Once;

    use arrow::array::{
        Array, ArrayData, ArrayRef, AsArray, BooleanArray, Int32Array, RecordBatch,
        RecordBatchIterator, RecordBatchReader, StringArray,
    };
    use arrow::buffer::{Buffer, OffsetBuffer};
    use arrow::datatypes::{DataType, Decimal128Type, Field, Int32Type, Schema, SchemaRef};
    use arrow::error::ArrowError;
    use arrow::ffi::{from_ffi_and_data_type, FFI_ArrowArray, FFI_ArrowSchema};
    use arrow::ffi_stream::ArrowArrayStreamReader;

    use super::*;
    use crate::proto::engine_error::Kind as ErrorKind;
    use crate::proto::operator::Kind as OperatorKind;
    use crate::proto::PrimitiveType;

    /// Task có mã này được host giả coi là đã bị huỷ.
    const CANCELLED_TASK: i64 = 99;

    thread_local! {
        static SINK_BYTES: RefCell<Option<Vec<u8>>> = const { RefCell::new(None) };
    }

    unsafe extern "C" fn sink(_arg: i64, data: *const u8, length: i64) {
        // SAFETY: engine truyền con trỏ và độ dài của cùng một slice.
        let bytes = unsafe { slice::from_raw_parts(data, length as usize) };
        SINK_BYTES.with(|cell| *cell.borrow_mut() = Some(bytes.to_vec()));
    }

    unsafe extern "C" fn is_cancelled(task: i64) -> i32 {
        i32::from(task == CANCELLED_TASK)
    }

    unsafe extern "C" fn acquire_memory(_task: i64, bytes: i64) -> i64 {
        bytes
    }

    unsafe extern "C" fn release_memory(_task: i64, _bytes: i64) {}

    unsafe extern "C" fn log_message(_level: i32, _message: *const u8, _length: i64) {}

    const HOST: SparkEngineHost = SparkEngineHost {
        is_cancelled: Some(is_cancelled),
        acquire_memory: Some(acquire_memory),
        release_memory: Some(release_memory),
        log: Some(log_message),
    };

    fn ensure_init() {
        static INIT: Once = Once::new();
        INIT.call_once(|| {
            // SAFETY: HOST và sink hợp lệ.
            assert_eq!(unsafe { spark_engine_init(&HOST, Some(sink), 0) }, 0);
        });
    }

    fn take_sink() -> Option<Vec<u8>> {
        SINK_BYTES.with(|cell| cell.borrow_mut().take())
    }

    fn take_error() -> ErrorKind {
        let bytes = take_sink().expect("sink phải được gọi");
        proto::EngineError::decode(bytes.as_slice())
            .unwrap()
            .kind
            .unwrap()
    }

    fn last_error(handle: i64) -> Option<ErrorKind> {
        take_sink();
        // SAFETY: handle còn mở.
        assert_eq!(unsafe { spark_engine_last_error(handle, Some(sink), 0) }, 0);
        take_sink().map(|bytes| {
            proto::EngineError::decode(bytes.as_slice())
                .unwrap()
                .kind
                .unwrap()
        })
    }

    fn close(handle: i64) {
        // SAFETY: mỗi handle chỉ được đóng một lần trong test.
        unsafe { spark_engine_close(handle) };
    }

    fn primitive(value: PrimitiveType) -> proto::DataType {
        let kind = proto::data_type::Kind::Primitive(value.into());
        proto::DataType { kind: Some(kind) }
    }

    fn operator(
        kind: OperatorKind,
        children: Vec<proto::Operator>,
        types: &[proto::DataType],
    ) -> proto::Operator {
        let output = types
            .iter()
            .enumerate()
            .map(|(index, data_type)| proto::Field {
                name: format!("c{index}"),
                r#type: Some(*data_type),
                nullable: true,
            })
            .collect();
        proto::Operator {
            children,
            output,
            kind: Some(kind),
        }
    }

    fn input(types: &[proto::DataType]) -> proto::Operator {
        let kind = OperatorKind::Input(proto::Input { index: 0 });
        operator(kind, vec![], types)
    }

    fn column(index: u32, data_type: proto::DataType) -> proto::Expression {
        proto::Expression {
            id: index + 1,
            r#type: Some(data_type),
            kind: Some(proto::expression::Kind::Column(index)),
        }
    }

    fn encode(root: proto::Operator) -> Vec<u8> {
        proto::PlanFragment {
            version: crate::PLAN_VERSION,
            root: Some(root),
            session_time_zone: "UTC".to_string(),
            batch_size: 1024,
        }
        .encode_to_vec()
    }

    fn schema_of(types: &[DataType]) -> SchemaRef {
        let fields: Vec<Field> = types
            .iter()
            .enumerate()
            .map(|(index, data_type)| Field::new(format!("c{index}"), data_type.clone(), true))
            .collect();
        Arc::new(Schema::new(fields))
    }

    fn batch_of(columns: Vec<ArrayRef>) -> RecordBatch {
        let types: Vec<DataType> = columns.iter().map(|c| c.data_type().clone()).collect();
        RecordBatch::try_new(schema_of(&types), columns).unwrap()
    }

    fn int_batch(values: Vec<i32>) -> RecordBatch {
        batch_of(vec![Arc::new(Int32Array::from(values))])
    }

    fn source(
        schema: SchemaRef,
        items: Vec<Result<RecordBatch, ArrowError>>,
    ) -> FFI_ArrowArrayStream {
        FFI_ArrowArrayStream::new(Box::new(RecordBatchIterator::new(items, schema)))
    }

    fn batch_source(batch: RecordBatch) -> FFI_ArrowArrayStream {
        source(batch.schema(), vec![Ok(batch)])
    }

    fn int_source(values: Vec<i32>) -> FFI_ArrowArrayStream {
        batch_source(int_batch(values))
    }

    fn int_plan() -> Vec<u8> {
        encode(input(&[primitive(PrimitiveType::Int)]))
    }

    /// Gọi `spark_engine_open` với một luồng đầu vào.
    fn open_one(
        plan: &[u8],
        source: &mut FFI_ArrowArrayStream,
        task: i64,
    ) -> Result<(i64, FFI_ArrowArrayStream), ErrorKind> {
        ensure_init();
        take_sink();
        let mut inputs = [ptr::from_mut(source)];
        let info = SparkEngineOpenInfo {
            plan: plan.as_ptr(),
            plan_length: plan.len() as i64,
            inputs: inputs.as_mut_ptr(),
            n_inputs: 1,
            task,
            partition: 0,
        };
        let mut handle = 0;
        let mut output = FFI_ArrowArrayStream::empty();
        // SAFETY: mọi con trỏ trỏ tới biến cục bộ còn sống.
        let status = unsafe { spark_engine_open(&info, &mut handle, &mut output, Some(sink), 0) };
        if status == 0 {
            Ok((handle, output))
        } else {
            assert_eq!(handle, 0);
            assert!(output.release.is_none());
            Err(take_error())
        }
    }

    fn reader(stream: FFI_ArrowArrayStream) -> ArrowArrayStreamReader {
        ArrowArrayStreamReader::try_new(stream).unwrap()
    }

    fn read_all(stream: FFI_ArrowArrayStream) -> Vec<RecordBatch> {
        reader(stream).collect::<Result<_, _>>().unwrap()
    }

    #[test]
    fn init_lan_hai_bi_tu_choi() {
        ensure_init();
        take_sink();
        // SAFETY: HOST và sink hợp lệ.
        assert_ne!(unsafe { spark_engine_init(&HOST, Some(sink), 0) }, 0);
        assert!(matches!(take_error(), ErrorKind::Internal(_)));
        assert_eq!(spark_engine_abi_version(), 1);
    }

    #[test]
    fn input_di_thang() {
        let batch = int_batch(vec![1, 2, 3]);
        let mut source = batch_source(batch.clone());
        let (handle, stream) = open_one(&int_plan(), &mut source, 1).unwrap();
        assert!(source.release.is_none());
        let mut output = reader(stream);
        assert_eq!(output.next().unwrap().unwrap(), batch);
        // Đã hết thì mọi lần gọi tiếp vẫn là hết.
        assert!(output.next().is_none());
        assert!(output.next().is_none());
        assert_eq!(last_error(handle), None);
        close(handle);
    }

    fn filter_project_plan() -> Vec<u8> {
        let boolean = primitive(PrimitiveType::Boolean);
        let int = primitive(PrimitiveType::Int);
        let types = [boolean, int];
        let filter = OperatorKind::Filter(proto::Filter {
            condition: Some(column(0, boolean)),
        });
        let project = OperatorKind::Project(proto::Project {
            expressions: vec![column(1, int)],
        });
        let filter = operator(filter, vec![input(&types)], &types);
        encode(operator(project, vec![filter], &[int]))
    }

    fn filter_source() -> FFI_ArrowArrayStream {
        batch_source(batch_of(vec![
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                None,
                Some(true),
            ])),
            Arc::new(Int32Array::from(vec![10, 20, 30, 40])),
        ]))
    }

    #[test]
    fn project_va_filter_theo_cot_boolean_co_so_do() {
        let (handle, stream) = open_one(&filter_project_plan(), &mut filter_source(), 1).unwrap();
        let output = read_all(stream);
        assert_eq!(output.len(), 1);
        assert_eq!(
            output[0].column(0).as_primitive::<Int32Type>().values(),
            &[10, 40]
        );

        take_sink();
        // SAFETY: handle còn mở.
        assert_eq!(unsafe { spark_engine_metrics(handle, Some(sink), 0) }, 0);
        let metrics = proto::Metrics::decode(take_sink().unwrap().as_slice()).unwrap();
        let rows: Vec<_> = metrics.operators.iter().map(|m| m.output_rows).collect();
        let batches: Vec<_> = metrics.operators.iter().map(|m| m.output_batches).collect();
        assert_eq!(rows, [2, 2, 4]);
        assert_eq!(batches, [1, 1, 1]);
        close(handle);
    }

    #[test]
    fn chuoi_khong_hop_le_utf8_giu_nguyen_byte() {
        let offsets = OffsetBuffer::new(vec![0, 2, 3].into());
        let values = Buffer::from_vec(vec![0xff_u8, 0xc3, 0x00]);
        // SAFETY: offset hợp lệ. Byte sai UTF-8 là chủ ý và không bao giờ được đọc như str.
        let strings = unsafe { StringArray::new_unchecked(offsets, values, None) };
        let plan = encode(input(&[primitive(PrimitiveType::String)]));
        let mut source = batch_source(batch_of(vec![Arc::new(strings)]));
        let (handle, stream) = open_one(&plan, &mut source, 1).unwrap();
        let output = read_all(stream);
        let data = output[0].column(0).to_data();
        assert_eq!(data.data_type(), &DataType::Utf8);
        assert_eq!(data.buffers()[0].typed_data::<i32>(), [0, 2, 3]);
        assert_eq!(data.buffers()[1].as_slice(), [0xff, 0xc3, 0x00]);
        close(handle);
    }

    #[test]
    fn batch_bi_slice_xuat_ra_co_offset_0() {
        let booleans = BooleanArray::from(vec![
            Some(true),
            Some(true),
            Some(true),
            None,
            Some(false),
            Some(true),
        ]);
        let strings = StringArray::from(vec!["a", "bb", "ccc", "d", "ee", "fff"]);
        let batch = batch_of(vec![Arc::new(booleans), Arc::new(strings)]).slice(3, 3);
        let plan = encode(input(&[
            primitive(PrimitiveType::Boolean),
            primitive(PrimitiveType::String),
        ]));
        let mut source = batch_source(batch.clone());
        let (handle, mut stream) = open_one(&plan, &mut source, 1).unwrap();
        let mut array = FFI_ArrowArray::empty();
        // SAFETY: luồng còn sống và array trống.
        let code = unsafe { stream.get_next.unwrap()(&mut stream, &mut array) };
        assert_eq!(code, 0);
        assert_eq!(array.offset(), 0);
        assert_eq!(array.child(0).offset(), 0);
        assert_eq!(array.child(1).offset(), 0);
        // SAFETY: buffer 1 của mảng utf8 là offset i32 và có ít nhất một phần tử.
        assert_eq!(unsafe { *array.child(1).buffer(1).cast::<i32>() }, 0);
        let data_type = DataType::Struct(batch.schema().fields().clone());
        // SAFETY: mảng do engine xuất theo đúng schema này.
        let data = unsafe { from_ffi_and_data_type(array, data_type) }.unwrap();
        assert_eq!(&data.child_data()[0], &batch.column(0).to_data());
        assert_eq!(&data.child_data()[1], &batch.column(1).to_data());
        close(handle);
    }

    #[test]
    fn batch_khong_cot_giu_so_dong() {
        let project = OperatorKind::Project(proto::Project {
            expressions: vec![],
        });
        let child = input(&[primitive(PrimitiveType::Int)]);
        let plan = encode(operator(project, vec![child], &[]));
        let (handle, stream) = open_one(&plan, &mut int_source(vec![1, 2, 3]), 1).unwrap();
        let output = read_all(stream);
        assert_eq!((output[0].num_columns(), output[0].num_rows()), (0, 3));
        close(handle);
    }

    #[test]
    fn reader_loi_giua_chung_bao_dung_dau_vao() {
        let batch = int_batch(vec![1]);
        let items = vec![
            Ok(batch.clone()),
            Err(ArrowError::ComputeError("hỏng".to_string())),
            Ok(batch.clone()),
        ];
        let mut source = source(batch.schema(), items);
        let (handle, stream) = open_one(&int_plan(), &mut source, 1).unwrap();
        let mut output = reader(stream);
        assert_eq!(output.next().unwrap().unwrap(), batch);
        assert!(output.next().unwrap().is_err());
        assert!(output.next().unwrap().is_err());
        let expected = ErrorKind::Input(proto::InputError { index: 0 });
        assert_eq!(last_error(handle), Some(expected));
        close(handle);
    }

    struct PanicReader(SchemaRef);

    impl Iterator for PanicReader {
        type Item = Result<RecordBatch, ArrowError>;

        fn next(&mut self) -> Option<Self::Item> {
            panic!("reader hỏng")
        }
    }

    impl RecordBatchReader for PanicReader {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.0)
        }
    }

    #[test]
    fn reader_panic_thanh_loi_internal() {
        ensure_init();
        // Panic không đi qua được callback C của Arrow, nên đưa reader Rust thẳng vào.
        let source = PanicReader(schema_of(&[DataType::Int32]));
        let (execution, stream) = stream::start(&int_plan(), vec![Box::new(source)], 1).unwrap();
        let handle = into_handle(execution);
        let mut output = reader(stream);
        assert!(output.next().unwrap().is_err());
        assert!(output.next().unwrap().is_err());
        match last_error(handle) {
            Some(ErrorKind::Internal(message)) => assert!(message.contains("reader hỏng")),
            other => panic!("lỗi không đúng: {other:?}"),
        }
        close(handle);
    }

    #[test]
    fn task_bi_huy() {
        let (handle, stream) =
            open_one(&int_plan(), &mut int_source(vec![1]), CANCELLED_TASK).unwrap();
        let mut output = reader(stream);
        assert!(output.next().unwrap().is_err());
        assert!(output.next().unwrap().is_err());
        let expected = ErrorKind::Cancelled(proto::Cancelled {});
        assert_eq!(last_error(handle), Some(expected));
        close(handle);
    }

    #[test]
    fn hai_lan_chay_long_nhau_tren_cung_luong() {
        let (inner, mut inner_stream) =
            open_one(&int_plan(), &mut int_source(vec![4, 5]), 1).unwrap();
        let (outer, outer_stream) = open_one(&int_plan(), &mut inner_stream, 2).unwrap();
        assert!(inner_stream.release.is_none());
        assert_eq!(read_all(outer_stream), vec![int_batch(vec![4, 5])]);
        close(inner);
        close(outer);
    }

    #[test]
    fn dong_handle_truoc_hoac_sau_khi_tha_luong() {
        let (handle, stream) = open_one(&int_plan(), &mut int_source(vec![1]), 1).unwrap();
        close(handle);
        assert_eq!(read_all(stream), vec![int_batch(vec![1])]);

        let (handle, stream) = open_one(&int_plan(), &mut int_source(vec![1]), 1).unwrap();
        drop(stream);
        assert_eq!(last_error(handle), None);
        close(handle);
        close(0);
    }

    #[test]
    fn ke_hoach_rac_bao_loi_va_van_nhan_luong_vao() {
        let mut source = int_source(vec![1]);
        let error = open_one(&[0xff, 0xff, 0xff], &mut source, 1).unwrap_err();
        assert!(matches!(error, ErrorKind::Internal(_)));
        assert!(source.release.is_none());
    }

    /// Luồng tự viết để đưa vào dữ liệu mà Arrow không cho tạo qua `RecordBatch`.
    struct RawSource {
        schema: SchemaRef,
        data: Option<ArrayData>,
        schema_fails: bool,
    }

    unsafe extern "C" fn raw_schema(
        stream: *mut FFI_ArrowArrayStream,
        out: *mut FFI_ArrowSchema,
    ) -> c_int {
        // SAFETY: private_data là Box<RawSource> tạo trong raw_stream.
        let source = unsafe { &*(*stream).private_data.cast::<RawSource>() };
        if source.schema_fails {
            return 5;
        }
        let schema = FFI_ArrowSchema::try_from(source.schema.as_ref()).unwrap();
        // SAFETY: out là struct trống do bên đọc cấp.
        unsafe { out.write(schema) };
        0
    }

    unsafe extern "C" fn raw_next(
        stream: *mut FFI_ArrowArrayStream,
        out: *mut FFI_ArrowArray,
    ) -> c_int {
        // SAFETY: private_data là Box<RawSource> tạo trong raw_stream.
        let source = unsafe { &mut *(*stream).private_data.cast::<RawSource>() };
        let array = source
            .data
            .take()
            .map_or_else(FFI_ArrowArray::empty, |data| FFI_ArrowArray::new(&data));
        // SAFETY: out là struct trống do bên đọc cấp.
        unsafe { out.write(array) };
        0
    }

    unsafe extern "C" fn raw_last_error(_stream: *mut FFI_ArrowArrayStream) -> *const c_char {
        c"schema hỏng".as_ptr()
    }

    unsafe extern "C" fn raw_release(stream: *mut FFI_ArrowArrayStream) {
        // SAFETY: release chỉ được gọi một lần trên luồng do raw_stream tạo.
        unsafe {
            drop(Box::from_raw((*stream).private_data.cast::<RawSource>()));
        }
        // SAFETY: stream còn hợp lệ.
        unsafe { (*stream).release = None };
    }

    fn raw_stream(source: RawSource) -> FFI_ArrowArrayStream {
        FFI_ArrowArrayStream {
            get_schema: Some(raw_schema),
            get_next: Some(raw_next),
            get_last_error: Some(raw_last_error),
            release: Some(raw_release),
            private_data: Box::into_raw(Box::new(source)).cast::<c_void>(),
        }
    }

    #[test]
    fn schema_dau_vao_loi_bao_dung_dau_vao() {
        let mut source = raw_stream(RawSource {
            schema: schema_of(&[DataType::Int32]),
            data: None,
            schema_fails: true,
        });
        let error = open_one(&int_plan(), &mut source, 1).unwrap_err();
        assert_eq!(error, ErrorKind::Input(proto::InputError { index: 0 }));
        assert!(source.release.is_none());
    }

    #[test]
    fn decimal128_can_8_byte_duoc_can_lai() {
        let mut bytes = vec![0_u8; 8];
        bytes.extend(5_i128.to_le_bytes());
        bytes.extend((-7_i128).to_le_bytes());
        bytes.extend([0_u8; 8]);
        let words: Vec<i128> = bytes
            .as_chunks::<16>()
            .0
            .iter()
            .map(|chunk| i128::from_le_bytes(*chunk))
            .collect();
        let values = Buffer::from_vec(words).slice_with_length(8, 32);
        assert_eq!(values.as_ptr() as usize % 16, 8);

        let data_type = DataType::Decimal128(10, 2);
        let decimals = ArrayData::builder(data_type.clone())
            .len(2)
            .add_buffer(values);
        // SAFETY: buffer đủ 2 phần tử, lệch hàng là chủ ý và engine phải căn lại.
        let decimals = unsafe { decimals.build_unchecked() };
        let schema = schema_of(&[data_type]);
        let batch = ArrayData::builder(DataType::Struct(schema.fields().clone()))
            .len(2)
            .child_data(vec![decimals]);
        // SAFETY: struct có đúng một con cùng độ dài.
        let batch = unsafe { batch.build_unchecked() };

        let decimal = proto::DecimalType {
            precision: 10,
            scale: 2,
        };
        let kind = proto::data_type::Kind::Decimal(decimal);
        let plan = encode(input(&[proto::DataType { kind: Some(kind) }]));
        let mut source = raw_stream(RawSource {
            schema,
            data: Some(batch),
            schema_fails: false,
        });
        let (handle, stream) = open_one(&plan, &mut source, 1).unwrap();
        let output = read_all(stream);
        assert_eq!(
            output[0]
                .column(0)
                .as_primitive::<Decimal128Type>()
                .values(),
            &[5, -7]
        );
        close(handle);
    }
}
