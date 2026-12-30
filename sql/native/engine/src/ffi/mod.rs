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

pub(crate) mod host;
mod stream;

use std::any::Any;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::slice;
use std::sync::{Arc, Mutex, PoisonError};

use arrow::ffi_stream::FFI_ArrowArrayStream;
use datafusion_physical_plan::metrics::MetricValue;
use datafusion_physical_plan::ExecutionPlan;
use prost::Message;

pub(crate) use host::evaluate as evaluate_on_host;
pub(crate) use host::finish_aggregate as finish_on_host;
pub(crate) use host::update_aggregate as update_on_host;
pub use host::{SparkEngineHost, SparkEngineSink};

use crate::error::{EngineError, Result};
use crate::exec::JoinTable;
use crate::plan::InputReader;
use crate::proto;
use stream::{Execution, ImportedReader, TrackedReader};

/// Phải khớp `SPARK_ENGINE_ABI_VERSION` trong `engine.h`.
const ABI_VERSION: i32 = 8;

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
    pub split: *const u8,
    pub split_length: i64,
    pub tables: *const i64,
    pub n_tables: i64,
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
    // SAFETY: info hợp lệ theo điều kiện của hàm.
    let tables = unsafe { take_tables(info) }?;
    // SAFETY: plan có đúng plan_length byte trong suốt lời gọi.
    let plan = unsafe { bytes_at(info.plan, info.plan_length, "kế hoạch") }?;
    let split = if info.split.is_null() {
        None
    } else {
        // SAFETY: split khác NULL và có đúng split_length byte trong suốt lời gọi.
        Some(unsafe { bytes_at(info.split, info.split_length, "FileSplit") }?)
    };
    let readers = streams
        .into_iter()
        .zip(0u32..)
        .map(|(stream, index)| match ImportedReader::new(stream) {
            Ok(reader) => Ok(Box::new(reader) as InputReader),
            Err(error) => Err(EngineError::Input {
                index,
                message: format!("không đọc được schema: {error}"),
            }),
        })
        .collect::<Result<Vec<_>>>()?;
    log::debug!("mở task {} partition {}", info.task, info.partition);
    let (execution, stream) =
        stream::start(plan, readers, info.task, split, tables, info.partition)?;
    // SAFETY: out_handle khác NULL.
    unsafe { out_handle.write(into_handle(execution)) };
    // SAFETY: out_stream khác NULL và là vùng nhớ trống do người gọi cấp.
    unsafe { out_stream.write(stream) };
    Ok(())
}

/// # Safety
///
/// `pointer` là NULL hoặc trỏ tới `length` byte còn sống suốt thời gian dùng kết quả.
unsafe fn bytes_at<'a>(pointer: *const u8, length: i64, name: &str) -> Result<&'a [u8]> {
    let length = usize::try_from(length)
        .map_err(|_| EngineError::internal(format!("độ dài {name} bị âm")))?;
    match (pointer.is_null(), length) {
        (_, 0) => Ok(&[]),
        (true, _) => Err(EngineError::internal(format!("con trỏ {name} là NULL"))),
        // SAFETY: pointer khác NULL và có đúng length byte theo điều kiện của hàm.
        (false, _) => Ok(unsafe { slice::from_raw_parts(pointer, length) }),
    }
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

/// Lấy thêm một tham chiếu tới từng bảng, nên JVM được giải phóng bảng ngay sau khi open trả về.
///
/// # Safety
///
/// `info.tables` phải trỏ tới `info.n_tables` handle, mỗi handle là 0 hoặc bảng chưa giải phóng.
unsafe fn take_tables(info: &SparkEngineOpenInfo) -> Result<Vec<Arc<JoinTable>>> {
    let count =
        usize::try_from(info.n_tables).map_err(|_| EngineError::internal("số bảng bị âm"))?;
    if count > 0 && info.tables.is_null() {
        return Err(EngineError::internal("con trỏ mảng bảng là NULL"));
    }
    (0..count)
        .map(|index| {
            // SAFETY: index nằm trong mảng có n_tables phần tử.
            let handle = unsafe { *info.tables.add(index) };
            if handle == 0 {
                return Err(EngineError::internal(format!("bảng {index} là handle 0")));
            }
            let pointer = handle as usize as *const JoinTable;
            // SAFETY: handle từ Arc::into_raw và chưa giải phóng nên Arc còn sống.
            unsafe {
                Arc::increment_strong_count(pointer);
                Ok(Arc::from_raw(pointer))
            }
        })
        .collect()
}

/// # Safety
///
/// Các con trỏ là NULL hoặc hợp lệ theo mô tả trong `engine.h`.
#[no_mangle]
pub unsafe extern "C" fn spark_engine_build_table(
    definition: *const u8,
    definition_length: i64,
    task: i64,
    input: *mut FFI_ArrowArrayStream,
    out_handle: *mut i64,
    error_sink: SparkEngineSink,
    error_arg: i64,
) -> i32 {
    // SAFETY: các con trỏ được chuyển nguyên từ người gọi, cùng điều kiện an toàn.
    let result =
        catch(|| unsafe { build_table(definition, definition_length, task, input, out_handle) });
    report(result, error_sink, error_arg)
}

/// # Safety
///
/// Như [`spark_engine_build_table`].
unsafe fn build_table(
    definition: *const u8,
    definition_length: i64,
    task: i64,
    input: *mut FFI_ArrowArrayStream,
    out_handle: *mut i64,
) -> Result<()> {
    if input.is_null() {
        return Err(EngineError::internal("con trỏ đầu vào là NULL"));
    }
    // Phải nhận quyền sở hữu luồng trước khi làm việc khác có thể lỗi.
    // SAFETY: con trỏ khác NULL trỏ tới luồng hợp lệ, from_raw để lại release NULL.
    let input = unsafe { FFI_ArrowArrayStream::from_raw(input) };
    if out_handle.is_null() {
        return Err(EngineError::internal("con trỏ đầu ra là NULL"));
    }
    // SAFETY: definition có đúng definition_length byte trong suốt lời gọi.
    let definition = unsafe { bytes_at(definition, definition_length, "định nghĩa bảng") }?;
    let reader = ImportedReader::new(input).map_err(|error| EngineError::Input {
        index: 0,
        message: format!("không đọc được schema của bên dựng: {error}"),
    })?;
    // Hàm tính khoá có thể nhờ JVM
    let _scope = host::TaskScope::enter(host::get()?, task);
    let table = load_table(definition, Box::new(reader))?;
    // SAFETY: out_handle khác NULL.
    unsafe { out_handle.write(Arc::into_raw(table) as usize as i64) };
    Ok(())
}

/// Giải mã định nghĩa rồi dựng bảng. Mọi lỗi đọc đầu vào đều thành `Input` số 0.
fn load_table(definition: &[u8], input: InputReader) -> Result<Arc<JoinTable>> {
    let definition = proto::JoinTable::decode(definition)
        .map_err(|e| EngineError::internal(format!("không giải mã được JoinTable: {e}")))?;
    if definition.version != crate::PLAN_VERSION {
        return Err(EngineError::internal(format!(
            "JoinTable phiên bản {} nhưng engine chỉ hiểu phiên bản {}",
            definition.version,
            crate::PLAN_VERSION
        )));
    }
    let failed = Arc::new(Mutex::new(None));
    let input = TrackedReader::new(input, Arc::clone(&failed));
    let table = JoinTable::build(&definition, Box::new(input));
    let failure = failed.lock().unwrap_or_else(PoisonError::into_inner).take();
    if let Some(message) = failure {
        return Err(EngineError::Input { index: 0, message });
    }
    table.map(Arc::new)
}

/// # Safety
///
/// `handle` là 0 hoặc handle từ `spark_engine_build_table` chưa giải phóng.
#[no_mangle]
pub unsafe extern "C" fn spark_engine_free_table(handle: i64) {
    if handle == 0 {
        return;
    }
    let result = catch(|| {
        let pointer = handle as usize as *const JoinTable;
        // SAFETY: handle lấy từ Arc::into_raw và chỉ được giải phóng một lần.
        drop(unsafe { Arc::from_raw(pointer) });
        Ok(())
    });
    if let Err(error) = result {
        log::warn!("lỗi khi giải phóng bảng: {error}");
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

/// # Safety
///
/// `handle` là 0 hoặc handle chưa đóng.
#[no_mangle]
pub unsafe extern "C" fn spark_engine_spill(handle: i64, bytes: i64) -> i32 {
    let result = catch(|| {
        // SAFETY: người gọi bảo đảm handle chưa đóng.
        let execution = unsafe { execution_of(handle) }?;
        execution.spill(usize::try_from(bytes).unwrap_or(0))
    });
    match result {
        Ok(()) => 0,
        // Luồng đầu ra sẽ báo lại lỗi này
        Err(error) => {
            log::warn!("không ghi bớt được dữ liệu ra đĩa: {error}");
            FAILURE
        }
    }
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
        skipped_row_groups: to_i64(
            metrics
                .sum_by_name("skipped_row_groups")
                .map(|value| value.as_usize()),
        ),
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
    use std::collections::HashMap;
    use std::ffi::{c_char, c_int, c_void};
    use std::ptr;
    use std::sync::Once;

    use arrow::array::{
        Array, ArrayData, ArrayRef, AsArray, BinaryArray, BooleanArray, Int32Array, Int64Array,
        RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray,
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

    thread_local! {
        /// Nội dung file mà host giả cho đọc trên luồng này.
        static FILE_BYTES: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    }

    /// Chỉ biết tên Test/Long có 5000 lần đổi, dài hơn buffer đầu tiên của engine.
    unsafe extern "C" fn time_zone(
        name: *const u8,
        length: i64,
        buffer: *mut u8,
        capacity: i64,
    ) -> i64 {
        // SAFETY: engine truyền con trỏ và độ dài của cùng một chuỗi.
        match unsafe { slice::from_raw_parts(name, length as usize) } {
            b"Test/Long" => {}
            b"Test/Broken" => return -2,
            _ => return -1,
        }
        let rules = proto::TimeZoneRules {
            transitions: (1..=5000).map(|i| i * 1_000_000).collect(),
            offsets: (0..=5000).map(|i| (i % 2) * 3600).collect(),
            repeats: false,
        }
        .encode_to_vec();
        if rules.len() as i64 <= capacity {
            // SAFETY: buffer có capacity byte, không chồng lên rules.
            unsafe { buffer.copy_from_nonoverlapping(rules.as_ptr(), rules.len()) };
        }
        rules.len() as i64
    }

    unsafe extern "C" fn read_file(_task: i64, offset: i64, length: i64, buffer: *mut u8) -> i32 {
        FILE_BYTES.with(|file| {
            let file = file.borrow();
            let start = offset as usize;
            match file.get(start..start + length as usize) {
                Some(data) => {
                    // SAFETY: engine cấp buffer đủ length byte, không chồng lên dữ liệu nguồn.
                    unsafe { ptr::copy_nonoverlapping(data.as_ptr(), buffer, data.len()) };
                    0
                }
                None => 1,
            }
        })
    }

    unsafe extern "C" fn spill_file(_task: i64, _buffer: *mut u8, _capacity: i64) -> i64 {
        -1
    }

    /// Biểu thức mà host giả báo lỗi ở giá trị 20, biểu thức khác thì trả lại đối số.
    const FAILING_EXPRESSION: u32 = 77;

    unsafe extern "C" fn evaluate(
        _task: i64,
        expression: i64,
        arguments: *mut FFI_ArrowArray,
        result: *mut FFI_ArrowArray,
    ) -> i64 {
        // SAFETY: hai con trỏ của engine còn sống suốt lời gọi.
        let input = unsafe { ptr::replace(arguments, FFI_ArrowArray::empty()) };
        let column = stream::import_column(input, &DataType::Int32).unwrap();
        let mut values = column.as_primitive::<Int32Type>().iter();
        if expression == i64::from(FAILING_EXPRESSION) {
            if let Some(row) = values.position(|value| value == Some(20)) {
                return row as i64;
            }
        }
        let output = stream::export_columns(std::slice::from_ref(&column), column.len()).unwrap();
        // SAFETY: như trên, result đang là struct rỗng nên không cần huỷ.
        unsafe { result.write(output) };
        -1
    }

    thread_local! {
        /// Tổng từng nhóm của các bảng mà host giả giữ.
        static SUMS: RefCell<HashMap<i64, Vec<i64>>> = RefCell::new(HashMap::new());
    }

    /// Cộng giá trị INT hoặc tổng dạng BINARY 8 byte, báo lỗi ở giá trị 20.
    unsafe extern "C" fn aggregate_update(
        _task: i64,
        _expression: i64,
        state: i64,
        merge: i32,
        arguments: *mut FFI_ArrowArray,
        bytes: *mut i64,
    ) -> i64 {
        // SAFETY: con trỏ của engine còn sống suốt lời gọi.
        let input = unsafe { ptr::replace(arguments, FFI_ArrowArray::empty()) };
        let value_type = if merge == 0 {
            DataType::Int32
        } else {
            DataType::Binary
        };
        let columns = stream::import_columns(input, &[DataType::Int32, value_type]).unwrap();
        let groups = columns[0].as_primitive::<Int32Type>().values();
        SUMS.with(|sums| {
            let mut sums = sums.borrow_mut();
            let sums = sums.entry(state).or_default();
            for (row, &group) in groups.iter().enumerate() {
                let group = group as usize;
                if sums.len() <= group {
                    sums.resize(group + 1, 0);
                }
                let value = if merge == 0 {
                    i64::from(columns[1].as_primitive::<Int32Type>().value(row))
                } else {
                    let buffer = columns[1].as_binary::<i32>().value(row);
                    i64::from_le_bytes(buffer.try_into().unwrap())
                };
                if merge == 0 && value == 20 {
                    return row as i64;
                }
                sums[group] += value;
            }
            // SAFETY: như trên.
            unsafe { bytes.write(sums.len() as i64 * 100) };
            -1
        })
    }

    unsafe extern "C" fn aggregate_finish(
        _task: i64,
        _expression: i64,
        state: i64,
        groups: i64,
        evaluate: i32,
        result: *mut FFI_ArrowArray,
    ) -> i64 {
        let mut sums = SUMS
            .with(|sums| sums.borrow_mut().remove(&state))
            .unwrap_or_default();
        sums.resize(groups as usize, 0);
        let column: ArrayRef = if evaluate == 0 {
            Arc::new(BinaryArray::from_iter_values(
                sums.iter().map(|sum| sum.to_le_bytes()),
            ))
        } else {
            Arc::new(Int64Array::from(sums))
        };
        let output = stream::export_columns(std::slice::from_ref(&column), column.len()).unwrap();
        // SAFETY: result đang là struct rỗng nên không cần huỷ.
        unsafe { result.write(output) };
        -1
    }

    const HOST: SparkEngineHost = SparkEngineHost {
        is_cancelled: Some(is_cancelled),
        acquire_memory: Some(acquire_memory),
        release_memory: Some(release_memory),
        log: Some(log_message),
        read_file: Some(read_file),
        time_zone: Some(time_zone),
        spill_file: Some(spill_file),
        evaluate: Some(evaluate),
        aggregate_update: Some(aggregate_update),
        aggregate_finish: Some(aggregate_finish),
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
                r#type: Some(data_type.clone()),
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
            ..Default::default()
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
        open_with(plan, source, task, &[])
    }

    fn open_with(
        plan: &[u8],
        source: &mut FFI_ArrowArrayStream,
        task: i64,
        tables: &[i64],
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
            split: ptr::null(),
            split_length: 0,
            tables: tables.as_ptr(),
            n_tables: tables.len() as i64,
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
        assert_eq!(spark_engine_abi_version(), 8);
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

    /// Số thứ tự luồng đầu vào bị lỗi, thông điệp phải khác rỗng.
    fn failed_input(error: &ErrorKind) -> Option<u32> {
        match error {
            ErrorKind::Input(input) if !input.message.is_empty() => Some(input.index),
            _ => None,
        }
    }

    fn filter_project_plan() -> Vec<u8> {
        let boolean = primitive(PrimitiveType::Boolean);
        let int = primitive(PrimitiveType::Int);
        let types = [boolean.clone(), int.clone()];
        let filter = OperatorKind::Filter(proto::Filter {
            condition: Some(column(0, boolean)),
        });
        let project = OperatorKind::Project(proto::Project {
            expressions: vec![column(1, int.clone())],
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

    fn host_call_plan(id: u32) -> Vec<u8> {
        let int = primitive(PrimitiveType::Int);
        let types = [primitive(PrimitiveType::Boolean), int.clone()];
        let call = proto::Expression {
            id,
            r#type: Some(int.clone()),
            kind: Some(proto::expression::Kind::HostCall(proto::HostCall {
                args: vec![column(1, int.clone())],
            })),
        };
        let project = OperatorKind::Project(proto::Project {
            expressions: vec![call],
        });
        encode(operator(project, vec![input(&types)], &[int]))
    }

    #[test]
    fn bieu_thuc_nho_host_tinh() {
        let (handle, stream) = open_one(&host_call_plan(50), &mut filter_source(), 1).unwrap();
        let output = read_all(stream);
        assert_eq!(
            output[0].column(0).as_primitive::<Int32Type>().values(),
            &[10, 20, 30, 40]
        );
        close(handle);

        let plan = host_call_plan(FAILING_EXPRESSION);
        let (handle, stream) = open_one(&plan, &mut filter_source(), 1).unwrap();
        // Dòng trước dòng lỗi vẫn được trả ra
        let mut output = reader(stream);
        let first = output.next().unwrap().unwrap();
        assert_eq!(first.num_rows(), 1);
        assert!(output.next().unwrap().is_err());
        match last_error(handle) {
            Some(ErrorKind::Expression(error)) => {
                assert_eq!(error.expression_id, FAILING_EXPRESSION);
            }
            other => panic!("lỗi lạ: {other:?}"),
        }
        close(handle);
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
    fn null_trong_cot_ghi_khong_null_van_di_qua() {
        let batch = batch_of(vec![Arc::new(Int32Array::from(vec![Some(1), None]))]);
        let declared = Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)]));
        let mut source = source(declared, vec![Ok(batch.clone())]);
        let (handle, stream) = open_one(&int_plan(), &mut source, 1).unwrap();
        assert_eq!(read_all(stream), [batch]);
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
        assert_eq!(last_error(handle).as_ref().and_then(failed_input), Some(0));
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
        let (execution, stream) =
            stream::start(&int_plan(), vec![Box::new(source)], 1, None, vec![], 0).unwrap();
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
        assert_eq!(failed_input(&error), Some(0));
        assert!(source.release.is_none());
    }

    fn scan_plan() -> Vec<u8> {
        let kind = OperatorKind::ParquetScan(proto::ParquetScan {
            file_columns: 1,
            case_sensitive: true,
            ..Default::default()
        });
        encode(operator(kind, vec![], &[primitive(PrimitiveType::Int)]))
    }

    /// Gọi `spark_engine_open` không có đầu vào, chỉ có FileSplit.
    fn open_scan(plan: &[u8], file: Vec<u8>) -> Result<(i64, FFI_ArrowArrayStream), ErrorKind> {
        ensure_init();
        take_sink();
        let split = proto::FileSplit {
            compression: 0,
            path: "test.parquet".to_string(),
            file_size: file.len() as i64,
            start: 0,
            length: file.len() as i64,
            partition_values: vec![],
        }
        .encode_to_vec();
        FILE_BYTES.with(|cell| *cell.borrow_mut() = file);
        let info = SparkEngineOpenInfo {
            plan: plan.as_ptr(),
            plan_length: plan.len() as i64,
            inputs: ptr::null_mut(),
            n_inputs: 0,
            task: 1,
            partition: 0,
            split: split.as_ptr(),
            split_length: split.len() as i64,
            tables: ptr::null(),
            n_tables: 0,
        };
        let mut handle = 0;
        let mut output = FFI_ArrowArrayStream::empty();
        // SAFETY: mọi con trỏ trỏ tới biến cục bộ còn sống.
        let status = unsafe { spark_engine_open(&info, &mut handle, &mut output, Some(sink), 0) };
        if status == 0 {
            Ok((handle, output))
        } else {
            Err(take_error())
        }
    }

    #[test]
    fn doc_parquet_qua_read_file_cua_host() {
        let batch = int_batch(vec![1, 2, 3]);
        let mut file = Vec::new();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let (handle, stream) = open_scan(&scan_plan(), file.clone()).unwrap();
        assert_eq!(read_all(stream), [batch]);
        close(handle);

        let error = open_scan(&scan_plan(), vec![0; 20]).unwrap_err();
        assert!(matches!(error, ErrorKind::File(_)));
        // Kế hoạch không có ParquetScan thì không được kèm FileSplit.
        let error = open_scan(&int_plan(), file).unwrap_err();
        assert!(matches!(error, ErrorKind::Internal(_)));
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

    #[test]
    fn hoi_mui_gio_qua_host() {
        ensure_init();
        for _ in 0..2 {
            let zone = host::time_zone("Test/Long").unwrap().unwrap();
            assert_eq!(zone.offset_at(1_500_000), 3600);
            assert_eq!(zone.offset_at(i64::MAX), 0);
            assert!(host::time_zone("Sai/Ten").unwrap().is_none());
        }
        assert!(host::time_zone("Test/Broken").is_err());
    }

    fn table_definition() -> Vec<u8> {
        let int = primitive(PrimitiveType::Int);
        proto::JoinTable {
            version: crate::PLAN_VERSION,
            session_time_zone: "UTC".to_string(),
            output: vec![proto::Field {
                name: "c0".to_string(),
                r#type: Some(int.clone()),
                nullable: true,
            }],
            keys: vec![column(0, int)],
            time_zone_rules: None,
            known_empty: false,
            has_null_key: false,
        }
        .encode_to_vec()
    }

    /// Nối INNER đầu vào với bảng số 0 theo cột INT duy nhất.
    fn join_plan() -> Vec<u8> {
        let int = primitive(PrimitiveType::Int);
        let join = OperatorKind::HashJoin(proto::HashJoin {
            r#type: proto::hash_join::Type::Inner.into(),
            table: 0,
            keys: vec![column(0, int.clone())],
            build_first: false,
            condition: None,
            null_aware: false,
            single_error_id: None,
            build_matched: false,
        });
        encode(operator(
            join,
            vec![input(std::slice::from_ref(&int))],
            &[int.clone(), int],
        ))
    }

    fn build_one(definition: &[u8], source: &mut FFI_ArrowArrayStream) -> Result<i64, ErrorKind> {
        ensure_init();
        take_sink();
        let mut handle = 0;
        // SAFETY: mọi con trỏ trỏ tới biến còn sống.
        let status = unsafe {
            spark_engine_build_table(
                definition.as_ptr(),
                definition.len() as i64,
                0,
                source,
                &mut handle,
                Some(sink),
                0,
            )
        };
        if status == 0 {
            Ok(handle)
        } else {
            assert_eq!(handle, 0);
            Err(take_error())
        }
    }

    fn free_table(handle: i64) {
        // SAFETY: mỗi bảng chỉ được giải phóng một lần trong test.
        unsafe { spark_engine_free_table(handle) };
    }

    fn info_with_tables(tables: *const i64, n_tables: i64) -> SparkEngineOpenInfo {
        SparkEngineOpenInfo {
            plan: ptr::null(),
            plan_length: 0,
            inputs: ptr::null_mut(),
            n_inputs: 0,
            task: 1,
            partition: 0,
            split: ptr::null(),
            split_length: 0,
            tables,
            n_tables,
        }
    }

    #[test]
    fn bang_dung_chung_va_giai_phong_khi_lan_chay_con_mo() {
        let mut build = int_source(vec![2, 3, 3]);
        let table = build_one(&table_definition(), &mut build).unwrap();
        assert!(build.release.is_none());

        let plan = join_plan();
        let (first, first_stream) =
            open_with(&plan, &mut int_source(vec![1, 2, 3]), 1, &[table]).unwrap();
        let (second, second_stream) =
            open_with(&plan, &mut int_source(vec![3]), 2, &[table]).unwrap();
        free_table(table);

        for (stream, expected) in [(first_stream, vec![2, 3, 3]), (second_stream, vec![3, 3])] {
            let output = read_all(stream);
            for index in 0..2 {
                let values: Vec<i32> = output
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column(index)
                            .as_primitive::<Int32Type>()
                            .values()
                            .to_vec()
                    })
                    .collect();
                assert_eq!(values, expected);
            }
        }
        close(first);
        close(second);
    }

    #[test]
    fn lan_chay_giu_them_tham_chieu_toi_bang() {
        let table = build_one(&table_definition(), &mut int_source(vec![1])).unwrap();
        let handles = [table, table];
        // SAFETY: mảng có 2 handle của bảng còn sống.
        let tables = unsafe { take_tables(&info_with_tables(handles.as_ptr(), 2)) }.unwrap();
        assert_eq!(Arc::strong_count(&tables[0]), 3);
        free_table(table);
        assert_eq!(Arc::strong_count(&tables[0]), 2);
    }

    #[test]
    fn mang_bang_sai_bi_tu_choi() {
        let zero = [0_i64];
        for info in [
            info_with_tables(ptr::null(), 1),
            info_with_tables(ptr::null(), -1),
            info_with_tables(zero.as_ptr(), 1),
        ] {
            // SAFETY: các trường hợp chỉ có NULL, số âm và handle 0.
            let result = unsafe { take_tables(&info) };
            assert!(matches!(result, Err(EngineError::Internal(_))));
        }
        let mut source = int_source(vec![1]);
        let error = open_with(&join_plan(), &mut source, 1, &zero).unwrap_err();
        assert!(matches!(error, ErrorKind::Internal(_)));
        assert!(source.release.is_none());
        free_table(0);
    }

    #[test]
    fn dung_bang_voi_con_tro_null_va_byte_rac_bi_tu_choi() {
        ensure_init();
        take_sink();
        let definition = table_definition();
        let length = definition.len() as i64;
        let mut handle = 0;
        // SAFETY: input NULL là trường hợp cần kiểm tra, các con trỏ khác hợp lệ.
        let status = unsafe {
            spark_engine_build_table(
                definition.as_ptr(),
                length,
                0,
                ptr::null_mut(),
                &mut handle,
                Some(sink),
                0,
            )
        };
        assert_ne!(status, 0);
        assert!(matches!(take_error(), ErrorKind::Internal(_)));

        let mut source = int_source(vec![1]);
        // SAFETY: out_handle NULL là trường hợp cần kiểm tra.
        let status = unsafe {
            spark_engine_build_table(
                definition.as_ptr(),
                length,
                0,
                &mut source,
                ptr::null_mut(),
                Some(sink),
                0,
            )
        };
        assert_ne!(status, 0);
        assert!(matches!(take_error(), ErrorKind::Internal(_)));
        assert!(source.release.is_none());

        let mut source = int_source(vec![1]);
        // SAFETY: definition NULL là trường hợp cần kiểm tra.
        let status = unsafe {
            spark_engine_build_table(ptr::null(), 1, 0, &mut source, &mut handle, Some(sink), 0)
        };
        assert_ne!(status, 0);
        assert!(matches!(take_error(), ErrorKind::Internal(_)));
        assert!(source.release.is_none());

        let mut source = int_source(vec![1]);
        let error = build_one(&[0xff, 0xff, 0xff], &mut source).unwrap_err();
        assert!(matches!(error, ErrorKind::Internal(_)));
        assert!(source.release.is_none());
    }

    #[test]
    fn loi_doc_ben_dung_bao_dau_vao_0() {
        let batch = int_batch(vec![1]);
        let items = vec![
            Ok(batch.clone()),
            Err(ArrowError::ComputeError("hỏng".to_string())),
        ];
        let mut broken = source(batch.schema(), items);
        let error = build_one(&table_definition(), &mut broken).unwrap_err();
        assert_eq!(failed_input(&error), Some(0));
        assert!(broken.release.is_none());

        let mut broken = raw_stream(RawSource {
            schema: schema_of(&[DataType::Int32]),
            data: None,
            schema_fails: true,
        });
        let error = build_one(&table_definition(), &mut broken).unwrap_err();
        assert_eq!(failed_input(&error), Some(0));
        assert!(broken.release.is_none());
    }

    #[test]
    fn panic_khi_dung_bang_thanh_loi_internal() {
        ensure_init();
        take_sink();
        // Panic không đi qua được callback C của Arrow, nên đưa reader Rust thẳng vào.
        let source = PanicReader(schema_of(&[DataType::Int32]));
        let result = catch(|| load_table(&table_definition(), Box::new(source)).map(drop));
        assert_ne!(report(result, Some(sink), 0), 0);
        match take_error() {
            ErrorKind::Internal(message) => assert!(message.contains("reader hỏng")),
            other => panic!("lỗi không đúng: {other:?}"),
        }
    }
}
