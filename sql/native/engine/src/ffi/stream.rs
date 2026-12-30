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

//! Luồng Arrow ở hai đầu giao diện C và cách chạy stream ngay trên luồng đang gọi.

use std::ffi::{c_char, c_int, c_void, CString};
use std::future::Future;
use std::pin::pin;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};

use arrow::array::{
    Array, ArrayData, ArrayRef, MutableArrayData, RecordBatch, RecordBatchOptions,
    RecordBatchReader, StructArray,
};
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::ffi::{from_ffi_and_data_type, FFI_ArrowArray, FFI_ArrowSchema};
use arrow::ffi_stream::FFI_ArrowArrayStream;
use datafusion_execution::config::SessionConfig;
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_physical_plan::ExecutionPlan;
use futures::StreamExt;
use prost::Message;
use tokio::runtime::{Builder, Runtime};

use super::catch;
use super::host::{self, HostFile, SparkEngineHost, TaskScope};
use crate::error::{EngineError, Result};
use crate::exec::{Cancellation, JoinTable};
use crate::memory::TaskMemory;
use crate::plan::{self, InputReader};
use crate::proto;
use crate::scan::ScanInput;
use crate::spill::SpillDirectory;
use crate::types::relabel;

const EIO: c_int = 5;
const EINVAL: c_int = 22;

/// Trạng thái chung của handle và luồng đầu ra, sống tới khi cả hai được giải phóng.
pub(super) struct Execution {
    /// Giữ cây toán tử để đọc số đo. Reader đầu vào nằm trong stream đang chạy, không nằm ở đây.
    plan: Arc<dyn ExecutionPlan>,
    error: Mutex<Option<EngineError>>,
    memory: Arc<TaskMemory>,
    host: SparkEngineHost,
    task: i64,
}

impl Execution {
    pub(super) fn plan(&self) -> &Arc<dyn ExecutionPlan> {
        &self.plan
    }

    /// Ép các phép sắp xếp đang nghỉ ghi ra đĩa. Gọi được khi luồng đầu ra đang chạy dở.
    pub(super) fn spill(&self, bytes: usize) -> Result<()> {
        let _scope = TaskScope::enter(self.host, self.task);
        self.memory.spill(bytes)
    }

    /// Lỗi đầu tiên của lần chạy.
    pub(super) fn error(&self) -> Option<EngineError> {
        self.lock_error().clone()
    }

    fn record_error(&self, error: EngineError) {
        self.lock_error().get_or_insert(error);
    }

    fn lock_error(&self) -> MutexGuard<'_, Option<EngineError>> {
        self.error.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Dựng cây toán tử, chạy và gói thành luồng đầu ra. `partition` là số thứ tự trong RDD.
pub(super) fn start(
    plan_bytes: &[u8],
    inputs: Vec<InputReader>,
    task: i64,
    split: Option<&[u8]>,
    tables: Vec<Arc<JoinTable>>,
    partition: i64,
) -> Result<(Arc<Execution>, FFI_ArrowArrayStream)> {
    let host = host::get()?;
    let fragment = plan::decode(plan_bytes)?;
    let batch_size = match usize::try_from(fragment.batch_size) {
        Ok(size) if size > 0 => size,
        _ => {
            return Err(EngineError::internal(
                "batch_size của kế hoạch phải lớn hơn 0",
            ))
        }
    };
    let scan = split
        .map(|bytes| {
            let split = proto::FileSplit::decode(bytes)
                .map_err(|e| EngineError::internal(format!("không giải mã được FileSplit: {e}")))?;
            Ok::<_, EngineError>(ScanInput {
                split,
                source: Arc::new(HostFile { host, task }),
            })
        })
        .transpose()?;
    let _scope = TaskScope::enter(host, task);
    let plan = plan::build(&fragment, inputs, scan, tables, partition)?;
    let output = fragment
        .root
        .as_ref()
        .map_or(&[][..], |root| root.output.as_slice());
    let schema = export_schema(&plan.schema(), output);
    let cancellation = Cancellation(Box::new(move || host.is_cancelled(task)));
    let memory = Arc::new(TaskMemory::new(
        Box::new(move |bytes| host.acquire_memory(task, bytes)),
        Box::new(move |bytes| host.release_memory(task, bytes)),
    ));
    let spill = SpillDirectory::new(Box::new(move || host.spill_file(task)));
    let config = SessionConfig::new()
        .with_batch_size(batch_size)
        .with_extension(Arc::new(cancellation))
        .with_extension(Arc::clone(&memory))
        .with_extension(Arc::new(spill));
    let context = Arc::new(TaskContext::default().with_session_config(config));
    let stream = {
        let _guard = runtime()?.enter();
        plan.execute(0, context)?
    };
    let execution = Arc::new(Execution {
        plan,
        error: Mutex::new(None),
        memory,
        host,
        task,
    });
    let state = Box::new(StreamState {
        execution: Arc::clone(&execution),
        stream: Some(stream),
        schema,
        host,
        task,
        message: None,
    });
    let output = FFI_ArrowArrayStream {
        get_schema: Some(get_schema),
        get_next: Some(get_next),
        get_last_error: Some(get_last_error),
        release: Some(release),
        private_data: Box::into_raw(state).cast::<c_void>(),
    };
    Ok((execution, output))
}

/// Schema xuất ra ngoài: cột STRING là utf8, còn BINARY giữ binary.
fn export_schema(schema: &SchemaRef, output: &[proto::Field]) -> SchemaRef {
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .zip(output)
        .map(|(field, column)| {
            let field = field.as_ref().clone().with_nullable(true);
            let exported = export_type(field.data_type(), column.r#type.as_ref());
            field.with_data_type(exported)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

/// Kiểu xuất ra ngoài của một cột, đổi Binary thành Utf8 ở mọi chỗ kế hoạch ghi STRING.
fn export_type(actual: &DataType, declared: Option<&proto::DataType>) -> DataType {
    use proto::data_type::Kind;
    match (actual, declared.and_then(|t| t.kind.as_ref())) {
        (DataType::Binary, Some(Kind::Primitive(p)))
            if *p == proto::PrimitiveType::String as i32 =>
        {
            DataType::Utf8
        }
        (DataType::List(field), Some(Kind::Array(array))) => {
            DataType::List(export_field(field, array.element.as_deref()))
        }
        (DataType::Map(entries, sorted), Some(Kind::Map(map))) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return actual.clone();
            };
            let declared = [map.key.as_deref(), map.value.as_deref()];
            let fields = fields.iter().zip(declared).map(|(f, t)| export_field(f, t));
            let pairs = DataType::Struct(fields.collect());
            let entries = entries.as_ref().clone().with_data_type(pairs);
            DataType::Map(Arc::new(entries), *sorted)
        }
        (DataType::Struct(fields), Some(Kind::Struct(declared))) => {
            let fields = fields.iter().zip(&declared.fields);
            DataType::Struct(fields.map(|(f, t)| export_field(f, Some(t))).collect())
        }
        _ => actual.clone(),
    }
}

fn export_field(field: &FieldRef, declared: Option<&proto::DataType>) -> FieldRef {
    let exported = export_type(field.data_type(), declared);
    Arc::new(field.as_ref().clone().with_data_type(exported))
}

/// Đổi batch thành mảng struct theo đúng schema đầu ra.
fn export_batch(batch: &RecordBatch, schema: &SchemaRef) -> Result<FFI_ArrowArray> {
    if batch.num_columns() != schema.fields().len() {
        return Err(EngineError::internal("số cột của batch khác schema đầu ra"));
    }
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| export_column(column.to_data(), field.data_type()))
        .collect::<Result<Vec<_>>>()?;
    let builder = ArrayData::builder(DataType::Struct(schema.fields().clone()))
        .len(batch.num_rows())
        .child_data(columns);
    // SAFETY: mọi cột có đúng kiểu của field và đúng số dòng của batch, struct không có null.
    let data = unsafe { builder.build_unchecked() };
    Ok(FFI_ArrowArray::new(&data))
}

/// Gói các cột có cùng `rows` dòng thành một struct gửi sang JVM.
pub(super) fn export_columns(columns: &[ArrayRef], rows: usize) -> Result<FFI_ArrowArray> {
    let fields = columns
        .iter()
        .enumerate()
        .map(|(i, column)| Field::new(format!("c{i}"), column.data_type().clone(), true))
        .collect();
    let children = columns
        .iter()
        .map(|column| export_column(column.to_data(), column.data_type()))
        .collect::<Result<Vec<_>>>()?;
    let builder = ArrayData::builder(DataType::Struct(fields))
        .len(rows)
        .child_data(children);
    // SAFETY: mọi cột có đúng kiểu của field và đúng số dòng, struct không có null.
    let data = unsafe { builder.build_unchecked() };
    Ok(FFI_ArrowArray::new(&data))
}

/// Cột duy nhất của struct mà JVM trả về.
pub(super) fn import_column(array: FFI_ArrowArray, data_type: &DataType) -> Result<ArrayRef> {
    import_columns(array, std::slice::from_ref(data_type))?
        .pop()
        .ok_or_else(|| EngineError::internal("JVM trả kết quả không có cột nào"))
}

/// Các cột của struct, kiểu theo đúng thứ tự.
pub(super) fn import_columns(array: FFI_ArrowArray, types: &[DataType]) -> Result<Vec<ArrayRef>> {
    let fields: Vec<Field> = types
        .iter()
        .enumerate()
        .map(|(i, data_type)| Field::new(format!("c{i}"), data_type.clone(), true))
        .collect();
    // SAFETY: JVM dựng struct theo đúng kiểu ghi trong kế hoạch.
    let mut data = unsafe { from_ffi_and_data_type(array, DataType::Struct(fields.into())) }?;
    data.align_buffers();
    Ok(StructArray::from(data).into_parts().1)
}

/// Đưa cột về offset 0 rồi đổi nhãn sang kiểu xuất ra ngoài, không kiểm tra UTF-8.
fn export_column(data: ArrayData, target: &DataType) -> Result<ArrayData> {
    let data = if needs_copy(&data) {
        let mut copy = MutableArrayData::new(vec![&data], false, data.len());
        copy.extend(0, 0, data.len());
        copy.freeze()
    } else {
        data
    };
    relabel(data, target)
}

/// Arrow Java bỏ qua offset, nên mảng bị slice phải được chép lại, kể cả khi nằm bên trong.
fn needs_copy(data: &ArrayData) -> bool {
    if data.offset() != 0 || data.child_data().iter().any(needs_copy) {
        return true;
    }
    matches!(data.data_type(), DataType::Binary | DataType::Utf8)
        && data.buffers()[0]
            .typed_data::<i32>()
            .first()
            .is_some_and(|&first| first != 0)
}

/// Dữ liệu riêng của luồng đầu ra.
struct StreamState {
    execution: Arc<Execution>,
    /// Thành None khi đã hết dữ liệu hoặc đã có lỗi.
    stream: Option<SendableRecordBatchStream>,
    schema: SchemaRef,
    host: SparkEngineHost,
    task: i64,
    /// Chuỗi trả cho get_last_error, sống tới lần lỗi kế tiếp.
    message: Option<CString>,
}

impl StreamState {
    /// Trả về None khi đã hết dữ liệu.
    fn next_array(&mut self) -> Result<Option<FFI_ArrowArray>> {
        if let Some(error) = self.execution.error() {
            return Err(error);
        }
        let Some(stream) = self.stream.as_mut() else {
            return Ok(None);
        };
        if self.host.is_cancelled(self.task) {
            return Err(EngineError::Cancelled);
        }
        let _scope = TaskScope::enter(self.host, self.task);
        match block_on(stream.next())? {
            Some(Ok(batch)) => export_batch(&batch, &self.schema).map(Some),
            Some(Err(error)) => Err(error.into()),
            None => {
                self.stream = None;
                Ok(None)
            }
        }
    }

    /// Ghi lỗi, giải phóng stream đang chạy và trả mã lỗi.
    fn fail(&mut self, error: EngineError) -> c_int {
        let text = error.to_string().replace('\0', "");
        self.message = CString::new(text).ok();
        self.execution.record_error(error);
        let stream = self.stream.take();
        if let Err(error) = catch(move || {
            drop(stream);
            Ok(())
        }) {
            log::warn!("lỗi khi giải phóng cây toán tử: {error}");
        }
        EIO
    }
}

/// # Safety
///
/// `stream` phải là NULL hoặc luồng do [`start`] tạo, và không có tham chiếu nào khác đang dùng.
unsafe fn state_of<'a>(stream: *mut FFI_ArrowArrayStream) -> Option<&'a mut StreamState> {
    // SAFETY: người gọi bảo đảm con trỏ là NULL hoặc trỏ tới luồng hợp lệ.
    let stream = unsafe { stream.as_ref() }?;
    // SAFETY: private_data là NULL hoặc Box<StreamState>, các lời gọi trên luồng nối tiếp nhau.
    unsafe { stream.private_data.cast::<StreamState>().as_mut() }
}

unsafe extern "C" fn get_schema(
    stream: *mut FFI_ArrowArrayStream,
    out: *mut FFI_ArrowSchema,
) -> c_int {
    // SAFETY: phía gọi truyền đúng luồng đã nhận từ open.
    let Some(state) = (unsafe { state_of(stream) }) else {
        return EINVAL;
    };
    if out.is_null() {
        return EINVAL;
    }
    match catch(|| Ok(FFI_ArrowSchema::try_from(state.schema.as_ref())?)) {
        Ok(schema) => {
            // SAFETY: out khác NULL và là vùng nhớ trống do phía gọi cấp.
            unsafe { out.write(schema) };
            0
        }
        Err(error) => state.fail(error),
    }
}

unsafe extern "C" fn get_next(
    stream: *mut FFI_ArrowArrayStream,
    out: *mut FFI_ArrowArray,
) -> c_int {
    // SAFETY: phía gọi truyền đúng luồng đã nhận từ open.
    let Some(state) = (unsafe { state_of(stream) }) else {
        return EINVAL;
    };
    if out.is_null() {
        return EINVAL;
    }
    match catch(|| state.next_array()) {
        Ok(array) => {
            // Mảng đã release báo hiệu hết dữ liệu.
            let array = array.unwrap_or_else(FFI_ArrowArray::empty);
            // SAFETY: out khác NULL và là vùng nhớ trống do phía gọi cấp.
            unsafe { out.write(array) };
            0
        }
        Err(error) => state.fail(error),
    }
}

unsafe extern "C" fn get_last_error(stream: *mut FFI_ArrowArrayStream) -> *const c_char {
    // SAFETY: phía gọi truyền đúng luồng đã nhận từ open.
    let state = unsafe { state_of(stream) };
    state
        .and_then(|state| state.message.as_ref())
        .map_or(ptr::null(), |message| message.as_ptr())
}

unsafe extern "C" fn release(stream: *mut FFI_ArrowArrayStream) {
    // SAFETY: phía gọi truyền NULL hoặc đúng luồng đã nhận từ open.
    let Some(stream) = (unsafe { stream.as_mut() }) else {
        return;
    };
    let state = stream.private_data.cast::<StreamState>();
    stream.private_data = ptr::null_mut();
    stream.get_schema = None;
    stream.get_next = None;
    stream.get_last_error = None;
    stream.release = None;
    if state.is_null() {
        return;
    }
    if let Err(error) = catch(|| {
        // SAFETY: state tạo bằng Box::into_raw và private_data đã xoá nên chỉ giải phóng một lần.
        drop(unsafe { Box::from_raw(state) });
        Ok(())
    }) {
        log::warn!("lỗi khi giải phóng luồng đầu ra: {error}");
    }
}

/// Đọc luồng Arrow của JVM và căn lại buffer.
///
/// `ArrowArrayStreamReader` của Arrow không căn lại, trong khi Arrow Java có thể chỉ căn 8 byte
/// còn Decimal128 cần 16 byte.
pub(super) struct ImportedReader {
    stream: FFI_ArrowArrayStream,
    schema: SchemaRef,
}

impl ImportedReader {
    pub(super) fn new(mut stream: FFI_ArrowArrayStream) -> Result<Self, ArrowError> {
        let get_schema = match (stream.release, stream.get_schema) {
            (Some(_), Some(get_schema)) => get_schema,
            _ => return Err(interface_error("luồng đầu vào đã được giải phóng")),
        };
        let mut schema = FFI_ArrowSchema::empty();
        // SAFETY: luồng còn sống và schema là struct trống để bên kia ghi vào.
        let code = unsafe { get_schema(&mut stream, &mut schema) };
        if code != 0 {
            return Err(stream_error(&mut stream, code));
        }
        // Spark không kiểm tra cột ghi nullable=false, nên null ở đó không được làm hỏng batch.
        let fields: Vec<Field> = Schema::try_from(&schema)?
            .fields()
            .iter()
            .map(|field| field.as_ref().clone().with_nullable(true))
            .collect();
        Ok(Self {
            stream,
            schema: Arc::new(Schema::new(fields)),
        })
    }

    fn import(&self, array: FFI_ArrowArray) -> Result<RecordBatch, ArrowError> {
        let data_type = DataType::Struct(self.schema.fields().clone());
        // SAFETY: mảng do luồng này trả về theo đúng schema đã đọc.
        let mut data = unsafe { from_ffi_and_data_type(array, data_type) }?;
        data.align_buffers();
        let rows = data.len();
        let columns = StructArray::from(data).into_parts().1;
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &options)
    }
}

impl Iterator for ImportedReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let Some(get_next) = self.stream.get_next else {
            return Some(Err(interface_error("luồng đầu vào thiếu get_next")));
        };
        let mut array = FFI_ArrowArray::empty();
        // SAFETY: luồng còn sống và array là struct trống để bên kia ghi vào.
        let code = unsafe { get_next(&mut self.stream, &mut array) };
        if code != 0 {
            return Some(Err(stream_error(&mut self.stream, code)));
        }
        if array.is_released() {
            return None;
        }
        // Bọc lại để phân biệt với lỗi do JVM báo, vì JVM không biết gì về lỗi này.
        let batch = self.import(array).map_err(|error| {
            let message = format!("không nhập được batch từ JVM: {error}");
            ArrowError::ExternalError(Box::new(EngineError::internal(message)))
        });
        Some(batch)
    }
}

impl RecordBatchReader for ImportedReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// Giữ thông điệp khi luồng đầu vào báo lỗi, để bên gọi biết lỗi đến từ đâu dù nó đã bị đổi kiểu.
pub(super) struct TrackedReader {
    inner: InputReader,
    failed: Arc<Mutex<Option<String>>>,
}

impl TrackedReader {
    pub(super) fn new(inner: InputReader, failed: Arc<Mutex<Option<String>>>) -> Self {
        Self { inner, failed }
    }
}

impl Iterator for TrackedReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.inner.next();
        match &item {
            // Lỗi do chính engine tạo ra thì không phải của luồng đầu vào.
            Some(Ok(_)) | Some(Err(ArrowError::ExternalError(_))) | None => {}
            Some(Err(error)) => {
                let mut failed = self.failed.lock().unwrap_or_else(PoisonError::into_inner);
                *failed = Some(error.to_string());
            }
        }
        item
    }
}

impl RecordBatchReader for TrackedReader {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

fn interface_error(message: &str) -> ArrowError {
    ArrowError::CDataInterface(message.to_string())
}

/// Lấy thông điệp lỗi của luồng đầu vào.
fn stream_error(stream: &mut FFI_ArrowArrayStream, code: c_int) -> ArrowError {
    let message = stream.get_last_error.and_then(|get_last_error| {
        // SAFETY: luồng còn sống và vừa báo lỗi.
        let message = unsafe { get_last_error(stream) };
        if message.is_null() {
            return None;
        }
        // SAFETY: chuỗi C còn hiệu lực tới lời gọi kế tiếp trên luồng này và được chép ngay.
        let message = unsafe { std::ffi::CStr::from_ptr(message) };
        Some(message.to_string_lossy().into_owned())
    });
    let message = message.unwrap_or_default();
    ArrowError::CDataInterface(format!("luồng đầu vào trả mã {code}: {message}"))
}

/// Runtime dùng chung cho các toán tử cần ngữ cảnh tokio.
fn runtime() -> Result<&'static Runtime> {
    static RUNTIME: OnceLock<std::io::Result<Runtime>> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("spark-native-engine")
                .build()
        })
        .as_ref()
        .map_err(|e| EngineError::internal(format!("không tạo được runtime: {e}")))
}

struct ThreadWaker {
    thread: Thread,
    woken: AtomicBool,
}

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.thread.unpark();
    }
}

/// Chạy future ngay trên luồng đang gọi và cho phép lồng nhau.
///
/// Hai lần chạy có thể lồng nhau trên một luồng khi đầu vào gọi ngược về JVM, còn
/// `block_on` có sẵn sẽ panic khi đó.
fn block_on<F: Future>(future: F) -> Result<F::Output> {
    // Guard nằm trên stack nên luôn được thả theo thứ tự ngược khi lồng nhau.
    let _guard = runtime()?.enter();
    let state = Arc::new(ThreadWaker {
        thread: thread::current(),
        woken: AtomicBool::new(false),
    });
    let waker = Waker::from(Arc::clone(&state));
    let mut context = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return Ok(output);
        }
        // Lần chạy lồng bên trong có thể dùng mất lượt unpark, nên quyết định theo cờ.
        while !state.woken.swap(false, Ordering::Acquire) {
            thread::park();
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{make_array, ArrayRef, AsArray, BooleanArray, StringArray};

    use super::*;

    #[test]
    fn block_on_long_nhau_va_duoc_danh_thuc_tu_luong_khac() {
        let value = block_on(async {
            let inner = block_on(async { tokio::spawn(async { 1 }).await.unwrap() }).unwrap();
            inner + tokio::spawn(async { 2 }).await.unwrap()
        });
        assert_eq!(value, Ok(3));
    }

    #[test]
    fn mang_bi_slice_duoc_chep_con_mang_thuong_thi_khong() {
        let strings: ArrayRef = Arc::new(StringArray::from(vec!["a", "bb", "ccc"]));
        let data = export_column(strings.to_data(), &DataType::Utf8).unwrap();
        assert_eq!(
            data.buffers()[1].as_ptr(),
            strings.to_data().buffers()[1].as_ptr()
        );

        let sliced = export_column(strings.slice(1, 2).to_data(), &DataType::Utf8).unwrap();
        assert_eq!(sliced.buffers()[0].typed_data::<i32>()[..3], [0, 2, 5]);
        assert_eq!(make_array(sliced).as_string::<i32>().value(1), "ccc");

        let booleans = BooleanArray::from(vec![Some(true), None, Some(false)]);
        let data = export_column(booleans.slice(1, 2).to_data(), &DataType::Boolean).unwrap();
        assert_eq!(data.offset(), 0);
        assert_eq!(make_array(data).as_boolean(), &booleans.slice(1, 2));
    }
}
