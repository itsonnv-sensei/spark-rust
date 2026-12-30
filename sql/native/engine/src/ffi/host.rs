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

//! Bảng hàm do JVM cung cấp, hàm gửi dữ liệu qua sink và logger chuyển về JVM.

use std::cell::Cell;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use arrow::array::ArrayRef;
use arrow::datatypes::DataType;
use arrow::ffi::FFI_ArrowArray;
use log::{Level, LevelFilter, Log, Metadata, Record};
use prost::Message;

use super::stream::{export_columns, import_column};
use crate::error::{EngineError, Result, RowError};
use crate::expr::TimeZone;
use crate::proto;
use crate::scan::ByteSource;

/// Nhận một mảng byte và chép lại ngay, tương ứng `SparkEngineSink` trong `engine.h`.
pub type SparkEngineSink = Option<unsafe extern "C" fn(arg: i64, data: *const u8, length: i64)>;

/// Các hàm JVM cung cấp, cùng bố trí bộ nhớ với `SparkEngineHost` trong `engine.h`.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct SparkEngineHost {
    pub is_cancelled: Option<unsafe extern "C" fn(task: i64) -> i32>,
    pub acquire_memory: Option<unsafe extern "C" fn(task: i64, bytes: i64) -> i64>,
    pub release_memory: Option<unsafe extern "C" fn(task: i64, bytes: i64)>,
    pub log: Option<unsafe extern "C" fn(level: i32, message: *const u8, length: i64)>,
    pub read_file:
        Option<unsafe extern "C" fn(task: i64, offset: i64, length: i64, buffer: *mut u8) -> i32>,
    pub time_zone: Option<
        unsafe extern "C" fn(name: *const u8, length: i64, buffer: *mut u8, capacity: i64) -> i64,
    >,
    pub spill_file: Option<unsafe extern "C" fn(task: i64, buffer: *mut u8, capacity: i64) -> i64>,
    pub evaluate: Option<
        unsafe extern "C" fn(
            task: i64,
            expression: i64,
            arguments: *mut FFI_ArrowArray,
            result: *mut FFI_ArrowArray,
        ) -> i64,
    >,
    pub aggregate_update: Option<
        unsafe extern "C" fn(
            task: i64,
            expression: i64,
            state: i64,
            merge: i32,
            arguments: *mut FFI_ArrowArray,
            bytes: *mut i64,
        ) -> i64,
    >,
    pub aggregate_finish: Option<
        unsafe extern "C" fn(
            task: i64,
            expression: i64,
            state: i64,
            groups: i64,
            evaluate: i32,
            result: *mut FFI_ArrowArray,
        ) -> i64,
    >,
}

static HOST: OnceLock<SparkEngineHost> = OnceLock::new();
static LOGGER: HostLogger = HostLogger;

/// Lưu bảng hàm, chỉ được gọi một lần trong một tiến trình.
pub(super) fn register(host: SparkEngineHost) -> Result<()> {
    let complete = host.is_cancelled.is_some()
        && host.acquire_memory.is_some()
        && host.release_memory.is_some()
        && host.log.is_some()
        && host.read_file.is_some()
        && host.time_zone.is_some()
        && host.spill_file.is_some()
        && host.evaluate.is_some()
        && host.aggregate_update.is_some()
        && host.aggregate_finish.is_some();
    if !complete {
        return Err(EngineError::internal("SparkEngineHost thiếu hàm"));
    }
    HOST.set(host)
        .map_err(|_| EngineError::internal("engine đã được khởi tạo trước đó"))?;
    // Tiến trình đã có logger khác thì giữ nguyên logger đó.
    if log::set_logger(&LOGGER).is_ok() {
        log::set_max_level(LevelFilter::Info);
    }
    Ok(())
}

pub(super) fn get() -> Result<SparkEngineHost> {
    HOST.get()
        .copied()
        .ok_or_else(|| EngineError::internal("engine chưa được khởi tạo"))
}

impl SparkEngineHost {
    pub(super) fn is_cancelled(&self, task: i64) -> bool {
        match self.is_cancelled {
            Some(is_cancelled) => {
                // SAFETY: hàm do JVM đăng ký ở init, sống tới khi JVM thoát, gọi được mọi luồng.
                let cancelled = unsafe { is_cancelled(task) };
                cancelled == 1
            }
            None => false,
        }
    }

    /// Số byte Spark cấp cho task, có thể ít hơn số đã xin.
    pub(super) fn acquire_memory(&self, task: i64, bytes: usize) -> usize {
        let Some(acquire) = self.acquire_memory else {
            return 0;
        };
        let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
        // SAFETY: hàm do JVM đăng ký ở init, sống tới khi JVM thoát, gọi được mọi luồng.
        let granted = unsafe { acquire(task, bytes) };
        usize::try_from(granted).unwrap_or(0)
    }

    pub(super) fn release_memory(&self, task: i64, bytes: usize) {
        if let Some(release) = self.release_memory {
            let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
            // SAFETY: như acquire_memory.
            unsafe { release(task, bytes) };
        }
    }

    /// Đường dẫn của một file tạm mới.
    pub(super) fn spill_file(&self, task: i64) -> Result<PathBuf> {
        let spill_file = self
            .spill_file
            .ok_or_else(|| EngineError::internal("thiếu hàm spill_file"))?;
        let mut buffer = vec![0_u8; 4096];
        // SAFETY: buffer còn sống suốt lời gọi và đúng độ dài đã truyền.
        let size = unsafe { spill_file(task, buffer.as_mut_ptr(), buffer.len() as i64) };
        match usize::try_from(size) {
            Ok(length) if length > 0 && length <= buffer.len() => {
                buffer.truncate(length);
                String::from_utf8(buffer).map(PathBuf::from).map_err(|e| {
                    EngineError::internal(format!("đường dẫn file tạm không phải UTF-8: {e}"))
                })
            }
            _ => Err(EngineError::internal(format!(
                "JVM không cấp được file tạm, mã {size}"
            ))),
        }
    }
}

thread_local! {
    /// Lần chạy đang dùng luồng này. Các lần chạy có thể lồng nhau qua luồng đầu vào.
    static CURRENT: Cell<Option<(SparkEngineHost, i64)>> = const { Cell::new(None) };
}

/// Ghi nhận lần chạy hiện tại của luồng cho tới khi giá trị này bị huỷ.
pub(super) struct TaskScope(Option<(SparkEngineHost, i64)>);

impl TaskScope {
    pub(super) fn enter(host: SparkEngineHost, task: i64) -> Self {
        Self(CURRENT.replace(Some((host, task))))
    }
}

impl Drop for TaskScope {
    fn drop(&mut self) {
        CURRENT.set(self.0);
    }
}

/// Bảng hàm và mã của task đang chạy trên luồng này.
fn current() -> Result<(SparkEngineHost, i64)> {
    CURRENT
        .get()
        .ok_or_else(|| EngineError::internal("không có task để tính biểu thức của Spark"))
}

/// Đổi mã trả về của các hàm tính bằng JVM trên `rows` dòng thành lỗi.
fn check(name: &str, code: i64, expression: u32, rows: usize) -> Result<()> {
    match (code, usize::try_from(code)) {
        (-1, _) => Ok(()),
        (-3, _) => Err(EngineError::BatchTooLarge),
        // JVM đã giữ ngoại lệ nên không cần gửi giá trị các con
        (_, Ok(row)) if row < rows => Err(EngineError::Row(RowError {
            row,
            expression_id: expression,
            operands: Vec::new(),
        })),
        _ => Err(EngineError::internal(format!(
            "{name} trả mã {code} cho biểu thức {expression}"
        ))),
    }
}

/// Cột mà JVM trả về, phải có đúng `rows` dòng.
fn returned(
    result: FFI_ArrowArray,
    data_type: &DataType,
    expression: u32,
    rows: usize,
) -> Result<ArrayRef> {
    let array = import_column(result, data_type)?;
    if array.len() == rows {
        Ok(array)
    } else {
        Err(EngineError::internal(format!(
            "JVM trả {} dòng cho biểu thức {expression}, cần {rows}",
            array.len()
        )))
    }
}

/// Nhờ JVM gộp `rows` dòng vào bảng nhóm `state`, trả về số byte ước lượng của bảng.
/// Cột đầu của `columns` là số thứ tự nhóm.
pub(crate) fn update_aggregate(
    expression: u32,
    state: i64,
    merge: bool,
    columns: &[ArrayRef],
    rows: usize,
) -> Result<usize> {
    let (host, task) = current()?;
    let update = host
        .aggregate_update
        .ok_or_else(|| EngineError::internal("thiếu hàm aggregate_update"))?;
    let mut arguments = export_columns(columns, rows)?;
    let mut bytes = 0_i64;
    // SAFETY: struct và bytes còn sống suốt lời gọi, đang chạy trên luồng của task.
    let code = unsafe {
        update(
            task,
            i64::from(expression),
            state,
            i32::from(merge),
            &mut arguments,
            &mut bytes,
        )
    };
    check("aggregate_update", code, expression, rows)?;
    Ok(usize::try_from(bytes).unwrap_or(0))
}

/// Lấy `groups` nhóm đầu tiên của bảng `state` rồi bỏ bảng. `result` là kiểu kết quả của hàm,
/// None thì lấy vùng đệm BINARY.
pub(crate) fn finish_aggregate(
    expression: u32,
    state: i64,
    groups: usize,
    result: Option<&DataType>,
) -> Result<ArrayRef> {
    let (host, task) = current()?;
    let finish = host
        .aggregate_finish
        .ok_or_else(|| EngineError::internal("thiếu hàm aggregate_finish"))?;
    let count = i64::try_from(groups).map_err(EngineError::internal)?;
    let mut column = FFI_ArrowArray::empty();
    // SAFETY: struct kết quả còn sống suốt lời gọi, đang chạy trên luồng của task.
    let code = unsafe {
        finish(
            task,
            i64::from(expression),
            state,
            count,
            i32::from(result.is_some()),
            &mut column,
        )
    };
    check("aggregate_finish", code, expression, groups)?;
    returned(
        column,
        result.unwrap_or(&DataType::Binary),
        expression,
        groups,
    )
}

/// Nhờ JVM tính biểu thức `expression` cho `rows` dòng, đối số là `columns`.
pub(crate) fn evaluate(
    expression: u32,
    columns: &[ArrayRef],
    rows: usize,
    data_type: &DataType,
) -> Result<ArrayRef> {
    let (host, task) = current()?;
    let evaluate = host
        .evaluate
        .ok_or_else(|| EngineError::internal("thiếu hàm evaluate"))?;
    let mut arguments = export_columns(columns, rows)?;
    let mut result = FFI_ArrowArray::empty();
    // SAFETY: hai struct còn sống suốt lời gọi, đang chạy trên luồng của task.
    let code = unsafe { evaluate(task, i64::from(expression), &mut arguments, &mut result) };
    check("evaluate", code, expression, rows)?;
    returned(result, data_type, expression, rows)
}

type Zones = HashMap<String, Option<Arc<TimeZone>>>;

/// Các tên múi giờ đã hỏi JVM, dùng chung cho mọi lần chạy.
static ZONES: Mutex<Option<Zones>> = Mutex::new(None);

/// Dữ liệu xấu có thể chứa vô số tên sai, nên số tên được nhớ phải có giới hạn.
const MAX_ZONES: usize = 1024;

/// Hỏi JVM quy tắc của một tên múi giờ, `None` khi Spark không nhận tên đó.
pub(crate) fn time_zone(name: &str) -> Result<Option<Arc<TimeZone>>> {
    {
        let zones = ZONES.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(zone) = zones.as_ref().and_then(|zones| zones.get(name)) {
            return Ok(zone.clone());
        }
    }
    let zone = match fetch_zone(get()?, name)? {
        Some(bytes) => {
            let rules = proto::TimeZoneRules::decode(bytes.as_slice()).map_err(|e| {
                EngineError::internal(format!("không giải mã được TimeZoneRules: {e}"))
            })?;
            Some(Arc::new(TimeZone::new(&rules)?))
        }
        None => None,
    };
    let mut zones = ZONES.lock().unwrap_or_else(PoisonError::into_inner);
    let zones = zones.get_or_insert_with(HashMap::new);
    if zones.len() >= MAX_ZONES {
        zones.clear();
    }
    zones.insert(name.to_string(), zone.clone());
    Ok(zone)
}

fn fetch_zone(host: SparkEngineHost, name: &str) -> Result<Option<Vec<u8>>> {
    let time_zone = host
        .time_zone
        .ok_or_else(|| EngineError::internal("thiếu hàm time_zone"))?;
    let mut buffer = vec![0_u8; 16 * 1024];
    loop {
        // SAFETY: name và buffer còn sống suốt lời gọi, độ dài lấy từ chính chúng.
        let size = unsafe {
            time_zone(
                name.as_ptr(),
                name.len() as i64,
                buffer.as_mut_ptr(),
                buffer.len() as i64,
            )
        };
        match usize::try_from(size) {
            Ok(size) if size <= buffer.len() => {
                buffer.truncate(size);
                return Ok(Some(buffer));
            }
            Ok(size) => buffer.resize(size, 0),
            Err(_) if size == -1 => return Ok(None),
            Err(_) => {
                return Err(EngineError::internal(format!(
                    "time_zone trả mã {size} cho múi giờ {name}"
                )))
            }
        }
    }
}

/// File của task, đọc qua `read_file`. Chỉ được đọc trên luồng của task.
pub(super) struct HostFile {
    pub(super) host: SparkEngineHost,
    pub(super) task: i64,
}

impl ByteSource for HostFile {
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> std::result::Result<(), String> {
        let read_file = self.host.read_file.ok_or("thiếu hàm read_file")?;
        let offset = i64::try_from(offset).map_err(|e| e.to_string())?;
        let length = i64::try_from(buffer.len()).map_err(|e| e.to_string())?;
        // SAFETY: buffer có đúng length byte và còn sống suốt lời gọi, gọi trên luồng của task.
        let code = unsafe { read_file(self.task, offset, length, buffer.as_mut_ptr()) };
        match code {
            0 => Ok(()),
            code => Err(format!("read_file trả mã {code}")),
        }
    }

    fn resume_after(&self, offset: u64) -> std::result::Result<(), String> {
        // Đọc 0 byte là quy ước báo vị trí, xem engine.h
        self.read_at(offset, &mut [])
    }

    fn is_cancelled(&self) -> bool {
        self.host.is_cancelled(self.task)
    }
}

/// Gửi `bytes` về phía gọi.
pub(super) fn send(sink: SparkEngineSink, arg: i64, bytes: &[u8]) -> Result<()> {
    let sink = sink.ok_or_else(|| EngineError::internal("sink là NULL"))?;
    // SAFETY: con trỏ và độ dài lấy từ cùng một slice, bên nhận chép lại ngay trong lời gọi.
    unsafe { sink(arg, bytes.as_ptr(), bytes.len() as i64) };
    Ok(())
}

/// Chuyển log của crate `log` sang `SparkEngineHost.log`.
struct HostLogger;

impl Log for HostLogger {
    fn enabled(&self, metadata: &Metadata) -> bool {
        metadata.level() <= Level::Info
    }

    fn log(&self, record: &Record) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let Some(log) = HOST.get().and_then(|host| host.log) else {
            return;
        };
        // Số mức khớp với SPARK_ENGINE_LOG_* trong engine.h.
        let level = match record.level() {
            Level::Error => 1,
            Level::Warn => 2,
            Level::Info => 3,
            Level::Debug | Level::Trace => 4,
        };
        let message = record.args().to_string();
        // SAFETY: message còn sống suốt lời gọi và độ dài đúng bằng số byte của nó.
        unsafe { log(level, message.as_ptr(), message.len() as i64) };
    }

    fn flush(&self) {}
}
