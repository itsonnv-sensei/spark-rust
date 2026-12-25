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

use std::sync::OnceLock;

use log::{Level, LevelFilter, Log, Metadata, Record};

use crate::error::{EngineError, Result};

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
}

static HOST: OnceLock<SparkEngineHost> = OnceLock::new();
static LOGGER: HostLogger = HostLogger;

/// Lưu bảng hàm, chỉ được gọi một lần trong một tiến trình.
pub(super) fn register(host: SparkEngineHost) -> Result<()> {
    let complete = host.is_cancelled.is_some()
        && host.acquire_memory.is_some()
        && host.release_memory.is_some()
        && host.log.is_some();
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
