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

//! File tạm chứa batch theo định dạng luồng Arrow IPC.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter};
use std::path::{Path, PathBuf};
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use datafusion_execution::TaskContext;

use crate::error::{EngineError, Result};
use crate::exec::batch_with_rows;

const BUFFER_BYTES: usize = 64 * 1024;

type NextFile = Box<dyn Fn() -> Result<PathBuf> + Send + Sync>;

/// Nơi đặt file tạm của một lần chạy, gắn vào SessionConfig.
pub struct SpillDirectory {
    next_file: NextFile,
}

impl SpillDirectory {
    /// next_file trả một đường dẫn chưa có file, mỗi lần một đường dẫn khác.
    pub fn new(next_file: NextFile) -> Self {
        Self { next_file }
    }

    /// Lần chạy không gắn thì dùng thư mục tạm của hệ điều hành.
    pub fn of(context: &TaskContext) -> Arc<SpillDirectory> {
        context
            .session_config()
            .get_extension::<SpillDirectory>()
            .unwrap_or_else(|| Arc::new(Self::new(Box::new(|| Ok(system_temp_file())))))
    }

    /// Tạo file mới cho các batch cùng schema.
    pub fn writer(&self, schema: SchemaRef) -> Result<SpillWriter> {
        let path = (self.next_file)()?;
        let file = create(&path).map_err(|e| disk_error(&path, e))?;
        // Từ đây lỗi ở đâu file cũng được xoá
        let path = TempPath(path);
        let buffered = BufWriter::with_capacity(BUFFER_BYTES, file);
        let writer =
            StreamWriter::try_new(buffered, &schema).map_err(|e| disk_error(&path.0, e))?;
        Ok(SpillWriter {
            writer,
            path,
            schema,
            batches: 0,
            broken: false,
        })
    }
}

impl fmt::Debug for SpillDirectory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SpillDirectory")
    }
}

fn system_temp_file() -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let number = NEXT.fetch_add(1, Ordering::Relaxed);
    let time = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    let name = format!("spark-native-{}-{time}-{number}.spill", process::id());
    std::env::temp_dir().join(name)
}

/// Không ghi đè file có sẵn, chỉ chủ tiến trình đọc được.
fn create(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

fn disk_error(path: &Path, cause: impl fmt::Display) -> EngineError {
    EngineError::internal(format!("lỗi file tạm {}: {cause}", path.display()))
}

/// Đường dẫn của file do engine tạo, xoá file khi bị huỷ.
#[derive(Debug)]
struct TempPath(PathBuf);

impl Drop for TempPath {
    fn drop(&mut self) {
        match fs::remove_file(&self.0) {
            Ok(()) => {}
            // JVM có thể đã xoá khi task xong
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => log::warn!("không xoá được file tạm {}: {e}", self.0.display()),
        }
    }
}

/// Ghi một file tạm. Bỏ đi mà chưa finish thì file bị xoá.
pub struct SpillWriter {
    // Đứng trước path để file được đóng trước khi xoá
    writer: StreamWriter<BufWriter<File>>,
    path: TempPath,
    schema: SchemaRef,
    batches: u64,
    /// Một lần ghi lỗi để lại file dở dang, không dùng tiếp được.
    broken: bool,
}

impl SpillWriter {
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.check()?;
        // Arrow không tự so schema khi ghi
        let fields = self.schema.fields();
        let same = batch.num_columns() == fields.len()
            && batch
                .columns()
                .iter()
                .zip(fields)
                .all(|(column, field)| column.data_type() == field.data_type());
        if !same {
            return Err(EngineError::internal("batch ghi ra file tạm khác schema"));
        }
        if let Err(e) = self.writer.write(batch) {
            self.broken = true;
            return Err(disk_error(&self.path.0, e));
        }
        self.batches += 1;
        Ok(())
    }

    pub fn finish(mut self) -> Result<SpillFile> {
        self.check()?;
        self.writer
            .finish()
            .map_err(|e| disk_error(&self.path.0, e))?;
        let bytes = self
            .writer
            .get_ref()
            .get_ref()
            .metadata()
            .map_err(|e| disk_error(&self.path.0, e))?
            .len();
        Ok(SpillFile {
            path: self.path,
            schema: self.schema,
            batches: self.batches,
            bytes,
        })
    }

    fn check(&self) -> Result<()> {
        if self.broken {
            return Err(disk_error(&self.path.0, "lần ghi trước đã lỗi"));
        }
        Ok(())
    }
}

impl fmt::Debug for SpillWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SpillWriter").field(&self.path.0).finish()
    }
}

/// File tạm đã ghi xong, bị xoá khi giá trị này bị huỷ.
#[derive(Debug)]
pub struct SpillFile {
    path: TempPath,
    schema: SchemaRef,
    batches: u64,
    bytes: u64,
}

impl SpillFile {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Đọc lại từ đầu, gọi được nhiều lần.
    pub fn open(&self) -> Result<SpillReader> {
        let path = &self.path.0;
        let file = File::open(path).map_err(|e| disk_error(path, e))?;
        let buffered = BufReader::with_capacity(BUFFER_BYTES, file);
        let reader = StreamReader::try_new(buffered, None).map_err(|e| disk_error(path, e))?;
        Ok(SpillReader {
            reader: Some(reader),
            path: path.clone(),
            schema: Arc::clone(&self.schema),
            remaining: self.batches,
        })
    }
}

/// Các batch của một file tạm theo đúng thứ tự ghi.
///
/// Các cột của một batch dùng chung một vùng nhớ, nên cộng bộ nhớ theo từng cột sẽ bị lặp.
pub struct SpillReader {
    /// Thành None khi đã hết hoặc đã lỗi.
    reader: Option<StreamReader<BufReader<File>>>,
    path: PathBuf,
    schema: SchemaRef,
    remaining: u64,
}

impl Iterator for SpillReader {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let item = match self.reader.as_mut()?.next() {
            Some(Ok(batch)) if self.remaining > 0 => {
                self.remaining -= 1;
                let columns = batch.columns().to_vec();
                batch_with_rows(&self.schema, columns, batch.num_rows())
            }
            Some(Ok(_)) => Err(disk_error(&self.path, "file có thừa batch")),
            Some(Err(e)) => Err(disk_error(&self.path, e)),
            // Arrow coi file bị cắt ở ranh giới thông điệp là hết dữ liệu
            None if self.remaining > 0 => Err(disk_error(&self.path, "file bị cắt cụt")),
            None => {
                self.reader = None;
                return None;
            }
        };
        if item.is_err() {
            self.reader = None;
        }
        Some(item)
    }
}

impl fmt::Debug for SpillReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SpillReader").field(&self.path).finish()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use arrow::array::{ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Int32Array};
    use arrow::datatypes::Schema;

    use super::*;

    /// Thư mục ghi lại các đường dẫn đã cấp.
    fn tracked() -> (SpillDirectory, Arc<Mutex<Vec<PathBuf>>>) {
        let paths = Arc::new(Mutex::new(Vec::new()));
        let given = Arc::clone(&paths);
        let directory = SpillDirectory::new(Box::new(move || {
            let path = system_temp_file();
            given.lock().unwrap().push(path.clone());
            Ok(path)
        }));
        (directory, paths)
    }

    fn batch() -> RecordBatch {
        let ints: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(3), Some(4)]));
        let binary: ArrayRef = Arc::new(BinaryArray::from(vec![
            Some(&b"a"[..]),
            Some(&[0xff, 0x00][..]),
            None,
            Some(&b""[..]),
        ]));
        let booleans: ArrayRef = Arc::new(BooleanArray::from(vec![true, false, true, true]));
        let decimals: ArrayRef = Arc::new(
            Decimal128Array::from(vec![5, -7, 0, 9])
                .with_precision_and_scale(20, 3)
                .unwrap(),
        );
        RecordBatch::try_from_iter_with_nullable(vec![
            ("a", ints, true),
            ("b", binary, true),
            ("c", booleans, true),
            ("d", decimals, true),
        ])
        .unwrap()
    }

    fn read(file: &SpillFile) -> Vec<RecordBatch> {
        file.open().unwrap().collect::<Result<_>>().unwrap()
    }

    #[test]
    fn ghi_roi_doc_lai_ke_ca_batch_bi_cat() {
        let (directory, paths) = tracked();
        let batch = batch();
        let mut writer = directory.writer(batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.write(&batch.slice(1, 2)).unwrap();
        writer.write(&batch.slice(0, 0)).unwrap();
        let file = writer.finish().unwrap();
        let path = paths.lock().unwrap()[0].clone();
        assert_eq!(file.bytes(), fs::metadata(&path).unwrap().len());

        let expected = [batch.clone(), batch.slice(1, 2), batch.slice(0, 0)];
        assert_eq!(read(&file), expected);
        assert_eq!(read(&file), expected);
        assert!(Arc::ptr_eq(&read(&file)[0].schema(), &batch.schema()));
        drop(file);
        assert!(!path.exists());
    }

    #[test]
    fn batch_khong_cot_giu_so_dong() {
        let (directory, _) = tracked();
        let schema: SchemaRef = Arc::new(Schema::empty());
        let batch = batch_with_rows(&schema, vec![], 7).unwrap();
        let mut writer = directory.writer(schema).unwrap();
        writer.write(&batch).unwrap();
        assert_eq!(read(&writer.finish().unwrap())[0].num_rows(), 7);
    }

    #[test]
    fn bo_writer_giua_chung_thi_xoa_file() {
        let (directory, paths) = tracked();
        let batch = batch();
        let mut writer = directory.writer(batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        let other = batch.project(&[0]).unwrap();
        assert!(writer.write(&other).is_err());
        drop(writer);
        assert!(!paths.lock().unwrap()[0].exists());
    }

    #[test]
    fn file_bi_cat_cut_bao_loi() {
        let (directory, paths) = tracked();
        let batch = batch();
        let mut writer = directory.writer(batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        let file = writer.finish().unwrap();
        let path = paths.lock().unwrap()[0].clone();
        let handle = OpenOptions::new().write(true).open(&path).unwrap();
        handle.set_len(file.bytes() / 2).unwrap();
        let mut reader = file.open().unwrap();
        assert!(reader.next().unwrap().is_err());
        assert!(reader.next().is_none());
    }

    #[test]
    fn loi_dia_neu_duong_dan_va_khong_xoa_file_co_san() {
        let existing = system_temp_file();
        fs::write(&existing, b"x").unwrap();
        let path = existing.clone();
        let directory = SpillDirectory::new(Box::new(move || Ok(path.clone())));
        let error = directory.writer(batch().schema()).unwrap_err();
        assert!(error.to_string().contains(&existing.display().to_string()));
        assert!(existing.exists());
        fs::remove_file(existing).unwrap();
    }

    #[test]
    fn dung_duoc_giua_cac_luong() {
        fn send<T: Send>() {}
        send::<SpillWriter>();
        send::<SpillFile>();
        send::<SpillReader>();
    }
}
