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

//! Bộ nhớ của task, xin và trả qua TaskMemoryManager của Spark.

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use datafusion_execution::TaskContext;

use crate::error::{EngineError, Result};

type Acquire = Box<dyn Fn(usize) -> usize + Send + Sync>;
type Release = Box<dyn Fn(usize) + Send + Sync>;

/// Dữ liệu trong bộ nhớ ghi được ra đĩa khi toán tử khác của cùng lần chạy thiếu chỗ.
pub trait Spillable: Send {
    /// Trả số byte đã nhả. Khi lỗi, bên này phải tự báo lại lỗi ở lần đọc kế tiếp.
    fn spill(&mut self) -> Result<usize>;
}

type Owner = Weak<Mutex<dyn Spillable>>;

/// Nguồn bộ nhớ của một lần chạy, gắn vào SessionConfig.
pub struct TaskMemory {
    acquire: Acquire,
    release: Release,
    /// Các bên có thể ghi bớt ra đĩa.
    owners: Mutex<Vec<Owner>>,
}

impl TaskMemory {
    /// acquire trả số byte được cấp, có thể ít hơn số đã xin.
    pub fn new(acquire: Acquire, release: Release) -> Self {
        Self {
            acquire,
            release,
            owners: Mutex::default(),
        }
    }

    /// Ghi nhận một bên đổ đĩa được, tự hết hiệu lực khi bên đó bị huỷ.
    pub fn register(&self, owner: Owner) {
        let mut owners = self.owners.lock().unwrap_or_else(PoisonError::into_inner);
        owners.retain(|owner| owner.strong_count() > 0);
        owners.push(owner);
    }

    fn owners(&self) -> Vec<Arc<Mutex<dyn Spillable>>> {
        let owners = self.owners.lock().unwrap_or_else(PoisonError::into_inner);
        owners.iter().filter_map(Weak::upgrade).collect()
    }

    /// Các bên đang nghỉ lần lượt ghi ra đĩa tới khi nhả đủ `bytes`.
    pub fn spill(&self, bytes: usize) -> Result<()> {
        let mut freed = 0_usize;
        for owner in self.owners() {
            if freed >= bytes {
                break;
            }
            freed = freed.saturating_add(spill_idle(&owner)?);
        }
        Ok(())
    }

    /// Lần chạy không gắn nguồn bộ nhớ thì không bị giới hạn.
    pub fn of(context: &TaskContext) -> Arc<TaskMemory> {
        context
            .session_config()
            .get_extension::<TaskMemory>()
            .unwrap_or_else(|| Arc::new(Self::new(Box::new(|bytes| bytes), Box::new(|_| {}))))
    }

    /// Nguồn chỉ có limit byte, dùng cho test.
    pub fn limited(limit: usize) -> Arc<TaskMemory> {
        let used = Arc::new(Mutex::new(0_usize));
        let returned = Arc::clone(&used);
        let acquire = move |bytes: usize| {
            let mut used = used.lock().unwrap_or_else(PoisonError::into_inner);
            let granted = bytes.min(limit.saturating_sub(*used));
            *used += granted;
            granted
        };
        let release = move |bytes: usize| {
            let mut used = returned.lock().unwrap_or_else(PoisonError::into_inner);
            *used = used.saturating_sub(bytes);
        };
        Arc::new(Self::new(Box::new(acquire), Box::new(release)))
    }

    /// Phần bộ nhớ rỗng, lớn dần theo try_resize hoặc resize.
    pub fn reservation(self: &Arc<Self>) -> Reservation {
        Reservation {
            memory: Arc::clone(self),
            size: 0,
        }
    }
}

/// Bên đang chạy giữ khoá của chính nó nên được bỏ qua.
fn spill_idle(owner: &Mutex<dyn Spillable>) -> Result<usize> {
    match owner.try_lock() {
        Ok(mut owner) => owner.spill(),
        Err(_) => Ok(0),
    }
}

impl fmt::Debug for TaskMemory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TaskMemory")
    }
}

/// Bộ nhớ một toán tử đang giữ, tự trả hết khi bị huỷ.
///
/// Mỗi lần đổi cỡ có thể gọi sang JVM, nên bên dùng xin theo bước từ 1 MB.
#[derive(Debug)]
pub struct Reservation {
    memory: Arc<TaskMemory>,
    size: usize,
}

impl Reservation {
    pub fn size(&self) -> usize {
        self.size
    }

    /// Trả false khi không xin đủ, lượng đang giữ không đổi.
    pub fn try_resize(&mut self, bytes: usize) -> bool {
        self.change(bytes).is_ok()
    }

    /// Thiếu thì các bên khác lần lượt ghi ra đĩa, vẫn thiếu mới báo lỗi hết bộ nhớ.
    pub fn resize(&mut self, bytes: usize) -> Result<()> {
        let Err(mut shortage) = self.change(bytes) else {
            return Ok(());
        };
        for owner in self.memory.owners() {
            if spill_idle(&owner)? > 0 {
                match self.change(bytes) {
                    Ok(()) => return Ok(()),
                    Err(rest) => shortage = rest,
                }
            }
        }
        let (requested, granted) = shortage;
        Err(EngineError::OutOfMemory {
            requested: i64::try_from(requested).unwrap_or(i64::MAX),
            granted: i64::try_from(granted).unwrap_or(i64::MAX),
        })
    }

    pub fn free(&mut self) {
        if self.size > 0 {
            (self.memory.release)(self.size);
            self.size = 0;
        }
    }

    /// Lỗi là cặp số byte xin thêm và số byte được cấp.
    fn change(&mut self, bytes: usize) -> std::result::Result<(), (usize, usize)> {
        if bytes < self.size {
            (self.memory.release)(self.size - bytes);
        } else if bytes > self.size {
            let needed = bytes - self.size;
            let granted = (self.memory.acquire)(needed);
            if granted < needed {
                if granted > 0 {
                    (self.memory.release)(granted);
                }
                return Err((needed, granted));
            }
            if granted > needed {
                (self.memory.release)(granted - needed);
            }
        }
        self.size = bytes;
        Ok(())
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.free();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xin_thieu_thi_giu_nguyen_luong_cu() {
        let memory = TaskMemory::limited(100);
        let mut first = memory.reservation();
        let mut second = memory.reservation();
        assert!(first.try_resize(60));
        assert!(!second.try_resize(50));
        assert_eq!(second.size(), 0);
        // Phần cấp lẻ đã được trả nên vẫn còn đủ 40
        assert!(second.try_resize(40));
        assert!(!first.try_resize(61));
        assert_eq!(first.size(), 60);
        assert_eq!(
            first.resize(70),
            Err(EngineError::OutOfMemory {
                requested: 10,
                granted: 0
            })
        );
    }

    struct Holder(Reservation);

    impl Spillable for Holder {
        fn spill(&mut self) -> Result<usize> {
            let held = self.0.size();
            self.0.free();
            Ok(held)
        }
    }

    #[test]
    fn thieu_thi_ben_khac_nhuong() {
        let memory = TaskMemory::limited(100);
        let holder = Arc::new(Mutex::new(Holder(memory.reservation())));
        holder.lock().unwrap().0.resize(90).unwrap();
        let owner = Arc::downgrade(&holder);
        memory.register(owner);
        let mut wanted = memory.reservation();
        // Thử xin thì không ép bên khác
        assert!(!wanted.try_resize(50));
        // Bên đang giữ khoá là bên đang chạy nên không bị ép
        let busy = holder.lock().unwrap();
        assert!(wanted.resize(50).is_err());
        drop(busy);
        wanted.resize(50).unwrap();
        assert_eq!(holder.lock().unwrap().0.size(), 0);
        drop(holder);
        assert!(wanted.resize(101).is_err());
    }

    #[test]
    fn thu_nho_free_va_drop_deu_tra_lai() {
        let memory = TaskMemory::limited(100);
        let mut first = memory.reservation();
        first.resize(100).unwrap();
        first.resize(30).unwrap();
        let mut second = memory.reservation();
        second.resize(70).unwrap();
        second.free();
        assert_eq!(second.size(), 0);
        second.resize(70).unwrap();
        drop(first);
        drop(second);
        assert!(memory.reservation().try_resize(100));
    }

    #[test]
    fn khong_gan_thi_khong_gioi_han() {
        let memory = TaskMemory::of(&TaskContext::default());
        assert!(memory.reservation().try_resize(usize::MAX));
    }
}
