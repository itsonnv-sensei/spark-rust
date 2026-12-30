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

//! Engine thực thi SQL của Spark viết bằng Rust, chạy trên Arrow và DataFusion.
//!
//! Hợp đồng với phần JVM gồm `sql/native/proto/engine.proto`, `include/engine.h` và
//! `sql/native/jvm/HO_TRO.md`.

#![deny(unsafe_op_in_unsafe_fn)]

mod bloom;
pub mod error;
pub mod exec;
pub mod expr;
pub mod ffi;
pub mod memory;
pub mod plan;
mod rebase;
pub mod scan;
pub mod sink;
pub mod spill;
pub mod types;

/// Mã sinh từ `engine.proto`.
#[allow(clippy::all)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/spark.sql.nativeengine.rs"));
}

/// Phiên bản của `PlanFragment` mà engine hiểu.
pub const PLAN_VERSION: u32 = 1;
