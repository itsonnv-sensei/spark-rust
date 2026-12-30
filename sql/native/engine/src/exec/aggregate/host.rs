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

//! Hàm gộp mà vùng đệm là đối tượng JVM: engine giữ bảng khoá, JVM giữ đối tượng của từng nhóm.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use arrow::array::{ArrayRef, Int32Array};
use arrow::datatypes::DataType;

use super::accumulator::{Accumulator, Built};
use super::AggregateCall;
use crate::error::{EngineError, Result, RowError};
use crate::ffi::{finish_on_host, update_on_host};

/// Số hiệu của bảng nhóm kế tiếp, không trùng trong một tiến trình.
static NEXT_STATE: AtomicI64 = AtomicI64::new(1);

/// Vùng đệm là đối tượng JVM, dùng cho hàm chỉ có bản Java như sketch và UDAF.
struct HostStates {
    expression: u32,
    /// Đối số là vùng đệm đã đổi thành BINARY.
    merge: bool,
    /// Có thì JVM tính luôn kết quả của nhóm từ đối tượng đang giữ.
    result: Option<DataType>,
    state: i64,
    groups: usize,
    /// Bộ nhớ của các đối tượng đó theo ước lượng của JVM.
    bytes: usize,
}

pub(in crate::exec) fn next_state() -> i64 {
    NEXT_STATE.fetch_add(1, Ordering::Relaxed)
}

pub(super) fn host_states(call: &AggregateCall) -> Result<Built> {
    if call.merge {
        match call.args.as_slice() {
            [buffer] if buffer.data_type() == &DataType::Binary => {}
            args => {
                return Err(EngineError::internal(format!(
                    "vùng đệm do JVM giữ có {} cột, cần một cột BINARY",
                    args.len()
                )))
            }
        }
    }
    let states = HostStates {
        expression: call.expression_id,
        merge: call.merge,
        result: call.value_type.clone(),
        state: next_state(),
        groups: 0,
        bytes: 0,
    };
    Ok((Box::new(states), vec![DataType::Binary]))
}

/// Cột số thứ tự nhóm, JVM đánh số nhóm bằng INT.
fn group_column(ids: Option<&[usize]>, rows: usize) -> Result<ArrayRef> {
    let column = match ids {
        Some(ids) => ids
            .iter()
            .map(|&id| i32::try_from(id))
            .collect::<std::result::Result<Vec<i32>, _>>()
            .map_err(|_| EngineError::internal("số nhóm vượt giới hạn của JVM"))?,
        None => vec![0; rows],
    };
    Ok(Arc::new(Int32Array::from(column)))
}

impl HostStates {
    fn take(&mut self, result: Option<&DataType>) -> Result<Vec<ArrayRef>> {
        let column = finish_on_host(self.expression, self.state, self.groups, result)?;
        // JVM đã bỏ bảng nhóm này
        self.state = next_state();
        self.groups = 0;
        self.bytes = 0;
        Ok(vec![column])
    }
}

impl Accumulator for HostStates {
    fn resize(&mut self, groups: usize) {
        self.groups = groups;
    }

    fn update(
        &mut self,
        args: &[ArrayRef],
        ids: Option<&[usize]>,
        rows: usize,
    ) -> Result<Option<RowError>> {
        let mut columns = Vec::with_capacity(args.len() + 1);
        columns.push(group_column(ids, rows)?);
        columns.extend_from_slice(args);
        match update_on_host(self.expression, self.state, self.merge, &columns, rows) {
            Ok(bytes) => {
                self.bytes = bytes;
                Ok(None)
            }
            Err(EngineError::Row(error)) => Ok(Some(error)),
            Err(error) => Err(error),
        }
    }

    fn finish(&mut self) -> Result<Vec<ArrayRef>> {
        self.take(None)
    }

    fn finish_results(&mut self) -> Result<Vec<ArrayRef>> {
        let result = self.result.clone();
        self.take(result.as_ref())
    }

    fn size(&self) -> usize {
        self.bytes
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::AsArray;
    use arrow::datatypes::Int32Type;

    use super::*;

    #[test]
    fn cot_nhom_theo_dung_dong() {
        let column = group_column(Some(&[2, 0, 1]), 3).unwrap();
        assert_eq!(column.as_primitive::<Int32Type>().values(), &[2, 0, 1]);
    }

    #[test]
    fn khong_group_by_thi_moi_dong_thuoc_nhom_dau() {
        let column = group_column(None, 2).unwrap();
        assert_eq!(column.as_primitive::<Int32Type>().values(), &[0, 0]);
    }

    #[test]
    fn so_nhom_qua_lon_bi_tu_choi() {
        let error = group_column(Some(&[usize::MAX]), 1).unwrap_err();
        assert!(matches!(error, EngineError::Internal(_)));
    }

    #[test]
    fn moi_bang_nhom_co_so_hieu_rieng() {
        assert_ne!(next_state(), next_state());
    }
}
