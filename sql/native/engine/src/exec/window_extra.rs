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

//! `collect_list`, `collect_set`, `try_sum`, `try_avg` INTERVAL và phép bit trong window.

use std::cell::OnceCell;
use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, Int32Array, Int64Array, ListArray, StructArray,
};
use arrow::buffer::OffsetBuffer;
use arrow::compute::{cast, interleave};
use arrow::datatypes::{DataType, Int16Type, Int32Type, Int64Type, Int8Type};

use super::super::aggregate::ScalaSet;
use super::WindowCall;
use crate::error::{EngineError, Result};
use crate::expr::keys::normalize_floats;
use crate::proto::window_call::Function;
use crate::types::{list_type, struct_type, MAX_RESULT_BYTES};

fn missing() -> EngineError {
    EngineError::internal("hàm window thiếu đối số")
}

/// Kiểu cột mà hàm trả ra. `offset` bằng 1 khi `TRY_SUM` cộng INTERVAL.
pub(super) fn result_type(function: Function, offset: i64, data: &DataType) -> Result<DataType> {
    let unsupported = || EngineError::internal(format!("{function:?} không nhận kiểu {data}"));
    let integral = data.is_signed_integer();
    Ok(match function {
        Function::CollectList | Function::CollectSet => list_type(data.clone()),
        Function::TrySum if integral => match (data, offset) {
            (DataType::Int32, 1) => DataType::Int32,
            _ => DataType::Int64,
        },
        Function::TryAvgInterval if matches!(data, DataType::Int32 | DataType::Int64) => {
            struct_type(vec![data.clone(), DataType::Int64])
        }
        Function::BitAnd | Function::BitOr | Function::BitXor if integral => data.clone(),
        _ => return Err(unsupported()),
    })
}

/// Giá trị đang giữ của một khung.
enum Kind {
    /// Phần tử theo thứ tự thêm. Tập thì kèm thứ tự duyệt, tính khi cần.
    Collect {
        items: Vec<(ArrayRef, usize)>,
        set: Option<ScalaSet>,
        order: OnceCell<Vec<usize>>,
        /// Mảng đối số đang đọc và bản đã chuẩn hoá số thực.
        normalized: Option<(ArrayRef, ArrayRef)>,
    },
    /// `sum` thành None khi tràn và giữ nguyên như vậy.
    Sum {
        sum: Option<i64>,
        count: i64,
    },
    Bits(Option<i64>),
}

pub(super) struct Extra {
    function: Function,
    ignore_nulls: bool,
    /// Tổng phải nằm trong i32.
    narrow: bool,
    /// Kiểu của đối số.
    input: DataType,
    data_type: DataType,
    kind: Kind,
}

impl Extra {
    pub(super) fn new(call: &WindowCall) -> Result<Self> {
        let input = call.args.first().ok_or_else(missing)?.data_type();
        Self::of(call.function, call.offset, call.ignore_nulls, input)
    }

    fn of(function: Function, offset: i64, ignore_nulls: bool, input: &DataType) -> Result<Self> {
        let data_type = result_type(function, offset, input)?;
        let kind = match function {
            Function::CollectList | Function::CollectSet => Kind::Collect {
                items: Vec::new(),
                set: (function == Function::CollectSet).then(ScalaSet::default),
                order: OnceCell::new(),
                normalized: None,
            },
            Function::TrySum | Function::TryAvgInterval => Kind::Sum {
                sum: Some(0),
                count: 0,
            },
            _ => Kind::Bits(None),
        };
        Ok(Self {
            function,
            ignore_nulls,
            narrow: input == &DataType::Int32 && (offset == 1 || data_type != DataType::Int64),
            input: input.clone(),
            data_type,
            kind,
        })
    }

    pub(super) fn reset(&mut self) {
        match &mut self.kind {
            Kind::Collect {
                items, set, order, ..
            } => {
                items.clear();
                if let Some(set) = set {
                    set.clear();
                }
                order.take();
            }
            Kind::Sum { sum, count } => (*sum, *count) = (Some(0), 0),
            Kind::Bits(value) => *value = None,
        }
    }

    pub(super) fn add(&mut self, args: &[ArrayRef], row: usize) -> Result<()> {
        let array = args.first().ok_or_else(missing)?;
        let null = array.is_null(row);
        match &mut self.kind {
            Kind::Collect {
                items,
                set,
                order,
                normalized,
            } => {
                if null && self.ignore_nulls {
                    return Ok(());
                }
                let Some(set) = set else {
                    items.push((Arc::clone(array), row));
                    return Ok(());
                };
                // Spark so NaN và số 0 âm của tập theo giá trị đã chuẩn hoá
                let cached = normalized
                    .as_ref()
                    .is_some_and(|(source, _)| Arc::ptr_eq(source, array));
                if !cached {
                    *normalized = Some((Arc::clone(array), normalize_floats(array)?));
                }
                let Some((_, values)) = normalized else {
                    return Ok(());
                };
                // Thêm giá trị trùng vẫn có thể nới bảng nên thứ tự phải tính lại
                order.take();
                if set.add(values.as_ref(), row)? {
                    items.push((Arc::clone(values), row));
                }
            }
            _ if null => {}
            Kind::Sum { sum, count } => {
                let value = integer(array, row)?;
                let narrow = self.narrow;
                *sum = sum
                    .and_then(|sum| sum.checked_add(value))
                    .filter(|&sum| !narrow || i32::try_from(sum).is_ok());
                *count += 1;
            }
            Kind::Bits(state) => {
                let value = integer(array, row)?;
                *state = Some(match (*state, self.function) {
                    (None, _) => value,
                    (Some(old), Function::BitAnd) => old & value,
                    (Some(old), Function::BitOr) => old | value,
                    (Some(old), _) => old ^ value,
                });
            }
        }
        Ok(())
    }

    pub(super) fn sink(&self, capacity: usize) -> ExtraSink {
        let data = match self.function {
            Function::CollectList | Function::CollectSet => {
                let mut offsets = Vec::with_capacity(capacity + 1);
                offsets.push(0);
                SinkData::Lists {
                    sources: vec![new_null_array(&self.input, 1)],
                    positions: HashMap::new(),
                    indices: Vec::new(),
                    offsets,
                    bytes: 0,
                }
            }
            Function::TryAvgInterval => SinkData::Averages(Vec::new(), Vec::new()),
            _ => SinkData::Longs(Vec::with_capacity(capacity)),
        };
        ExtraSink {
            data_type: self.data_type.clone(),
            data,
        }
    }

    /// Ghi giá trị của khung hiện tại.
    pub(super) fn write(&self, sink: &mut ExtraSink) -> Result<()> {
        match (&self.kind, &mut sink.data) {
            (
                Kind::Collect {
                    items, set, order, ..
                },
                SinkData::Lists {
                    sources,
                    positions,
                    indices,
                    offsets,
                    bytes,
                },
            ) => {
                let order = match set {
                    Some(set) => {
                        if order.get().is_none() {
                            // Ô đang trống nên set luôn thành công
                            let _ = order.set(set.order(&self.input)?);
                        }
                        order.get().map(Vec::as_slice)
                    }
                    None => None,
                };
                for index in 0..items.len() {
                    let (array, row) = &items[order.map_or(index, |order| order[index])];
                    let key = Arc::as_ptr(array).cast::<u8>() as usize;
                    let source = *positions.entry(key).or_insert_with(|| {
                        sources.push(Arc::clone(array));
                        sources.len() - 1
                    });
                    let length = array
                        .as_binary_opt::<i32>()
                        .map_or(8, |binary| binary.value_length(*row) as usize + 4);
                    *bytes = bytes.saturating_add(length);
                    if *bytes > MAX_RESULT_BYTES {
                        return Err(EngineError::BatchTooLarge);
                    }
                    indices.push((source, *row));
                }
                offsets.push(i32::try_from(indices.len()).map_err(|_| EngineError::BatchTooLarge)?);
            }
            (Kind::Sum { sum, count }, SinkData::Longs(values)) => {
                values.push(sum.filter(|_| *count > 0));
            }
            (Kind::Sum { sum, count }, SinkData::Averages(sums, counts)) => {
                sums.push(*sum);
                counts.push(*count);
            }
            (Kind::Bits(state), SinkData::Longs(values)) => values.push(*state),
            _ => return Err(EngineError::internal("kết quả window sai kiểu")),
        }
        Ok(())
    }
}

fn integer(array: &ArrayRef, row: usize) -> Result<i64> {
    Ok(match array.data_type() {
        DataType::Int8 => array.as_primitive::<Int8Type>().value(row).into(),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(row).into(),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(row).into(),
        DataType::Int64 => array.as_primitive::<Int64Type>().value(row),
        other => {
            return Err(EngineError::internal(format!(
                "đối số {other} không phải số nguyên"
            )))
        }
    })
}

/// Cột kết quả đang dựng.
pub(super) struct ExtraSink {
    data_type: DataType,
    data: SinkData,
}

enum SinkData {
    Lists {
        /// Nguồn 0 là mảng null để interleave luôn có nguồn.
        sources: Vec<ArrayRef>,
        positions: HashMap<usize, usize>,
        indices: Vec<(usize, usize)>,
        offsets: Vec<i32>,
        bytes: usize,
    },
    Longs(Vec<Option<i64>>),
    Averages(Vec<Option<i64>>, Vec<i64>),
}

/// Đổi tổng về đúng kiểu lưu trữ, giá trị đã được kiểm tra nằm trong phạm vi.
fn narrowed(data_type: &DataType, values: Vec<Option<i64>>) -> Result<ArrayRef> {
    if data_type == &DataType::Int32 {
        let narrow: Int32Array = values.into_iter().map(|v| v.map(|v| v as i32)).collect();
        return Ok(Arc::new(narrow));
    }
    let wide: ArrayRef = Arc::new(Int64Array::from(values));
    Ok(cast(&wide, data_type)?)
}

impl ExtraSink {
    /// Đủ `len` dòng, các dòng thêm vào nằm sau dòng lỗi nên sẽ bị cắt bỏ.
    pub(super) fn pad(&mut self, len: usize) {
        match &mut self.data {
            SinkData::Lists { offsets, .. } => {
                let last = offsets.last().copied().unwrap_or(0);
                offsets.resize(len + 1, last);
            }
            SinkData::Longs(values) => values.resize(len, None),
            SinkData::Averages(sums, counts) => {
                sums.resize(len, None);
                counts.resize(len, 0);
            }
        }
    }

    pub(super) fn finish(self) -> Result<ArrayRef> {
        match self.data {
            SinkData::Lists {
                sources,
                indices,
                offsets,
                ..
            } => {
                let DataType::List(field) = &self.data_type else {
                    return Err(EngineError::internal("kết quả window phải là ARRAY"));
                };
                let sources: Vec<&dyn Array> = sources.iter().map(|s| s.as_ref()).collect();
                let values = interleave(&sources, &indices)?;
                let offsets = OffsetBuffer::new(offsets.into());
                Ok(Arc::new(ListArray::try_new(
                    Arc::clone(field),
                    offsets,
                    values,
                    None,
                )?))
            }
            SinkData::Longs(values) => narrowed(&self.data_type, values),
            SinkData::Averages(sums, counts) => {
                let DataType::Struct(fields) = &self.data_type else {
                    return Err(EngineError::internal("kết quả window phải là STRUCT"));
                };
                let sums = narrowed(fields[0].data_type(), sums)?;
                let counts: ArrayRef = Arc::new(Int64Array::from(counts));
                Ok(Arc::new(StructArray::try_new(
                    fields.clone(),
                    vec![sums, counts],
                    None,
                )?))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Cộng cả cột vào một khung rồi lấy kết quả.
    fn whole(function: Function, offset: i64, input: ArrayRef) -> ArrayRef {
        let mut state = Extra::of(function, offset, true, input.data_type()).unwrap();
        let args = [Arc::clone(&input)];
        (0..input.len()).for_each(|row| state.add(&args, row).unwrap());
        let mut sink = state.sink(1);
        state.write(&mut sink).unwrap();
        sink.finish().unwrap()
    }

    fn ints(values: &[i32]) -> ArrayRef {
        Arc::new(Int32Array::from(values.to_vec()))
    }

    fn list(function: Function, values: &[i32]) -> Vec<i32> {
        let result = whole(function, 0, ints(values));
        let items = result.as_list::<i32>().value(0);
        items.as_primitive::<Int32Type>().values().to_vec()
    }

    // Ví dụ trong ExpressionDescription của CollectList và CollectSet.
    #[test]
    fn gom_danh_sach_va_tap() {
        assert_eq!(list(Function::CollectList, &[1, 2, 1]), [1, 2, 1]);
        assert_eq!(list(Function::CollectSet, &[1, 2, 1]), [1, 2]);
        assert_eq!(list(Function::CollectList, &[]), Vec::<i32>::new());
    }

    // Ví dụ trong ExpressionDescription của BitAndAgg, BitOrAgg, BitXorAgg.
    #[test]
    fn phep_bit() {
        for (function, expected) in [
            (Function::BitAnd, 1),
            (Function::BitOr, 7),
            (Function::BitXor, 6),
        ] {
            let result = whole(function, 0, ints(&[3, 5]));
            assert_eq!(result.as_primitive::<Int32Type>().value(0), expected);
        }
    }

    // try_aggregates.sql: tổng 5, 10, 15 là 30 và tổng tràn BIGINT là null.
    #[test]
    fn try_sum_tran_thanh_null() {
        let sum = |values: Vec<i64>| {
            let result = whole(Function::TrySum, 0, Arc::new(Int64Array::from(values)));
            let result = result.as_primitive::<Int64Type>();
            result.is_valid(0).then(|| result.value(0))
        };
        assert_eq!(sum(vec![5, 10, 15]), Some(30));
        assert_eq!(sum(vec![i64::MAX, 1]), None);
        assert_eq!(sum(vec![i64::MAX, 1, -5]), None);
    }

    #[test]
    fn try_sum_interval_nam_thang_tran_theo_int() {
        let result = whole(Function::TrySum, 1, ints(&[i32::MAX, 1]));
        assert!(result.is_null(0));
        assert_eq!(result.data_type(), &DataType::Int32);
        // Cùng giá trị nhưng là INT thì tổng là BIGINT, không tràn
        let result = whole(Function::TrySum, 0, ints(&[i32::MAX, 1]));
        assert_eq!(
            result.as_primitive::<Int64Type>().value(0),
            i64::from(i32::MAX) + 1
        );
    }
}
