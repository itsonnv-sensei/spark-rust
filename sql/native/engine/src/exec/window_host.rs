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

//! Hàm window mà JVM tính. Engine tính khung, gửi các cột theo từng đoạn và trải kết quả ra dòng.
//! Nhiều nhóm nhỏ được tính chung một lần gọi, vì mỗi lần sang JVM tốn hơn hẳn một nhóm nhỏ.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{new_null_array, Array, ArrayRef, Int32Array, UInt32Array};
use arrow::compute::{concat, take};
use arrow::datatypes::DataType;

use super::super::aggregate::next_state;
use super::super::Cancellation;
use super::frame::FrameRun;
use super::{chunk_rows, Bounds, Failure, Kind, Layout, Reader, Sealed};
use crate::error::{EngineError, Result};
use crate::expr::TimeZone;
use crate::ffi::{evaluate_on_host, finish_on_host, update_on_host};
use crate::memory::{Reservation, TaskMemory};
use crate::proto;
use crate::proto::window_call::Function;
use crate::types::{range_bytes, widest_bytes, MAX_RESULT_BYTES};

/// Byte mỗi dòng cho biên, hai cột biên gửi đi và dòng nguồn.
const ROW_BYTES: usize = 32;
/// Một đoạn gửi JVM dừng ở khoảng chừng này byte và số dòng này.
const SEGMENT_BYTES: usize = 64 << 20;
const SEGMENT_ROWS: usize = 1 << 20;

/// Kết quả của một hàm cho các nhóm được tính chung.
struct Shared {
    /// Có giá trị ở dòng phải tính lại, dòng khác là null.
    values: ArrayRef,
    /// Dòng mang giá trị của từng dòng ra, None khi mọi dòng chung một giá trị.
    sources: Option<Vec<u32>>,
    _reservation: Reservation,
}

/// Phần kết quả của một nhóm.
pub(super) struct HostRun {
    shared: Arc<Shared>,
    /// Vị trí dòng đầu của nhóm trong kết quả chung.
    base: usize,
    /// Dòng lỗi tính từ đầu nhóm.
    failure: Option<Failure>,
}

/// Một nhóm đã gom cùng kết quả của các hàm do JVM tính, hàm khác là None.
pub(super) type Prepared = (Sealed, Vec<Option<HostRun>>);

/// Những thứ dùng chung khi tính các hàm của một mẻ nhóm.
pub(super) struct Host<'a> {
    pub layout: &'a Layout,
    pub memory: &'a Arc<TaskMemory>,
    pub zone: Option<&'a Arc<TimeZone>>,
    pub cancellation: Option<&'a Cancellation>,
}

fn reserve(reservation: &mut Reservation, bytes: usize) -> Result<()> {
    if reservation.try_resize(bytes) {
        Ok(())
    } else {
        Err(EngineError::BatchTooLarge)
    }
}

/// Khung bắt đầu từ đầu nhóm thì JVM gộp tiếp vào một vùng đệm nên không cắt đoạn được.
fn growing(frame: Option<&proto::Frame>) -> bool {
    let lower = frame.and_then(|f| f.lower.as_ref());
    matches!(
        lower.and_then(|b| b.kind.as_ref()),
        Some(proto::bound::Kind::Unbounded(_))
    )
}

/// Dòng mang kết quả của từng dòng, chỉ đổi khi tập dòng trong khung đổi như Spark.
fn sources(bounds: &[(usize, usize)], rows: u32) -> Vec<u32> {
    let mut last = 0;
    let mut previous: Option<(usize, usize)> = None;
    (0..rows)
        .map(|row| {
            let Some(&(low, high)) = bounds.get(row as usize) else {
                return row;
            };
            // Hai khung rỗng là một dù biên khác nhau
            let same = previous.is_some_and(|(a, b)| {
                let both_empty = a == b && low == high;
                both_empty || (a, b) == (low, high)
            });
            previous = Some((low, high));
            if !same {
                last = row;
            }
            last
        })
        .collect()
}

/// Hai cột biên cho các dòng `span`, tính từ đầu `span`. Biên dưới null là dòng không phải tính.
fn limits(
    bounds: &[(usize, usize)],
    sources: &[u32],
    span: Range<usize>,
    wanted: &Range<usize>,
) -> Result<(Int32Array, Int32Array)> {
    let mut lower = Vec::with_capacity(span.len());
    let mut upper = Vec::with_capacity(span.len());
    let local = |row: usize| {
        row.checked_sub(span.start)
            .and_then(|row| i32::try_from(row).ok())
            .ok_or_else(|| EngineError::internal("khung window nằm ngoài đoạn gửi JVM"))
    };
    for row in span.clone() {
        let computed = wanted.contains(&row) && sources[row] as usize == row;
        let (low, high) = match bounds.get(row).filter(|_| computed) {
            Some(&(low, high)) => (Some(local(low)?), local(high)?),
            None => (None, 0),
        };
        lower.push(low);
        upper.push(high);
    }
    Ok((Int32Array::from(lower), Int32Array::from(upper)))
}

/// Một batch đối số đang giữ.
struct Part {
    start: usize,
    rows: usize,
    columns: Vec<ArrayRef>,
    bytes: usize,
}

/// Các cột đối số của một dải dòng qua nhiều nhóm, đọc tới đâu giữ tới đó.
struct Loaded {
    readers: VecDeque<Reader>,
    columns: Range<usize>,
    parts: VecDeque<Part>,
    next: usize,
    bytes: usize,
}

impl Loaded {
    fn new(groups: &[Arc<Sealed>], columns: Range<usize>) -> Result<Self> {
        Ok(Self {
            readers: groups.iter().map(Reader::new).collect::<Result<_>>()?,
            columns,
            parts: VecDeque::new(),
            next: 0,
            bytes: 0,
        })
    }

    /// Bỏ các batch nằm hẳn trước dòng `first`.
    fn drop_before(&mut self, first: usize) {
        while let Some(part) = self.parts.pop_front() {
            if part.start + part.rows > first {
                self.parts.push_front(part);
                break;
            }
            self.bytes -= part.bytes;
        }
    }

    /// Đọc cho tới khi có đủ các dòng trước `end`.
    fn reach(&mut self, end: usize) -> Result<()> {
        while self.next < end {
            let reader = self
                .readers
                .front_mut()
                .ok_or_else(|| EngineError::internal("nhóm window thiếu dòng"))?;
            let Some(batch) = reader.next()? else {
                self.readers.pop_front();
                continue;
            };
            let rows = batch.num_rows();
            let columns = batch.columns()[self.columns.clone()].to_vec();
            let bytes = columns
                .iter()
                .map(|column| range_bytes(column.as_ref(), 0, rows))
                .fold(0, usize::saturating_add);
            self.parts.push_back(Part {
                start: self.next,
                rows,
                columns,
                bytes,
            });
            self.next += rows;
            self.bytes = self.bytes.saturating_add(bytes);
        }
        Ok(())
    }

    /// Các cột của dải dòng `span`, dải này phải đang được giữ.
    fn slice(&self, span: &Range<usize>) -> Result<Vec<ArrayRef>> {
        (0..self.columns.len())
            .map(|column| {
                let pieces: Vec<ArrayRef> = self
                    .parts
                    .iter()
                    .filter_map(|part| {
                        let from = span.start.max(part.start);
                        let to = span.end.min(part.start + part.rows);
                        (from < to)
                            .then(|| part.columns[column].slice(from - part.start, to - from))
                    })
                    .collect();
                joined(pieces)
            })
            .collect()
    }
}

fn joined(mut pieces: Vec<ArrayRef>) -> Result<ArrayRef> {
    if pieces.len() == 1 {
        return Ok(pieces.remove(0));
    }
    let bytes = pieces
        .iter()
        .map(|piece| range_bytes(piece.as_ref(), 0, piece.len()))
        .fold(0, usize::saturating_add);
    // Offset của chuỗi và mảng là 32 bit
    if bytes > i32::MAX as usize {
        return Err(EngineError::BatchTooLarge);
    }
    let pieces: Vec<&dyn Array> = pieces.iter().map(|piece| piece.as_ref()).collect();
    Ok(concat(&pieces)?)
}

impl Host<'_> {
    /// Tính mọi hàm JVM cho cả mẻ, rồi thu ngắn đoạn ra của từng nhóm theo cỡ kết quả.
    pub(super) fn prepare(&self, groups: Vec<Sealed>) -> Result<Vec<Prepared>> {
        let groups: Vec<Arc<Sealed>> = groups.into_iter().map(Arc::new).collect();
        let mut runs: Vec<Vec<Option<HostRun>>> = groups.iter().map(|_| Vec::new()).collect();
        let mut widest = 0;
        for (index, (kind, call)) in self.layout.kinds.iter().zip(&self.layout.calls).enumerate() {
            if *kind != Kind::Host {
                runs.iter_mut().for_each(|run| run.push(None));
                continue;
            }
            let (shared, failure) = match (call.function, groups.as_slice()) {
                (Function::HostGroup, [group]) => self.gather(index, group)?,
                _ => self.frames(index, &groups)?,
            };
            widest = widest.max(widest_bytes(shared.values.as_ref()));
            let shared = Arc::new(shared);
            let mut base = 0;
            for (run, group) in runs.iter_mut().zip(&groups) {
                let failure = failure
                    .as_ref()
                    .filter(|(row, _)| (base..base + group.rows).contains(row))
                    .map(|(row, error)| (row - base, error.clone()));
                run.push(Some(HostRun {
                    shared: Arc::clone(&shared),
                    base,
                    failure,
                }));
                base += group.rows;
            }
        }
        groups
            .into_iter()
            .zip(runs)
            .map(|(group, run)| {
                // Mọi bộ đọc đã bị huỷ nên lấy lại được nhóm
                let mut group = Arc::try_unwrap(group)
                    .map_err(|_| EngineError::internal("nhóm window còn được giữ"))?;
                group.cap = group.cap.min(chunk_rows(widest));
                Ok((group, run))
            })
            .collect()
    }

    fn check(&self) -> Result<()> {
        if self.cancellation.is_some_and(|c| (c.0)()) {
            Err(EngineError::Cancelled)
        } else {
            Ok(())
        }
    }

    fn result_type(&self, index: usize) -> &DataType {
        self.layout
            .schema
            .field(self.layout.inputs + index)
            .data_type()
    }

    /// Khung là cả nhóm: JVM gộp từng batch vào một vùng đệm nên không phải dồn nhóm lại.
    fn gather(&self, index: usize, group: &Arc<Sealed>) -> Result<(Shared, Option<Failure>)> {
        let id = self.layout.calls[index].expression_id;
        let data_type = self.result_type(index);
        let state = next_state();
        let gathered = || -> Result<ArrayRef> {
            let mut reader = Reader::new(group)?;
            while let Some(batch) = reader.next()? {
                self.check()?;
                let rows = batch.num_rows();
                let mut columns: Vec<ArrayRef> = vec![Arc::new(Int32Array::from(vec![0; rows]))];
                columns.extend_from_slice(&batch.columns()[self.layout.args[index].clone()]);
                update_on_host(id, state, false, &columns, rows)?;
            }
            finish_on_host(id, state, 1, Some(data_type))
        };
        // Spark tính cả khung trước khi ra dòng đầu nên lỗi thuộc về dòng đầu
        let (values, failure) = match gathered() {
            Ok(values) => (values, None),
            Err(error @ EngineError::Row(_)) => (new_null_array(data_type, 1), Some((0, error))),
            Err(error) => return Err(error),
        };
        let shared = Shared {
            values,
            sources: None,
            _reservation: self.memory.reservation(),
        };
        Ok((shared, failure))
    }

    /// Khung của mọi dòng, tính từ dòng đầu của nhóm đầu. Dừng ở dòng mà phép cộng biên lỗi.
    fn bounds(&self, index: usize, groups: &[Arc<Sealed>]) -> Result<(Bounds, Option<Failure>)> {
        let mut bounds = Vec::new();
        for group in groups {
            let base = bounds.len();
            let mut run = FrameRun::new(self.layout, index, group, self.memory, self.zone)?;
            let (own, failure) = run.bounds(group.rows, self.cancellation)?;
            bounds.extend(own.into_iter().map(|(low, high)| (base + low, base + high)));
            if let Some((row, error)) = failure {
                return Ok((bounds, Some((base + row, error))));
            }
        }
        Ok((bounds, None))
    }

    /// Khung bất kỳ: JVM tính từng đoạn dòng, mỗi đoạn mang theo mọi dòng mà khung của nó cần.
    fn frames(&self, index: usize, groups: &[Arc<Sealed>]) -> Result<(Shared, Option<Failure>)> {
        let rows: usize = groups.iter().map(|group| group.rows).sum();
        let count = u32::try_from(rows).map_err(|_| EngineError::BatchTooLarge)?;
        let mut reservation = self.memory.reservation();
        let mut held = rows.saturating_mul(ROW_BYTES);
        reserve(&mut reservation, held)?;
        let (bounds, mut failure) = self.bounds(index, groups)?;
        let sources = sources(&bounds, count);
        let call = &self.layout.calls[index];
        let data_type = self.result_type(index);
        let (most_bytes, mut most_rows) = match growing(call.frame.as_ref()) {
            true => (usize::MAX, usize::MAX),
            false => (SEGMENT_BYTES, SEGMENT_ROWS),
        };

        let mut loaded = Loaded::new(groups, self.layout.args[index].clone())?;
        let mut pieces: Vec<ArrayRef> = Vec::new();
        let mut start = 0;
        while start < bounds.len() {
            self.check()?;
            let first = start.min(bounds[start].0);
            loaded.drop_before(first);
            let mut end = start;
            while end < bounds.len() && end - start < most_rows {
                loaded.reach(bounds[end].1.max(end + 1))?;
                if end > start && loaded.bytes > most_bytes {
                    break;
                }
                end += 1;
            }
            if loaded.bytes > MAX_RESULT_BYTES {
                return Err(EngineError::BatchTooLarge);
            }
            // Batch đang giữ, bản ghép ở đây và bản JVM đọc
            let needed = loaded.bytes.saturating_mul(3).saturating_add(held);
            reserve(&mut reservation, needed)?;
            let span = first..bounds[end - 1].1.max(end);
            let arguments = loaded.slice(&span)?;
            let evaluate = |stop: usize| -> Result<ArrayRef> {
                let (lower, upper) = limits(&bounds, &sources, span.clone(), &(start..stop))?;
                let mut columns: Vec<ArrayRef> = vec![Arc::new(lower), Arc::new(upper)];
                columns.extend(arguments.iter().cloned());
                let values = evaluate_on_host(call.expression_id, &columns, span.len(), data_type)?;
                Ok(values.slice(start - span.start, stop - start))
            };
            match evaluate(end) {
                Ok(values) => {
                    held = held.saturating_add(values.get_array_memory_size());
                    pieces.push(values);
                    start = end;
                }
                // Kết quả quá lớn thì tính lại đoạn ngắn hơn
                Err(EngineError::BatchTooLarge) if most_rows != usize::MAX && end - start > 1 => {
                    most_rows = (end - start) / 2;
                }
                Err(EngineError::Row(error)) => {
                    // Tính lại phần trước dòng lỗi để các dòng đó vẫn có kết quả
                    let row = span.start + error.row;
                    if row > start {
                        pieces.push(evaluate(row)?);
                    }
                    failure = Some((row, EngineError::Row(error)));
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        let done: usize = pieces.iter().map(|piece| piece.len()).sum();
        if done < rows {
            pieces.push(new_null_array(data_type, rows - done));
        }
        let values = joined(pieces)?;
        let kept = rows
            .saturating_mul(size_of::<u32>())
            .saturating_add(values.get_array_memory_size());
        reserve(&mut reservation, kept)?;
        let shared = Shared {
            values,
            sources: Some(sources),
            _reservation: reservation,
        };
        Ok((shared, failure))
    }
}

impl HostRun {
    /// Kết quả cho `len` dòng bắt đầu ở dòng `position` của nhóm, kèm dòng lỗi trong đoạn.
    pub(super) fn run(&self, position: usize, len: usize) -> Result<(ArrayRef, Option<Failure>)> {
        let from = self.base + position;
        let indices = match &self.shared.sources {
            None => vec![0; len],
            Some(sources) => sources
                .get(from..from + len)
                .ok_or_else(|| EngineError::internal("nhóm window thiếu dòng"))?
                .to_vec(),
        };
        let values = take(
            self.shared.values.as_ref(),
            &UInt32Array::from(indices),
            None,
        )?;
        let failure = self
            .failure
            .as_ref()
            .filter(|(row, _)| (position..position + len).contains(row))
            .map(|(row, error)| (row - position, error.clone()));
        Ok((values, failure))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{AsArray, Int64Array, RecordBatch};
    use arrow::datatypes::{Field, Int64Type, Schema};

    use super::super::Data;
    use super::*;

    /// Khung trượt chỉ tính lại khi thêm hay bớt dòng, theo `SlidingWindowFunctionFrame.write`.
    #[test]
    fn khung_khong_doi_thi_dung_lai_ket_qua() {
        let bounds = [(0, 2), (0, 2), (1, 3), (3, 3), (4, 4), (4, 5)];
        assert_eq!(sources(&bounds, 6), vec![0, 0, 2, 3, 3, 5]);
    }

    /// Dòng đầu luôn được tính, kể cả khi khung rỗng.
    #[test]
    fn khung_rong_chi_tinh_o_dong_dau() {
        let bounds = [(0, 0), (1, 1), (2, 2)];
        assert_eq!(sources(&bounds, 3), vec![0, 0, 0]);
    }

    #[test]
    fn bien_tinh_tu_dau_doan_va_chi_o_dong_can() {
        let bounds = [(0, 1), (0, 2), (1, 3), (2, 4), (3, 4)];
        let found = sources(&bounds, 5);
        let (lower, upper) = limits(&bounds, &found, 1..4, &(2..4)).unwrap();
        assert_eq!(lower, Int32Array::from(vec![None, Some(0), Some(1)]));
        assert_eq!(upper, Int32Array::from(vec![0, 2, 3]));
        assert!(limits(&bounds, &found, 2..4, &(2..4)).is_err());
    }

    fn sealed(batches: &[&[i64]]) -> Arc<Sealed> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let batches: Vec<_> = batches
            .iter()
            .map(|values| {
                let column: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
                RecordBatch::try_new(Arc::clone(&schema), vec![column]).unwrap()
            })
            .collect();
        Arc::new(Sealed {
            rows: batches.iter().map(|b| b.num_rows()).sum(),
            data: Data::Memory(batches),
            cap: usize::MAX,
        })
    }

    #[test]
    fn giu_dung_dai_dong_dang_can() {
        // Hai nhóm liền nhau được đọc như một dải
        let groups = [sealed(&[&[0, 1, 2], &[3, 4]]), sealed(&[&[5, 6, 7]])];
        let mut loaded = Loaded::new(&groups, 0..1).unwrap();
        loaded.reach(4).unwrap();
        assert_eq!((loaded.next, loaded.parts.len()), (5, 2));
        let columns = loaded.slice(&(1..4)).unwrap();
        assert_eq!(columns[0].as_primitive::<Int64Type>().values(), &[1, 2, 3]);
        loaded.reach(8).unwrap();
        let full = loaded.bytes;
        loaded.drop_before(3);
        assert_eq!(loaded.parts.len(), 2);
        assert!(loaded.bytes < full);
        let columns = loaded.slice(&(4..8)).unwrap();
        assert_eq!(
            columns[0].as_primitive::<Int64Type>().values(),
            &[4, 5, 6, 7]
        );
        assert!(loaded.reach(9).is_err());
    }
}
