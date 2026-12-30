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

//! Đọc file Avro. Ghép trường như `AvroSchemaHelper`, ghép kiểu như `AvroDeserializer`.

pub(crate) mod container;
pub(crate) mod decode;
pub(crate) mod schema;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow::datatypes::{DataType, Fields, TimeUnit};

use self::decode::{Action, Step};
use self::schema::{LongType, Node};
use crate::error::{EngineError, Result};
use crate::proto;
use crate::proto::avro_column::Kind;
use crate::rebase::Rebase;

fn unsupported(reason: impl Into<String>) -> EngineError {
    EngineError::UnsupportedFile(format!("Avro: {}", reason.into()))
}

/// Đối chiếu schema của file với kiểu của kế hoạch.
pub(crate) struct Mapper {
    pub case_sensitive: bool,
    /// Có MAP thì phải biết cách băm khoá.
    pub maps: bool,
    /// Bật khi có cột phải xét lịch cũ.
    pub calendar: bool,
    /// Cách đổi lịch của file.
    pub rebase: Rebase,
    /// `lastSwitchJulianTs`.
    pub last_switch: i64,
}

impl Mapper {
    /// Các bước đọc một record và những cột không có trong file.
    pub(crate) fn record(
        &mut self,
        fields: &[(String, Arc<Node>)],
        targets: &Fields,
        columns: &[proto::AvroColumn],
    ) -> Result<(Vec<Step>, Vec<usize>)> {
        if targets.len() != columns.len() {
            return Err(EngineError::internal("AvroScan thiếu mô tả cột"));
        }
        let mut matched: Vec<Option<(usize, Action)>> = fields.iter().map(|_| None).collect();
        let mut missing = Vec::new();
        for (index, (target, column)) in targets.iter().zip(columns).enumerate() {
            match find(fields, &column.name, self.case_sensitive)? {
                Some(at) => {
                    let action = self.value(&fields[at].1, target.data_type(), column)?;
                    if matched[at].replace((index, action)).is_some() {
                        return Err(unsupported("một trường của file khớp hai cột"));
                    }
                }
                None => missing.push(index),
            }
        }
        let steps = fields
            .iter()
            .zip(matched)
            .map(|((_, node), found)| match found {
                Some((index, action)) => Step::Read(index, action),
                None => Step::Skip(Arc::clone(node)),
            })
            .collect();
        Ok((steps, missing))
    }

    fn value(
        &mut self,
        node: &Arc<Node>,
        target: &DataType,
        column: &proto::AvroColumn,
    ) -> Result<Action> {
        let mismatch = || unsupported(format!("cột {} khác kiểu {target}", column.name));
        let kind = Kind::try_from(column.kind).map_err(|_| mismatch())?;
        Ok(match (&**node, target) {
            (Node::Union(branches), _) => self.union(branches, target, column)?,
            (Node::Boolean, DataType::Boolean) => Action::Boolean,
            (Node::Int { .. }, DataType::Int32)
                if matches!(kind, Kind::Plain | Kind::YearMonth) =>
            {
                Action::Int
            }
            (Node::Int { .. }, DataType::Int64) if kind == Kind::Plain => Action::IntToLong,
            (Node::Int { .. }, DataType::Float64) => Action::IntToDouble,
            (
                Node::Int {
                    year_month: false, ..
                },
                DataType::Date32,
            ) => {
                self.calendar = true;
                match self.rebase {
                    Rebase::Corrected => Action::Int,
                    _ => Action::DateRebased(self.rebase.clone()),
                }
            }
            (Node::Int { date: true, .. }, DataType::Timestamp(TimeUnit::Microsecond, None)) => {
                self.calendar = true;
                match self.rebase {
                    Rebase::Corrected => Action::DateToNtz,
                    _ => Action::DateToNtzRebased(self.rebase.clone()),
                }
            }
            (Node::Long { logical, .. }, DataType::Int64) => match kind {
                Kind::Plain | Kind::DayTime => Action::Long,
                Kind::Time if *logical == LongType::TimeMicros => Action::LongTimes1000,
                _ => return Err(mismatch()),
            },
            (
                Node::Long {
                    logical,
                    day_time: false,
                },
                DataType::Timestamp(TimeUnit::Microsecond, zone),
            ) => {
                let zoned = zone.is_some();
                self.calendar |= zoned;
                let scale = match (logical, zoned) {
                    (LongType::Plain, _)
                    | (LongType::TimestampMillis, true)
                    | (LongType::LocalMillis, false) => 1000,
                    (LongType::TimestampMicros, true) | (LongType::LocalMicros, false) => 1,
                    _ => return Err(mismatch()),
                };
                if zoned && self.rebase != Rebase::Corrected {
                    let (rebase, last_switch) = (self.rebase.clone(), self.last_switch);
                    Action::TimeRebased {
                        scale,
                        rebase,
                        last_switch,
                    }
                } else if scale == 1000 {
                    Action::LongTimes1000
                } else {
                    Action::Long
                }
            }
            (
                Node::Long {
                    day_time: false, ..
                },
                DataType::Date32,
            ) => Action::LongToDate,
            (Node::Float, DataType::Float32) => Action::Float,
            (Node::Float, DataType::Float64) => Action::FloatToDouble,
            (Node::Double, DataType::Float64) => Action::Double,
            (Node::String, DataType::Binary) if kind == Kind::Text => Action::Bytes,
            (Node::Enum(symbols), DataType::Binary) if kind == Kind::Text => {
                Action::Enum(Arc::clone(symbols))
            }
            (Node::Bytes { .. }, DataType::Binary) if kind == Kind::Binary => Action::Bytes,
            (Node::Fixed { size, .. }, DataType::Binary) if kind == Kind::Binary => {
                Action::Fixed(*size)
            }
            // Khác số chữ số lẻ thì Spark làm tròn lại nên để Spark
            (
                Node::Bytes {
                    decimal: Some((precision, scale)),
                },
                DataType::Decimal128(wanted, wanted_scale),
            ) if scale == wanted_scale && precision <= wanted => Action::Decimal {
                fixed: None,
                precision: u32::from(*precision),
            },
            (
                Node::Fixed {
                    size,
                    decimal: Some((precision, scale)),
                },
                DataType::Decimal128(wanted, wanted_scale),
            ) if scale == wanted_scale && precision <= wanted => Action::Decimal {
                fixed: Some(*size),
                precision: u32::from(*precision),
            },
            (Node::Array(element), DataType::List(field)) => {
                let [child] = &column.children[..] else {
                    return Err(mismatch());
                };
                Action::Array(Box::new(self.value(element, field.data_type(), child)?))
            }
            (Node::Map(values), DataType::Map(entries, _)) => {
                let DataType::Struct(pair) = entries.data_type() else {
                    return Err(mismatch());
                };
                let [key, value] = &column.children[..] else {
                    return Err(mismatch());
                };
                if !self.maps || pair.len() != 2 || key.kind != Kind::Text as i32 {
                    return Err(mismatch());
                }
                Action::Map {
                    node: Arc::clone(values),
                    value: Box::new(self.value(values, pair[1].data_type(), value)?),
                }
            }
            (Node::Record(fields), DataType::Struct(targets)) => {
                let (steps, missing) = self.record(fields, targets, &column.children)?;
                Action::Record { steps, missing }
            }
            _ => return Err(mismatch()),
        })
    }

    fn union(
        &mut self,
        branches: &[Arc<Node>],
        target: &DataType,
        column: &proto::AvroColumn,
    ) -> Result<Action> {
        let mismatch = || unsupported(format!("union của cột {} khác kiểu {target}", column.name));
        let values: Vec<&Arc<Node>> = branches
            .iter()
            .filter(|branch| !matches!(***branch, Node::Null))
            .collect();
        let is_pair = |first: fn(&Node) -> bool, second: fn(&Node) -> bool| {
            matches!(values[..], [a, b]
                if (first(a) && second(b)) || (second(a) && first(b)))
        };
        let widened = (*target == DataType::Int64
            && column.kind == Kind::Plain as i32
            && is_pair(
                |n| matches!(n, Node::Int { .. }),
                |n| matches!(n, Node::Long { .. }),
            ))
            || (*target == DataType::Float64
                && is_pair(|n| matches!(n, Node::Float), |n| matches!(n, Node::Double)));
        if values.len() <= 1 || widened {
            let actions = branches
                .iter()
                .map(|branch| match **branch {
                    Node::Null => Ok(None),
                    _ => self.value(branch, target, column).map(Some),
                })
                .collect::<Result<Vec<_>>>()?;
            return Ok(Action::Union(actions));
        }
        let DataType::Struct(fields) = target else {
            return Err(mismatch());
        };
        if fields.len() != values.len() || column.children.len() != values.len() {
            return Err(mismatch());
        }
        let mut next = 0;
        let actions = branches
            .iter()
            .map(|branch| {
                if matches!(**branch, Node::Null) {
                    return Ok(None);
                }
                let at = next;
                next += 1;
                let action = self.value(branch, fields[at].data_type(), &column.children[at])?;
                Ok(Some((at, action)))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Action::UnionStruct(actions))
    }
}

/// Vị trí của trường tên `wanted`, trùng tên là lỗi của Spark nên để Spark báo.
fn find(
    fields: &[(String, Arc<Node>)],
    wanted: &str,
    case_sensitive: bool,
) -> Result<Option<usize>> {
    // Cách đổi hoa thường ngoài ASCII của Java có thể khác
    if !case_sensitive && !(wanted.is_ascii() && fields.iter().all(|(name, _)| name.is_ascii())) {
        return Err(unsupported(
            "tên cột ngoài ASCII khi không phân biệt hoa thường",
        ));
    }
    let mut found = fields.iter().enumerate().filter(|(_, (name, _))| {
        if case_sensitive {
            name == wanted
        } else {
            name.eq_ignore_ascii_case(wanted)
        }
    });
    let first = found.next().map(|(index, _)| index);
    if found.next().is_some() {
        return Err(unsupported(format!("nhiều trường cùng tên {wanted}")));
    }
    Ok(first)
}
