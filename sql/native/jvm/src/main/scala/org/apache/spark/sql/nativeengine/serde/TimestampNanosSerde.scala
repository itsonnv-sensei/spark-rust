/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.nativeengine.serde

import scala.util.Try

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** CAST và hàm ngày giờ trên TIMESTAMP nano giây. */
private[sql] object TimestampNanosSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  /** None khi biểu thức không dính tới TIMESTAMP nano giây hoặc không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case c: Cast if isNanos(c.child.dataType) || isNanos(c.dataType) => cast(c)
    case e: SecondWithFractionNanos => ofNanos(TIMESTAMP_NANOS_SECOND_FRACTION, e, e.child)
    case e: UnixSeconds if isNanos(e.child.dataType) =>
      ofNanos(TIMESTAMP_NANOS_UNIX_SECONDS, e, e.child)
    case e: UnixMillis if isNanos(e.child.dataType) =>
      ofNanos(TIMESTAMP_NANOS_UNIX_MILLIS, e, e.child)
    case e: UnixMicros if isNanos(e.child.dataType) =>
      ofNanos(TIMESTAMP_NANOS_UNIX_MICROS, e, e.child)
    case e: UnixNanos => ofNanos(TIMESTAMP_NANOS_UNIX_NANOS, e, e.child)
    // DECIMAL có thể vượt 64 bit nên để Spark
    case e: NanosToTimestamp =>
      val integral = e.child.dataType.isInstanceOf[IntegralType]
      native(TIMESTAMP_NANOS_FROM_EPOCH, e, integral)
    case e: TruncTimestamp if isNanos(e.timestamp.dataType) =>
      native(TIMESTAMP_NANOS_TRUNC, e, e.format.isInstanceOf[Literal],
        unit = family(e.timestamp.dataType))
    case e: TimestampAddInterval if isNanos(e.start.dataType) =>
      val supported = !e.nullOnError && e.interval.dataType.isInstanceOf[DayTimeIntervalType]
      native(TIMESTAMP_NANOS_ADD_DAY_TIME, e, supported, unit = family(e.start.dataType))
    case e: TimestampAddYMInterval if isNanos(e.timestamp.dataType) =>
      native(TIMESTAMP_NANOS_ADD_MONTHS, e, !e.nullOnError,
        unit = family(e.timestamp.dataType))
    case e: FromUTCTimestamp if isNanos(e.left.dataType) =>
      shift(TIMESTAMP_NANOS_FROM_UTC, e, e.right)
    case e: ToUTCTimestamp if isNanos(e.left.dataType) =>
      shift(TIMESTAMP_NANOS_TO_UTC, e, e.right)
    case _ => None
  }

  /** Múi giờ của hàm không phải CAST mà kết quả phụ thuộc phiên. */
  def zoneId(expr: Expression): Option[String] = expr match {
    case e: SecondWithFractionNanos if isLtz(e.child.dataType) => e.timeZoneId
    case e: TruncTimestamp if isLtz(e.timestamp.dataType) => e.timeZoneId
    case e: TimestampAddInterval if isLtz(e.start.dataType) => e.timeZoneId
    case e: TimestampAddYMInterval if isLtz(e.timestamp.dataType) => e.timeZoneId
    case _ => None
  }

  private def isNanos(dataType: DataType): Boolean = dataType match {
    case _: TimestampNTZNanosType | _: TimestampLTZNanosType => true
    case _ => false
  }

  private def isLtz(dataType: DataType): Boolean = dataType.isInstanceOf[TimestampLTZNanosType]

  private def family(dataType: DataType): String = dataType match {
    case _: TimestampLTZNanosType => "LTZ"
    case _: TimestampNTZNanosType => "NTZ"
    case _ => ""
  }

  private def cast(c: Cast): FunctionSerde.Selected = {
    val from = c.child.dataType
    // Số chữ số lẻ của đích, riêng đích STRING lấy theo nguồn
    val precision: Option[Int] = (from, c.dataType) match {
      case (_: CharType | _: VarcharType, _) | (_, _: CharType | _: VarcharType) => None
      case (_: StringType, t: TimestampNTZNanosType) => Some(t.precision)
      case (_: StringType, t: TimestampLTZNanosType) => Some(t.precision)
      case (f: TimestampNTZNanosType, _: StringType) => Some(f.precision)
      case (f: TimestampLTZNanosType, _: StringType) => Some(f.precision)
      case (_, t: TimestampNTZNanosType) if isDateTime(from) => Some(t.precision)
      case (_, t: TimestampLTZNanosType) if isDateTime(from) => Some(t.precision)
      case (_, t: TimeType) => Some(t.precision)
      case (_, TimestampType | TimestampNTZType | DateType) => Some(9)
      case _ => None
    }
    val mode = c.evalMode match {
      case EvalMode.ANSI => proto.EvalMode.ANSI
      case EvalMode.TRY => proto.EvalMode.TRY
      case _ => proto.EvalMode.LEGACY
    }
    Some(precision match {
      case Some(count) =>
        val index = if (isLtz(c.dataType)) 1 else 0
        Right(NativeFunction(TIMESTAMP_NANOS_CAST, mode, escape = "", unit = family(from),
          seed = 0L, count = count, index = index, nested = true))
      case None =>
        Left(Fallback(FallbackReason.CAST,
          s"${from.catalogString} sang ${c.dataType.catalogString}"))
    })
  }

  // Đổi từ TIME cần ngày hiện tại nên để Spark
  private def isDateTime(dataType: DataType): Boolean = dataType match {
    case TimestampType | TimestampNTZType | DateType => true
    case other => isNanos(other)
  }

  private def ofNanos(
      function: Function,
      expr: Expression,
      child: Expression): FunctionSerde.Selected =
    native(function, expr, isNanos(child.dataType), unit = family(child.dataType))

  // Rust cần quy tắc múi giờ từ trước nên tên múi giờ phải là hằng
  private def shift(
      function: Function,
      expr: Expression,
      zone: Expression): FunctionSerde.Selected = {
    val rules = zone match {
      case Literal(id: UTF8String, _: StringType) =>
        Try(TimeZoneSerde.rules(id.toString)).toOption
      case _ => None
    }
    native(function, expr, rules.isDefined, zones = rules.toSeq)
  }

  private def native(
      function: Function,
      expr: Expression,
      supported: Boolean,
      unit: String = "",
      zones: Seq[proto.TimeZoneRules] = Nil): FunctionSerde.Selected =
    Some(Either.cond(
      supported,
      NativeFunction(function, proto.EvalMode.ANSI, escape = "", unit = unit, seed = 0L,
        nested = true, zones = zones),
      Fallback(FallbackReason.EXPRESSION, expr.prettyName)))
}
