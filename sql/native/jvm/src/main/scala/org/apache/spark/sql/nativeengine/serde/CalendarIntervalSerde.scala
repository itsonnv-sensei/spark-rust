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

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types._

/** Chọn hàm Rust cho INTERVAL lịch, và đổi chuỗi sang INTERVAL ANSI. */
private[sql] object CalendarIntervalSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  /** Biểu thức dính INTERVAL lịch đã có bản Rust, dùng cho `CompositeTypes.permits`. */
  val permitted: PartialFunction[Expression, Unit] = {
    case e if toFunction(e).exists(_.isRight) => ()
  }

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: MakeInterval => native(CALENDAR_INTERVAL_MAKE, errorMode(e.failOnError))
    case e: Add if isCalendar(e.dataType) => native(CALENDAR_INTERVAL_ADD, toMode(e.evalMode))
    case e: Subtract if isCalendar(e.dataType) =>
      native(CALENDAR_INTERVAL_SUBTRACT, toMode(e.evalMode))
    case e: UnaryMinus if isCalendar(e.dataType) =>
      native(CALENDAR_INTERVAL_NEGATE, errorMode(e.failOnError))
    case e: NegateOrNull if isCalendar(e.dataType) =>
      native(CALENDAR_INTERVAL_NEGATE, proto.EvalMode.TRY)
    case e: MultiplyInterval =>
      native(CALENDAR_INTERVAL_MULTIPLY, scaleMode(e.failOnError, e.nullOnError))
    case e: DivideInterval =>
      native(CALENDAR_INTERVAL_DIVIDE, scaleMode(e.failOnError, e.nullOnError))
    case c: Cast if isCalendar(c.child.dataType) && isPlainString(c.dataType) =>
      native(CALENDAR_INTERVAL_TO_STRING)
    case c: Cast if isCalendar(c.dataType) && c.child.dataType.isInstanceOf[StringType] =>
      native(CALENDAR_INTERVAL_FROM_STRING)
    case _: ExtractIntervalYears => extract("YEAR")
    case _: ExtractIntervalMonths => extract("MONTH")
    case _: ExtractIntervalDays => extract("DAY")
    case _: ExtractIntervalHours => extract("HOUR")
    case _: ExtractIntervalMinutes => extract("MINUTE")
    case _: ExtractIntervalSeconds => extract("SECOND")
    // Bước là hằng đã được SequenceSerde nhận trước
    case e: TimestampAddInterval
        if isCalendar(e.interval.dataType) && isMicros(e.start.dataType) =>
      native(CALENDAR_INTERVAL_TIMESTAMP_ADD)
    // Mọi trường hợp lỗi hay null của hai phép cộng được Spark tính lại
    case e: DateAddInterval =>
      native(CALENDAR_INTERVAL_DATE_ADD, count = if (e.ansiEnabled) 1 else 0)
    case e: SubtractTimestamps
        if e.legacyInterval && isMicros(e.left.dataType) && isMicros(e.right.dataType) =>
      native(CALENDAR_INTERVAL_SUBTRACT_TIMESTAMPS)
    case e: SubtractDates if e.legacyInterval => native(CALENDAR_INTERVAL_SUBTRACT_DATES)
    case e: Murmur3Hash if isSingle(e.children) =>
      native(CALENDAR_INTERVAL_HASH, seed = e.seed)
    case e: CollationAwareMurmur3Hash if isSingle(e.children) =>
      native(CALENDAR_INTERVAL_HASH, seed = e.seed)
    case e: XxHash64 if isSingle(e.children) => native(CALENDAR_INTERVAL_HASH, seed = e.seed)
    case _ => None
  }

  /** Hàm băm có đúng một đối số là INTERVAL lịch không lồng. */
  def isSingleHash(expr: Expression): Boolean = expr match {
    case _: Murmur3Hash | _: CollationAwareMurmur3Hash | _: XxHash64 => isSingle(expr.children)
    case _ => false
  }

  /** CAST chuỗi sang INTERVAL năm tháng hay ngày giờ. Dạng khó hoặc sai được Spark tính lại. */
  def stringToAnsi(expr: Expression): FunctionSerde.Selected = expr match {
    case c: Cast if c.child.dataType.isInstanceOf[StringType] =>
      c.dataType match {
        case t: YearMonthIntervalType =>
          ansi(CALENDAR_INTERVAL_STRING_TO_YM, t.startField, t.endField)
        case t: DayTimeIntervalType =>
          ansi(CALENDAR_INTERVAL_STRING_TO_DT, t.startField, t.endField)
        case _ => None
      }
    case _ => None
  }

  private def ansi(function: Function, start: Byte, end: Byte): FunctionSerde.Selected =
    Some(Right(NativeFunction(function, proto.EvalMode.ANSI, escape = "", unit = "", seed = 0L,
      count = start, index = end)))

  private def native(
      function: Function,
      mode: proto.EvalMode = proto.EvalMode.LEGACY,
      unit: String = "",
      seed: Long = 0L,
      count: Int = 0): FunctionSerde.Selected =
    Some(Right(NativeFunction(function, mode, escape = "", unit = unit, seed = seed,
      count = count, nested = true)))

  private def extract(unit: String): FunctionSerde.Selected =
    native(CALENDAR_INTERVAL_EXTRACT, unit = unit)

  private def isCalendar(dataType: DataType): Boolean = dataType == CalendarIntervalType

  private def isSingle(children: Seq[Expression]): Boolean =
    children.length == 1 && isCalendar(children.head.dataType)

  private def isMicros(dataType: DataType): Boolean =
    dataType == TimestampType || dataType == TimestampNTZType

  // CHAR và VARCHAR còn phải kiểm tra độ dài nên để Spark
  private def isPlainString(dataType: DataType): Boolean = dataType match {
    case _: CharType | _: VarcharType => false
    case _: StringType => true
    case _ => false
  }

  private def errorMode(failOnError: Boolean): proto.EvalMode =
    if (failOnError) proto.EvalMode.ANSI else proto.EvalMode.LEGACY

  // Bản không báo lỗi thì bản try cũng không có gì để bắt
  private def scaleMode(failOnError: Boolean, nullOnError: Boolean): proto.EvalMode =
    if (failOnError && nullOnError) proto.EvalMode.TRY else errorMode(failOnError)

  private def toMode(mode: EvalMode.Value): proto.EvalMode = mode match {
    case EvalMode.LEGACY => proto.EvalMode.LEGACY
    case EvalMode.ANSI => proto.EvalMode.ANSI
    case EvalMode.TRY => proto.EvalMode.TRY
  }
}
