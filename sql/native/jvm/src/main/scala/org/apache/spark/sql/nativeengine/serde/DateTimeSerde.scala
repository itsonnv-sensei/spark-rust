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
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Bản try của phép tính ngày giờ, dựng TIMESTAMP, đổi TIME và đổi kiểu dùng cho cửa sổ. */
private[sql] object DateTimeSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  // Cùng giới hạn DECIMAL với bản thường trong IntervalSerde
  private val MaxDayTimeFactorPrecision = 19
  private val MaxYearMonthFactorPrecision = 28

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case _: PreciseTimestampConversion => native(PRECISE_TIMESTAMP, proto.EvalMode.LEGACY)
    case e: NegateOrNull if isWhole(e.child.dataType) => tryNative(TRY_NEGATE)
    case e: AbsOrNull if isWhole(e.child.dataType) => tryNative(TRY_ABS)
    case e: DateAdd if e.nullOnError => tryNative(TRY_DATE_ADD)
    case e: DateSub if e.nullOnError => tryNative(TRY_DATE_SUB)
    case e: DateAddYMInterval if e.nullOnError => tryNative(TRY_DATE_ADD_MONTHS)
    case e: TimestampAddInterval
        if e.nullOnError && e.interval.dataType.isInstanceOf[DayTimeIntervalType] =>
      tryNative(TRY_TIMESTAMP_ADD_INTERVAL)
    case e: TimestampAddYMInterval if e.nullOnError => tryNative(TRY_TIMESTAMP_ADD_MONTHS)
    case e: MultiplyYMInterval
        if e.nullOnError && isFactor(e.right.dataType, MaxYearMonthFactorPrecision) =>
      tryNative(TRY_INTERVAL_MULTIPLY)
    case e: MultiplyDTInterval
        if e.nullOnError && isFactor(e.right.dataType, MaxDayTimeFactorPrecision) =>
      tryNative(TRY_INTERVAL_MULTIPLY)
    case e: DivideYMInterval if e.nullOnError && isFactor(e.right.dataType, 0) =>
      tryNative(TRY_INTERVAL_DIVIDE)
    case e: DivideDTInterval if e.nullOnError && isFactor(e.right.dataType, 0) =>
      tryNative(TRY_INTERVAL_DIVIDE)
    // Bản có tham số múi giờ đổi múi giờ theo từng dòng nên để Spark
    case e: MakeTimestamp if e.timezone.isEmpty =>
      val mode = if (e.failOnError) proto.EvalMode.ANSI else proto.EvalMode.LEGACY
      native(MAKE_TIMESTAMP, mode)
    case e: StaticInvoke if e.staticObject == classOf[DateTimeUtils.type] => invoked(e)
    case _ => None
  }

  /** Múi giờ mà hàm dựng TIMESTAMP cần, None khi kết quả không phụ thuộc. */
  def zoneId(expr: Expression): Option[String] = expr match {
    case e: MakeTimestamp if e.dataType == TimestampType => e.timeZoneId
    case e: StaticInvoke if e.staticObject == classOf[DateTimeUtils.type] =>
      (e.functionName, e.arguments) match {
        case ("makeTimestamp", Seq(_, _, Literal(zone: UTF8String, _: StringType))) =>
          Some(zone.toString)
        case _ => None
      }
    case _ => None
  }

  // Hàm TIME tới đây đã được optimizer viết thành StaticInvoke trên DateTimeUtils
  private def invoked(expr: StaticInvoke): FunctionSerde.Selected =
    (expr.functionName, expr.arguments) match {
      case ("timeFromSeconds", Seq(value)) if isSeconds(value.dataType) =>
        native(TIME_FROM, proto.EvalMode.ANSI, "SECOND")
      case ("timeFromMillis", Seq(value)) if value.dataType.isInstanceOf[IntegralType] =>
        native(TIME_FROM, proto.EvalMode.ANSI, "MILLISECOND")
      case ("timeFromMicros", Seq(value)) if value.dataType.isInstanceOf[IntegralType] =>
        native(TIME_FROM, proto.EvalMode.ANSI, "MICROSECOND")
      case ("timeToSeconds", Seq(_)) => native(TIME_TO, proto.EvalMode.LEGACY, "SECOND")
      case ("timeToMillis", Seq(_)) => native(TIME_TO, proto.EvalMode.LEGACY, "MILLISECOND")
      case ("timeToMicros", Seq(_)) => native(TIME_TO, proto.EvalMode.LEGACY, "MICROSECOND")
      case ("timeAddIntervalOrNull", Seq(_, _, _, _, _)) => tryNative(TRY_TIME_ADD_INTERVAL)
      case ("makeTimestampNTZ", Seq(_, _)) =>
        native(MAKE_TIMESTAMP_FROM_TIME, proto.EvalMode.ANSI)
      case ("makeTimestampNTZOrNull", Seq(_, _)) =>
        native(MAKE_TIMESTAMP_FROM_TIME, proto.EvalMode.LEGACY)
      case ("makeTimestamp", Seq(_, _, Literal(_: UTF8String, _: StringType))) =>
        native(MAKE_TIMESTAMP_FROM_TIME, proto.EvalMode.ANSI)
      case _ => None
    }

  private def native(
      function: Function,
      mode: proto.EvalMode,
      unit: String = ""): FunctionSerde.Selected =
    Some(Right(NativeFunction(function, mode, "", unit, 0L)))

  private def tryNative(function: Function): FunctionSerde.Selected =
    native(function, proto.EvalMode.TRY)

  /** Số nguyên hoặc INTERVAL ANSI. */
  private def isWhole(dataType: DataType): Boolean =
    dataType.isInstanceOf[IntegralType] || IntervalSerde.isInterval(dataType)

  private def isSeconds(dataType: DataType): Boolean = dataType match {
    case _: IntegralType | FloatType | DoubleType => true
    case d: DecimalType => d.scale >= 0 && d.scale <= 9
    case _ => false
  }

  private def isFactor(dataType: DataType, maxPrecision: Int): Boolean = dataType match {
    case _: IntegralType | FloatType | DoubleType => true
    case d: DecimalType => d.precision <= maxPrecision && d.scale >= 0
    case _ => false
  }
}
