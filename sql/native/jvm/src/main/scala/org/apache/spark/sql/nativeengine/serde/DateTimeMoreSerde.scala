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
import org.apache.spark.sql.catalyst.expressions.objects.Invoke
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** to_time, timestamp_seconds số lẻ, múi giờ hằng và đổi INTERVAL, TIME với số hay chuỗi. */
private[sql] object DateTimeMoreSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  // Giữ tích trong 34 chữ số để khớp phép nhân BigDecimal của Scala
  private val MaxDayTimePrecision = 23
  private val MaxYearMonthPrecision = 32

  // ToTimeParser.parse không cắt phần lẻ nên giữ đủ chín chữ số
  private val NanoPrecision = 9

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: DateFormatClass => TimeFormatSerde.dateFormat(e)
    case e: SecondsToTimestamp => fromSeconds(e)
    case e: Invoke => toTime(e)
    case e: MakeTimestamp if e.timezone.isDefined => makeZoned(e)
    case e: IntegralDivide if IntervalSerde.isInterval(e.left.dataType) => divide(e)
    case c: Cast if c.evalMode != EvalMode.TRY => castFunction(c)
    case c: Cast if c.dataType.isInstanceOf[TimeType] => castFunction(c)
    case _ => None
  }

  // Số nguyên đã có hàm riêng
  private def fromSeconds(expr: SecondsToTimestamp): FunctionSerde.Selected =
    expr.child.dataType match {
      case FloatType | DoubleType => native(FRACTION_TO_TIMESTAMP, expr, supported = true)
      case d: DecimalType => native(FRACTION_TO_TIMESTAMP, expr, supported = d.scale >= 0)
      case _ => None
    }

  private def toTime(expr: Invoke): FunctionSerde.Selected = expr.targetObject match {
    case Literal(parser: ToTimeParser, _) if expr.arguments.length == 1 =>
      val supported = parser.fmt.forall(TimeFormatSerde.isTimeInputPattern)
      val mode = expr.functionName match {
        case "parse" => proto.EvalMode.ANSI
        case _ => proto.EvalMode.TRY
      }
      native(TO_TIME, expr, supported, mode, count = NanoPrecision,
        args = Some(expr.arguments), pattern = parser.fmt.getOrElse(""))
    case _ => None
  }

  private def makeZoned(expr: MakeTimestamp): FunctionSerde.Selected = {
    val rules = expr.timezone.flatMap {
      case Literal(id: UTF8String, _: StringType) =>
        Try(TimeZoneSerde.rules(id.toString)).toOption
      case _ => None
    }
    Some(Either.cond(
      rules.isDefined && expr.dataType == TimestampType,
      NativeFunction(MAKE_TIMESTAMP_ZONED, errorMode(expr.failOnError), escape = "", unit = "",
        seed = 0L, zones = rules.toSeq),
      Fallback(FallbackReason.EXPRESSION, expr.prettyName)))
  }

  // Spark không tính vế trái khi vế phải null, nên vế trái phải là phần không thể báo lỗi
  private def divide(expr: IntegralDivide): FunctionSerde.Selected = {
    val supported = expr.evalMode != EvalMode.TRY &&
      expr.left.dataType.getClass == expr.right.dataType.getClass &&
      (expr.left.isInstanceOf[Attribute] || expr.left.isInstanceOf[Literal])
    native(INTERVAL_DIV, expr, supported, errorMode(expr.evalMode == EvalMode.ANSI))
  }

  private def castFunction(cast: Cast): FunctionSerde.Selected = {
    val mode = errorMode(cast.evalMode == EvalMode.ANSI)
    (cast.child.dataType, cast.dataType) match {
      case (_: StringType, t: TimeType) =>
        native(TO_TIME, cast, supported = true, mode, count = t.precision)
      case (from @ (_: IntegralType | _: DecimalType), t: YearMonthIntervalType) =>
        toInterval(cast, from, t.endField, MaxYearMonthPrecision)
      case (from @ (_: IntegralType | _: DecimalType), t: DayTimeIntervalType) =>
        toInterval(cast, from, t.endField, MaxDayTimePrecision)
      case (f: YearMonthIntervalType, to) if isExact(to) => fromInterval(cast, f.endField)
      case (f: DayTimeIntervalType, to) if isExact(to) => fromInterval(cast, f.endField)
      case (_: TimeType, to) if isExact(to) => native(TIME_TO_NUMBER, cast, true, mode)
      case _ => None
    }
  }

  // Lỗi tràn được báo ở cả hai chế độ
  private def toInterval(
      cast: Cast,
      from: DataType,
      endField: Byte,
      maxPrecision: Int): FunctionSerde.Selected = {
    val supported = from match {
      case d: DecimalType => d.precision <= maxPrecision && d.scale >= 0
      case _ => true
    }
    native(NUMBER_TO_INTERVAL, cast, supported, count = endField)
  }

  private def fromInterval(cast: Cast, endField: Byte): FunctionSerde.Selected =
    native(INTERVAL_TO_NUMBER, cast, supported = true, count = endField)

  private def isExact(dataType: DataType): Boolean = dataType match {
    case _: IntegralType => true
    case d: DecimalType => d.scale >= 0
    case _ => false
  }

  private def errorMode(failOnError: Boolean): proto.EvalMode =
    if (failOnError) proto.EvalMode.ANSI else proto.EvalMode.LEGACY

  private def native(
      function: Function,
      expr: Expression,
      supported: Boolean,
      mode: proto.EvalMode = proto.EvalMode.ANSI,
      count: Int = 0,
      args: Option[Seq[Expression]] = None,
      pattern: String = ""): FunctionSerde.Selected =
    Some(Either.cond(
      supported,
      NativeFunction(function, mode, escape = "", unit = "", seed = 0L, count = count,
        args = args, pattern = pattern),
      Fallback(FallbackReason.EXPRESSION, expr.prettyName)))
}
