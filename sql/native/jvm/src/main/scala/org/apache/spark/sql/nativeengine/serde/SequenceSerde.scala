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

import org.apache.spark.SparkIllegalArgumentException
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.util.{DateTimeUtils, IntervalUtils}
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MICROS_PER_DAY
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.{CalendarInterval, UTF8String}

/** split, sequence, concat_ws nhận mảng và TIMESTAMP cộng khoảng lịch hằng. */
private[sql] object SequenceSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: StringSplit => select(expr, split(e))
    case _: StringSplitSQL => select(expr, Some(native(SPLIT_SQL)))
    // Chỉ đối số chuỗi thì dùng CONCAT_WS có sẵn
    case e: ConcatWs if e.children.exists(_.dataType.isInstanceOf[ArrayType]) =>
      select(expr, Some(native(CONCAT_WS_ARRAY, nested = true)))
    case e: Sequence => select(expr, sequence(e))
    case e @ TimestampAddInterval(_, step @ Literal(_: CalendarInterval, _), _, _) =>
      splitStep(step).map { case (months, days, micros) =>
        val mode = if (e.nullOnError) proto.EvalMode.TRY else proto.EvalMode.ANSI
        scala.util.Right(native(TIMESTAMP_ADD_CALENDAR, args = Some(Seq(e.start)), count = months,
          index = days, seed = micros).copy(mode = mode))
      }
    case _ => None
  }

  /** Số con hằng ở cuối mà engine không gửi lại giá trị khi báo lỗi. */
  def keptChildren(expr: Expression): Int = expr match {
    case s: Sequence if s.stepOpt.isDefined && isTemporal(s.start.dataType) => 1
    case TimestampAddInterval(_, Literal(_: CalendarInterval, _), _, _) => 1
    case _ => 0
  }

  /**
   * Bước sai chiều thì mã Spark sinh ra ném lỗi khác với `eval`, nên tự ném đúng lỗi đó. Con của
   * `expr` đều là hằng khác null.
   */
  def raiseAsGenerated(expr: Expression): Unit = expr match {
    case s @ Sequence(start: Literal, stop: Literal, Some(step: Literal), _) =>
      start.dataType match {
        case _: IntegralType =>
          checkBoundaries(number(start), number(stop), number(step), step.value)
        case DateType | TimestampType | TimestampNTZType =>
          checkTemporal(s, number(start), number(stop), step)
        case _ =>
      }
    case _ =>
  }

  private def number(literal: Literal): Long = literal.value.asInstanceOf[Number].longValue

  private def checkTemporal(s: Sequence, start: Long, stop: Long, step: Literal): Unit = {
    val date = s.start.dataType == DateType
    splitStep(step).foreach { case (months, days, micros) =>
      // DATE có bước không tháng không ngày thì eval đã ném đúng lỗi
      if (!date || months != 0 || days != 0) {
        if (date && months == 0 && micros == 0) {
          checkBoundaries(start, stop, days, days)
        } else if (!date && months == 0 && days == 0) {
          checkBoundaries(start, stop, micros, micros)
        } else {
          val zone = DateTimeUtils.getZoneId(s.timeZoneId.get)
          def toMicros(value: Long): Long =
            if (date) DateTimeUtils.daysToMicros(value.toInt, zone) else value
          val estimate = micros + months * (28 * MICROS_PER_DAY) + days * MICROS_PER_DAY
          checkBoundaries(toMicros(start), toMicros(stop), estimate, step.value)
        }
      }
    }
  }

  private def checkBoundaries(start: Long, stop: Long, estimate: Long, step: Any): Unit = {
    val valid = (estimate > 0 && start <= stop) || (estimate < 0 && start >= stop) ||
      (estimate == 0 && start == stop)
    if (!valid) {
      throw new SparkIllegalArgumentException(
        errorClass = "_LEGACY_ERROR_TEMP_3243",
        messageParameters = Map(
          "start" -> start.toString,
          "stop" -> stop.toString,
          "step" -> step.toString))
    }
  }

  private def split(e: StringSplit): Option[NativeFunction] = e.regex match {
    case Literal(value: UTF8String, _: StringType) =>
      val pattern = if (value.numBytes() == 0) {
        // Chế độ cũ cắt bỏ phần dư của mẫu rỗng nên để Spark chạy
        val legacy = SQLConf.get.getConf(SQLConf.LEGACY_TRUNCATE_FOR_EMPTY_REGEX_SPLIT)
        Option.when(!legacy)("")
      } else {
        RegexSerde.splitPattern(e.regex)
      }
      pattern.map(p => native(SPLIT, pattern = p, args = Some(Seq(e.str, e.limit))))
    case _ => None
  }

  private def sequence(e: Sequence): Option[NativeFunction] = e.start.dataType match {
    case _: IntegralType => Some(native(SEQUENCE))
    case DateType | TimestampType | TimestampNTZType =>
      val args = Some(Seq(e.start, e.stop))
      e.stepOpt match {
        case None => Some(native(SEQUENCE, unit = "DEFAULT", args = args))
        case Some(step: Literal) =>
          splitStep(step).map { case (months, days, micros) =>
            native(SEQUENCE, args = args, count = months, index = days, seed = micros)
          }
        case _ => None
      }
    case _ => None
  }

  /** Tách bước INTERVAL thành tháng, ngày và micro giây như `Sequence.splitStep`. */
  private def splitStep(step: Literal): Option[(Int, Int, Long)] =
    (step.value, step.dataType) match {
      case (value: CalendarInterval, CalendarIntervalType) =>
        Some((value.months, value.days, value.microseconds))
      case (months: Int, _: YearMonthIntervalType) => Some((months, 0, 0L))
      case (micros: Long, _: DayTimeIntervalType) =>
        val days = IntervalUtils.getDays(micros).toInt
        Some((0, days, micros - days * MICROS_PER_DAY))
      case _ => None
    }

  private def isTemporal(dataType: DataType): Boolean =
    dataType == DateType || dataType == TimestampType || dataType == TimestampNTZType

  private def select(expr: Expression, chosen: Option[NativeFunction]): FunctionSerde.Selected =
    Some(chosen.toRight(Fallback(FallbackReason.EXPRESSION, expr.prettyName)))

  private def native(
      function: Function,
      pattern: String = "",
      unit: String = "",
      seed: Long = 0L,
      count: Int = 0,
      args: Option[Seq[Expression]] = None,
      index: Int = 0,
      nested: Boolean = false): NativeFunction =
    NativeFunction(function, proto.EvalMode.LEGACY, escape = "", unit = unit, seed = seed,
      count = count, args = args, pattern = pattern, index = index, nested = nested)
}
