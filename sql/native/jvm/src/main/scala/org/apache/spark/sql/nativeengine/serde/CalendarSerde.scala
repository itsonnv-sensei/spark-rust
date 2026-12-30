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

import org.apache.spark.sql.catalyst.expressions.{BitwiseCount, BitwiseGet, ConvertTimezone}
import org.apache.spark.sql.catalyst.expressions.{DayName, Expression, Factorial, FromUTCTimestamp}
import org.apache.spark.sql.catalyst.expressions.{Literal, Log, Log10, Log2, MonthName, Rint}
import org.apache.spark.sql.catalyst.expressions.{ToDegrees, ToRadians, ToUTCTimestamp}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types.{DateType, IntegerType, TimestampNTZType, TimestampType}
import org.apache.spark.unsafe.types.UTF8String

/** Đổi múi giờ, tên thứ và tháng, phép đếm bit và vài hàm số. */
private[sql] object CalendarSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: FromUTCTimestamp =>
      zoned(FROM_UTC_TIMESTAMP, expr, Seq(e.right), e.left.dataType == TimestampType)
    case e: ToUTCTimestamp =>
      zoned(TO_UTC_TIMESTAMP, expr, Seq(e.right), e.left.dataType == TimestampType)
    case e: ConvertTimezone =>
      val supported = e.sourceTs.dataType == TimestampNTZType
      zoned(CONVERT_TIMEZONE, expr, Seq(e.sourceTz, e.targetTz), supported)
    case e: DayName => accept(DAY_NAME, expr, e.child.dataType == DateType)
    case e: MonthName => accept(MONTH_NAME, expr, e.child.dataType == DateType)
    case _: BitwiseCount => accept(BIT_COUNT, expr)
    case e: BitwiseGet => accept(BIT_GET, expr, e.right.dataType == IntegerType)
    case _: Factorial => accept(FACTORIAL, expr)
    case _: Rint => accept(RINT, expr)
    case _: ToDegrees => accept(DEGREES, expr)
    case _: ToRadians => accept(RADIANS, expr)
    // Ba hàm này Spark tính bằng StrictMath nên engine tái tạo được từng bit
    case _: Log => accept(LN, expr)
    case _: Log2 => accept(LOG2, expr)
    case _: Log10 => accept(LOG10, expr)
    case _ => None
  }

  /** Múi giờ phải là hằng khác null và hợp lệ, vì Spark báo lỗi múi giờ sai ngay khi khởi tạo. */
  private def zoned(
      function: Function,
      expr: Expression,
      zones: Seq[Expression],
      supported: Boolean): FunctionSerde.Selected = {
    val rules = zones.map {
      case Literal(id: UTF8String, _) => Try(TimeZoneSerde.rules(id.toString)).toOption
      case _ => None
    }
    Some(Either.cond(
      supported && rules.forall(_.isDefined),
      NativeFunction(function, proto.EvalMode.ANSI, escape = "", unit = "", seed = 0L,
        zones = rules.flatten),
      Fallback(FallbackReason.EXPRESSION, expr.prettyName)))
  }

  private def accept(
      function: Function,
      expr: Expression,
      supported: Boolean = true): FunctionSerde.Selected =
    Some(Either.cond(
      supported,
      NativeFunction(function, proto.EvalMode.LEGACY, escape = "", unit = "", seed = 0L),
      Fallback(FallbackReason.EXPRESSION, expr.prettyName)))
}
