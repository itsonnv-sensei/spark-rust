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

import java.util.Locale

import org.apache.spark.sql.catalyst.expressions.{Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.{ToCharacter, ToNumber, TryToNumber}
import org.apache.spark.sql.catalyst.util.ToNumberParser
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types.StringType
import org.apache.spark.unsafe.types.UTF8String

/** to_number, try_to_number và to_char trên số với mẫu hằng. */
private[sql] object NumberFormatSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  private val FormatChars = "09.D,G$SMIPR"

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: ToNumber => Some(parse(expr, e.right, proto.EvalMode.ANSI))
    case e: TryToNumber => Some(parse(expr, e.right, proto.EvalMode.LEGACY))
    case e: ToCharacter =>
      val zeroAsBlank = if (e.legacyFormatZeroAsBlank) 1 else 0
      Some(format(e.right)
        .map(native(TO_CHAR, proto.EvalMode.LEGACY, _, zeroAsBlank))
        .toRight(fallback(expr)))
    case _ => None
  }

  private def parse(
      expr: Expression,
      pattern: Expression,
      mode: proto.EvalMode): Either[Fallback, NativeFunction] =
    format(pattern)
      .filter(hasLeadingDigits)
      .map(native(TO_NUMBER, mode, _, 0))
      .toRight(fallback(expr))

  /** Mẫu viết hoa như Spark, chỉ khi là hằng hợp lệ. */
  private def format(expr: Expression): Option[String] = expr match {
    case Literal(value: UTF8String, _: StringType) if value.isValid =>
      val text = value.toString.toUpperCase(Locale.ROOT)
      val valid = text.forall(FormatChars.indexOf(_) >= 0) &&
        new ToNumberParser(text, true).checkInputDataTypes().isSuccess
      Some(text).filter(_ => valid)
    case _ => None
  }

  // Không có chữ số trước dấu thập phân thì Spark có thể tạo số vượt precision, để Spark chạy
  private def hasLeadingDigits(text: String): Boolean = {
    def isDigit(c: Char): Boolean = c == '0' || c == '9'
    val point = text.indexWhere(c => c == '.' || c == 'D')
    point < 0 || !text.drop(point).exists(isDigit) || text.take(point).exists(isDigit)
  }

  private def native(
      function: Function,
      mode: proto.EvalMode,
      pattern: String,
      count: Int): NativeFunction =
    NativeFunction(function, mode, escape = "", unit = "", seed = 0L, count = count,
      pattern = pattern)

  private def fallback(expr: Expression): Fallback =
    Fallback(FallbackReason.EXPRESSION, expr.prettyName)
}
