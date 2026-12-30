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

import org.apache.spark.sql.catalyst.expressions.{Expression, Literal, Mask}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types.StringType
import org.apache.spark.unsafe.types.UTF8String

/** mask với các ký tự thay là hằng. */
private[sql] object TextExtraSerde {

  import proto.ScalarFunction.Function

  // Loại ký tự theo Java của driver: chữ hoa, chữ thường, chữ số
  private lazy val CharTables: String = Seq(
    Character.UPPERCASE_LETTER,
    Character.LOWERCASE_LETTER,
    Character.DECIMAL_DIGIT_NUMBER).map(t => ranges(t.toInt)).mkString(";")

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: Mask =>
      val codes = Seq(e.upperChar, e.lowerChar, e.digitChar, e.otherChar).map(replacement)
      val selected = if (codes.forall(_.isDefined)) {
        Some(NativeFunction(Function.MASK, proto.EvalMode.LEGACY, escape = "",
          unit = codes.flatten.mkString(","), seed = 0L, args = Some(Seq(e.input)),
          pattern = CharTables))
      } else {
        None
      }
      Some(selected.toRight(Fallback(FallbackReason.EXPRESSION, expr.prettyName)))
    case _ => None
  }

  /** Mã ký tự thay, -1 là giữ nguyên, None khi không phải hằng dùng được. */
  private def replacement(expr: Expression): Option[Int] = expr match {
    case Literal(null, _) => Some(-1)
    case Literal(value: UTF8String, _: StringType) if value.isValid && value.numChars == 1 =>
      Some(value.toString.codePointAt(0))
    case _ => None
  }

  /** Các đoạn mã liền nhau thuộc loại `category`, viết dạng cơ số 16. */
  private def ranges(category: Int): String = {
    val result = new StringBuilder
    var start = -1
    var code = 0
    while (code <= Character.MAX_CODE_POINT + 1) {
      val inside = code <= Character.MAX_CODE_POINT && Character.getType(code) == category
      if (inside && start < 0) {
        start = code
      } else if (!inside && start >= 0) {
        if (result.nonEmpty) result.append(',')
        result.append(start.toHexString).append('-').append((code - 1).toHexString)
        start = -1
      }
      code += 1
    }
    result.toString
  }
}
