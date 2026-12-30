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

/** Hàm toán theo fdlibm. sin, cos, tan, cbrt phụ thuộc CPU nên để Spark chạy. */
private[sql] object MathSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  // Spark gọi java.lang.Math cho các hàm này, JIT có thể thay bằng lệnh riêng của CPU
  private lazy val PortableAsin = isPortable("asin", 1)
  private lazy val PortableAcos = isPortable("acos", 1)
  private lazy val PortableAtan = isPortable("atan", 1)
  private lazy val PortableSinh = isPortable("sinh", 1)
  private lazy val PortableCosh = isPortable("cosh", 1)
  private lazy val PortableHypot = isPortable("hypot", 2)

  // atan2 có annotation nhưng HotSpot không thay, chỉ tin tới Java 25
  private lazy val PortableAtan2 = Runtime.version().feature() < 26

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case _: Exp => accept(EXP, expr)
    case _: Expm1 => accept(EXPM1, expr)
    case _: Log1p => accept(LOG1P, expr)
    case _: Pow => accept(POW, expr)
    case _: Logarithm => accept(LOGARITHM, expr)
    case _: Asinh => accept(ASINH, expr)
    case _: Acosh => accept(ACOSH, expr)
    case _: Atanh => accept(ATANH, expr)
    case _: Asin => accept(ASIN, expr, PortableAsin)
    case _: Acos => accept(ACOS, expr, PortableAcos)
    case _: Atan => accept(ATAN, expr, PortableAtan)
    case _: Atan2 => accept(ATAN2, expr, PortableAtan2)
    case _: Sinh => accept(SINH, expr, PortableSinh)
    case _: Cosh => accept(COSH, expr, PortableCosh)
    case _: Hypot => accept(HYPOT, expr, PortableHypot)
    case _ => None
  }

  /** Đúng khi phương thức của Math không được đánh dấu là intrinsic. Lỗi thì coi là có. */
  private def isPortable(name: String, arity: Int): Boolean = Try {
    val types = Seq.fill(arity)(java.lang.Double.TYPE)
    !classOf[java.lang.Math].getMethod(name, types: _*).getAnnotations
      .exists(_.annotationType.getName.endsWith("IntrinsicCandidate"))
  }.getOrElse(false)

  private def accept(
      function: Function,
      expr: Expression,
      supported: Boolean = true): FunctionSerde.Selected =
    Some(Either.cond(
      supported,
      NativeFunction(function, proto.EvalMode.LEGACY, escape = "", unit = "", seed = 0L),
      Fallback(FallbackReason.EXPRESSION, expr.prettyName)))
}
