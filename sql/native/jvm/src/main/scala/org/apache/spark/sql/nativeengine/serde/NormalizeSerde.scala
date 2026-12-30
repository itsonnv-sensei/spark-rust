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

import org.apache.spark.sql.catalyst.expressions.{Expression, ExpressionImplUtils}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types.StringType

/** normalize, tới đây dưới dạng StaticInvoke của ExpressionImplUtils. */
private[sql] object NormalizeSerde {

  import proto.ScalarFunction.Function.NORMALIZE

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: StaticInvoke if isNormalize(e) =>
      // Chuỗi có collation khác mặc định để Spark tính
      val supported = e.dataType == StringType && e.arguments.forall(_.dataType == StringType)
      Some(Either.cond(
        supported,
        NativeFunction(NORMALIZE, proto.EvalMode.LEGACY, escape = "", unit = "", seed = 0L),
        Fallback(FallbackReason.EXPRESSION, "normalize")))
    case _ => None
  }

  private def isNormalize(e: StaticInvoke): Boolean = {
    val owner: Class[_] = e.staticObject
    owner == classOf[ExpressionImplUtils] && e.functionName == "normalize"
  }
}
