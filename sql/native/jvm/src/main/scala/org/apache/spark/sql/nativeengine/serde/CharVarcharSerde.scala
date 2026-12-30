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

import org.apache.spark.sql.catalyst.expressions.{Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.util.CharVarcharCodegenUtils
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types.IntegerType

/** Kiểm tra và đệm CHAR, VARCHAR mà Spark chèn khi ghi và đọc bảng. */
private[serde] object CharVarcharSerde {

  import proto.ScalarFunction.Function

  // Độ dài lớn hơn thì một batch dễ vượt giới hạn kết quả, để Spark chạy
  private val MaxLength = 1 << 16

  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: StaticInvoke if e.staticObject == classOf[CharVarcharCodegenUtils] =>
      val function = e.functionName match {
        case "charTypeWriteSideCheck" => Some(Function.CHAR_TYPE_WRITE_SIDE_CHECK)
        case "varcharTypeWriteSideCheck" => Some(Function.VARCHAR_TYPE_WRITE_SIDE_CHECK)
        case "readSidePadding" => Some(Function.READ_SIDE_PADDING)
        case _ => None
      }
      function.map { selected =>
        e.arguments match {
          case Seq(_, Literal(length: Int, IntegerType)) if length >= 0 && length <= MaxLength =>
            Right(NativeFunction(selected, proto.EvalMode.LEGACY, "", "", 0L))
          case _ => Left(Fallback(FallbackReason.EXPRESSION, e.prettyName))
        }
      }
    case _ => None
  }
}
