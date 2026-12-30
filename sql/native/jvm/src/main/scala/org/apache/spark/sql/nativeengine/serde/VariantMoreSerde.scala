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

import org.apache.spark.sql.catalyst.expressions.{BoundReference, Cast, Expression, RaiseError}
import org.apache.spark.sql.catalyst.expressions.variant.{CanonicalizeVariant, ToVariantObject}
import org.apache.spark.sql.catalyst.expressions.variant.VariantExplode
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types.{ArrayType, VariantType}

/**
 * canonicalize_variant, variant_explode, CAST ARRAY sang VARIANT và raise_error.
 * Phải đứng trước VariantSerde và VariantGetSerde trong chuỗi chọn hàm.
 */
private[sql] object VariantMoreSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case _: RaiseError => Some(Right(native(RAISE_ERROR)))
    case _: CanonicalizeVariant => Some(Right(native(VARIANT_CANONICALIZE)))
    // GenerateSerde gom các dòng của generator thành một ARRAY
    case GeneratedRows(e: VariantExplode) =>
      val recursive = e.recursive.eval() == true
      Some(Right(native(VARIANT_EXPLODE).copy(
        args = Some(Seq(e.child)), index = if (recursive) 1 else 0)))
    // Spark đổi ARRAY sang VARIANT giống to_variant_object
    case c: Cast if c.dataType == VariantType && c.child.dataType.isInstanceOf[ArrayType] =>
      VariantSerde.toFunction(ToVariantObject(c.child))
    case _ => None
  }

  /** Biểu thức mà JVM tính lại khi Rust nhờ, các con phải trùng với đối số đã gửi. */
  def replayed(expr: Expression): Expression = expr match {
    case GeneratedRows(e: VariantExplode) =>
      val types = Seq(e.child.dataType)
      HostExpression(GeneratedRows(e.copy(child = BoundReference(0, types.head, true))), types)
    case _ => expr
  }

  private def native(function: Function): NativeFunction =
    NativeFunction(function, proto.EvalMode.LEGACY, escape = "", unit = "", seed = 0L,
      nested = true)
}
