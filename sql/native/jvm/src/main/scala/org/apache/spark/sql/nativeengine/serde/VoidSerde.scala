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

import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, Literal}
import org.apache.spark.sql.nativeengine.{Fallback, proto}
import org.apache.spark.sql.types.{BooleanType, NullType}

/**
 * Hằng NULL hoặc cột kiểu void: giá trị luôn là NULL nên gửi thẳng kết quả hằng.
 * Biểu thức kiểu void khác có thể báo lỗi nên không nhận.
 */
private[serde] object VoidSerde {

  def isNullConstant(expr: Expression): Boolean = expr match {
    case Literal(null, NullType) => true
    case column: Attribute => column.dataType == NullType
    case _ => false
  }

  /** Ép void sang kiểu nào cũng ra null của kiểu đó. */
  def nullOf(
      expr: Expression,
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] =
    constant(expr, proto.Literal.newBuilder().build(), registry)

  /** IS NULL và IS NOT NULL của void. */
  def booleanOf(
      expr: Expression,
      value: Boolean,
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] = {
    assert(expr.dataType == BooleanType)
    constant(expr, proto.Literal.newBuilder().setBoolean(value).build(), registry)
  }

  private def constant(
      expr: Expression,
      literal: proto.Literal,
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] =
    TypeSerde.toProto(expr.dataType).map { dataType =>
      proto.Expression.newBuilder()
        .setId(registry.register(expr))
        .setType(dataType)
        .setLiteral(literal)
        .build()
    }
}
