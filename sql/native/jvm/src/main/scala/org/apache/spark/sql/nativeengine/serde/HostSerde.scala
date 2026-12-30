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

import scala.collection.mutable

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, BoundReference, Expression, Generator}
import org.apache.spark.sql.catalyst.expressions.{LeafExpression, PlanExpression, UnaryExpression}
import org.apache.spark.sql.catalyst.expressions.Unevaluable
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.util.GenericArrayData
import org.apache.spark.sql.execution.{ScalarSubquery => ExecScalarSubquery}
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types.DataType

/**
 * Biểu thức mà JVM tính theo lệnh của engine. `body` đọc cột thứ i của các đối số bằng
 * BoundReference(i), kiểu của chúng nằm trong `inputTypes`.
 */
private[sql] case class HostExpression(body: Expression, inputTypes: Seq[DataType])
  extends LeafExpression with CodegenFallback {
  override def dataType: DataType = body.dataType
  override def nullable: Boolean = true
  override def eval(input: InternalRow): Any = body.eval(input)
}

/** Mọi dòng mà một generator sinh ra từ một dòng vào, gom thành ARRAY của STRUCT. */
private[sql] case class GeneratedRows(child: Expression)
  extends UnaryExpression with CodegenFallback {
  override def dataType: DataType = child.dataType
  override def nullable: Boolean = false
  override def prettyName: String = child.prettyName
  override def eval(input: InternalRow): Any = {
    // Iterator có thể dùng lại một đối tượng cho mọi dòng
    val rows = child.asInstanceOf[Generator].eval(input).iterator.map(_.copy())
    new GenericArrayData(rows.toArray[Any])
  }
  override protected def withNewChildInternal(newChild: Expression): GeneratedRows =
    copy(child = newChild)
}

/** Gửi cả nhánh chưa có bản Rust về cho JVM tính, đối số là các cột mà nhánh đó đọc. */
private[serde] object HostSerde {

  /** None khi cũng không tính được theo cách này. */
  def toProto(
      expr: Expression,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Option[proto.Expression] =
    if (accepts(expr)) {
      val columns = mutable.ArrayBuffer.empty[Int]
      var known = true
      val body = registry.withoutSubqueries(expr).transform {
        case a: Attribute =>
          val index = input.indexWhere(_.exprId == a.exprId)
          known &&= index >= 0
          if (!columns.contains(index)) {
            columns += index
          }
          BoundReference(columns.indexOf(index), a.dataType, nullable = true)
      }
      if (known) build(expr, body, columns.map(input(_)).toSeq, input, registry) else None
    } else {
      None
    }

  private def build(
      expr: Expression,
      body: Expression,
      arguments: Seq[Attribute],
      input: Seq[Attribute],
      registry: ExpressionRegistry): Option[proto.Expression] = {
    val call = proto.HostCall.newBuilder()
    val converted = arguments.map(ExpressionSerde.toProto(_, input, registry))
    converted.foreach(_.foreach(call.addArgs(_)))
    TypeSerde.toProto(expr.dataType).toOption
      .filter(_ => converted.forall(_.isRight))
      .map { dataType =>
        proto.Expression.newBuilder()
          .setId(registry.register(HostExpression(body, arguments.map(_.dataType))))
          .setType(dataType)
          .setHostCall(call)
          .build()
      }
  }

  private def accepts(expr: Expression): Boolean = expr.children.nonEmpty && evaluable(expr)

  /** Biểu thức tất định và tự tính được từ một dòng. */
  def evaluable(expr: Expression): Boolean =
    expr.deterministic && !expr.exists {
      // Hai loại này được thay trước khi gửi đi
      case _: Attribute | _: ExecScalarSubquery => false
      case _: PlanExpression[_] | _: Unevaluable => true
      case _ => false
    }
}
