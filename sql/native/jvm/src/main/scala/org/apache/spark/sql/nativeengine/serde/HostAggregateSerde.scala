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

import org.apache.spark.sql.catalyst.expressions.{Attribute, BoundReference, Expression}
import org.apache.spark.sql.catalyst.expressions.{ExprUtils, LeafExpression, Unevaluable}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Complete, Final, PartialMerge}
import org.apache.spark.sql.catalyst.expressions.aggregate.TypedImperativeAggregate
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types.DataType

/**
 * Gửi sang executor hàm gộp mà JVM giữ vùng đệm. `function` đọc cột thứ i của `inputTypes`
 * bằng BoundReference(i).
 */
private[sql] case class HostAggregate(
    function: TypedImperativeAggregate[_],
    inputTypes: Seq[DataType])
  extends LeafExpression with Unevaluable {
  override def dataType: DataType = function.dataType
  override def nullable: Boolean = true
}

/** Hàm gộp chưa có bản Rust, gồm sketch, UDAF và hàm có sẵn với kiểu chưa hỗ trợ. */
private[serde] object HostAggregateSerde {

  /** Kiểu của cột mà engine trả cho hàm này là kiểu kết quả, không phải vùng đệm. */
  def returnsResult(call: proto.AggregateCall): Boolean = {
    val function = call.getFunction
    call.hasValueType && (function == proto.AggregateCall.Function.HOST ||
      function == proto.AggregateCall.Function.BLOOM_FILTER)
  }

  /** Spark cập nhật các hàm này sau hàm khai báo nên lỗi của cùng một dòng có thể khác. */
  def unsupportedReason(
      agg: BaseAggregateExec,
      calls: Seq[proto.AggregateCall]): Option[Fallback] = {
    val raising = agg.aggregateExpressions.filterNot(merges).map(_.aggregateFunction)
      .collect { case typed: TypedImperativeAggregate[_] => typed }
      .exists(!_.children.forall(ExprUtils.canEvaluateUnconditionally))
    val hosted = calls.exists(_.getFunction == proto.AggregateCall.Function.HOST)
    if (hosted && raising && agg.aggregateExpressions.length > 1) {
      Some(Fallback(FallbackReason.EXPRESSION, "đối số có thể lỗi của hàm gộp đi cùng hàm khác"))
    } else {
      None
    }
  }

  /** None khi hàm cũng không chạy được theo cách này. */
  def call(
      aggregate: AggregateExpression,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Option[Either[Fallback, proto.AggregateCall]] =
    hosted(aggregate.aggregateFunction, registry).flatMap { function =>
      if (merges(aggregate)) {
        // Đối số của hàm không được tính ở bước gộp nên không cần gắn cột
        val host = HostAggregate(function, Nil)
        Some(build(host, function.inputAggBufferAttributes, aggregate, input, registry))
      } else {
        bind(function, input, registry).map { case (host, columns) =>
          build(host, columns, aggregate, input, registry)
        }
      }
    }

  private def merges(aggregate: AggregateExpression): Boolean =
    aggregate.mode == PartialMerge || aggregate.mode == Final

  private def hosted(
      function: AggregateFunction,
      registry: ExpressionRegistry): Option[TypedImperativeAggregate[_]] = function match {
    case typed: TypedImperativeAggregate[_] if registry.hosts => Some(typed)
    case _ => None
  }

  /** Hàm đã gắn vào các cột mà nó đọc, cùng các cột đó. */
  private def bind(
      function: TypedImperativeAggregate[_],
      input: Seq[Attribute],
      registry: ExpressionRegistry): Option[(HostAggregate, Seq[Attribute])] = {
    val columns = mutable.ArrayBuffer.empty[Int]
    val ready = function.children.forall(HostSerde.evaluable) &&
      function.references.forall(a => input.exists(_.exprId == a.exprId))
    if (ready) {
      val bound = registry.withoutSubqueries(function).transform {
        case a: Attribute =>
          val index = input.indexWhere(_.exprId == a.exprId)
          if (!columns.contains(index)) {
            columns += index
          }
          BoundReference(columns.indexOf(index), a.dataType, a.nullable)
      }
      val arguments = columns.map(input(_)).toSeq
      bound match {
        case typed: TypedImperativeAggregate[_] =>
          Some((HostAggregate(typed, arguments.map(_.dataType)), arguments))
        case _ => None
      }
    } else {
      None
    }
  }

  private def build(
      host: HostAggregate,
      columns: Seq[Attribute],
      aggregate: AggregateExpression,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.AggregateCall] = {
    val merge = merges(aggregate)
    val call = proto.AggregateCall.newBuilder()
      .setFunction(proto.AggregateCall.Function.HOST)
      .setMerge(merge)
      .setExpressionId(registry.register(host))
    def convert(expr: Expression) = ExpressionSerde.toProto(expr, input, registry)
    // Bước cuối để JVM tính kết quả thẳng từ đối tượng, không qua dạng BINARY
    val typed: Either[Fallback, proto.AggregateCall.Builder] =
      if (aggregate.mode == Final || aggregate.mode == Complete) {
        TypeSerde.toProto(host.dataType).map(t => call.setValueType(t))
      } else {
        Right(call)
      }
    val filtered = aggregate.filter.filterNot(_ => merge) match {
      case Some(condition) =>
        typed.flatMap(builder => convert(condition).map(c => builder.setFilter(c)))
      case None => typed
    }
    columns.foldLeft(filtered) { (done, column) =>
      done.flatMap(builder => convert(column).map(c => builder.addArgs(c)))
    }.map(_.build())
  }
}
