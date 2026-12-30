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

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.expressions.{Attribute, BinaryExpression, Expression}
import org.apache.spark.sql.catalyst.expressions.{Literal, VectorAvg, VectorSum}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateFunction
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** Ném lỗi lệch số chiều của Spark, `left` và `right` là hai số chiều do Rust gửi. */
private[sql] case class VectorDimensionMismatch(name: String, left: Expression, right: Expression)
  extends BinaryExpression with CodegenFallback {

  override def dataType: DataType = IntegerType

  override protected def nullSafeEval(input1: Any, input2: Any): Any =
    throw QueryExecutionErrors.vectorDimensionMismatchError(
      name, input1.asInstanceOf[Int], input2.asInstanceOf[Int])

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): VectorDimensionMismatch =
    copy(left = newLeft, right = newRight)
}

/** `vector_sum` và `vector_avg`, vùng đệm gồm byte của vector và số dòng như Spark. */
private[serde] object VectorAggregateSerde {

  /** Hàm Rust, đối số, số byte mỗi phần tử và biểu thức báo lỗi. */
  case class Planned(
      kind: proto.AggregateCall.Function,
      argument: Expression,
      width: Int,
      error: Expression)

  def handles(function: AggregateFunction): Boolean = function match {
    case _: VectorSum | _: VectorAvg => true
    case _ => false
  }

  def plan(function: AggregateFunction): Either[Fallback, Planned] = {
    def planned(
        kind: proto.AggregateCall.Function,
        child: Expression): Either[Fallback, Planned] = {
      val error = VectorDimensionMismatch(function.prettyName, Literal(0), Literal(0))
      child.dataType match {
        case ArrayType(FloatType, _) => Right(Planned(kind, child, 4, error))
        case ArrayType(DoubleType, _) => Right(Planned(kind, child, 8, error))
        case _ => Left(Fallback(FallbackReason.DATA_TYPE, function.prettyName))
      }
    }

    function match {
      case sum: VectorSum => planned(proto.AggregateCall.Function.VECTOR_SUM, sum.child)
      case avg: VectorAvg => planned(proto.AggregateCall.Function.VECTOR_AVG, avg.child)
      case _ => Left(Fallback(FallbackReason.EXPRESSION, function.prettyName))
    }
  }

  /** Kết quả lấy từ cột byte, cột này null khi nhóm không có vector nào. */
  def evaluate(
      function: AggregateFunction,
      state: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] =
    for {
      _ <- plan(function)
      buffer <- ExpressionSerde.toProto(function.aggBufferAttributes.head, state, registry)
      resultType <- TypeSerde.toProto(function.dataType)
    } yield proto.Expression.newBuilder()
      .setId(registry.register(function))
      .setType(resultType)
      .setScalarFunction(proto.ScalarFunction.newBuilder()
        .setFunction(proto.ScalarFunction.Function.VECTOR_RESULT)
        .setMode(proto.EvalMode.LEGACY)
        .addAllArgs(Seq(buffer).asJava))
      .build()
}
