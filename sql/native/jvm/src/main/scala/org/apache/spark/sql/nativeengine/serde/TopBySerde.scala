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

import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.aggregate.MaxMinByK
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** `max_by(x, y, k)` và `min_by(x, y, k)`, vùng đệm gồm ba cột như Spark. */
private[serde] object TopBySerde {

  // Mỗi nhóm luôn xuất mảng k ô, k lớn hơn thì để Spark
  private val MaxK = 10000

  /** Giá trị k khi engine nhận lời gọi này. */
  def plan(function: MaxMinByK): Either[Fallback, Int] = {
    def reject(reason: FallbackReason.Value): Either[Fallback, Int] =
      Left(Fallback(reason, function.prettyName))

    for {
      _ <- TypeSerde.toProto(function.valueExpr.dataType)
      _ <- TypeSerde.toProto(function.orderingExpr.dataType)
      k <- if (function.k > MaxK) {
        reject(FallbackReason.EXPRESSION)
      } else if (!storable(function.valueExpr.dataType) ||
          !orderable(function.orderingExpr.dataType)) {
        reject(FallbackReason.DATA_TYPE)
      } else {
        Right(function.k)
      }
    } yield k
  }

  /** evaluateExpression của hàm trên ba cột vùng đệm. */
  def evaluate(
      function: MaxMinByK,
      state: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] = {
    val (errors, buffers) = function.aggBufferAttributes
      .map(ExpressionSerde.toProto(_, state, registry))
      .partitionMap(identity)
    for {
      _ <- plan(function)
      _ <- errors.headOption.toLeft(())
      resultType <- TypeSerde.toProto(function.dataType)
    } yield proto.Expression.newBuilder()
      .setId(registry.register(function))
      .setType(resultType)
      .setScalarFunction(proto.ScalarFunction.newBuilder()
        .setFunction(proto.ScalarFunction.Function.TOP_BY_RESULT)
        .setMode(proto.EvalMode.LEGACY)
        .setCount(if (function.reverse) 1 else 0)
        .addAllArgs(buffers.asJava))
      .build()
  }

  private def orderable(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => true
    case FloatType | DoubleType | DateType | TimestampType | TimestampNTZType => true
    case BinaryType | _: StringType | _: DecimalType => true
    case _: YearMonthIntervalType | _: DayTimeIntervalType | _: TimeType => true
    case _ => false
  }

  /** Kiểu mà engine ghi và đọc lại được từ vùng đệm. */
  private def storable(dataType: DataType): Boolean = dataType match {
    case ArrayType(element, _) => storable(element)
    case struct: StructType =>
      !CompositeTypes.isComposite(struct) && struct.nonEmpty &&
        struct.forall(field => storable(field.dataType))
    case other => orderable(other)
  }
}
