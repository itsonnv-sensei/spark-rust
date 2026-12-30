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

import org.apache.spark.sql.catalyst.expressions.{Attribute, CreateArray, EqualNullSafe}
import org.apache.spark.sql.catalyst.expressions.{Expression, ExprUtils, If, Literal}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Final}
import org.apache.spark.sql.catalyst.expressions.aggregate.{PartialMerge, PivotFirst}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/**
 * PivotFirst: mỗi ô của vùng đệm là một MAX trên giá trị khi cột pivot khớp.
 * Đầu vào đã gộp nên mỗi ô có tối đa một giá trị khác null.
 */
private[serde] object PivotSerde {

  // Mỗi giá trị pivot là một lời gọi riêng nên giới hạn để không chậm
  private val MaxSlots = 1000

  /** Mỗi ô một lời gọi, theo đúng thứ tự cột vùng đệm của Spark. */
  def calls(
      aggregate: AggregateExpression,
      pivot: PivotFirst,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, Seq[proto.AggregateCall]] = {
    val merge = aggregate.mode == PartialMerge || aggregate.mode == Final
    val slots = pivot.pivotColumnValues.distinct
    val supported = supportsPivot(pivot.pivotColumn.dataType) && !slots.exists(isNaN) &&
      slots.length == pivot.aggBufferAttributes.length && slots.length <= MaxSlots &&
      aggregate.filter.isEmpty &&
      ExprUtils.canEvaluateUnconditionally(pivot.pivotColumn) &&
      ExprUtils.canEvaluateUnconditionally(pivot.valueColumn)
    if (!supported) {
      Left(Fallback(FallbackReason.EXPRESSION, pivot.prettyName))
    } else {
      val arguments: Seq[Expression] = if (merge) {
        pivot.inputAggBufferAttributes
      } else {
        slots.map { value =>
          val matches =
            EqualNullSafe(pivot.pivotColumn, Literal(value, pivot.pivotColumn.dataType))
          If(matches, pivot.valueColumn, Literal(null, pivot.valueDataType))
        }
      }
      val (errors, converted) = arguments
        .map(ExpressionSerde.toProto(_, input, registry))
        .partitionMap(identity)
      errors.headOption.toLeft(converted.map { argument =>
        proto.AggregateCall.newBuilder()
          .setFunction(proto.AggregateCall.Function.MAX)
          .setMode(proto.EvalMode.LEGACY)
          .setMerge(merge)
          .addArgs(argument)
          .build()
      })
    }
  }

  // Kết quả là ARRAY theo thứ tự giá trị pivot, giá trị trùng nhau dùng chung một ô
  def evaluate(
      pivot: PivotFirst,
      state: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] = {
    val slots = pivot.pivotColumnValues.distinct
    if (slots.length != pivot.aggBufferAttributes.length) {
      Left(Fallback(FallbackReason.EXPRESSION, pivot.prettyName))
    } else {
      val values = pivot.pivotColumnValues.map(v => pivot.aggBufferAttributes(slots.indexOf(v)))
      ExpressionSerde.toProto(CreateArray(values), state, registry)
    }
  }

  // Kiểu mà phép so bằng của Rust khớp đúng cách Spark tra ô pivot
  private def supportsPivot(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => true
    case FloatType | DoubleType | BinaryType => true
    case DateType | TimestampType | TimestampNTZType => true
    case _: YearMonthIntervalType | _: DayTimeIntervalType | _: TimeType => true
    case _: DecimalType | _: StringType => true
    case ArrayType(element, _) => supportsPivot(element)
    case StructType(fields) => fields.nonEmpty && fields.forall(f => supportsPivot(f.dataType))
    case _ => false
  }

  // Spark tra giá trị pivot số thực bằng phép bằng nên NaN không khớp dòng nào
  private def isNaN(value: Any): Boolean = value match {
    case d: Double => d.isNaN
    case f: Float => f.isNaN
    case _ => false
  }
}
