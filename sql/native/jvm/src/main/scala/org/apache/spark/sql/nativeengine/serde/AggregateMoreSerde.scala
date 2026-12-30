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

import org.apache.spark.sql.catalyst.expressions.{Attribute, BitmapAndAgg, BitmapConstructAgg}
import org.apache.spark.sql.catalyst.expressions.{BitmapExpressionUtils, BitmapOrAgg}
import org.apache.spark.sql.catalyst.expressions.{BitmapXorAgg, Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateFunction, ApproximatePercentile}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** percentile_approx và các hàm gộp bitmap, vùng đệm là một cột BINARY theo định dạng Spark. */
private[serde] object AggregateMoreSerde {

  /** `parameter` là accuracy của percentile_approx, hàm khác để 0. */
  case class Planned(
      function: proto.AggregateCall.Function,
      argument: Expression,
      parameter: Int = 0)

  def handles(function: AggregateFunction): Boolean = function match {
    case _: ApproximatePercentile | _: BitmapConstructAgg => true
    case _: BitmapOrAgg | _: BitmapAndAgg | _: BitmapXorAgg => true
    case _ => false
  }

  def plan(function: AggregateFunction): Either[Fallback, Planned] = {
    import proto.AggregateCall.Function._

    def reject(reason: FallbackReason.Value): Either[Fallback, Planned] =
      Left(Fallback(reason, function.prettyName))

    function match {
      case approx: ApproximatePercentile =>
        approx.accuracyExpression.eval() match {
          case accuracy: Number if supportsPercentile(approx.child.dataType) =>
            Right(Planned(APPROX_PERCENTILE, approx.child, accuracy.intValue()))
          case _ => reject(FallbackReason.DATA_TYPE)
        }
      // Vị trí ngoài bitmap phải báo lỗi, nên chỉ nhận bitmap_bit_position và Rust tự tính
      case bitmap: BitmapConstructAgg =>
        bitmap.child match {
          case invoke: StaticInvoke
              if invoke.staticObject == classOf[BitmapExpressionUtils] &&
                invoke.functionName == "bitmapBitPosition" && invoke.arguments.length == 1 =>
            Right(Planned(BITMAP_CONSTRUCT, invoke.arguments.head))
          case _ => reject(FallbackReason.EXPRESSION)
        }
      case bitmap: BitmapOrAgg => Right(Planned(BITMAP_OR, bitmap.child))
      case bitmap: BitmapAndAgg => Right(Planned(BITMAP_AND, bitmap.child))
      case bitmap: BitmapXorAgg => Right(Planned(BITMAP_XOR, bitmap.child))
      case _ => reject(FallbackReason.EXPRESSION)
    }
  }

  // DECIMAL tới 15 chữ số đi qua DOUBLE rồi quay lại đúng giá trị cũ
  private def supportsPercentile(dataType: DataType): Boolean = dataType match {
    case _: IntegralType | FloatType | DoubleType => true
    case decimal: DecimalType => decimal.precision <= 15 && decimal.scale >= 0
    case DateType | TimestampType | TimestampNTZType => true
    case _: YearMonthIntervalType | _: DayTimeIntervalType | _: TimeType => true
    case _ => false
  }

  /** evaluateExpression của hàm trên cột vùng đệm. */
  def evaluate(
      function: AggregateFunction,
      state: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] =
    plan(function).flatMap { _ =>
      val buffer = ExpressionSerde.toProto(function.aggBufferAttributes.head, state, registry)
      function match {
        case approx: ApproximatePercentile => percentile(approx, buffer, state, registry)
        case _ => buffer
      }
    }

  private def percentile(
      approx: ApproximatePercentile,
      buffer: Either[Fallback, proto.Expression],
      state: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] = {
    val percentages: Seq[Double] = approx.percentageExpression.eval() match {
      case value: Double => Seq(value)
      case values: ArrayData => values.toDoubleArray().toSeq
      case _ => Nil
    }
    val (errors, literals) = percentages
      .map(value => ExpressionSerde.toProto(Literal(value), state, registry))
      .partitionMap(identity)
    for {
      _ <- errors.headOption.toLeft(())
      resultType <- TypeSerde.toProto(approx.dataType)
      converted <- buffer
    } yield proto.Expression.newBuilder()
      .setId(registry.register(approx))
      .setType(resultType)
      .setScalarFunction(proto.ScalarFunction.newBuilder()
        .setFunction(proto.ScalarFunction.Function.PERCENTILE_APPROX_RESULT)
        .setMode(proto.EvalMode.LEGACY)
        .addArgs(converted)
        .addAllArgs(literals.asJava))
      .build()
  }
}
