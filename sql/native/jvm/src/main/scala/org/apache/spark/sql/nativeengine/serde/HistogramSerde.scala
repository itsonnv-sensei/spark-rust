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

import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.aggregate.HistogramNumeric
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** histogram_numeric: vùng đệm là một cột BINARY theo NumericHistogramSerializer. */
private[serde] object HistogramSerde {

  /** Số bin, hoặc lý do để Spark chạy. */
  def bins(histogram: HistogramNumeric): Either[Fallback, Int] = {
    def reject = Left(Fallback(FallbackReason.DATA_TYPE, histogram.prettyName))
    histogram.nBins.eval() match {
      case count: Int if count >= 2 && supported(histogram) => Right(count)
      case _ => reject
    }
  }

  // x kiểu DECIMAL phải làm tròn theo MathContext nên để Spark
  private def supported(histogram: HistogramNumeric): Boolean =
    histogram.child.dataType match {
      case _: IntegralType | FloatType | DoubleType => true
      case DateType | TimestampType | TimestampNTZType => true
      case _: YearMonthIntervalType | _: DayTimeIntervalType | _: TimeType => true
      case _: DecimalType => elementType(histogram) == DoubleType
      case _ => false
    }

  private def elementType(histogram: HistogramNumeric): DataType =
    histogram.dataType match {
      case ArrayType(struct: StructType, _) => struct.head.dataType
      case other => other
    }

  /** eval của hàm trên cột vùng đệm. */
  def evaluate(
      histogram: HistogramNumeric,
      state: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] =
    for {
      _ <- bins(histogram)
      resultType <- TypeSerde.toProto(histogram.dataType)
      buffer <- ExpressionSerde.toProto(histogram.aggBufferAttributes.head, state, registry)
    } yield proto.Expression.newBuilder()
      .setId(registry.register(histogram))
      .setType(resultType)
      .setScalarFunction(proto.ScalarFunction.newBuilder()
        .setFunction(proto.ScalarFunction.Function.HISTOGRAM_NUMERIC_RESULT)
        .setMode(proto.EvalMode.LEGACY)
        .addArgs(buffer))
      .build()
}
