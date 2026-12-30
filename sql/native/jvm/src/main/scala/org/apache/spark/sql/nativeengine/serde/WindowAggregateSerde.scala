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

import org.apache.spark.sql.catalyst.expressions.{Add, Attribute, AttributeReference}
import org.apache.spark.sql.catalyst.expressions.{EvalMode, Expression, GetStructField}
import org.apache.spark.sql.catalyst.expressions.WindowExpression
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Average, CentralMomentAgg, Covariance}
import org.apache.spark.sql.catalyst.expressions.aggregate.{DeclarativeAggregate, MaxBy, MinBy}
import org.apache.spark.sql.catalyst.expressions.aggregate.{PearsonCorrelation, Sum}
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types._

/**
 * Hàm gộp trong window chạy bằng `Fold`. Hàm số thực và AVG INTERVAL trả vùng đệm STRUCT để
 * Project phía trên tính evaluateExpression.
 */
private[serde] object WindowAggregateSerde {

  import proto.WindowCall.Function

  /** `offset` là bậc moment, `add` là phép cộng để ném lỗi tràn. */
  case class Planned(
      function: Function,
      args: Seq[Expression],
      offset: Long = 0L,
      add: Option[Expression] = None)

  def unapply(function: AggregateFunction): Option[Planned] = function match {
    case moment: CentralMomentAgg if moment.child.dataType == DoubleType =>
      // Số cột đệm là bậc moment cộng một
      Some(Planned(Function.CENTRAL_MOMENT, Seq(moment.child),
        moment.aggBufferAttributes.length - 1L))
    case cov: Covariance if doubles(cov.left, cov.right) =>
      Some(Planned(Function.COVARIANCE, Seq(cov.left, cov.right)))
    case corr: PearsonCorrelation if doubles(corr.left, corr.right) =>
      Some(Planned(Function.CORRELATION, Seq(corr.left, corr.right)))
    case by: MaxBy => Some(Planned(Function.MAX_BY, Seq(by.valueExpr, by.orderingExpr)))
    case by: MinBy => Some(Planned(Function.MIN_BY, Seq(by.valueExpr, by.orderingExpr)))
    case sum: Sum if IntervalSerde.isInterval(sum.child.dataType) &&
        sum.evalContext.evalMode != EvalMode.TRY =>
      interval(Function.INTERVAL_SUM, sum.child, sum.updateExpressions.head)
    case average: Average if IntervalSerde.isInterval(average.child.dataType) &&
        average.evalMode != EvalMode.TRY =>
      interval(Function.INTERVAL_AVG, average.child, average.updateExpressions.head)
    case _ => None
  }

  /** Kiểu cột engine trả ra và biểu thức tính kết quả từ cột đó. None khi cột là kết quả. */
  def buffered(window: WindowExpression): Option[(DataType, Attribute => Expression)] =
    window.windowFunction match {
      case aggregate: AggregateExpression =>
        aggregate.aggregateFunction match {
          case f @ (_: CentralMomentAgg | _: Covariance | _: PearsonCorrelation) =>
            fromBuffer(f.asInstanceOf[DeclarativeAggregate])
          case average: Average if IntervalSerde.isInterval(average.child.dataType) =>
            fromBuffer(average)
          case _ => None
        }
      case _ => None
    }

  private def fromBuffer(
      function: DeclarativeAggregate): Option[(DataType, Attribute => Expression)] = {
    val buffers = function.aggBufferAttributes
    val struct = StructType(buffers.zipWithIndex.map {
      case (buffer, i) => StructField(s"c$i", buffer.dataType)
    })
    val result = (column: Attribute) => function.evaluateExpression.transform {
      case a: AttributeReference if buffers.exists(_.exprId == a.exprId) =>
        GetStructField(column, buffers.indexWhere(_.exprId == a.exprId))
    }
    Some((struct, result))
  }

  private def interval(
      function: Function,
      child: Expression,
      update: Expression): Option[Planned] =
    update.collectFirst { case add: Add => add }
      .map(add => Planned(function, Seq(child), add = Some(add)))

  private def doubles(x: Expression, y: Expression): Boolean =
    x.dataType == DoubleType && y.dataType == DoubleType
}
