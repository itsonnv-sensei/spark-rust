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

import org.apache.spark.sql.catalyst.expressions.{EvalMode, Expression, If, Literal}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Average, BitAndAgg, BitOrAgg}
import org.apache.spark.sql.catalyst.expressions.aggregate.{BitXorAgg, CollectList, CollectSet}
import org.apache.spark.sql.catalyst.expressions.aggregate.Sum
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types._

/** collect_list, collect_set, try_sum, try_avg INTERVAL, phép bit và FILTER trong window. */
private[serde] object WindowExtraSerde {

  import proto.WindowCall.Function

  /** `offset` bằng 1 khi TRY_SUM cộng INTERVAL. */
  case class Planned(
      function: Function,
      args: Seq[Expression],
      offset: Long = 0L,
      ignoreNulls: Boolean = false)

  def unapply(function: AggregateFunction): Option[Planned] = function match {
    case list: CollectList if list.orderExpressions.isEmpty && atomic(list.child.dataType) =>
      Some(Planned(Function.COLLECT_LIST, Seq(list.child), ignoreNulls = list.ignoreNulls))
    case set: CollectSet if CollectSerde.ordersSet(set.child.dataType) =>
      Some(Planned(Function.COLLECT_SET, Seq(set.child), ignoreNulls = set.ignoreNulls))
    case sum: Sum if sum.evalContext.evalMode == EvalMode.TRY =>
      sum.child.dataType match {
        case _: IntegralType => Some(Planned(Function.TRY_SUM, Seq(sum.child)))
        case data if IntervalSerde.isInterval(data) =>
          Some(Planned(Function.TRY_SUM, Seq(sum.child), offset = 1L))
        case _ => None
      }
    case average: Average if average.evalMode == EvalMode.TRY &&
        IntervalSerde.isInterval(average.child.dataType) =>
      Some(Planned(Function.TRY_AVG_INTERVAL, Seq(average.child)))
    case and: BitAndAgg => Some(Planned(Function.BIT_AND, Seq(and.child)))
    case or: BitOrAgg => Some(Planned(Function.BIT_OR, Seq(or.child)))
    case xor: BitXorAgg => Some(Planned(Function.BIT_XOR, Seq(xor.child)))
    case _ => None
  }

  /** Hàm kiểu imperative nên Spark không bao giờ dùng cây phân đoạn. */
  def imperative(function: Expression): Boolean = function match {
    case aggregate: AggregateExpression =>
      aggregate.aggregateFunction match {
        case _: CollectList | _: CollectSet => true
        case _ => false
      }
    case _ => false
  }

  def filterOf(function: Expression): Option[Expression] = function match {
    case aggregate: AggregateExpression => aggregate.filter
    case _ => None
  }

  /** FILTER thành null ở đối số. None khi hàm giữ cả giá trị null. */
  def filtered(
      kind: Function,
      args: Seq[Expression],
      ignoreNulls: Boolean,
      filter: Expression): Option[Seq[Expression]] = {
    def wrap(arg: Expression): Expression = If(filter, arg, Literal(null, arg.dataType))
    kind match {
      case Function.COUNT =>
        Some(args :+ If(filter, Literal.TrueLiteral, Literal(null, BooleanType)))
      case Function.MAX_BY | Function.MIN_BY => Some(Seq(args.head, wrap(args(1))))
      case Function.COVARIANCE | Function.CORRELATION => Some(wrap(args.head) +: args.tail)
      case Function.FIRST_VALUE | Function.LAST_VALUE | Function.NTH_VALUE |
          Function.COLLECT_LIST | Function.COLLECT_SET if !ignoreNulls => None
      case _ => Some(args.map(wrap))
    }
  }

  private def atomic(dataType: DataType): Boolean = TypeSerde.atomic(dataType).isRight
}
