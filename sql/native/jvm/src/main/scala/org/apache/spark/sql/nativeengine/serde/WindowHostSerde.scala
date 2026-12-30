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

import org.apache.spark.sql.catalyst.expressions.{Attribute, BoundReference, EvalMode}
import org.apache.spark.sql.catalyst.expressions.{Expression, LeafExpression, RowFrame}
import org.apache.spark.sql.catalyst.expressions.{SpecifiedWindowFrame, Unevaluable}
import org.apache.spark.sql.catalyst.expressions.{UnboundedFollowing, UnboundedPreceding}
import org.apache.spark.sql.catalyst.expressions.WindowExpression
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction}
import org.apache.spark.sql.catalyst.expressions.aggregate.{BitAndAgg, BitOrAgg, BitXorAgg}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Collect, Count, DeclarativeAggregate}
import org.apache.spark.sql.catalyst.expressions.aggregate.{First, ImperativeAggregate, Last}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Max, Min, Sum}
import org.apache.spark.sql.catalyst.expressions.aggregate.TypedImperativeAggregate
import org.apache.spark.sql.execution.window.NativeWindowProcessor
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types.{DataType, IntegralType, NullType}

/**
 * Hàm gộp window mà JVM tính. `function` và `filter` đọc cột thứ i bằng BoundReference(i),
 * `growing` là khung bắt đầu từ đầu nhóm.
 */
private[sql] case class HostWindow(
    function: AggregateFunction,
    filter: Option[Expression],
    inputTypes: Seq[DataType],
    growing: Boolean)
  extends LeafExpression with Unevaluable {
  override def dataType: DataType = function.dataType
  override def nullable: Boolean = true
}

/** Hàm gộp trong window chưa có bản Rust, gồm UDAF, sketch, percentile và mode. */
private[serde] object WindowHostSerde {

  /** Kết quả giống từng bit dù Spark cộng theo cây phân đoạn hay lần lượt. */
  def orderFree(function: Expression): Boolean = function match {
    case aggregate: AggregateExpression =>
      aggregate.aggregateFunction match {
        case _: Count | _: Min | _: Max | _: BitAndAgg | _: BitOrAgg | _: BitXorAgg => true
        case sum: Sum =>
          sum.child.dataType.isInstanceOf[IntegralType] &&
            sum.evalContext.evalMode == EvalMode.LEGACY
        case _ => false
      }
    case _ => false
  }

  /** None khi hàm cũng không chạy được theo cách này. */
  def call(
      window: WindowExpression,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Option[proto.WindowCall] =
    (window.windowFunction, window.windowSpec.frameSpecification) match {
      case (aggregate: AggregateExpression, frame: SpecifiedWindowFrame)
          if registry.hosts && !aggregate.isDistinct && supported(aggregate, frame) =>
        build(aggregate, frame, window, input, registry)
      case _ => None
    }

  private def supported(
      aggregate: AggregateExpression,
      frame: SpecifiedWindowFrame): Boolean = {
    val function = aggregate.aggregateFunction
    val runnable = function match {
      case _: DeclarativeAggregate | _: ImperativeAggregate => true
      case _ => false
    }
    // Các hàm này chỉ phụ thuộc thứ tự dòng, mà thứ tự trong nhóm đã được giữ
    val repeatable = function match {
      case _: Collect[_] | _: First | _: Last => true
      case other => other.deterministic
    }
    runnable && repeatable &&
      (function.children ++ aggregate.filter).forall(HostSerde.evaluable) &&
      !reordered(function, frame)
  }

  /** Spark tính khung này theo cách có thể khác việc gộp lại lần lượt. */
  private def reordered(function: AggregateFunction, frame: SpecifiedWindowFrame): Boolean = {
    val conf = SQLConf.get
    val minMax = function match {
      case _: Min | _: Max => true
      case _ => false
    }
    frame.lower != UnboundedPreceding && (
      (conf.windowSegmentTreeEnabled && NativeWindowProcessor.segmentTreeEligible(function)) ||
        (minMax && frame.upper != UnboundedFollowing &&
          conf.getConf(SQLConf.WINDOW_MONOTONIC_DEQUE_ENABLED)))
  }

  private def build(
      aggregate: AggregateExpression,
      frame: SpecifiedWindowFrame,
      window: WindowExpression,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Option[proto.WindowCall] = {
    val columns = mutable.ArrayBuffer.empty[Int]
    var known = true
    def bind(expression: Expression): Expression =
      registry.withoutSubqueries(expression).transform {
        case a: Attribute =>
          val index = input.indexWhere(_.exprId == a.exprId)
          known &&= index >= 0
          if (!columns.contains(index)) {
            columns += index
          }
          BoundReference(columns.indexOf(index), a.dataType, a.nullable)
      }
    val function = bind(aggregate.aggregateFunction)
    val filter = aggregate.filter.map(bind)
    function match {
      case bound: AggregateFunction if known =>
        val types = columns.map(input(_).dataType).toSeq
        val typed = !(bound.dataType +: types).exists(_.existsRecursively(_ == NullType)) &&
          TypeSerde.toProto(bound.dataType).isRight
        val args = columns.toSeq.map(i => ExpressionSerde.toProto(input(i), input, registry))
        val rows = frame.frameType == RowFrame
        val order = window.windowSpec.orderSpec
        val bounds = for {
          start <- WindowSerde.bound(frame.lower, rows, order, registry)
          end <- WindowSerde.bound(frame.upper, rows, order, registry)
        } yield proto.Frame.newBuilder()
          .setUnit(if (rows) proto.Frame.Unit.ROWS else proto.Frame.Unit.RANGE)
          .setLower(start)
          .setUpper(end)
          .build()
        bounds.filter(_ => typed && args.forall(_.isRight)).map { edges =>
          val whole = filter.isEmpty && frame.lower == UnboundedPreceding &&
            frame.upper == UnboundedFollowing
          val (function, host) = bound match {
            case typed: TypedImperativeAggregate[_] if whole =>
              (proto.WindowCall.Function.HOST_GROUP, HostAggregate(typed, types))
            case _ =>
              (proto.WindowCall.Function.HOST,
                HostWindow(bound, filter, types, frame.lower == UnboundedPreceding))
          }
          val builder = proto.WindowCall.newBuilder()
            .setFunction(function)
            .setFrame(edges)
            .setMode(proto.EvalMode.LEGACY)
            .setExpressionId(registry.register(host))
          args.foreach(_.foreach(builder.addArgs(_)))
          builder.build()
        }
      case _ => None
    }
  }
}
