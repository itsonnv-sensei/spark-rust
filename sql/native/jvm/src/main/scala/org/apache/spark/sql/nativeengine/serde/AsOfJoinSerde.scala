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

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.optimizer.NormalizeFloatingNumbers
import org.apache.spark.sql.catalyst.plans.{AsOfJoinDirection, Backward, Forward, LeftOuter}
import org.apache.spark.sql.catalyst.plans.Nearest
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.execution.joins.SortMergeAsOfJoinExec
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, NativeSpillFiles, proto}
import org.apache.spark.sql.types._

/** Đổi SortMergeAsOfJoinExec sang protobuf. */
private[sql] object AsOfJoinSerde {

  /** Cách engine chạy: con trỏ trên khoá ASOF, hoặc giữ nhóm và xét `asOfCondition`. */
  private case class Layout(
      comparison: proto.AsofComparison,
      leftAsOf: Option[Expression],
      rightAsOf: Option[Expression],
      asOfCondition: Option[Expression],
      condition: Option[Expression])

  def toProto(
      join: SortMergeAsOfJoinExec,
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.AsofJoin] = {
    val left = join.left.output
    val right = join.right.output
    val (leftErrors, leftKeys) =
      join.leftKeys.partitionMap(ExpressionSerde.toKeyProto(_, left, registry))
    val (rightErrors, rightKeys) =
      join.rightKeys.partitionMap(ExpressionSerde.toKeyProto(_, right, registry))
    layout(join) match {
      case scala.util.Left(reason) =>
        scala.util.Left((leftErrors ++ rightErrors :+ reason).distinct)
      case scala.util.Right(plan) =>
        def convert(e: Option[Expression], input: Seq[Attribute]) =
          e.map(ExpressionSerde.toProto(_, input, registry))
        val leftAsOf = convert(plan.leftAsOf, left)
        val rightAsOf = convert(plan.rightAsOf, right)
        val asOf = convert(plan.asOfCondition, left ++ right)
        val condition = convert(plan.condition, left ++ right)
        val errors = leftErrors ++ rightErrors ++
          Seq(leftAsOf, rightAsOf, asOf, condition).flatten.flatMap(_.left.toOption) ++
          keyReasons(join) ++ spillReasons(plan)
        if (errors.nonEmpty) {
          scala.util.Left(errors.distinct)
        } else {
          val builder = proto.AsofJoin.newBuilder()
            .setLeftOuter(join.joinType == LeftOuter)
            .addAllLeftKeys(leftKeys.asJava)
            .addAllRightKeys(rightKeys.asJava)
            .setDirection(direction(join.direction))
            .setComparison(plan.comparison)
          leftAsOf.flatMap(_.toOption).foreach(builder.setLeftAsOf)
          rightAsOf.flatMap(_.toOption).foreach(builder.setRightAsOf)
          asOf.flatMap(_.toOption).foreach(builder.setAsOfCondition)
          condition.flatMap(_.toOption).foreach(builder.setCondition)
          scala.util.Right(builder.build())
        }
    }
  }

  private def direction(value: AsOfJoinDirection): proto.AsofDirection = value match {
    case Backward => proto.AsofDirection.ASOF_DIRECTION_BACKWARD
    case Forward => proto.AsofDirection.ASOF_DIRECTION_FORWARD
    case Nearest => proto.AsofDirection.ASOF_DIRECTION_NEAREST
  }

  private def layout(join: SortMergeAsOfJoinExec): Either[Fallback, Layout] = {
    val none = proto.AsofComparison.ASOF_COMPARISON_UNSPECIFIED
    val scan = Layout(none, None, None, Some(join.asOfCondition), join.condition)
    join.direction match {
      case Nearest =>
        (join.leftSortExprs, join.rightSortExprs) match {
          case (Seq(l), Seq(r)) if l.dataType == r.dataType && nearestType(l.dataType) &&
              safe(l) && safe(r) =>
            val free = join.asOfCondition == Literal.TrueLiteral && join.condition.isEmpty
            val keyed = scan.copy(leftAsOf = Some(l), rightAsOf = Some(r))
            scala.util.Right(if (free) keyed.copy(asOfCondition = None) else keyed)
          case _ =>
            scala.util.Left(Fallback(FallbackReason.EXPRESSION, "khoá ASOF gần nhất"))
        }
      case _ => scala.util.Right(cursor(join).getOrElse(scan))
    }
  }

  /** Cùng quy tắc với `SortMergeAsOfJoinScanner.supportsCursorScan`. */
  private def cursor(join: SortMergeAsOfJoinExec): Option[Layout] =
    (join.leftSortExprs, join.rightSortExprs) match {
      case (Seq(l), Seq(r)) if l.dataType == r.dataType && cursorType(l.dataType) &&
          safe(l) && safe(r) =>
        def ordered(e: Expression) = operands(join.direction, e)
        val (comparison, bound) = (join.asOfCondition, join.condition) match {
          case (And(first, second), None)
              if ordered(first).isDefined && ordered(second).isDefined =>
            (first, Some(second))
          case _ => (join.asOfCondition, join.condition)
        }
        val compares = ordered(comparison).exists { case (a, b) =>
          a.semanticEquals(l) && b.semanticEquals(r)
        }
        Option.when(compares && bound.forall(isToleranceBound(join.direction, _, l, r))) {
          Layout(comparisonOf(comparison), Some(l), Some(r), None, bound)
        }
      case _ => None
    }

  private def operands(
      direction: AsOfJoinDirection,
      comparison: Expression): Option[(Expression, Expression)] =
    (direction, comparison) match {
      case (Backward, GreaterThanOrEqual(a, b)) => Some((a, b))
      case (Backward, GreaterThan(a, b)) => Some((a, b))
      case (Forward, LessThanOrEqual(a, b)) => Some((a, b))
      case (Forward, LessThan(a, b)) => Some((a, b))
      case _ => None
    }

  private def comparisonOf(comparison: Expression): proto.AsofComparison = comparison match {
    case _: GreaterThanOrEqual => proto.AsofComparison.ASOF_COMPARISON_GE
    case _: GreaterThan => proto.AsofComparison.ASOF_COMPARISON_GT
    case _: LessThanOrEqual => proto.AsofComparison.ASOF_COMPARISON_LE
    case _: LessThan => proto.AsofComparison.ASOF_COMPARISON_LT
    case _ => proto.AsofComparison.ASOF_COMPARISON_UNSPECIFIED
  }

  /** Cận dung sai: khoá phải đứng trước, giới hạn là khoá trái cộng hoặc trừ một hằng. */
  private def isToleranceBound(
      direction: AsOfJoinDirection,
      bound: Expression,
      leftKey: Expression,
      rightKey: Expression): Boolean =
    operands(direction, bound).exists { case (operand, limit) =>
      rightKey.isInstanceOf[Attribute] && operand.semanticEquals(rightKey) &&
        (limit.semanticEquals(leftKey) || (limit match {
          case add @ (_: Add | _: Subtract | _: DateAdd | _: DateSub | _: DateAddYMInterval |
              _: TimestampAddInterval | _: TimestampAddYMInterval) =>
            val binary = add.asInstanceOf[BinaryExpression]
            binary.left.semanticEquals(leftKey) && binary.right.foldable
          case _ => false
        }))
    }

  private def safe(e: Expression): Boolean = ExprUtils.canEvaluateUnconditionally(e)

  private def cursorType(dataType: DataType): Boolean = dataType match {
    case BooleanType | BinaryType | DateType | TimestampType | TimestampNTZType => true
    case s: StringType => s.isUTF8BinaryCollation
    case _: YearMonthIntervalType | _: DayTimeIntervalType => true
    case _: NumericType => true
    case _ => false
  }

  private def nearestType(dataType: DataType): Boolean = dataType match {
    case _: IntegralType | FloatType | DoubleType | _: DecimalType => true
    case DateType | TimestampType | TimestampNTZType => true
    case _: YearMonthIntervalType | _: DayTimeIntervalType => true
    case _ => false
  }

  /** Engine so khoá theo byte và tính khoá của cả batch nên khoá phải ổn định và không lỗi. */
  private def keyReasons(join: SortMergeAsOfJoinExec): Seq[Fallback] = {
    val keys = join.leftKeys ++ join.rightKeys
    if (!keys.forall(k => UnsafeRowUtils.isBinaryStable(k.dataType))) {
      Seq(Fallback(FallbackReason.COLLATION, "khoá nối có collation"))
    } else if (keys.exists(k => TypeSerde.isNested(k.dataType) &&
        NormalizeFloatingNumbers.needNormalize(k.dataType))) {
      Seq(Fallback(FallbackReason.EXPRESSION, "khoá lồng nhau chứa số thực"))
    } else if (!keys.forall(safe)) {
      Seq(Fallback(FallbackReason.EXPRESSION, "khoá nối có thể lỗi"))
    } else {
      Nil
    }
  }

  /** Chế độ con trỏ không giữ nhóm nên không đổ đĩa. */
  private def spillReasons(plan: Layout): Seq[Fallback] =
    if (plan.asOfCondition.isDefined && NativeSpillFiles.encryptionEnabled) {
      Seq(Fallback(FallbackReason.OPERATOR, "ASOF join khi bật mã hoá đĩa"))
    } else {
      Nil
    }
}
