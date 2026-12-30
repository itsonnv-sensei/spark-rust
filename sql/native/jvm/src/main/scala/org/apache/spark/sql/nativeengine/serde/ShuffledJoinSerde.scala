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

import org.apache.spark.sql.catalyst.expressions.{Expression, ExprUtils}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, FullOuter, InnerLike, JoinType}
import org.apache.spark.sql.catalyst.plans.{LeftAnti, LeftOuter, LeftSemi, LeftSingle, RightOuter}
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.execution.joins.{HashJoin, ShuffledHashJoinExec, ShuffledJoin}
import org.apache.spark.sql.execution.joins.SortMergeJoinExec
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, NativeSpillFiles, proto}

/** Đổi SortMergeJoinExec và ShuffledHashJoinExec sang protobuf. */
private[sql] object ShuffledJoinSerde {

  /** Khoá trái, khoá phải và điều kiện đã đổi xong. */
  private case class Converted(
      kind: proto.JoinType,
      leftKeys: Seq[proto.Expression],
      rightKeys: Seq[proto.Expression],
      condition: Option[proto.Expression])

  def toProto(
      join: SortMergeJoinExec,
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.SortMergeJoin] = {
    val streamed = if (join.joinType == RightOuter) join.right else join.left
    val condition = JoinSerde.splitCondition(join.conf, join.joinType, streamed, join.condition)
    val reasons = spillReasons(join)
    convert(join, join.leftKeys, join.rightKeys, join.joinType, condition, registry) match {
      case Left(errors) => Left((errors ++ reasons).distinct)
      case Right(_) if reasons.nonEmpty => Left(reasons)
      case Right(converted) =>
        val builder = proto.SortMergeJoin.newBuilder()
          .setType(converted.kind)
          .addAllLeftKeys(converted.leftKeys.asJava)
          .addAllRightKeys(converted.rightKeys.asJava)
        converted.condition.foreach(builder.setCondition)
        Right(builder.build())
    }
  }

  def toProto(
      join: ShuffledHashJoinExec,
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.ShuffledHashJoin] = {
    val streamed = if (join.buildSide == BuildLeft) join.right else join.left
    // Bên giữ dòng là bên dựng thì Spark tính cả điều kiện
    val buildsOuter = (join.joinType == LeftOuter && join.buildSide == BuildLeft) ||
      (join.joinType == RightOuter && join.buildSide == BuildRight)
    val condition = if (buildsOuter) join.condition else {
      JoinSerde.splitCondition(join.conf, join.joinType, streamed, join.condition)
    }
    val reasons = buildSideReasons(join) ++ skippedKeyReasons(join)
    // Left single join chạy như left outer dựng phải, kèm báo lỗi khi khớp quá một dòng
    val single = join.joinType == LeftSingle && join.buildSide == BuildRight
    val kind = if (single) LeftOuter else join.joinType
    convert(join, join.leftKeys, join.rightKeys, kind, condition, registry) match {
      case Left(errors) => Left((errors ++ reasons).distinct)
      case Right(_) if reasons.nonEmpty => Left(reasons)
      case Right(converted) =>
        val builder = proto.ShuffledHashJoin.newBuilder()
          .setType(converted.kind)
          .addAllLeftKeys(converted.leftKeys.asJava)
          .addAllRightKeys(converted.rightKeys.asJava)
          .setBuildLeft(join.buildSide == BuildLeft)
        converted.condition.foreach(builder.setCondition)
        if (single) {
          builder.setSingleErrorId(registry.register(SingleJoinViolation()))
        }
        Right(builder.build())
    }
  }

  private def convert(
      join: ShuffledJoin,
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      joinType: JoinType,
      condition: Option[Expression],
      registry: ExpressionRegistry): Either[Seq[Fallback], Converted] = {
    val left = join.left.output
    val right = join.right.output
    val (leftErrors, convertedLeft) =
      leftKeys.partitionMap(ExpressionSerde.toKeyProto(_, left, registry))
    val (rightErrors, convertedRight) =
      rightKeys.partitionMap(ExpressionSerde.toKeyProto(_, right, registry))
    val convertedCondition =
      condition.map(ExpressionSerde.toProto(_, left ++ right, registry))
    val kind = protoType(joinType)

    // Engine so khoá theo byte nên khoá phải bằng nhau đúng khi byte bằng nhau
    val collated =
      if ((leftKeys ++ rightKeys).forall(k => UnsafeRowUtils.isBinaryStable(k.dataType))) {
        Nil
      } else {
        Seq(Fallback(FallbackReason.COLLATION, "khoá nối có collation"))
      }
    val errors = kind.left.toSeq ++ leftErrors ++ rightErrors ++
      convertedCondition.flatMap(_.left.toOption) ++ collated
    kind match {
      case Right(value) if errors.isEmpty =>
        Right(Converted(
          value, convertedLeft, convertedRight, convertedCondition.flatMap(_.toOption)))
      case _ => Left(errors.distinct)
    }
  }

  private def protoType(joinType: JoinType): Either[Fallback, proto.JoinType] = joinType match {
    case _: InnerLike => Right(proto.JoinType.JOIN_INNER)
    case LeftOuter => Right(proto.JoinType.JOIN_LEFT_OUTER)
    case RightOuter => Right(proto.JoinType.JOIN_RIGHT_OUTER)
    case FullOuter => Right(proto.JoinType.JOIN_FULL_OUTER)
    case LeftSemi => Right(proto.JoinType.JOIN_LEFT_SEMI)
    case LeftAnti => Right(proto.JoinType.JOIN_LEFT_ANTI)
    case _: ExistenceJoin => Right(proto.JoinType.JOIN_EXISTENCE)
    case other => Left(Fallback(FallbackReason.OPERATOR, s"join $other"))
  }

  /** Semi, anti và existence chỉ dựng được bên phải. */
  private def buildSideReasons(join: ShuffledHashJoinExec): Seq[Fallback] =
    join.joinType match {
      case LeftSemi | LeftAnti | _: ExistenceJoin if join.buildSide != BuildRight =>
        Seq(Fallback(FallbackReason.OPERATOR, s"${join.nodeName} ${join.joinType} BuildLeft"))
      case _ => Nil
    }

  /** Khoá nén thành long thì Spark không tính khoá sau khi một khoá đứng trước là null. */
  private def skippedKeyReasons(join: ShuffledHashJoinExec): Seq[Fallback] = {
    val skipped = Seq(join.leftKeys, join.rightKeys).exists { side =>
      side.length > 1 && HashJoin.rewriteKeyExpr(side).length == 1 &&
        side.indices.tail.exists { i =>
          !ExprUtils.canEvaluateUnconditionally(side(i)) && side.take(i).exists(_.nullable)
        }
    }
    if (skipped) Seq(Fallback(FallbackReason.EXPRESSION, "khoá nối có thể lỗi")) else Nil
  }

  /** Semi, anti và existence không điều kiện thì không giữ dòng nên không đổ đĩa. */
  private def spillReasons(join: SortMergeJoinExec): Seq[Fallback] = {
    val keepsRows = join.condition.isDefined || (join.joinType match {
      case LeftSemi | LeftAnti | _: ExistenceJoin => false
      case _ => true
    })
    if (keepsRows && NativeSpillFiles.encryptionEnabled) {
      Seq(Fallback(FallbackReason.OPERATOR, "sort merge join khi bật mã hoá đĩa"))
    } else {
      Nil
    }
  }
}
