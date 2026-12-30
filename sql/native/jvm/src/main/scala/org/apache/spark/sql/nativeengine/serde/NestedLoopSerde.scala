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

import org.apache.spark.sql.catalyst.expressions.{Expression, Literal}
import org.apache.spark.sql.catalyst.optimizer.BuildLeft
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, InnerLike, LeftAnti, LeftOuter}
import org.apache.spark.sql.catalyst.plans.{LeftSemi, LeftSingle, RightOuter}
import org.apache.spark.sql.execution.joins.BroadcastNestedLoopJoinExec
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}

/**
 * Đổi nối vòng lặp lồng thành HashJoin khoá hằng, cặp được xét đúng thứ tự của Spark.
 * Không nhận loại cần biết dòng dựng nào đã khớp trên mọi partition.
 */
private[sql] object NestedLoopSerde {

  /** Khoá hằng dùng cho cả bảng bên dựng và bên quét. */
  val Keys: Seq[Expression] = Seq(Literal(1))

  /** `table` là vị trí bảng của phép nối này trong mảng tables. */
  def toProto(
      join: BroadcastNestedLoopJoinExec,
      table: Int,
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.HashJoin] = {
    joinType(join).left.map(Seq(_)).flatMap { kind =>
      val input = JoinSerde.streamed(join).output
      val (keyErrors, streamedKeys) =
        Keys.partitionMap(ExpressionSerde.toProto(_, input, registry))
      // Spark đặt cột bên quét trước cột bên dựng khi tính điều kiện
      val condition = join.condition.map(
        ExpressionSerde.toProto(_, input ++ JoinSerde.build(join).output, registry))
      val tableErrors = JoinSerde.table(join, join.conf).left.getOrElse(Nil)
      val errors = keyErrors ++ condition.flatMap(_.left.toOption) ++ tableErrors
      if (errors.nonEmpty) {
        Left(errors.distinct)
      } else {
        val builder = proto.HashJoin.newBuilder()
          .setType(kind)
          .setTable(table)
          .addAllKeys(streamedKeys.asJava)
          .setBuildFirst(join.buildSide == BuildLeft)
        condition.flatMap(_.toOption).foreach(builder.setCondition)
        if (join.joinType == LeftSingle) {
          builder.setSingleErrorId(registry.register(SingleJoinViolation()))
        }
        Right(builder.build())
      }
    }
  }

  private def joinType(
      join: BroadcastNestedLoopJoinExec): Either[Fallback, proto.HashJoin.Type] = {
    import proto.HashJoin.Type._

    val buildsRight = join.buildSide != BuildLeft
    join.joinType match {
      case _: InnerLike => Right(INNER)
      case LeftOuter if buildsRight => Right(OUTER)
      case LeftSingle if buildsRight => Right(OUTER)
      case RightOuter if !buildsRight => Right(OUTER)
      case LeftSemi if buildsRight => Right(SEMI)
      case LeftAnti if buildsRight => Right(ANTI)
      case _: ExistenceJoin if buildsRight => Right(EXISTENCE)
      case other =>
        Left(Fallback(FallbackReason.OPERATOR, s"${join.nodeName} $other ${join.buildSide}"))
    }
  }
}
