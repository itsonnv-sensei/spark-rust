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

import org.apache.spark.sql.catalyst.expressions.{Attribute, RowOrdering}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Average, DeclarativeAggregate, Sum}
import org.apache.spark.sql.catalyst.optimizer.NormalizeFloatingNumbers
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.execution.aggregate.{MergingSessionsExec, SortAggregateExec}
import org.apache.spark.sql.execution.aggregate.UpdatingSessionsExec
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, NativeSpillFiles, proto}
import org.apache.spark.sql.types._

/**
 * Đổi các toán tử phiên của batch. MergingSessions thành bước cập nhật phiên rồi gộp theo luồng,
 * cho cùng nhóm và cùng thứ tự dòng.
 */
private[sql] object SessionSerde {

  def toProto(sessions: UpdatingSessionsExec): Either[Seq[Fallback], proto.UpdatingSessions] = {
    val session = sessions.sessionExpression
    val keys = sessions.groupingExpression.filterNot(_.semanticEquals(session))
    // Khoá chưa được chuẩn hoá nên số thực bằng nhau có thể khác byte
    val unstable = keys.exists { key =>
      !RowOrdering.isOrderable(key.dataType) ||
        !UnsafeRowUtils.isBinaryStable(key.dataType) ||
        NormalizeFloatingNumbers.needNormalize(key.dataType)
    }
    if (sessions.isStreaming) {
      Left(Seq(Fallback(FallbackReason.OPERATOR, s"${sessions.nodeName} streaming")))
    } else if (unstable) {
      Left(Seq(Fallback(FallbackReason.EXPRESSION, "khoá phiên không so được theo byte")))
    } else {
      build(sessions.child.output, keys, session)
    }
  }

  /** `below` là toán tử engine của con. */
  def toOperator(
      agg: MergingSessionsExec,
      below: proto.Operator,
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.Operator] = {
    val supported = agg.aggregateExpressions.map(_.aggregateFunction).forall {
      // Spark gộp phiên không sinh mã, tổng DECIMAL có thể tràn thì để Spark
      case sum: Sum => !canOverflow(sum.child.dataType)
      case average: Average => !canOverflow(average.child.dataType)
      case _: DeclarativeAggregate => true
      case _ => false
    }
    agg.sessionExpression match {
      case session: Attribute if !agg.isStreaming && supported =>
        val keys = agg.groupingExpressions.map(_.toAttribute)
          .filterNot(_.exprId == session.exprId)
        build(agg.child.output, keys, session).flatMap { sessions =>
          val (errors, fields) = agg.child.output.partitionMap(a => TypeSerde.toProto(a))
          if (errors.nonEmpty) {
            Left(errors.distinct)
          } else {
            val updated = proto.Operator.newBuilder()
              .addChildren(below)
              .setUpdatingSessions(sessions)
              .addAllOutput(fields.asJava)
              .build()
            // SortAggregate tương đương để dùng lại phần gộp theo luồng
            val sorted = SortAggregateExec(
              requiredChildDistributionExpressions = agg.requiredChildDistributionExpressions,
              isStreaming = agg.isStreaming,
              numShufflePartitions = agg.numShufflePartitions,
              groupingExpressions = agg.groupingExpressions,
              aggregateExpressions = agg.aggregateExpressions,
              aggregateAttributes = agg.aggregateAttributes,
              initialInputBufferOffset = agg.initialInputBufferOffset,
              resultExpressions = agg.resultExpressions,
              child = agg.child)
            AggregateSerde.toOperator(sorted, updated, registry)
          }
        }
      case _ => Left(Seq(Fallback(FallbackReason.OPERATOR, agg.nodeName)))
    }
  }

  private def build(
      input: Seq[Attribute],
      keys: Seq[Attribute],
      session: Attribute): Either[Seq[Fallback], proto.UpdatingSessions] = {
    def position(a: Attribute) = input.indexWhere(_.exprId == a.exprId)
    val positions = keys.map(position)
    val interval = session.dataType match {
      case StructType(Array(start, end)) =>
        start.dataType == end.dataType &&
          (start.dataType == TimestampType || start.dataType == TimestampNTZType)
      case _ => false
    }
    if (!interval || position(session) < 0 || positions.exists(_ < 0)) {
      Left(Seq(Fallback(FallbackReason.DATA_TYPE, session.dataType.catalogString)))
    } else if (NativeSpillFiles.encryptionEnabled) {
      Left(Seq(Fallback(FallbackReason.OPERATOR, "cửa sổ phiên khi bật mã hoá đĩa")))
    } else {
      val builder = proto.UpdatingSessions.newBuilder().setSession(position(session))
      positions.foreach(builder.addKeys)
      Right(builder.build())
    }
  }

  private def canOverflow(dataType: DataType): Boolean = dataType match {
    case decimal: DecimalType => decimal.precision + 10 > DecimalType.MAX_PRECISION
    case _ => false
  }
}
