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

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Expression}
import org.apache.spark.sql.catalyst.expressions.{KnownFloatingPointNormalized, MapEntries}
import org.apache.spark.sql.catalyst.optimizer.NormalizeFloatingNumbers
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec}
import org.apache.spark.sql.execution.aggregate.ObjectHashAggregateExec
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types.MapType

/**
 * Khoá nhóm kiểu MAP được gộp theo mảng các cặp rồi Project trả lại MAP.
 * Spark đã xếp các cặp bằng MapSort nên hai MAP bằng nhau cho cùng một mảng.
 */
private[sql] object MapKeySerde {

  /** Bước gộp cần thêm một Project để trả lại MAP. */
  def regroups(agg: BaseAggregateExec): Boolean =
    agg.groupingExpressions.exists(_.dataType.isInstanceOf[MapType])

  /** Khoá đem gộp thay cho khoá MAP `expr`. `normalized` là khoá số thực đã chuẩn hoá từ trước. */
  def toKeyProto(
      expr: Expression,
      map: MapType,
      input: Seq[Attribute],
      registry: ExpressionRegistry,
      normalized: Boolean): Either[Fallback, proto.Expression] = {
    // Spark không chuẩn hoá khoá của MAP, nên khoá số thực để Spark so theo byte
    val exactKeys = !NormalizeFloatingNumbers.needNormalize(map.keyType)
    // Giá trị số thực phải đã chuẩn hoá NaN và số 0 âm
    val exactValues = !NormalizeFloatingNumbers.needNormalize(map.valueType) || (expr match {
      case Alias(_: KnownFloatingPointNormalized, _) => true
      case _: Attribute => normalized
      case _ => false
    })
    if (exactKeys && exactValues) {
      val source = expr match {
        case Alias(child, _) => child
        case other => other
      }
      ExpressionSerde.toKeyProto(MapEntries(source), input, registry)
    } else {
      Left(Fallback(FallbackReason.EXPRESSION, "khoá số thực chưa chuẩn hoá"))
    }
  }

  /** Như `CollationKeySerde.aggregate`, rồi đổi các khoá MAP từ mảng các cặp về MAP. */
  def aggregate(
      agg: BaseAggregateExec,
      node: proto.HashAggregate,
      below: proto.Operator,
      input: Seq[Attribute],
      output: Seq[Attribute],
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.Operator] = {
    val groups = agg.groupingExpressions
    val maps = groups.indices.filter(i => groups(i).dataType.isInstanceOf[MapType])
    val grouped = CollationKeySerde.aggregate(agg, node, below, input, output, registry)
    val hashed = agg.isInstanceOf[HashAggregateExec] || agg.isInstanceOf[ObjectHashAggregateExec]
    if (maps.isEmpty) {
      grouped
    } else if (!hashed || CollationKeySerde.regroups(agg)) {
      // SortAggregate cần đầu vào xếp theo MAP, khoá collation đi kèm thì chưa làm
      Left(Seq(Fallback(FallbackReason.EXPRESSION, "khoá MAP")))
    } else {
      grouped.flatMap(restore(_, maps, output, registry))
    }
  }

  /** `grouped` là HashAggregate, khoá ở `maps` đang là mảng các cặp dù khai báo là MAP. */
  private def restore(
      grouped: proto.Operator,
      maps: Seq[Int],
      output: Seq[Attribute],
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.Operator] = {
    val (errors, types) =
      maps.partitionMap(i => TypeSerde.toProto(MapEntries(output(i)).dataType))
    if (errors.nonEmpty) {
      Left(errors.distinct)
    } else {
      val entries = maps.zip(types).toMap
      val inner = grouped.toBuilder
      entries.foreach { case (i, dataType) =>
        inner.setOutput(i, grouped.getOutput(i).toBuilder.setType(dataType))
      }
      val columns = output.indices.map { i =>
        val declared = grouped.getOutput(i).getType
        val column = proto.Expression.newBuilder()
          .setId(registry.register(output(i)))
          .setType(entries.getOrElse(i, declared))
          .setColumn(i)
        if (entries.contains(i)) {
          val function = proto.ScalarFunction.newBuilder()
            .setFunction(proto.ScalarFunction.Function.ENTRIES_AS_MAP)
            .setMode(proto.EvalMode.LEGACY)
            .addArgs(column)
          proto.Expression.newBuilder()
            .setId(registry.register(output(i)))
            .setType(declared)
            .setScalarFunction(function)
            .build()
        } else {
          column.build()
        }
      }
      val project = proto.Project.newBuilder().addAllExpressions(columns.asJava)
      Right(proto.Operator.newBuilder()
        .addChildren(inner)
        .addAllOutput(grouped.getOutputList)
        .setProject(project)
        .build())
    }
  }
}
