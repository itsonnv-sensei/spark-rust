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

import org.apache.spark.sql.catalyst.expressions.{Attribute, BoundReference, CollationKey}
import org.apache.spark.sql.catalyst.expressions.{Expression, Literal}
import org.apache.spark.sql.catalyst.util.{CollationFactory, UnsafeRowUtils}
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec}
import org.apache.spark.sql.execution.aggregate.SortAggregateExec
import org.apache.spark.sql.nativeengine.{Fallback, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/**
 * Chuỗi có collation LCASE hoặc RTRIM ở tầng ngoài cùng của khoá. Engine so và băm khoá collation,
 * còn giá trị trả ra vẫn là chuỗi gốc.
 */
private[sql] object CollationKeySerde {

  /** Engine tính được khoá collation của kiểu này, collation ICU và kiểu lồng nhau thì không. */
  def keyed(dataType: DataType): Boolean = dataType match {
    case s: StringType if !s.supportsBinaryEquality =>
      val probe = CollationKey(BoundReference(0, s, true))
      CollationSerde.toFunction(probe).exists(_.isRight)
    case _ => false
  }

  /** Băm được đúng như Spark: so theo byte được, hoặc có khoá collation. */
  def hashable(dataType: DataType): Boolean =
    UnsafeRowUtils.isBinaryStable(dataType) || keyed(dataType)

  /** Giá trị đem so hay băm thay cho `expr`. */
  def key(expr: Expression): Expression =
    if (keyed(expr.dataType)) CollationKey(expr) else expr

  /** Như `ExpressionSerde.toKeyProto`, khoá collation được đổi thành BINARY. */
  def toKeyProto(
      expr: Expression,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] =
    if (keyed(expr.dataType)) {
      ExpressionSerde.toProto(CollationKey(expr), input, registry)
    } else {
      ExpressionSerde.toKeyProto(expr, input, registry)
    }

  /**
   * Khoá nhóm của WindowGroupLimit. Spark so UnsafeRow theo byte ở toán tử này nên chuỗi có
   * collation được giữ nguyên.
   */
  def toBytewiseKeyProto(
      expr: Expression,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] =
    if (keyed(expr.dataType)) {
      ExpressionSerde.toProto(expr, input, registry)
    } else {
      ExpressionSerde.toKeyProto(expr, input, registry)
    }

  /** Dòng biên của RangePartitioning, cùng dạng với khoá đem so. */
  def bound(value: Any, dataType: DataType): Literal = dataType match {
    case s: StringType if keyed(s) =>
      val bytes = Option(value)
        .map(v => CollationFactory.getCollationKeyBytes(v.asInstanceOf[UTF8String], s.collationId))
      Literal(bytes.orNull, BinaryType)
    case _ => Literal(value, dataType)
  }

  /**
   * ObjectHashAggregate chuyển sang xếp thứ tự khi nhiều nhóm và có thể trả chuỗi của dòng đến sau,
   * nên chỉ hai toán tử này được gộp theo khoá collation.
   */
  def groupable(agg: BaseAggregateExec): Boolean =
    agg.isInstanceOf[HashAggregateExec] || agg.isInstanceOf[SortAggregateExec]

  /** Bước gộp cần thêm một Project để trả lại chuỗi gốc. */
  def regroups(agg: BaseAggregateExec): Boolean =
    groupable(agg) && agg.groupingExpressions.exists(e => keyed(e.dataType))

  /**
   * `output` gồm khoá rồi vùng đệm. Gộp theo khoá collation, FIRST giữ chuỗi của dòng đầu nhóm,
   * rồi Project đặt lại đúng cột.
   */
  def aggregate(
      agg: BaseAggregateExec,
      node: proto.HashAggregate,
      below: proto.Operator,
      input: Seq[Attribute],
      output: Seq[Attribute],
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.Operator] = {
    val groups = agg.groupingExpressions
    val collated = groups.indices.filter(i => keyed(groups(i).dataType))
    val (typeErrors, fields) = output.partitionMap(a => TypeSerde.toProto(a))
    val (valueErrors, values) =
      collated.partitionMap(i => ExpressionSerde.toProto(groups(i), input, registry))
    val errors = typeErrors ++ valueErrors
    if (errors.nonEmpty) {
      Left(errors.distinct)
    } else if (collated.isEmpty) {
      Right(operator(below, fields).setHashAggregate(node).build())
    } else {
      val binary = proto.DataType.newBuilder().setPrimitive(proto.PrimitiveType.BINARY).build()
      val boolean = proto.DataType.newBuilder().setPrimitive(proto.PrimitiveType.BOOLEAN).build()
      val grouped = fields.zipWithIndex.map { case (field, i) =>
        if (collated.contains(i)) field.toBuilder.setType(binary).build() else field
      }
      // Vùng đệm của FIRST gồm giá trị và cờ đã có giá trị
      val buffers = collated.flatMap { i =>
        Seq(fields(i), nullable(s"_seen$i", boolean))
      }
      val firsts = values.map { value =>
        proto.AggregateCall.newBuilder()
          .setFunction(proto.AggregateCall.Function.FIRST)
          .setMode(proto.EvalMode.LEGACY)
          .addArgs(value)
          .build()
      }
      val inner = operator(below, grouped ++ buffers)
        .setHashAggregate(node.toBuilder.addAllCalls(firsts.asJava))
        .build()
      val columns = output.indices.map { i =>
        val at = collated.indexOf(i)
        val source = if (at < 0) i else output.length + 2 * at
        proto.Expression.newBuilder()
          .setId(registry.register(output(i)))
          .setType(fields(i).getType)
          .setColumn(source)
          .build()
      }
      val project = proto.Project.newBuilder().addAllExpressions(columns.asJava)
      Right(operator(inner, fields).setProject(project).build())
    }
  }

  private def operator(below: proto.Operator, fields: Seq[proto.Field]): proto.Operator.Builder =
    proto.Operator.newBuilder().addChildren(below).addAllOutput(fields.asJava)

  private def nullable(name: String, dataType: proto.DataType): proto.Field =
    proto.Field.newBuilder().setName(name).setType(dataType).setNullable(true).build()
}
