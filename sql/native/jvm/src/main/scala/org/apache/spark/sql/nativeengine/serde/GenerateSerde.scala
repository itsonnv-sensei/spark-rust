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

import org.apache.spark.sql.catalyst.expressions.{ExplodeBase, Expression, Inline}
import org.apache.spark.sql.catalyst.expressions.{JsonTuple, ReplicateRows, Stack, Unnest}
import org.apache.spark.sql.catalyst.expressions.variant.VariantExplode
import org.apache.spark.sql.execution.GenerateExec
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types.MapType

/** Đổi GenerateExec chạy các generator mà engine hỗ trợ sang protobuf. */
private[sql] object GenerateSerde {

  def toProto(
      plan: GenerateExec,
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.Generate] = {
    val input = plan.child.output
    val builder = proto.Generate.newBuilder().setOuter(plan.outer)

    // Các biểu thức mà Rust phải tính, None khi chưa hỗ trợ generator này
    val sources: Option[Seq[Expression]] = plan.generator match {
      case e: ExplodeBase =>
        val form = e.child.dataType match {
          case _: MapType => proto.Generate.Form.FORM_ENTRIES
          case _ => proto.Generate.Form.FORM_ELEMENTS
        }
        builder.setForm(form).setPosition(e.position)
        Some(Seq(e.child))
      case e: Inline =>
        builder.setForm(proto.Generate.Form.FORM_FIELDS)
        Some(Seq(e.child))
      case e: Stack =>
        // Số dòng là hằng, Spark đã kiểm tra nó lớn hơn 0 lúc phân tích
        val rows = e.children.head.eval().asInstanceOf[Int]
        builder.setForm(proto.Generate.Form.FORM_STACK).setStackRows(rows)
        Some(e.children.tail)
      case e: ReplicateRows =>
        builder.setForm(proto.Generate.Form.FORM_REPLICATE)
        Some(e.children)
      case e: JsonTuple =>
        builder.setForm(proto.Generate.Form.FORM_JSON_TUPLE)
        Some(e.children)
      case e: Unnest if e.children.length == 1 && !e.withOrdinality =>
        builder.setForm(proto.Generate.Form.FORM_ELEMENTS)
        Some(e.children)
      // Số dòng sinh ra không vượt quá cỡ của đối số nên giữ được trong bộ nhớ
      case e @ (_: Unnest | _: VariantExplode) =>
        builder.setForm(proto.Generate.Form.FORM_FIELDS)
        Some(Seq(GeneratedRows(e)))
      case _ => None
    }

    sources match {
      case None =>
        Left(Seq(Fallback(FallbackReason.EXPRESSION, plan.generator.prettyName)))
      case Some(expressions) =>
        val (errors, converted) =
          expressions.partitionMap(ExpressionSerde.toProto(_, input, registry))
        val columns = plan.requiredChildOutput.map { a =>
          input.indexWhere(_.exprId == a.exprId)
        }
        val missing = if (columns.contains(-1)) {
          Seq(Fallback(FallbackReason.OPERATOR, s"${plan.nodeName} thiếu cột con"))
        } else {
          Nil
        }
        val reasons = errors ++ missing
        if (reasons.nonEmpty) {
          Left(reasons.distinct)
        } else {
          columns.foreach(column => builder.addRequiredColumns(column))
          Right(builder.addAllExpressions(converted.asJava).build())
        }
    }
  }
}
