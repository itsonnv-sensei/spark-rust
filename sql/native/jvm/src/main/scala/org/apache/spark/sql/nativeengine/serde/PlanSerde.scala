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

import com.google.protobuf.Message

import org.apache.spark.sql.catalyst.expressions.{And, Attribute, Cast, Coalesce, Expression}
import org.apache.spark.sql.catalyst.expressions.{ExprUtils, Literal, PlanExpression}
import org.apache.spark.sql.execution.{FilterExec, GeneratePredicateHelper, ProjectExec, SparkPlan}
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types.{DateType, StringType}

/** Kế hoạch gửi cho Rust, kèm các biểu thức gốc theo đúng số thứ tự trong kế hoạch. */
private[sql] case class SerializedPlan(
    fragment: proto.PlanFragment,
    expressions: Array[Expression])

/** Đổi chuỗi toán tử Project và Filter của Spark sang PlanFragment. */
private[sql] object PlanSerde {

  private val PlanVersion = 1
  private val DefaultBatchSize = 10000

  // Bộ giải mã phía Rust nhận tối đa 100 tầng, tính cả các toán tử nối tiếp và thông điệp bao ngoài
  val MaxOperators = 30
  private val MaxOperatorDepth = 60

  /** Mọi lý do khiến riêng toán tử này không chạy được bằng Rust, rỗng nghĩa là chạy được. */
  def unsupportedReasons(plan: SparkPlan): Seq[Fallback] =
    operator(plan, proto.Operator.getDefaultInstance, new ExpressionRegistry) match {
      case Left(errors) => errors
      case Right(converted) => planningOnlyReasons(plan, converted)
    }

  /** Các lý do chỉ xét lúc lập kế hoạch, để đổi cấu hình trước khi chạy không gây lỗi. */
  private def planningOnlyReasons(plan: SparkPlan, converted: proto.Operator): Seq[Fallback] = {
    lazy val castsDateToString = plan.expressions.exists(_.exists {
      case c: Cast => c.child.dataType == DateType && c.dataType.isInstanceOf[StringType]
      case _ => false
    })
    if (depth(converted) > MaxOperatorDepth) {
      Seq(Fallback(FallbackReason.EXPRESSION, "biểu thức lồng quá nhiều tầng"))
    } else if (plan.conf.legacyTimeParserPolicy == LegacyBehaviorPolicy.LEGACY &&
        castsDateToString) {
      // Chế độ này định dạng ngày theo lịch cũ
      Seq(Fallback(FallbackReason.CAST, "date sang string khi timeParserPolicy là LEGACY"))
    } else {
      Nil
    }
  }

  /** Số tầng thông điệp lồng nhau. */
  private def depth(message: Message): Int = {
    val nested = message.getAllFields.values.asScala.flatMap {
      case list: java.util.List[_] => list.asScala
      case value => Seq(value)
    }
    1 + nested.collect { case m: Message => depth(m) }.maxOption.getOrElse(0)
  }

  /** `operators` xếp từ trên xuống, toán tử cuối đọc trực tiếp từ `child`. */
  def serialize(
      operators: Seq[SparkPlan],
      child: SparkPlan,
      conf: SQLConf): Either[Seq[Fallback], SerializedPlan] = {
    val registry = new ExpressionRegistry
    operators.foldRight(input(child.output)) { (plan, below) =>
      below.flatMap(operator(plan, _, registry))
    }.map { root =>
      val batchSize = conf.arrowMaxRecordsPerBatch
      val fragment = proto.PlanFragment.newBuilder()
        .setVersion(PlanVersion)
        .setRoot(root)
        .setSessionTimeZone(conf.sessionLocalTimeZone)
        .setBatchSize(if (batchSize > 0) batchSize else DefaultBatchSize)
        .build()
      SerializedPlan(fragment, registry.expressions)
    }
  }

  /** Lá của cây là luồng đầu vào số 0. */
  private def input(output: Seq[Attribute]): Either[Seq[Fallback], proto.Operator] = {
    val (errors, fields) = output.partitionMap(a => TypeSerde.toProto(a))
    if (errors.nonEmpty) {
      Left(errors.distinct)
    } else {
      Right(proto.Operator.newBuilder()
        .addAllOutput(fields.asJava)
        .setInput(proto.Input.newBuilder().setIndex(0))
        .build())
    }
  }

  /**
   * Điều kiện lọc viết lại theo đúng thứ tự Spark tính từng phần, vì thứ tự đó quyết định dòng
   * nào báo lỗi. Ví dụ Spark thường dời IS NOT NULL xuống ngay trước phần đầu tiên dùng cột đó.
   */
  private def orderedCondition(filter: FilterExec): Expression = {
    val conf = filter.conf
    val evaluation = GeneratePredicateHelper.filterEvaluation(
      filter.condition,
      filter.child.output,
      compiled = conf.wholeStageEnabled,
      conf,
      !ExprUtils.canEvaluateUnconditionally(_))
    val nullStops = conf.wholeStageEnabled && conf.legacyFilterShortCircuitOnNullConjunct
    evaluation.steps.map { step =>
      // Chế độ cũ dừng ngay ở phần cho kết quả null, còn AND chỉ dừng ở false
      if (nullStops && step.canBeNull) {
        Coalesce(Seq(step.predicate, Literal.FalseLiteral))
      } else {
        step.predicate
      }
    }.reduceLeft(And(_, _))
  }

  private def operator(
      plan: SparkPlan,
      below: proto.Operator,
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.Operator] = {
    val builder = proto.Operator.newBuilder().addChildren(below)
    val kindErrors: Seq[Fallback] = plan match {
      case ProjectExec(projectList, child) =>
        val (errors, expressions) =
          projectList.partitionMap(ExpressionSerde.toProto(_, child.output, registry))
        builder.setProject(proto.Project.newBuilder().addAllExpressions(expressions.asJava))
        errors
      case filter @ FilterExec(_, child) =>
        ExpressionSerde.toProto(orderedCondition(filter), child.output, registry) match {
          case Left(error) => Seq(error)
          case Right(expression) =>
            builder.setFilter(proto.Filter.newBuilder().setCondition(expression))
            Nil
        }
      case other => Seq(Fallback(FallbackReason.OPERATOR, other.nodeName))
    }

    val subqueryErrors =
      if (plan.expressions.exists(_.exists(_.isInstanceOf[PlanExpression[_]]))) {
        Seq(Fallback(FallbackReason.EXPRESSION, "subquery"))
      } else {
        Nil
      }
    val (inputErrors, _) = plan.children.flatMap(_.output).partitionMap(a => TypeSerde.toProto(a))
    val (outputErrors, fields) = plan.output.partitionMap(a => TypeSerde.toProto(a))

    val errors = subqueryErrors ++ inputErrors ++ outputErrors ++ kindErrors
    if (errors.nonEmpty) {
      Left(errors.distinct)
    } else {
      Right(builder.addAllOutput(fields.asJava).build())
    }
  }
}
