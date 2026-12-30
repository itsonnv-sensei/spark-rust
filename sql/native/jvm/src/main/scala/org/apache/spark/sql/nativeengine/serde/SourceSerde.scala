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

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, ExprUtils, NamedExpression}
import org.apache.spark.sql.catalyst.expressions.SortOrder
import org.apache.spark.sql.catalyst.expressions.aggregate.{Complete, Final}
import org.apache.spark.sql.execution.{FilterExec, ProjectExec, RangeExec, SampleExec}
import org.apache.spark.sql.execution.{SortExec, SparkPlan}
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec}
import org.apache.spark.sql.execution.aggregate.SortAggregateExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}

/** Đổi Sample, Range sang protobuf và các điều kiện để chạy chúng cùng TopK như Spark. */
private[sql] object SourceSerde {

  // RangeExec sinh mã theo từng đợt chừng này số
  private val RangeCodegenBatch = 1000
  private val DefaultBatchSize = 10000
  private val MaxRangeBatchSize = 8 * 1024 * 1024

  def fillSample(sample: SampleExec, builder: proto.Operator.Builder): Seq[Fallback] =
    if (sample.withReplacement) {
      // Phân phối Poisson của commons-math chưa được chuyển sang Rust
      Seq(Fallback(FallbackReason.OPERATOR, "Sample có hoàn lại"))
    } else {
      builder.setSample(proto.Sample.newBuilder()
        .setLower(sample.lowerBound)
        .setUpper(sample.upperBound)
        .setSeed(sample.resolvedSeed))
      Nil
    }

  /** Chỉ xét lúc lập kế hoạch. Dòng được chọn phụ thuộc vị trí nên thứ tự phải giống Spark. */
  def sampleReason(plan: SparkPlan): Option[Fallback] = plan match {
    case sample: SampleExec if !PositionSerde.keepsRowOrder(sample.child) =>
      Some(Fallback(FallbackReason.NON_DETERMINISTIC, "thứ tự dòng đầu vào có thể khác Spark"))
    case sample: SampleExec if !neverRaises(sample.child) =>
      // Spark sinh mã chỉ tính cột của dòng được chọn, engine tính mọi dòng
      Some(Fallback(FallbackReason.EXPRESSION, "cột dưới phép lấy mẫu có thể báo lỗi"))
    case _ => None
  }

  private def neverRaises(plan: SparkPlan): Boolean = plan match {
    case project: ProjectExec =>
      project.projectList.forall {
        case Alias(child, _) => ExprUtils.canEvaluateUnconditionally(child)
        case other => ExprUtils.canEvaluateUnconditionally(other)
      } && neverRaises(project.child)
    case filter: FilterExec => neverRaises(filter.child)
    case _ => true
  }

  /**
   * Engine chỉ nhận khi cả bản sinh mã lẫn bản thông dịch của Spark cho cùng dãy: số phần tử vừa
   * BIGINT và một đợt của bản sinh mã không tràn.
   */
  def rangeSupported(range: RangeExec): Boolean = range.isEmptyRange || {
    val elements = range.numElements
    val slices = range.numSlices
    slices > 0 && elements.isValidLong && {
      val batch = (elements / slices + 1).min(BigInt(RangeCodegenBatch))
      BigInt(range.step).abs * batch <= BigInt(Long.MaxValue)
    }
  }

  /** Kế hoạch chỉ có một lá sinh số. Dãy không được rỗng. */
  def rangeFragment(range: RangeExec, conf: SQLConf): proto.PlanFragment = {
    val configured = conf.arrowMaxRecordsPerBatch
    val records = if (configured > 0) configured else DefaultBatchSize
    val fields = range.output.flatMap(a => TypeSerde.toProto(a).toOption)
    val source = proto.RangeSource.newBuilder()
      .setStart(range.start)
      .setStep(range.step)
      .setElements(range.numElements.toLong)
      .setSlices(range.numSlices)
    proto.PlanFragment.newBuilder()
      .setVersion(PlanSerde.PlanVersion)
      .setRoot(proto.Operator.newBuilder().setRangeSource(source).addAllOutput(fields.asJava))
      .setSessionTimeZone(conf.sessionLocalTimeZone)
      .setBatchSize(math.min(records, MaxRangeBatchSize))
      .build()
  }

  /**
   * Khoá sắp xếp chứa mọi khoá nhóm của bước gộp cuối bên dưới, nên không có hai dòng bằng nhau
   * và top K là duy nhất.
   */
  def hasNoTies(child: SparkPlan, sortOrder: Seq[SortOrder]): Boolean =
    uniqueKey(child).exists(_.forall(k => sortOrder.exists(_.child.semanticEquals(k))))

  /** Các cột mà giá trị của chúng xác định duy nhất một dòng trên toàn bộ dữ liệu. */
  private def uniqueKey(plan: SparkPlan): Option[Seq[Attribute]] = plan match {
    case aggregate: HashAggregateExec => groupingKey(aggregate)
    case aggregate: SortAggregateExec => groupingKey(aggregate)
    case sort: SortExec => uniqueKey(sort.child)
    case filter: FilterExec => uniqueKey(filter.child)
    case project: ProjectExec =>
      uniqueKey(project.child).flatMap(through(_, project.projectList))
    case _ => None
  }

  // Bước tính một phần có thể trả một nhóm nhiều lần nên chỉ nhận bước cuối
  private def groupingKey(aggregate: BaseAggregateExec): Option[Seq[Attribute]] = {
    val last = aggregate.requiredChildDistributionExpressions.isDefined &&
      aggregate.aggregateExpressions.nonEmpty &&
      aggregate.aggregateExpressions.forall(e => e.mode == Final || e.mode == Complete)
    if (last && aggregate.groupingExpressions.nonEmpty) {
      through(aggregate.groupingExpressions.map(_.toAttribute), aggregate.resultExpressions)
    } else {
      None
    }
  }

  /** Tên mới của `keys` sau danh sách cột, None khi thiếu một khoá. */
  private def through(
      keys: Seq[Attribute],
      list: Seq[NamedExpression]): Option[Seq[Attribute]] = {
    val mapped = keys.map { key =>
      list.collectFirst {
        case a: Attribute if a.exprId == key.exprId => a
        case alias @ Alias(a: Attribute, _) if a.exprId == key.exprId => alias.toAttribute
      }
    }
    Option.when(mapped.forall(_.isDefined))(mapped.flatten)
  }
}
