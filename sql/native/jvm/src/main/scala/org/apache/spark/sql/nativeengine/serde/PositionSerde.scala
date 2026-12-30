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

import org.apache.spark.sql.catalyst.expressions.{Abs, Add, Alias, BinaryComparison, Cast, Ceil}
import org.apache.spark.sql.catalyst.expressions.{Concat, Expression, Floor, Literal}
import org.apache.spark.sql.catalyst.expressions.{MonotonicallyIncreasingID, Multiply, Not, Rand}
import org.apache.spark.sql.catalyst.expressions.{Randn, SparkPartitionID, Subtract, UnaryMinus}
import org.apache.spark.sql.catalyst.expressions.{UniformIntegralDraw, Uuid}
import org.apache.spark.sql.execution.{ColumnarToRowExec, FileSourceScanExec, FilterExec}
import org.apache.spark.sql.execution.{InputAdapter, LocalTableScanExec, ProjectExec, RangeExec}
import org.apache.spark.sql.execution.{RDDScanExec, SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, QueryStageExec}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.exchange.{Exchange, ReusedExchangeExec}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}

/**
 * Hàm cho kết quả theo vị trí dòng trong partition. Chỉ chạy bằng Rust khi thứ tự dòng vào giống
 * Spark và mọi dòng đều tính tới hàm.
 */
private[sql] object PositionSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case _: MonotonicallyIncreasingID => accept(MONOTONICALLY_INCREASING_ID, expr)
    case _: SparkPartitionID => accept(SPARK_PARTITION_ID, expr)
    case e: Rand => seeded(RAND, expr, e.child, Nil)
    case e: Randn => seeded(RANDN, expr, e.child, Nil)
    case e: UniformIntegralDraw =>
      val bounds = Seq(e.lower, e.upper)
      if (bounds.forall(isConstant)) {
        seeded(UNIFORM_INTEGRAL, expr, e.seedExpression, bounds)
      } else {
        Some(Left(Fallback(FallbackReason.EXPRESSION, expr.prettyName)))
      }
    case e: Uuid if e.randomSeed.isDefined => accept(UUID, expr, e.randomSeed.get)
    case _ => None
  }

  /** Project cần thấy trọn partition theo đúng thứ tự. */
  def isPositional(plan: SparkPlan): Boolean = plan match {
    case project: ProjectExec => project.projectList.exists(!_.deterministic)
    case _ => false
  }

  /**
   * Mọi dòng đều tính tới hàm theo vị trí. Spark bỏ qua vế sau khi vế trước null, nên các vế đứng
   * trước hàm phải không thể null.
   */
  def allowed(expr: Expression): Boolean = expr match {
    case e if e.deterministic => true
    case e if toFunction(e).exists(_.isRight) => true
    case _: Alias | _: Cast | _: Add | _: Subtract | _: Multiply | _: UnaryMinus | _: Abs |
        _: BinaryComparison | _: Not | _: Ceil | _: Floor | _: Concat =>
      expr.children.zipWithIndex.forall { case (child, i) =>
        allowed(child) && (child.deterministic || expr.children.take(i).forall(!_.nullable))
      }
    case _ => false
  }

  /** Chỉ xét lúc lập kế hoạch, khi các toán tử bên dưới còn nguyên của Spark. */
  def unsupportedReason(plan: SparkPlan): Option[Fallback] = plan match {
    case project: ProjectExec if isPositional(project) && !keepsRowOrder(project.child) =>
      Some(Fallback(FallbackReason.NON_DETERMINISTIC, "thứ tự dòng đầu vào có thể khác Spark"))
    case _ => None
  }

  def keepsRowOrder(plan: SparkPlan): Boolean = plan match {
    case _: ProjectExec | _: FilterExec => keepsRowOrder(plan.children.head)
    case _: WholeStageCodegenExec | _: InputAdapter | _: ColumnarToRowExec =>
      keepsRowOrder(plan.children.head)
    // Sau shuffle thì thứ tự của Spark vốn không cố định
    case _: Exchange | _: ReusedExchangeExec | _: QueryStageExec | _: AQEShuffleReadExec => true
    case _: FileSourceScanExec | _: BatchScanExec | _: InMemoryTableScanExec => true
    case _: RangeExec | _: LocalTableScanExec | _: RDDScanExec => true
    case _ => false
  }

  private def isConstant(expr: Expression): Boolean = expr match {
    case Literal(value, _) => value != null
    case _ => false
  }

  /** Seed null được Spark đọc thành 0. */
  private def seeded(
      function: Function,
      expr: Expression,
      seed: Expression,
      args: Seq[Expression]): FunctionSerde.Selected =
    if (seed.foldable) {
      val value = Option(seed.eval()).fold(0L)(_.asInstanceOf[Number].longValue)
      accept(function, expr, value, args)
    } else {
      Some(Left(Fallback(FallbackReason.NON_DETERMINISTIC, expr.prettyName)))
    }

  private def accept(
      function: Function,
      expr: Expression,
      seed: Long = 0L,
      args: Seq[Expression] = Nil): FunctionSerde.Selected =
    Some(Right(NativeFunction(
      function, proto.EvalMode.LEGACY, escape = "", unit = "", seed = seed, args = Some(args))))
}
