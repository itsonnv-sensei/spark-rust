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

package org.apache.spark.sql.nativeengine

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AQEShuffleReadExec,
  QueryStageExec}
import org.apache.spark.sql.execution.command.{DataWritingCommandExec, ExecutedCommandExec}
import org.apache.spark.sql.execution.datasources.WriteFilesExec
import org.apache.spark.sql.execution.datasources.v2.V2CommandExec
import org.apache.spark.sql.execution.exchange.{Exchange, ReusedExchangeExec}
import org.apache.spark.sql.nativeengine.serde.PlanSerde

/** Bật engine Rust khi tên lớp này có trong spark.sql.extensions. */
class NativeEngineExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectColumnar(_ => NativeColumnarRule)
  }
}

private object NativeColumnarRule extends ColumnarRule {
  override def preColumnarTransitions: Rule[SparkPlan] = ReplaceWithNativeExec
  override def postColumnarTransitions: Rule[SparkPlan] = RemoveNativeInputTransitions
}

/** Thay mỗi chuỗi Project và Filter được hỗ trợ bằng một NativeExec. */
private object ReplaceWithNativeExec extends Rule[SparkPlan] {

  // Mã Java của module được biên dịch cho phiên bản này, không được chạm tới khi JVM cũ hơn
  private val MinJavaVersion = 22

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!conf.getConf(NativeEngineConf.ENABLED)) {
      return plan
    }
    val javaVersion = Runtime.version().feature()
    if (javaVersion < MinJavaVersion) {
      Fallback.record(plan, Seq(Fallback(FallbackReason.JAVA_VERSION, s"Java $javaVersion")))
      return plan
    }
    val loadError = if (plan.exists(isCandidate)) {
      NativeLibraryCheck.error(conf.getConf(NativeEngineConf.LIBRARY_PATH))
    } else {
      None
    }
    loadError match {
      case Some(message) =>
        Fallback.record(plan, Seq(Fallback(FallbackReason.LIBRARY_NOT_FOUND, message)))
        plan
      case None =>
        replace(plan, plan.exists(_.logicalLink.exists(_.isStreaming)))
    }
  }

  private def isCandidate(plan: SparkPlan): Boolean = plan match {
    case _: ProjectExec | _: FilterExec => true
    case _ => false
  }

  private def reasons(plan: SparkPlan, streaming: Boolean): Seq[Fallback] = {
    if (streaming) {
      Seq(Fallback(FallbackReason.OPERATOR, s"${plan.nodeName} trên dữ liệu streaming"))
    } else {
      PlanSerde.unsupportedReasons(plan)
    }
  }

  private def replace(plan: SparkPlan, streaming: Boolean): SparkPlan = {
    if (isCandidate(plan)) {
      val found = reasons(plan, streaming)
      if (found.isEmpty) {
        // Gom chuỗi dài nhất gồm các toán tử được hỗ trợ nằm liền nhau
        val operators = plan +: Iterator.iterate(plan.children.head)(_.children.head)
          .take(PlanSerde.MaxOperators - 1)
          .takeWhile(p => isCandidate(p) && reasons(p, streaming).isEmpty)
          .toSeq
        val native = NativeExec(operators, replace(operators.last.children.head, streaming))
        plan.logicalLink.foreach(native.setLogicalLink)
        return native
      }
      Fallback.record(plan, found)
    } else if (!isInfrastructure(plan)) {
      Fallback.record(plan, Seq(Fallback(FallbackReason.OPERATOR, plan.nodeName)))
    }
    plan.mapChildren(replace(_, streaming))
  }

  /** Các nút chỉ nối, chuyển dạng hoặc ghi dữ liệu, không phải phép tính cần báo lý do. */
  private def isInfrastructure(plan: SparkPlan): Boolean = plan match {
    case _: NativePlan => true
    case _: Exchange | _: ReusedExchangeExec | _: QueryStageExec => true
    case _: AdaptiveSparkPlanExec | _: AQEShuffleReadExec => true
    case _: WholeStageCodegenExec | _: InputAdapter => true
    case _: ColumnarToRowTransition | _: RowToColumnarTransition => true
    case _: DataWritingCommandExec | _: ExecutedCommandExec | _: V2CommandExec => true
    case _: WriteFilesExec | _: CommandResultExec | _: BaseSubqueryExec => true
    case _ => false
  }
}

/** NativeExec tự đổi dòng sang Arrow nên bỏ bước đổi dòng sang cột mà Spark chèn bên dưới. */
private object RemoveNativeInputTransitions extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = plan.transformUp {
    case native @ NativeExec(_, RowToColumnarExec(child)) => native.withNewChildren(Seq(child))
  }
}

/** Tách riêng để lớp Java của engine chỉ được nạp sau khi đã kiểm tra phiên bản Java. */
private object NativeLibraryCheck {
  def error(path: Option[String]): Option[String] = {
    try {
      NativeEngine.load(path.orNull)
      None
    } catch {
      case e: NativeEngine.LoadException => Some(e.getMessage)
    }
  }
}
