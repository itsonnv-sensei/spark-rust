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

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.execution.SparkPlan

/** Mã lý do trả về Spark, đúng như mục 8 của HO_TRO.md. */
private[sql] object FallbackReason extends Enumeration {
  val DISABLED, JAVA_VERSION, LIBRARY_NOT_FOUND, OPERATOR, DATA_TYPE, COLLATION, EXPRESSION,
    EVAL_MODE, CAST, NON_DETERMINISTIC = Value
}

/** Một lý do khiến toán tử tiếp tục chạy bằng Spark, kèm tên phần không được hỗ trợ. */
private[sql] case class Fallback(reason: FallbackReason.Value, detail: String)

private[sql] object Fallback extends Logging {

  private val Tag = TreeNodeTag[Seq[Fallback]]("nativeEngineFallback")

  /** Gắn lý do vào toán tử để test đọc lại được, và ghi log cho người vận hành. */
  def record(plan: SparkPlan, fallbacks: Seq[Fallback]): Unit = {
    val added = fallbacks.filterNot(of(plan).contains).distinct
    if (added.nonEmpty) {
      plan.setTagValue(Tag, of(plan) ++ added)
      added.foreach { f =>
        logInfo(s"${plan.nodeName} chạy bằng Spark: ${f.reason} (${f.detail})")
      }
    }
  }

  /** Các lý do đã ghi cho riêng toán tử này. */
  def of(plan: SparkPlan): Seq[Fallback] = plan.getTagValue(Tag).getOrElse(Nil)

  /** Các lý do đã ghi trong cả cây kế hoạch. */
  def in(plan: SparkPlan): Seq[Fallback] = plan.collect { case p => of(p) }.flatten.distinct
}
