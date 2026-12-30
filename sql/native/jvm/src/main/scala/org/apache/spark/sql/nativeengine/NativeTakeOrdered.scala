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

import org.apache.spark.sql.catalyst.plans.physical.SinglePartition
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.execution.{GlobalLimitExec, ProjectExec, SparkPlan}
import org.apache.spark.sql.execution.TakeOrderedAndProjectExec
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.nativeengine.serde.{NativeTopKExec, PlanSerde}

/** Gộp top K của mọi partition bằng Rust, thay cho cả TakeOrderedAndProjectExec. */
private[nativeengine] object NativeTakeOrdered {

  /** Nút gốc của câu truy vấn: driver tự gộp K dòng mỗi partition, thêm shuffle chỉ chậm đi. */
  val AtRoot: TreeNodeTag[Unit] = TreeNodeTag[Unit]("nativeEngine.takeAtRoot")

  /**
   * partial đã giữ K dòng đầu mỗi partition, và khoá sắp xếp quyết định trọn dòng ra.
   * Trả về None khi bước gộp phải để Spark làm.
   */
  def merge(take: TakeOrderedAndProjectExec, partial: NativeExec): Option[SparkPlan] = {
    // Biểu thức không tất định phụ thuộc task đang tính nên để Spark
    val usable = take.getTagValue(AtRoot).isEmpty &&
      take.conf.getConf(NativeEngineConf.SHUFFLE_ENABLED) &&
      take.projectList.forall(_.deterministic)
    if (usable) build(take, partial) else None
  }

  private def build(
      take: TakeOrderedAndProjectExec,
      partial: NativeExec): Option[SparkPlan] = {
    // Luôn gom lại vì một partition đọc nhiều file Parquet có nhiều hơn K dòng
    val exchange = ShuffleExchangeExec(SinglePartition, partial)
    take.child.logicalLink.foreach(exchange.setLogicalLink)
    val source = NativeShuffleExchangeExec.replace(exchange, streaming = false)
    val top = NativeTopKExec(take.limit, take.sortOrder, source, merged = true)
    // limit của TakeOrderedAndProject tính cả phần bị bỏ, giống GlobalLimit
    val skipped: SparkPlan =
      if (take.offset > 0) GlobalLimitExec(take.limit, top, take.offset) else top
    val projected: SparkPlan = if (take.projectList == take.child.output) {
      skipped
    } else {
      ProjectExec(take.projectList, skipped)
    }
    // Các toán tử từ trên xuống, dừng trước nguồn
    val operators = Iterator.iterate(projected)(_.children.head).takeWhile(_ ne source).toSeq
    Option.when(operators.forall(PlanSerde.unsupportedReasons(_).isEmpty)) {
      val native = NativeExec(
        operators, source, scalarSubqueries = NativeExec.scalarSubqueries(operators))
      take.logicalLink.foreach(native.setLogicalLink)
      native
    }
  }
}
