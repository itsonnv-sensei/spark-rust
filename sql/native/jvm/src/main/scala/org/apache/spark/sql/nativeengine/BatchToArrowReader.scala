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

import java.io.IOException

import scala.jdk.CollectionConverters._

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.Schema

import org.apache.spark.{SparkException, TaskContext}
import org.apache.spark.sql.execution.{InputAdapter, SparkPlan, UnionExec}
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, QueryStageExec}
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.vectorized.ColumnarBatch

/** Nguồn đầu vào của engine, giữ lỗi gốc vì qua giao diện C chỉ còn lại chuỗi thông điệp. */
private[nativeengine] trait InputFailure {
  def failure: Option[Throwable]
}

/**
 * Đưa batch Arrow của đoạn trước vào engine mà không đổi qua dòng.
 *
 * Reader giữ tham chiếu riêng tới vùng nhớ nên nguồn được trả batch cũ sớm. Batch dài hơn
 * `maxRecords` được cắt nhỏ.
 */
private[nativeengine] class BatchToArrowReader(
    memory: BufferAllocator,
    batches: Iterator[ColumnarBatch],
    schema: StructType,
    timeZoneId: String,
    maxRecords: Int,
    numInputRows: SQLMetric)
  extends ArrowReader(memory) with InputFailure {

  var failure: Option[Throwable] = None

  // Batch của nguồn đang cắt dở, chỉ xin batch mới khi đã đọc hết batch này
  private var pending: ColumnarBatch = _
  private var position = 0

  override def loadNextBatch(): Boolean = {
    try {
      Option(TaskContext.get()).foreach(_.killTaskIfInterrupted())
      failure.foreach(e => throw e)
      transfer()
    } catch {
      // Bắt cả Error để không có ngoại lệ nào đi thẳng qua ranh giới C
      case e: Throwable =>
        failure = Some(e)
        throw new IOException(e.toString, e)
    }
  }

  private def transfer(): Boolean = {
    val root = getVectorSchemaRoot
    // Trả vùng nhớ của batch trước khi xin batch mới, engine vẫn giữ tham chiếu riêng của nó
    root.getFieldVectors.asScala.foreach(_.clear())
    while (pending == null && batches.hasNext) {
      val batch = batches.next()
      // Batch rỗng không mang dữ liệu, cột của nó có thể đã hết hiệu lực
      if (batch.numRows() > 0) {
        pending = batch
        position = 0
      }
    }
    if (pending == null) {
      false
    } else {
      val length = math.min(pending.numRows() - position, maxRecords)
      var i = 0
      while (i < pending.numCols()) {
        val source = pending.column(i) match {
          case column: NativeColumnVector => column.vector()
          case other => throw SparkException.internalError(
            s"Cột đầu vào không phải Arrow: ${other.getClass.getName}")
        }
        // Chia sẻ vùng nhớ, chỉ chép bitmap hoặc offset khi điểm cắt không thẳng hàng
        source.makeTransferPair(root.getVector(i)).splitAndTransfer(position, length)
        i += 1
      }
      root.setRowCount(length)
      numInputRows.add(length)
      position += length
      if (position >= pending.numRows()) {
        pending = null
      }
      true
    }
  }

  override def bytesRead(): Long = 0L

  // Nguồn do task quản lý, không có gì để đóng
  override protected def closeReadSource(): Unit = {}

  override protected def readSchema(): Schema =
    EngineSchema.toArrow(schema, timeZoneId)
}

private[nativeengine] object BatchToArrowReader {

  /** Toán tử chắc chắn trả batch mà mọi cột là NativeColumnVector. */
  def producesArrow(plan: SparkPlan): Boolean = plan match {
    case _: NativeExec | _: NativeShuffleExchangeExec => true
    case _: NativeCoalesceExec | _: NativeRangeExec | _: NativeLoopBuildExec => true
    case read: AQEShuffleReadExec => producesArrow(read.child)
    case stage: QueryStageExec => producesArrow(stage.plan)
    case reused: ReusedExchangeExec => producesArrow(reused.child)
    case adapter: InputAdapter => producesArrow(adapter.child)
    // UNION ALL dạng cột chỉ nối các partition của từng con
    case union: UnionExec => union.children.forall(producesArrow)
    case _ => false
  }
}
