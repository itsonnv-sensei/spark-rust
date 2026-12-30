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

import scala.jdk.CollectionConverters._

import org.apache.arrow.c.ArrowArray
import org.apache.arrow.memory.BufferAllocator

import org.apache.spark.TaskContext
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, BoundReference}
import org.apache.spark.sql.catalyst.expressions.{Expression, GenericInternalRow}
import org.apache.spark.sql.catalyst.expressions.{SpecificInternalRow, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateFunction
import org.apache.spark.sql.execution.window.NativeWindowProcessor
import org.apache.spark.sql.nativeengine.serde.HostWindow
import org.apache.spark.sql.types.{DataType, IntegerType}

/** Một phép tính theo lô mà engine nhờ JVM qua hàm evaluate. */
private[nativeengine] trait HostBatchCall {
  def evaluate(source: ArrowArray, target: ArrowArray): Option[(Int, Throwable)]
  def close(): Unit
}

/**
 * Một hàm gộp trong window. Mỗi lô gồm biên dưới, biên trên rồi các cột mà hàm đọc. Biên dưới
 * null là dòng không phải tính.
 */
private class HostWindowCall(host: HostWindow, allocator: BufferAllocator) extends HostBatchCall {

  // Số dòng gộp giữa hai lần hỏi task có bị huỷ chưa
  private val CheckRows = 1 << 16

  private val input =
    new HostInput(Seq[DataType](IntegerType, IntegerType) ++ host.inputTypes, allocator)
  private val output = new HostOutput(host.dataType, allocator)

  private val attributes = host.inputTypes.zipWithIndex.map { case (dataType, i) =>
    AttributeReference(s"c$i", dataType)()
  }

  private val processor = new NativeWindowProcessor(
    attach(host.function).asInstanceOf[AggregateFunction],
    host.filter.map(attach),
    attributes)

  private val columns = UnsafeProjection.create(
    host.inputTypes.zipWithIndex.map { case (dataType, i) =>
      BoundReference(i + 2, dataType, nullable = true)
    })

  private val projection = UnsafeProjection.create(Array[DataType](host.dataType))
  private val result = new SpecificInternalRow(Seq(host.dataType))
  private val skipped: InternalRow = new GenericInternalRow(1)
  private var updates = 0

  /** Đổi BoundReference thành cột để AggregateProcessor tự gắn như trong Spark. */
  private def attach(expression: Expression): Expression = expression.transform {
    case b: BoundReference => attributes(b.ordinal).withNullability(b.nullable)
  }

  private def checkKilled(): Unit =
    Option(TaskContext.get()).foreach(_.killTaskIfInterrupted())

  private def update(row: UnsafeRow): Unit = {
    updates += 1
    if (updates >= CheckRows) {
      updates = 0
      checkKilled()
    }
    processor.update(row)
  }

  override def evaluate(source: ArrowArray, target: ArrowArray): Option[(Int, Throwable)] =
    input.read(source) { batch =>
      val size = batch.numRows()
      val lower = new Array[Int](size)
      val upper = new Array[Int](size)
      // Chép ra UnsafeRow như các dòng mà WindowExec giữ
      val rows = new Array[UnsafeRow](size)
      batch.rowIterator().asScala.zipWithIndex.foreach { case (row, i) =>
        lower(i) = if (row.isNullAt(0)) -1 else row.getInt(0)
        upper(i) = row.getInt(1)
        rows(i) = columns(row).copy()
      }
      // Đầu khung và dòng kế tiếp phải gộp của vùng đệm hiện tại
      var origin = -1
      var added = 0

      def compute(i: Int): UnsafeRow = {
        if (i % CheckRows == 0) {
          checkKilled()
        }
        if (lower(i) < 0) {
          projection(skipped)
        } else {
          // Biên dưới đổi được thì tính lại từ đầu như SlidingWindowFunctionFrame
          if (!host.growing || lower(i) != origin) {
            processor.initialize(size)
            origin = lower(i)
            added = origin
          }
          while (added < upper(i)) {
            update(rows(added))
            added += 1
          }
          processor.evaluate(result)
          projection(result)
        }
      }

      output.write(size, target) { builder =>
        HostEvaluator.firstFailure(Iterator.range(0, size))(compute)(builder.append)
      }
    }

  override def close(): Unit = {
    input.close()
    output.close()
  }
}
