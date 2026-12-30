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

import java.nio.ByteBuffer
import java.util.WeakHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock

import scala.collection.mutable

import org.apache.arrow.memory.BufferAllocator

import org.apache.spark.TaskContext
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql.execution.joins.NativeBuildRows
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.nativeengine.serde.{JoinSerde, SerializedTable}
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.util.Utils

/** Những gì một task cần để có bảng băm của một phép nối, gửi từ driver sang executor. */
private[nativeengine] case class JoinInput(
    table: SerializedTable,
    relation: Broadcast[AnyRef],
    timeZoneId: String,
    batchSize: Int,
    maxBytes: Long,
    numBuildRows: SQLMetric)

/** Một bảng đã dựng. Không được tham chiếu tới bên broadcast để Cleaner còn chạy được. */
private class BuiltTable(engine: NativeEngine, val handle: Long, allocator: BufferAllocator)
  extends Runnable {

  override def run(): Unit = {
    Utils.tryLogNonFatalError(engine.freeTable(handle))
    if (allocator != null) {
      Utils.tryLogNonFatalError(allocator.close())
    }
  }
}

/** Handle cho một lần mở. Giữ `relations` tới khi đóng lần chạy, close trả các bảng tạm. */
private[nativeengine] class JoinLease(
    val handles: Array[Long],
    val relations: Seq[AnyRef],
    temporary: Seq[BuiltTable]) {

  def close(): Unit = temporary.foreach(_.run())
}

/** Bảng băm chung của executor theo giá trị broadcast và JoinTable, trả khi nó bị thu gom. */
private[nativeengine] object JoinTables {

  private class Slot {
    val lock = new ReentrantLock()
    // 0 nghĩa là chưa dựng được, task kế tiếp sẽ dựng lại
    var handle = 0L
  }

  // HashedRelation và mảng không ghi đè equals. Giá trị không được trỏ ngược tới khoá
  private val slots = new WeakHashMap[AnyRef, mutable.Map[ByteBuffer, Slot]]()

  def acquire(engine: NativeEngine, joins: Seq[JoinInput], context: TaskContext): JoinLease = {
    val temporary = mutable.ArrayBuffer.empty[BuiltTable]
    try {
      val relations: Seq[AnyRef] = joins.map(_.relation.value)
      val handles = joins.zip(relations).map { case (join, relation) =>
        if (NativeBuildRows.isShared(relation)) {
          // Đối tượng có thể sống mãi nên lưu bảng cho nó sẽ phình mãi, dựng bảng rỗng rất rẻ
          val marked = if (NativeBuildRows.hasNullKey(relation)) {
            JoinSerde.withNullKey(join.table)
          } else {
            JoinSerde.knownEmpty(join.table)
          }
          val table = build(engine, join.copy(table = marked), relation, context)
          temporary += table
          table.handle
        } else {
          shared(engine, join, relation, context)
        }
      }.toArray
      new JoinLease(handles, relations, temporary.toSeq)
    } catch {
      case e: Throwable =>
        temporary.foreach(_.run())
        throw e
    }
  }

  /** Mỗi khoá chỉ một task dựng, task khác chờ nhưng vẫn huỷ được. */
  private def shared(
      engine: NativeEngine,
      join: JoinInput,
      relation: AnyRef,
      context: TaskContext): Long = {
    val slot = slots.synchronized {
      var tables = slots.get(relation)
      if (tables == null) {
        tables = mutable.HashMap.empty[ByteBuffer, Slot]
        slots.put(relation, tables)
      }
      tables.getOrElseUpdate(ByteBuffer.wrap(join.table.definition), new Slot)
    }
    while (!slot.lock.tryLock(100, TimeUnit.MILLISECONDS)) {
      context.killTaskIfInterrupted()
    }
    try {
      if (slot.handle == 0) {
        val table = build(engine, join, relation, context)
        NativeBuffers.cleaner.register(relation, table)
        slot.handle = table.handle
      }
      slot.handle
    } finally {
      slot.lock.unlock()
    }
  }

  private def build(
      engine: NativeEngine,
      join: JoinInput,
      relation: AnyRef,
      context: TaskContext): BuiltTable = {
    val buffers = new NativeBuffers(ArrowUtils.rootAllocator.newChildAllocator(
      s"native join table task ${context.taskAttemptId()}", 0, Long.MaxValue))
    val allocator = buffers.allocator
    val hosts = new HostEvaluator(join.table.expressions, allocator)
    var built = false
    try {
      val rows = buffers.addInput(new RowToArrowReader(_, NativeBuildRows(relation),
        join.table.schema, join.timeZoneId, join.batchSize, join.maxBytes, join.numBuildRows))
      val handle: Long = try {
        engine.buildTable(join.table.definition, rows.memoryAddress(), hooks(hosts, context))
      } catch {
        case e: NativeEngine.EngineException =>
          hosts.failureFor(e.error()).foreach(failure => throw failure)
          EngineFailure.raise(Some(e.error()), e, join.table.expressions,
            buffers.inputs, context, None)
      }
      built = true
      hosts.close()
      buffers.closeStreams()
      // Bảng còn mượn vùng nhớ của luồng thì allocator phải sống cùng bảng
      val borrowed = allocator.getAllocatedMemory > 0
      if (!borrowed) {
        Utils.tryLogNonFatalError(allocator.close())
      }
      new BuiltTable(engine, handle, if (borrowed) allocator else null)
    } finally {
      if (!built) {
        hosts.close()
        buffers.close()
      }
    }
  }

  /** Lúc dựng bảng, engine chỉ cần hỏi JVM về việc huỷ task và nhờ tính khoá nối. */
  private def hooks(hosts: HostEvaluator, context: TaskContext): NativeEngine.TaskHooks =
    new NativeEngine.TaskHooks {
      override def isCancelled(): Boolean = context.isInterrupted()
      override def acquireMemory(bytes: Long): Long = bytes
      override def releaseMemory(bytes: Long): Unit = {}
      override def evaluate(expression: Long, arguments: Long, result: Long): Long =
        hosts.evaluate(expression, arguments, result)
    }
}
