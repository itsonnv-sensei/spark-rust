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

import java.lang.foreign.{MemorySegment, ValueLayout}

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.arrow.c.{ArrowArray, Data}
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.util.OversizedAllocationException

import org.apache.spark.{SparkException, TaskKilledException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, MutableProjection}
import org.apache.spark.sql.catalyst.expressions.{SpecificInternalRow, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.nativeengine.proto.EngineError
import org.apache.spark.sql.nativeengine.serde.{GeneratedRows, HostAggregate, HostExpression}
import org.apache.spark.sql.nativeengine.serde.HostWindow
import org.apache.spark.sql.types.{DataType, StructField, StructType}
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.apache.spark.util.Utils

/**
 * Tính các biểu thức và hàm gộp mà engine nhờ JVM cho một lần chạy của nó. Chỉ dùng trên luồng
 * của task.
 *
 * Lỗi của Spark được giữ lại ở đây, engine chỉ biết vị trí dòng lỗi.
 */
private[nativeengine] class HostEvaluator(
    expressions: Array[Expression],
    allocator: BufferAllocator) {

  import HostEvaluator._

  private val calls = mutable.LongMap.empty[HostBatchCall]
  private val aggregates = mutable.LongMap.empty[HostAggregateCall]
  private val failures = mutable.LongMap.empty[Throwable]
  // Lỗi không thuộc về một dòng nào, như task bị huỷ hay hết bộ nhớ
  private var fatal: Option[Throwable] = None

  /** `arguments` và `result` là địa chỉ hai struct ArrowArray. Mã trả về theo engine.h. */
  def evaluate(id: Long, arguments: Long, result: Long): Long = guarded(id) {
    calls.getOrElseUpdate(id, newCall(id.toInt))
      .evaluate(ArrowArray.wrap(arguments), ArrowArray.wrap(result))
  }

  /** Gộp một lô vào bảng nhóm `state`, ghi ước lượng bộ nhớ của bảng đó vào `bytes`. */
  def updateAggregate(
      id: Long,
      state: Long,
      merge: Boolean,
      arguments: Long,
      bytes: MemorySegment): Long = guarded(id) {
    val call = aggregateOf(id)
    val failed = call.update(state, merge, ArrowArray.wrap(arguments))
    bytes.set(ValueLayout.JAVA_LONG, 0, call.sizeOf(state))
    failed
  }

  /**
   * Trả vùng đệm dạng BINARY của `groups` nhóm đầu tiên, hoặc kết quả của chúng khi `evaluate`,
   * rồi bỏ bảng nhóm.
   */
  def finishAggregate(
      id: Long,
      state: Long,
      groups: Long,
      evaluate: Boolean,
      result: Long): Long = guarded(id) {
    aggregateOf(id).finish(state, Math.toIntExact(groups), evaluate, ArrowArray.wrap(result))
  }

  /** Ngoại lệ mà JVM đã giữ cho lỗi `error` của engine, None khi lỗi không đến từ JVM. */
  def failureFor(error: EngineError): Option[Throwable] = fatal.orElse {
    Option.when(error.getKindCase == EngineError.KindCase.EXPRESSION) {
      error.getExpression.getExpressionId
    }.flatMap(id => failures.get(id))
  }

  def close(): Unit = {
    calls.values.foreach(call => Utils.tryLogNonFatalError(call.close()))
    calls.clear()
    aggregates.values.foreach(call => Utils.tryLogNonFatalError(call.close()))
    aggregates.clear()
  }

  /** Đổi kết quả của `body` thành mã trả về, dòng lỗi thì giữ lại ngoại lệ của nó. */
  private def guarded(id: Long)(body: => Option[(Int, Throwable)]): Long =
    try {
      body match {
        case Some((row, error)) =>
          failures(id) = error
          row
        case None => Done
      }
    } catch {
      case _: OversizedAllocationException => TooLarge
      // Bắt cả Error vì ngoại lệ không được đi qua ranh giới C
      case e: Throwable =>
        fatal = Some(e)
        Failed
    }

  private def newCall(id: Int): HostBatchCall = expressions.lift(id) match {
    case Some(window: HostWindow) => new HostWindowCall(window, allocator)
    // Khung cả nhóm của các nhóm nhỏ được tính chung theo khung
    case Some(host: HostAggregate) =>
      val window = HostWindow(host.function, None, host.inputTypes, growing = false)
      new HostWindowCall(window, allocator)
    case Some(host: HostExpression) => new HostCall(host, allocator)
    // Hàm Rust gặp dữ liệu không chắc chắn nên nhờ tính bằng biểu thức gốc
    case Some(original) => new HostCall(ErrorReplay.bind(original), allocator)
    case None => unknown(id)
  }

  private def aggregateOf(id: Long): HostAggregateCall =
    aggregates.getOrElseUpdate(id, expressions.lift(id.toInt) match {
      case Some(host: HostAggregate) => new HostAggregateCall(host, allocator)
      case _ => unknown(id.toInt)
    })

  private def unknown(id: Int): Nothing =
    throw SparkException.internalError(s"Engine Rust gửi mã biểu thức lạ: $id")
}

private object HostEvaluator {
  // Khớp với các hàm evaluate và aggregate trong engine.h
  private val Done = -1L
  private val Failed = -2L
  private val TooLarge = -3L

  /**
   * Tính rồi dùng từng phần tử, dừng ở vị trí đầu tiên mà `compute` báo lỗi. Lỗi của `consume`
   * không thuộc về phần tử nào nên được ném ra.
   */
  def firstFailure[A, B](items: Iterator[A])(compute: A => B)(
      consume: B => Unit): Option[(Int, Throwable)] = {
    var index = 0
    var computing = false
    try {
      while (items.hasNext) {
        val item = items.next()
        computing = true
        val value = compute(item)
        computing = false
        consume(value)
        index += 1
      }
      None
    } catch {
      case NonFatal(e) if computing && !e.isInstanceOf[TaskKilledException] => Some((index, e))
    }
  }

  // Múi giờ chỉ là nhãn của kiểu TIMESTAMP, giá trị luôn tính theo UTC
  def newRoot(schema: StructType, allocator: BufferAllocator): VectorSchemaRoot =
    VectorSchemaRoot.create(EngineSchema.toArrow(schema, "UTC"), allocator)

  def schemaOf(types: Seq[DataType]): StructType =
    StructType(types.zipWithIndex.map { case (dataType, i) => StructField(s"c$i", dataType) })
}

/** Các vector Arrow dùng lại để đọc những lô mà engine gửi. */
private class HostInput(types: Seq[DataType], allocator: BufferAllocator) {
  private val root = HostEvaluator.newRoot(HostEvaluator.schemaOf(types), allocator)
  private val columns = NativeExec.columnVectors(root, types, this)
  private val batch = new ColumnarBatch(columns.toArray[ColumnVector])

  /** Nhận quyền sở hữu `source`. Các dòng chỉ đọc được trong lúc chạy `body`. */
  def read[A](source: ArrowArray)(body: ColumnarBatch => A): A = {
    Data.importIntoVectorSchemaRoot(allocator, source, root, null)
    try {
      columns.foreach(_.refresh())
      batch.setNumRows(root.getRowCount)
      body(batch)
    } finally {
      columns.foreach(_.invalidate())
      root.clear()
    }
  }

  def close(): Unit = root.close()
}

/** Ghi một cột kết quả rồi chuyển cho engine. */
private class HostOutput(val dataType: DataType, allocator: BufferAllocator) {
  private val schema = HostEvaluator.schemaOf(Seq(dataType))
  private val root = HostEvaluator.newRoot(schema, allocator)

  def writerClass: Class[_] = new RowBatchBuilder(allocator, schema, 1).writerClass

  /** `fill` ghi từng dòng, trả về lỗi thì `target` không được ghi. */
  def write(rows: Int, target: ArrowArray)(
      fill: RowBatchBuilder => Option[(Int, Throwable)]): Option[(Int, Throwable)] = {
    val builder = new RowBatchBuilder(allocator, schema, math.max(rows, 1))
    try {
      val failed = fill(builder)
      if (failed.isEmpty) {
        builder.loadInto(root)
        Data.exportVectorSchemaRoot(allocator, root, null, target)
      }
      failed
    } finally {
      // Engine giữ tham chiếu riêng tới kết quả nên trả ngay bộ nhớ ở đây
      builder.close()
      root.clear()
    }
  }

  def close(): Unit = root.close()
}

/** Một biểu thức đã biên dịch cùng các vector Arrow dùng lại cho mọi batch. */
private class HostCall(host: HostExpression, allocator: BufferAllocator) extends HostBatchCall {
  private val input = new HostInput(host.inputTypes, allocator)
  private val output = new HostOutput(host.dataType, allocator)
  private val loop = HostLoopCompiler.create(host.body, host.inputTypes, output.writerClass)
  // Giá trị rộng cố định chỉ cần một ô nhớ, không phải ghi cả một UnsafeRow
  private lazy val projection: InternalRow => InternalRow =
    if (UnsafeRow.isFixedLength(host.dataType)) {
      MutableProjection.create(Seq(host.body)).target(new SpecificInternalRow(Seq(host.dataType)))
    } else {
      UnsafeProjection.create(Seq(host.body))
    }
  // Một dòng vào có thể sinh rất nhiều dòng, quá mức này thì engine chia đôi lô rồi tính lại
  private val maxBytes = host.body match {
    case _: GeneratedRows => 64L << 20
    case _ => Long.MaxValue
  }

  /** Ghi kết quả vào `target`, hoặc trả về dòng lỗi đầu tiên cùng ngoại lệ của nó. */
  def evaluate(source: ArrowArray, target: ArrowArray): Option[(Int, Throwable)] =
    input.read(source) { batch =>
      output.write(batch.numRows(), target) { builder =>
        loop.fold(byRow(batch, builder))(inLoop(_, batch, builder))
      }
    }

  private def inLoop(
      loop: HostLoop,
      batch: ColumnarBatch,
      builder: RowBatchBuilder): Option[(Int, Throwable)] = {
    val columns = Array.tabulate(batch.numCols())(batch.column)
    try {
      builder.fillColumn(batch.numRows())(loop.run(columns, batch.numRows(), _))
      None
    } catch {
      case NonFatal(e) =>
        val row = loop.takeFailedRow()
        if (row < 0 || e.isInstanceOf[TaskKilledException]) {
          throw e
        }
        Some((row, e))
    }
  }

  private def byRow(
      batch: ColumnarBatch,
      builder: RowBatchBuilder): Option[(Int, Throwable)] =
    HostEvaluator.firstFailure(batch.rowIterator().asScala)(projection) { row =>
      builder.append(row)
      if (batch.numRows() > 1 && maxBytes < Long.MaxValue && builder.sizeInBytes > maxBytes) {
        throw new OversizedAllocationException("Kết quả của lô quá lớn")
      }
    }

  def close(): Unit = {
    input.close()
    output.close()
  }
}
