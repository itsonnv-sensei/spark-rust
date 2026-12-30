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

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.arrow.c.ArrowArray
import org.apache.arrow.memory.BufferAllocator

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, UnsafeProjection}
import org.apache.spark.sql.catalyst.expressions.aggregate.TypedImperativeAggregate
import org.apache.spark.sql.nativeengine.serde.HostAggregate
import org.apache.spark.sql.types.{BinaryType, DataType, IntegerType}

/**
 * Một hàm gộp mà vùng đệm là đối tượng JVM. Engine giữ bảng khoá và cho biết nhóm của từng dòng,
 * mỗi bảng khoá của nó ứng với một `HostGroups` ở đây.
 */
private class HostAggregateCall(host: HostAggregate, allocator: BufferAllocator) {
  private val function = host.function.asInstanceOf[TypedImperativeAggregate[Any]]
  private val states = mutable.LongMap.empty[HostGroups]
  // Cột đầu là số thứ tự nhóm, sau đó là các cột mà hàm đọc hoặc vùng đệm dạng BINARY
  private var rowInput: Option[HostInput] = None
  private var bufferInput: Option[HostInput] = None
  private var output: Option[(HostOutput, UnsafeProjection)] = None

  private val arguments = UnsafeProjection.create(
    host.inputTypes.zipWithIndex.map { case (dataType, i) =>
      BoundReference(i + 1, dataType, nullable = true)
    })

  /** Trả về dòng lỗi đầu tiên cùng ngoại lệ của nó. */
  def update(state: Long, merge: Boolean, source: ArrowArray): Option[(Int, Throwable)] = {
    val groups = states.getOrElseUpdate(state, new HostGroups(function))
    inputOf(merge).read(source) { batch =>
      HostEvaluator.firstFailure(batch.rowIterator().asScala) { row =>
        val group = row.getInt(0)
        if (merge) {
          groups.merge(group, row.getBinary(1))
        } else {
          groups.update(group, arguments(row))
        }
      }(identity)
    }
  }

  def sizeOf(state: Long): Long = states.get(state).fold(0L)(_.sizeInBytes)

  /**
   * Ghi vùng đệm hoặc kết quả của `groups` nhóm đầu tiên vào `target`. Nhóm chưa có dòng nào thì
   * dùng vùng đệm ban đầu.
   */
  def finish(
      state: Long,
      groups: Int,
      evaluate: Boolean,
      target: ArrowArray): Option[(Int, Throwable)] = {
    val held = states.remove(state).getOrElse(new HostGroups(function))
    val (column, projection) = outputOf(evaluate)
    column.write(groups, target) { builder =>
      HostEvaluator.firstFailure(Iterator.range(0, groups)) { group =>
        val value: Any = if (evaluate) held.evaluate(group) else held.serialize(group)
        projection(InternalRow(value))
      }(builder.append)
    }
  }

  // Một hàm chỉ vừa đổ đĩa vừa trả kết quả khi thiếu bộ nhớ, nên chỉ giữ cột ra đang dùng
  private def outputOf(evaluate: Boolean): (HostOutput, UnsafeProjection) = {
    val dataType: DataType = if (evaluate) function.dataType else BinaryType
    output.filter(_._1.dataType == dataType).getOrElse {
      output.foreach(_._1.close())
      output = None
      val opened =
        (new HostOutput(dataType, allocator), UnsafeProjection.create(Array(dataType)))
      output = Some(opened)
      opened
    }
  }

  private def inputOf(merge: Boolean): HostInput =
    (if (merge) bufferInput else rowInput).getOrElse {
      val types = if (merge) Seq(BinaryType) else host.inputTypes
      val opened = new HostInput(IntegerType +: types, allocator)
      if (merge) bufferInput = Some(opened) else rowInput = Some(opened)
      opened
    }

  def close(): Unit = {
    states.clear()
    rowInput.foreach(_.close())
    bufferInput.foreach(_.close())
    output.foreach(_._1.close())
  }
}

/** Đối tượng vùng đệm của từng nhóm, đúng như Spark giữ trong ObjectHashAggregateExec. */
private class HostGroups(function: TypedImperativeAggregate[Any]) {

  import HostGroups._

  private val buffers = mutable.ArrayBuffer.empty[Any]
  private var changes = 0L
  private var nextSample = 1L
  private var averageBytes = 0L

  def update(group: Int, row: InternalRow): Unit = {
    grow(group)
    buffers(group) = function.update(buffers(group), row)
    changes += 1
  }

  def merge(group: Int, bytes: Array[Byte]): Unit = {
    grow(group)
    buffers(group) = function.merge(buffers(group), function.deserialize(bytes))
    changes += 1
  }

  def serialize(group: Int): Array[Byte] = {
    grow(group)
    function.serialize(buffers(group))
  }

  def evaluate(group: Int): Any = {
    grow(group)
    function.eval(buffers(group))
  }

  /**
   * Ước lượng theo dạng BINARY của vài nhóm, đo lại khi số dòng tăng gấp đôi. Không duyệt đối
   * tượng vì vùng đệm có thể trỏ tới cả SparkSession.
   */
  def sizeInBytes: Long = {
    if (changes >= nextSample) {
      nextSample = changes * 2
      val step = math.max(1, buffers.length / SampledGroups)
      val sizes = buffers.indices.by(step).map { group =>
        try function.serialize(buffers(group)).length.toLong catch {
          // Lỗi thật sẽ được báo khi trả vùng đệm
          case NonFatal(_) => averageBytes
        }
      }
      averageBytes = sizes.sum / math.max(1, sizes.length) * 2 + ObjectOverhead
    }
    averageBytes * buffers.length
  }

  private def grow(group: Int): Unit =
    while (buffers.length <= group) {
      buffers += function.createAggregationBuffer()
    }
}

private object HostGroups {
  private val SampledGroups = 8
  // Phần đầu đối tượng, con trỏ và mảng còn trống của một vùng đệm nhỏ
  private val ObjectOverhead = 128L
}
