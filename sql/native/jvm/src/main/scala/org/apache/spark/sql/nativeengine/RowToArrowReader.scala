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

import scala.util.control.NonFatal

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.Schema

import org.apache.spark.{TaskContext, TaskKilledException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.arrow.ArrowWriter
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.ArrowUtils

/**
 * Đưa các dòng của Spark vào engine dưới dạng Arrow.
 *
 * Mỗi batch dùng vùng nhớ mới, vì engine còn giữ tham chiếu tới vùng nhớ của batch trước.
 * Khi nguồn lỗi giữa batch, các dòng đã đọc được trả ra trước rồi mới báo lỗi ở lần đọc sau.
 */
private[nativeengine] class RowToArrowReader(
    allocator: BufferAllocator,
    rows: Iterator[InternalRow],
    schema: StructType,
    timeZoneId: String,
    maxRecords: Int,
    maxBytes: Long,
    numInputRows: SQLMetric)
  extends ArrowReader(allocator) {

  /** Lỗi gốc khi đọc dữ liệu của Spark, vì qua giao diện C chỉ còn lại chuỗi thông điệp. */
  var failure: Option[Throwable] = None

  override def loadNextBatch(): Boolean = {
    try {
      // Bộ lọc có thể loại hết dữ liệu rất lâu mà không trả batch nào, nên kiểm tra huỷ ở đây.
      Option(TaskContext.get()).foreach(_.killTaskIfInterrupted())
      failure.foreach(e => throw e)
      rows.hasNext && {
        writeBatch()
        true
      }
    } catch {
      // Bắt cả Error để không có ngoại lệ nào đi thẳng qua ranh giới C
      case e: Throwable =>
        failure = Some(e)
        throw new IOException(e.toString, e)
    }
  }

  private def writeBatch(): Unit = {
    // Tạo writer mới sẽ cấp phát lại bộ nhớ cho mọi vector
    val writer = ArrowWriter.create(getVectorSchemaRoot)
    var count = 0
    var row = rows.next()
    while (row != null) {
      writer.write(row)
      count += 1
      // Kiểm tra giới hạn trước khi đọc tiếp để không đọc thừa dòng của nguồn
      val full = count >= maxRecords || (maxBytes > 0 && writer.sizeInBytes() >= maxBytes)
      row = if (full) null else nextOrNull()
    }
    writer.finish()
    numInputRows.add(count)
  }

  /** Trả về null khi hết dữ liệu, hoặc khi nguồn lỗi và lỗi đó được giữ lại cho lần đọc sau. */
  private def nextOrNull(): InternalRow = {
    try {
      if (rows.hasNext) rows.next() else null
    } catch {
      case NonFatal(e) if !e.isInstanceOf[TaskKilledException] =>
        failure = Some(e)
        null
    }
  }

  override def bytesRead(): Long = 0L

  // Iterator của Spark do task quản lý, không có gì để đóng
  override protected def closeReadSource(): Unit = {}

  override protected def readSchema(): Schema =
    ArrowUtils.toArrowSchema(
      schema, timeZoneId, errorOnDuplicatedFieldNames = false, largeVarTypes = false)
}
