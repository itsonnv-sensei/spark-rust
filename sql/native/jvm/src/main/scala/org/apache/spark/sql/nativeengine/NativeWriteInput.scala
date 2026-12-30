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

import scala.reflect.ClassTag

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.ArrowReader

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.datasources.WriteFilesExec
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.vectorized.ColumnarBatch

/** Đầu vào của một task ghi: batch của đoạn Rust, hoặc dòng của toán tử Spark. */
private[nativeengine] sealed trait WriteInput {

  /** True khi partition không có dòng nào. */
  def isEmpty: Boolean

  /** Luồng Arrow đưa dữ liệu vào engine. */
  def reader(
      allocator: BufferAllocator,
      schema: StructType,
      timeZoneId: String,
      batchSize: Int,
      numInputRows: SQLMetric): ArrowReader with InputFailure
}

private final class BatchWriteInput(batches: Iterator[ColumnarBatch]) extends WriteInput {
  private val filled = batches.filter(_.numRows() > 0)

  override def isEmpty: Boolean = !filled.hasNext

  override def reader(
      allocator: BufferAllocator,
      schema: StructType,
      timeZoneId: String,
      batchSize: Int,
      numInputRows: SQLMetric): ArrowReader with InputFailure =
    new BatchToArrowReader(allocator, filled, schema, timeZoneId, batchSize, numInputRows)
}

private final class RowWriteInput(rows: Iterator[InternalRow], maxBytes: Long) extends WriteInput {

  override def isEmpty: Boolean = !rows.hasNext

  override def reader(
      allocator: BufferAllocator,
      schema: StructType,
      timeZoneId: String,
      batchSize: Int,
      numInputRows: SQLMetric): ArrowReader with InputFailure =
    new RowToArrowReader(
      allocator, rows, schema, timeZoneId, batchSize, maxBytes, numInputRows)
}

private[nativeengine] object WriteInput {

  /**
   * Nhận batch của Rust, hoặc dòng của Spark khi ước lượng dữ liệu đủ lớn để đáng đổi sang Arrow.
   * Batch cột khác của Spark vẫn để Spark ghi.
   */
  def accepts(write: WriteFilesExec): Boolean =
    BatchToArrowReader.producesArrow(write.child) ||
      (!write.child.supportsColumnar && worthConverting(write))

  private def worthConverting(write: WriteFilesExec): Boolean = {
    val minBytes = SQLConf.get.getConf(NativeEngineConf.PARQUET_WRITE_ROW_SOURCE_MIN_BYTES)
    write.child.logicalLink.orElse(write.logicalLink)
      .exists(_.stats.sizeInBytes >= BigInt(minBytes))
  }

  /** Mỗi partition của con thành đúng một đầu vào, con không có partition nào thì vẫn có một. */
  def of(child: SparkPlan, maxBytes: Long): RDD[WriteInput] = {
    if (child.supportsColumnar) {
      atLeastOne(child.executeColumnar()).mapPartitionsInternal { batches =>
        Iterator[WriteInput](new BatchWriteInput(batches))
      }
    } else {
      atLeastOne(child.execute()).mapPartitionsInternal { rows =>
        Iterator[WriteInput](new RowWriteInput(rows, maxBytes))
      }
    }
  }

  /** Như Spark, vẫn chạy một task để ghi file chỉ có schema. */
  private def atLeastOne[T: ClassTag](rdd: RDD[T]): RDD[T] =
    if (rdd.partitions.length == 0) rdd.sparkContext.parallelize(Seq.empty[T], 1) else rdd
}
