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
import scala.reflect.ClassTag

import org.apache.arrow.memory.{ArrowBuf, BufferAllocator}
import org.apache.arrow.vector.{VectorLoader, VectorSchemaRoot}
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.ipc.message.{ArrowFieldNode, ArrowRecordBatch}
import org.apache.arrow.vector.types.pojo.Schema
import org.apache.arrow.vector.util.OversizedAllocationException

import org.apache.spark.TaskContext
import org.apache.spark.sql.execution.{FileSourceScanExec, InputAdapter, SparkPlan, UnionExec}
import org.apache.spark.sql.execution.adaptive.TableCacheQueryStageExec
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.{ColumnarArray, ColumnarBatch, ColumnVector}
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.types.UTF8String

/**
 * Chép batch cột của các bước quét Spark sang Arrow, không đi qua dòng.
 *
 * Trình đọc dùng lại vector sau mỗi batch, nên chỉ xin batch mới khi đã chép hết batch cũ.
 * Giới hạn số dòng và số byte mỗi batch giống RowToArrowReader.
 */
private[nativeengine] class VectorToArrowReader(
    memory: BufferAllocator,
    batches: Iterator[ColumnarBatch],
    schema: StructType,
    timeZoneId: String,
    maxRecords: Int,
    maxBytes: Long,
    numInputRows: SQLMetric)
  extends ArrowReader(memory) with InputFailure {

  var failure: Option[Throwable] = None

  // Batch của Spark đang chép dở và dòng kế tiếp cần chép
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
    // Engine còn giữ tham chiếu tới vùng nhớ cũ nên mỗi batch dùng vùng mới
    root.getFieldVectors.asScala.foreach(_.clear())
    while (pending == null && batches.hasNext) {
      val batch = batches.next()
      if (batch.numRows() > 0) {
        pending = batch
        position = 0
      } else {
        batch.closeIfFreeable()
      }
    }
    pending != null && {
      writeBatch(root)
      true
    }
  }

  private def writeBatch(root: VectorSchemaRoot): Unit = {
    val maxLength = math.min(pending.numRows() - position, maxRecords)
    val columns = new Array[ColumnCopier](schema.length)
    try {
      var i = 0
      while (i < columns.length) {
        columns(i) = ColumnCopier(
          memory, schema(i).dataType, pending.column(i), pending.numRows(), maxLength)
        i += 1
      }
      val length = chooseLength(columns, maxLength)
      columns.foreach(_.finish(position, length))
      load(root, columns, length)
      numInputRows.add(length)
      position += length
    } finally {
      // Vector của root đã giữ tham chiếu riêng, khi lỗi thì đây là chỗ trả bộ nhớ
      columns.foreach(column => if (column != null) column.close())
    }
    if (position >= pending.numRows()) {
      pending.closeIfFreeable()
      pending = null
    }
  }

  /** Số dòng của batch, tính cả dòng làm chạm giới hạn byte. */
  private def chooseLength(columns: Array[ColumnCopier], maxLength: Int): Int = {
    def size(count: Int): Long = {
      var bytes = 0L
      var i = 0
      while (i < columns.length) {
        bytes += columns(i).sizeInBytes(count)
        i += 1
      }
      bytes
    }

    val dynamic = columns.filter(_.isDynamic)
    if (dynamic.nonEmpty) {
      // Cột dài ngắn tuỳ giá trị phải đọc từng dòng mới biết kích thước
      var count = 0
      var full = false
      while (!full) {
        var i = 0
        while (i < dynamic.length) {
          dynamic(i).collect(position + count, count)
          i += 1
        }
        count += 1
        full = count >= maxLength || (maxBytes > 0 && size(count) >= maxBytes)
      }
      count
    } else if (maxBytes > 0 && size(maxLength) >= maxBytes) {
      // Chỉ có cột cố định thì tìm nhị phân số dòng đầu tiên chạm giới hạn
      var low = 1
      var high = maxLength
      while (low < high) {
        val middle = (low + high) >>> 1
        if (size(middle) >= maxBytes) high = middle else low = middle + 1
      }
      low
    } else {
      maxLength
    }
  }

  private def load(root: VectorSchemaRoot, columns: Array[ColumnCopier], length: Int): Unit = {
    val nodes = columns.toSeq.flatMap(_.nodes(length))
    val buffers = columns.toSeq.flatMap(_.buffers)
    val batch = new ArrowRecordBatch(length, nodes.asJava, buffers.asJava)
    try {
      new VectorLoader(root).load(batch)
    } finally {
      batch.close()
    }
  }

  override def bytesRead(): Long = 0L

  // Nguồn do task quản lý, không có gì để đóng
  override protected def closeReadSource(): Unit = {}

  override protected def readSchema(): Schema = EngineSchema.toArrow(schema, timeZoneId)
}

private[nativeengine] object VectorToArrowReader {

  /** Bên dưới là bước quét trả batch cột chép được. */
  def accepts(plan: SparkPlan): Boolean = plan match {
    // Cột CHAR, VARCHAR chuẩn hoá lúc đọc có thể báo lỗi theo dòng nên để đi đường dòng
    case scan: FileSourceScanExec => scan.supportsColumnar && scan.normalization.isEmpty
    case scan: BatchScanExec => scan.supportsColumnar
    case scan: InMemoryTableScanExec => scan.supportsColumnar
    case stage: TableCacheQueryStageExec => accepts(stage.plan)
    case adapter: InputAdapter => accepts(adapter.child)
    case union: UnionExec => union.supportsColumnar && union.children.forall(accepts)
    case _ => false
  }
}

/** Chép một cột. Cột dài ngắn tuỳ giá trị được gom từng dòng bằng collect trước khi finish. */
private sealed abstract class ColumnCopier {
  def isDynamic: Boolean = false

  /** Kích thước theo cùng công thức của RowBatchBuilder khi cột có count dòng. */
  def sizeInBytes(count: Int): Long

  def collect(row: Int, index: Int): Unit = {}

  /** Hoàn tất length dòng bắt đầu từ dòng start của vector nguồn. */
  def finish(start: Int, length: Int): Unit

  def nodes(length: Int): Seq[ArrowFieldNode]

  def buffers: Seq[ArrowBuf]

  def close(): Unit
}

private object ColumnCopier {
  def apply(
      allocator: BufferAllocator,
      dataType: DataType,
      source: ColumnVector,
      numRows: Int,
      maxLength: Int): ColumnCopier = dataType match {
    case BooleanType => new BooleanCopier(allocator, source)
    case ByteType => new ByteCopier(allocator, source)
    case ShortType => new ShortCopier(allocator, source)
    case IntegerType | DateType | _: YearMonthIntervalType => new IntCopier(allocator, source)
    case LongType | TimestampType | TimestampNTZType | _: DayTimeIntervalType | _: TimeType =>
      new LongCopier(allocator, source)
    case FloatType => new FloatCopier(allocator, source)
    case DoubleType => new DoubleCopier(allocator, source)
    case _: StringType => new StringCopier(allocator, source, maxLength)
    case BinaryType => new BinaryCopier(allocator, source, maxLength)
    // DECIMAL và kiểu lồng đọc qua ColumnarArray, đúng như cách Spark đọc từng dòng
    case _ => new WriterCopier(
      RowColumnWriter(allocator, dataType), new ColumnarArray(source, 0, numRows), maxLength)
  }
}

/** Cột độ rộng cố định. Không có null thì chép cả dải bằng một lần gọi vector. */
private sealed abstract class PrimitiveCopier(
    allocator: BufferAllocator,
    source: ColumnVector,
    width: Int)
  extends ColumnCopier {

  private val validity = new GrowableBuffer(allocator)
  protected val values = new GrowableBuffer(allocator)
  private var nullCount = 0

  protected def valueBytes(count: Int): Long = width.toLong * count

  /** Chép một giá trị khác null. */
  protected def put(row: Int, index: Int): Unit

  /** Chép cả dải khi vector không có null. */
  protected def copyAll(start: Int, length: Int): Unit

  override def sizeInBytes(count: Int): Long = (count + 7L) / 8 + valueBytes(count)

  override def finish(start: Int, length: Int): Unit = {
    validity.resize((length + 7L) / 8, 0L)
    values.resize(valueBytes(length), 0L)
    if (source.hasNull) {
      // Không dùng hàm đọc theo dải vì có vector ném lỗi ở ô null
      var i = 0
      while (i < length) {
        if (source.isNullAt(start + i)) {
          nullCount += 1
        } else {
          validity.setBit(i)
          put(start + i, i)
        }
        i += 1
      }
    } else {
      Platform.setMemory(validity.address, -1.toByte, length / 8L)
      var i = length & ~7
      while (i < length) {
        validity.setBit(i)
        i += 1
      }
      copyAll(start, length)
    }
  }

  override def nodes(length: Int): Seq[ArrowFieldNode] =
    Seq(new ArrowFieldNode(length, nullCount))

  override def buffers: Seq[ArrowBuf] = Seq(validity.get, values.get)

  override def close(): Unit = {
    validity.close()
    values.close()
  }
}

/** BOOLEAN lưu mỗi giá trị một bit. */
private final class BooleanCopier(allocator: BufferAllocator, source: ColumnVector)
  extends PrimitiveCopier(allocator, source, 0) {

  override protected def valueBytes(count: Int): Long = (count + 7L) / 8

  override protected def put(row: Int, index: Int): Unit = {
    if (source.getBoolean(row)) {
      values.setBit(index)
    }
  }

  override protected def copyAll(start: Int, length: Int): Unit = {
    val data = source.getBooleans(start, length)
    var i = 0
    while (i < length) {
      if (data(i)) {
        values.setBit(i)
      }
      i += 1
    }
  }
}

private final class ByteCopier(allocator: BufferAllocator, source: ColumnVector)
  extends PrimitiveCopier(allocator, source, 1) {

  override protected def put(row: Int, index: Int): Unit =
    Platform.putByte(null, values.address + index, source.getByte(row))

  override protected def copyAll(start: Int, length: Int): Unit =
    Platform.copyMemory(source.getBytes(start, length), Platform.BYTE_ARRAY_OFFSET,
      null, values.address, length)
}

private final class ShortCopier(allocator: BufferAllocator, source: ColumnVector)
  extends PrimitiveCopier(allocator, source, 2) {

  override protected def put(row: Int, index: Int): Unit =
    Platform.putShort(null, values.address + 2L * index, source.getShort(row))

  override protected def copyAll(start: Int, length: Int): Unit =
    Platform.copyMemory(source.getShorts(start, length), Platform.SHORT_ARRAY_OFFSET,
      null, values.address, 2L * length)
}

private final class IntCopier(allocator: BufferAllocator, source: ColumnVector)
  extends PrimitiveCopier(allocator, source, 4) {

  override protected def put(row: Int, index: Int): Unit =
    Platform.putInt(null, values.address + 4L * index, source.getInt(row))

  override protected def copyAll(start: Int, length: Int): Unit =
    Platform.copyMemory(source.getInts(start, length), Platform.INT_ARRAY_OFFSET,
      null, values.address, 4L * length)
}

private final class LongCopier(allocator: BufferAllocator, source: ColumnVector)
  extends PrimitiveCopier(allocator, source, 8) {

  override protected def put(row: Int, index: Int): Unit =
    Platform.putLong(null, values.address + 8L * index, source.getLong(row))

  override protected def copyAll(start: Int, length: Int): Unit =
    Platform.copyMemory(source.getLongs(start, length), Platform.LONG_ARRAY_OFFSET,
      null, values.address, 8L * length)
}

private final class FloatCopier(allocator: BufferAllocator, source: ColumnVector)
  extends PrimitiveCopier(allocator, source, 4) {

  override protected def put(row: Int, index: Int): Unit =
    Platform.putFloat(null, values.address + 4L * index, source.getFloat(row))

  override protected def copyAll(start: Int, length: Int): Unit =
    Platform.copyMemory(source.getFloats(start, length), Platform.FLOAT_ARRAY_OFFSET,
      null, values.address, 4L * length)
}

private final class DoubleCopier(allocator: BufferAllocator, source: ColumnVector)
  extends PrimitiveCopier(allocator, source, 8) {

  override protected def put(row: Int, index: Int): Unit =
    Platform.putDouble(null, values.address + 8L * index, source.getDouble(row))

  override protected def copyAll(start: Int, length: Int): Unit =
    Platform.copyMemory(source.getDoubles(start, length), Platform.DOUBLE_ARRAY_OFFSET,
      null, values.address, 8L * length)
}

/** STRING và BINARY. Gom giá trị và cộng độ dài trước, rồi cấp bộ đệm đúng cỡ. */
private sealed abstract class BytesCopier[T <: AnyRef: ClassTag](
    allocator: BufferAllocator,
    source: ColumnVector,
    maxLength: Int)
  extends ColumnCopier {

  private val validity = new GrowableBuffer(allocator)
  private val offsets = new GrowableBuffer(allocator)
  private val data = new GrowableBuffer(allocator)
  // Giá trị có thể trỏ vào vùng của vector, chỉ giữ tới khi chép xong batch
  private val values = new Array[T](maxLength)
  private var dataBytes = 0L
  private var nullCount = 0

  protected def read(row: Int): T

  protected def byteLength(value: T): Int

  protected def copy(value: T, address: Long): Unit

  override def isDynamic: Boolean = true

  override def sizeInBytes(count: Int): Long = (count + 7L) / 8 + 4L * (count + 1) + dataBytes

  override def collect(row: Int, index: Int): Unit = {
    if (!source.isNullAt(row)) {
      val value = read(row)
      values(index) = value
      dataBytes += byteLength(value)
      if (dataBytes > Int.MaxValue) {
        throw new OversizedAllocationException(
          s"Cột vượt quá ${Int.MaxValue} byte trong một batch")
      }
    }
  }

  // Giá trị đã gom theo chỉ số trong batch nên không cần start
  override def finish(start: Int, length: Int): Unit = {
    validity.resize((length + 7L) / 8, 0L)
    offsets.resize(4L * (length + 1L), 0L)
    data.resize(dataBytes, 0L)
    var position = 0
    var i = 0
    while (i < length) {
      val value = values(i)
      if (value == null) {
        nullCount += 1
      } else {
        validity.setBit(i)
        copy(value, data.address + position)
        position += byteLength(value)
      }
      Platform.putInt(null, offsets.address + 4L * (i + 1), position)
      i += 1
    }
  }

  override def nodes(length: Int): Seq[ArrowFieldNode] =
    Seq(new ArrowFieldNode(length, nullCount))

  override def buffers: Seq[ArrowBuf] = Seq(validity.get, offsets.get, data.get)

  override def close(): Unit = {
    validity.close()
    offsets.close()
    data.close()
  }
}

private final class StringCopier(
    allocator: BufferAllocator,
    source: ColumnVector,
    maxLength: Int)
  extends BytesCopier[UTF8String](allocator, source, maxLength) {

  override protected def read(row: Int): UTF8String = source.getUTF8String(row)

  override protected def byteLength(value: UTF8String): Int = value.numBytes()

  override protected def copy(value: UTF8String, address: Long): Unit =
    value.writeToMemory(null, address)
}

private final class BinaryCopier(
    allocator: BufferAllocator,
    source: ColumnVector,
    maxLength: Int)
  extends BytesCopier[Array[Byte]](allocator, source, maxLength) {

  override protected def read(row: Int): Array[Byte] = source.getBinary(row)

  override protected def byteLength(value: Array[Byte]): Int = value.length

  override protected def copy(value: Array[Byte], address: Long): Unit =
    Platform.copyMemory(value, Platform.BYTE_ARRAY_OFFSET, null, address, value.length)
}

/** Ghi bằng bộ ghi theo dòng, đọc vector qua ColumnarArray. */
private final class WriterCopier(
    writer: RowColumnWriter,
    rows: ColumnarArray,
    maxLength: Int)
  extends ColumnCopier {

  private var capacity = 0

  override def isDynamic: Boolean = writer.isDynamic

  override def sizeInBytes(count: Int): Long = writer.sizeInBytes(count)

  override def collect(row: Int, index: Int): Unit = {
    if (index == capacity) {
      capacity = math.min(maxLength.toLong, math.max(64L, capacity * 2L)).toInt
      writer.resize(capacity, index)
    }
    writer.write(rows, row, index)
  }

  override def finish(start: Int, length: Int): Unit = {
    // Cột dài ngắn tuỳ giá trị đã ghi xong trong collect
    if (!writer.isDynamic) {
      writer.resize(length, 0)
      var i = 0
      while (i < length) {
        writer.write(rows, start + i, i)
        i += 1
      }
    }
  }

  override def nodes(length: Int): Seq[ArrowFieldNode] = writer.nodes(length)

  override def buffers: Seq[ArrowBuf] = writer.buffers

  override def close(): Unit = writer.close()
}
