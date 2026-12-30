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
import scala.util.control.NonFatal

import org.apache.arrow.memory.{ArrowBuf, BufferAllocator}
import org.apache.arrow.vector.{VectorLoader, VectorSchemaRoot}
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.ipc.message.{ArrowFieldNode, ArrowRecordBatch}
import org.apache.arrow.vector.types.pojo.Schema
import org.apache.arrow.vector.util.OversizedAllocationException

import org.apache.spark.{SparkException, TaskContext, TaskKilledException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.SpecializedGetters
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.nativeengine.serde.CompositeTypes
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.types.UTF8String

/**
 * Đưa các dòng của Spark vào engine dưới dạng Arrow.
 *
 * Mỗi batch dùng vùng nhớ mới vì engine còn giữ batch trước. Nguồn lỗi giữa batch thì trả các
 * dòng đã đọc rồi mới báo lỗi.
 */
private[nativeengine] class RowToArrowReader(
    memory: BufferAllocator,
    rows: Iterator[InternalRow],
    schema: StructType,
    timeZoneId: String,
    maxRecords: Int,
    maxBytes: Long,
    numInputRows: SQLMetric)
  extends ArrowReader(memory) with InputFailure {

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
    val root = getVectorSchemaRoot
    // Trả vùng nhớ của batch trước khi cấp mới, engine vẫn giữ tham chiếu riêng của nó
    root.getFieldVectors.asScala.foreach(_.clear())
    val batch = new RowBatchBuilder(memory, schema, maxRecords)
    try {
      var row = rows.next()
      while (row != null) {
        batch.append(row)
        // Kiểm tra giới hạn trước khi đọc tiếp để không đọc thừa dòng của nguồn
        val full = batch.rowCount >= maxRecords ||
          (maxBytes > 0 && batch.sizeInBytes >= maxBytes)
        row = if (full) null else nextOrNull()
      }
      batch.loadInto(root)
      numInputRows.add(batch.rowCount)
    } finally {
      // Vector đã giữ tham chiếu riêng, còn khi lỗi thì đây là chỗ trả bộ nhớ
      batch.close()
    }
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
    EngineSchema.toArrow(schema, timeZoneId)
}

/**
 * Lược đồ Arrow dùng chung. Trường của STRUCT mang tên theo vị trí, vì Arrow ghép theo tên còn
 * tên trong Spark có thể trùng nhau.
 */
private[nativeengine] object EngineSchema {

  def toArrow(schema: StructType, timeZoneId: String): Schema = {
    val positional = StructType(schema.map(f => f.copy(dataType = rename(f.dataType))))
    ArrowUtils.toArrowSchema(
      positional, timeZoneId, errorOnDuplicatedFieldNames = false, largeVarTypes = false)
  }

  private def rename(dataType: DataType): DataType = dataType match {
    case ArrayType(element, containsNull) => ArrayType(rename(element), containsNull)
    case MapType(key, value, containsNull) => MapType(rename(key), rename(value), containsNull)
    case StructType(fields) =>
      StructType(fields.zipWithIndex.map { case (field, i) =>
        StructField(s"c$i", rename(field.dataType), field.nullable)
      })
    // Rust nhận INTERVAL và TIME dưới dạng số nguyên
    case _: YearMonthIntervalType => IntegerType
    case _: DayTimeIntervalType | _: TimeType => LongType
    case NullType => BooleanType
    case CompositeTypes(parts) => rename(StructType(parts.map(StructField("", _))))
    case other => other
  }
}

/** Gom các dòng của một batch vào bộ đệm Arrow. Chỉ cấp bộ nhớ từ dòng đầu tiên. */
private final class RowBatchBuilder(
    allocator: BufferAllocator,
    schema: StructType,
    maxRecords: Int) {

  private val columns: Array[RowColumnWriter] =
    schema.fields.map(field => RowColumnWriter(allocator, field.dataType))
  private val dynamicColumns: Array[RowColumnWriter] = columns.filter(_.isDynamic)
  // Số bitmap và số byte cố định mỗi dòng, dùng để tính kích thước batch
  private val bitmaps: Long = columns.map(_.bitmaps.toLong).sum
  private val fixedWidth: Long = columns.map(_.width.toLong).sum

  private var capacity = 0
  private var count = 0

  def rowCount: Int = count

  def append(row: InternalRow): Unit = {
    if (count == capacity) {
      grow()
    }
    var i = 0
    while (i < columns.length) {
      columns(i).write(row, i, count)
      i += 1
    }
    count += 1
  }

  /** Cùng công thức với tổng getBufferSizeFor của các vector Arrow. */
  def sizeInBytes: Long = {
    var bytes = bitmaps * ((count + 7L) / 8) + fixedWidth * count
    var i = 0
    while (i < dynamicColumns.length) {
      bytes += dynamicColumns(i).dynamicBytes(count)
      i += 1
    }
    bytes
  }

  private def grow(): Unit = {
    val wanted = math.min(maxRecords.toLong, math.max(4096L, capacity * 2L))
    val next = math.max(count + 1L, wanted).toInt
    columns.foreach(_.resize(next, count))
    capacity = next
  }

  /** Nạp vào root, vector nhận thêm tham chiếu và tự đặt số dòng, lastSet, writerIndex. */
  def loadInto(root: VectorSchemaRoot): Unit = {
    val nodes = columns.toSeq.flatMap(_.nodes(count))
    val buffers = columns.toSeq.flatMap(_.buffers)
    val batch = new ArrowRecordBatch(count, nodes.asJava, buffers.asJava)
    try {
      new VectorLoader(root).load(batch)
    } finally {
      batch.close()
    }
  }

  /** Lớp ghi cột đầu tiên. */
  def writerClass: Class[_] = columns.head.getClass

  /** Cấp đủ chỗ cho `rows` dòng rồi để `fill` ghi thẳng vào cột duy nhất. */
  def fillColumn(rows: Int)(fill: RowColumnWriter => Unit): Unit = {
    columns.head.resize(rows, 0)
    capacity = rows
    fill(columns.head)
    count = rows
  }

  def close(): Unit = columns.foreach(_.close())
}

/** Một bộ đệm Arrow tự nới. Phần chưa ghi luôn bằng 0. */
private final class GrowableBuffer(allocator: BufferAllocator) {
  private var buffer: ArrowBuf = _
  var address: Long = 0L
  var capacity: Long = 0L

  def get: ArrowBuf = buffer

  /** Cấp vùng mới trước rồi mới trả vùng cũ, nên lỗi cấp phát không làm mất vùng cũ. */
  def resize(size: Long, used: Long): Unit = {
    val next = allocator.buffer(math.max(size, 8L))
    val nextAddress = next.memoryAddress()
    val nextCapacity = next.capacity()
    val kept = if (buffer == null) 0L else used
    if (kept > 0) {
      Platform.copyMemory(null, address, null, nextAddress, kept)
    }
    Platform.setMemory(nextAddress + kept, 0.toByte, nextCapacity - kept)
    close()
    buffer = next
    address = nextAddress
    capacity = nextCapacity
  }

  def close(): Unit = {
    if (buffer != null) {
      buffer.close()
      buffer = null
    }
  }

  def setBit(index: Int): Unit = {
    val target = address + (index >> 3)
    val value = Platform.getByte(null, target) | (1 << (index & 7))
    Platform.putByte(null, target, value.toByte)
  }
}

/** Bộ ghi một cột. width là số byte cố định mỗi dòng, bitmaps là số bitmap của cột. */
private sealed abstract class RowColumnWriter(allocator: BufferAllocator) {
  protected val validity = new GrowableBuffer(allocator)
  var nullCount = 0

  def width: Int = 0
  def bitmaps: Int = 1

  /** Có phần dữ liệu dài ngắn tuỳ giá trị hay không. */
  def isDynamic: Boolean = false

  /** Số byte ngoài width và bitmap khi cột có count dòng. */
  def dynamicBytes(count: Int): Long = 0L

  final def sizeInBytes(count: Int): Long =
    bitmaps * ((count + 7L) / 8) + width.toLong * count + dynamicBytes(count)

  final def write(row: SpecializedGetters, ordinal: Int, index: Int): Unit = {
    if (!row.isNullAt(ordinal) && writeValue(row, ordinal, index)) {
      validity.setBit(index)
    } else {
      appendNull(index)
    }
  }

  final def appendNull(index: Int): Unit = {
    nullCount += 1
    writeNull(index)
  }

  /** Trả về false khi giá trị phải thành null. */
  protected def writeValue(row: SpecializedGetters, ordinal: Int, index: Int): Boolean

  // Bộ đệm mới đã bằng 0 nên mặc định không cần ghi gì
  protected def writeNull(index: Int): Unit = {}

  def resize(rows: Int, used: Int): Unit = validity.resize((rows + 7L) / 8, (used + 7L) / 8)

  /** Cột này rồi tới các cột con, theo đúng thứ tự của bố cục Arrow. */
  def nodes(count: Int): Seq[ArrowFieldNode] = Seq(new ArrowFieldNode(count, nullCount))

  /** Các bộ đệm theo cùng thứ tự với nodes. */
  def buffers: Seq[ArrowBuf]

  def close(): Unit = validity.close()
}

/** Bộ ghi có hàm `put(index, value)` nhận thẳng giá trị khác null, dùng cho `HostLoop`. */
private trait DirectColumnWriter

private object RowColumnWriter {
  def apply(allocator: BufferAllocator, dataType: DataType): RowColumnWriter = dataType match {
    case BooleanType | NullType => new BooleanColumnWriter(allocator)
    case ByteType => new ByteColumnWriter(allocator)
    case ShortType => new ShortColumnWriter(allocator)
    case IntegerType | DateType | _: YearMonthIntervalType => new IntColumnWriter(allocator)
    case LongType | TimestampType | TimestampNTZType | _: DayTimeIntervalType | _: TimeType =>
      new LongColumnWriter(allocator)
    case FloatType => new FloatColumnWriter(allocator)
    case DoubleType => new DoubleColumnWriter(allocator)
    case decimal: DecimalType =>
      new DecimalColumnWriter(allocator, decimal.precision, decimal.scale)
    case _: StringType => new StringColumnWriter(allocator)
    case BinaryType => new BinaryColumnWriter(allocator)
    case ArrayType(elementType, _) =>
      new ArrayColumnWriter(allocator, RowColumnWriter(allocator, elementType))
    case MapType(keyType, valueType, _) =>
      new MapColumnWriter(
        allocator, RowColumnWriter(allocator, keyType), RowColumnWriter(allocator, valueType))
    case StructType(fields) =>
      new StructColumnWriter(allocator, fields.map(f => RowColumnWriter(allocator, f.dataType)))
    case CompositeTypes(parts) =>
      new CompositeColumnWriter(
        allocator, dataType, parts.map(RowColumnWriter(allocator, _)).toArray)
    case other => throw SparkException.internalError(
      s"Engine native không nhận kiểu ${other.catalogString}")
  }
}

/** BOOLEAN lưu mỗi giá trị một bit. */
private final class BooleanColumnWriter(allocator: BufferAllocator)
  extends RowColumnWriter(allocator) with DirectColumnWriter {
  private val values = new GrowableBuffer(allocator)

  override def bitmaps: Int = 2

  override protected def writeValue(row: SpecializedGetters, ordinal: Int, index: Int): Boolean = {
    if (row.getBoolean(ordinal)) {
      values.setBit(index)
    }
    true
  }

  def put(index: Int, value: Boolean): Unit = {
    if (value) {
      values.setBit(index)
    }
    validity.setBit(index)
  }

  override def resize(rows: Int, used: Int): Unit = {
    super.resize(rows, used)
    values.resize((rows + 7L) / 8, (used + 7L) / 8)
  }

  override def buffers: Seq[ArrowBuf] = Seq(validity.get, values.get)

  override def close(): Unit = {
    super.close()
    values.close()
  }
}

/** Cột có độ rộng cố định tính theo byte. */
private sealed abstract class FixedColumnWriter(
    allocator: BufferAllocator,
    override val width: Int)
  extends RowColumnWriter(allocator) with DirectColumnWriter {
  protected val values = new GrowableBuffer(allocator)

  protected final def target(index: Int): Long = values.address + index.toLong * width

  override def resize(rows: Int, used: Int): Unit = {
    super.resize(rows, used)
    values.resize(rows.toLong * width, used.toLong * width)
  }

  override def buffers: Seq[ArrowBuf] = Seq(validity.get, values.get)

  override def close(): Unit = {
    super.close()
    values.close()
  }
}

private final class ByteColumnWriter(allocator: BufferAllocator)
  extends FixedColumnWriter(allocator, 1) {
  override protected def writeValue(row: SpecializedGetters, ordinal: Int, index: Int): Boolean = {
    Platform.putByte(null, target(index), row.getByte(ordinal))
    true
  }

  def put(index: Int, value: Byte): Unit = {
    Platform.putByte(null, target(index), value)
    validity.setBit(index)
  }
}

private final class ShortColumnWriter(allocator: BufferAllocator)
  extends FixedColumnWriter(allocator, 2) {
  override protected def writeValue(row: SpecializedGetters, ordinal: Int, index: Int): Boolean = {
    Platform.putShort(null, target(index), row.getShort(ordinal))
    true
  }

  def put(index: Int, value: Short): Unit = {
    Platform.putShort(null, target(index), value)
    validity.setBit(index)
  }
}

private final class IntColumnWriter(allocator: BufferAllocator)
  extends FixedColumnWriter(allocator, 4) {
  override protected def writeValue(row: SpecializedGetters, ordinal: Int, index: Int): Boolean = {
    Platform.putInt(null, target(index), row.getInt(ordinal))
    true
  }

  def put(index: Int, value: Int): Unit = {
    Platform.putInt(null, target(index), value)
    validity.setBit(index)
  }
}

private final class LongColumnWriter(allocator: BufferAllocator)
  extends FixedColumnWriter(allocator, 8) {
  override protected def writeValue(row: SpecializedGetters, ordinal: Int, index: Int): Boolean = {
    Platform.putLong(null, target(index), row.getLong(ordinal))
    true
  }

  def put(index: Int, value: Long): Unit = {
    Platform.putLong(null, target(index), value)
    validity.setBit(index)
  }
}

private final class FloatColumnWriter(allocator: BufferAllocator)
  extends FixedColumnWriter(allocator, 4) {
  override protected def writeValue(row: SpecializedGetters, ordinal: Int, index: Int): Boolean = {
    Platform.putFloat(null, target(index), row.getFloat(ordinal))
    true
  }

  def put(index: Int, value: Float): Unit = {
    Platform.putFloat(null, target(index), value)
    validity.setBit(index)
  }
}

private final class DoubleColumnWriter(allocator: BufferAllocator)
  extends FixedColumnWriter(allocator, 8) {
  override protected def writeValue(row: SpecializedGetters, ordinal: Int, index: Int): Boolean = {
    Platform.putDouble(null, target(index), row.getDouble(ordinal))
    true
  }

  def put(index: Int, value: Double): Unit = {
    Platform.putDouble(null, target(index), value)
    validity.setBit(index)
  }
}

/** DECIMAL là số nguyên 128 bit little endian. Vượt precision thì thành null. */
private final class DecimalColumnWriter(allocator: BufferAllocator, precision: Int, scale: Int)
  extends FixedColumnWriter(allocator, 16) {
  override protected def writeValue(row: SpecializedGetters, ordinal: Int, index: Int): Boolean =
    store(index, row.getDecimal(ordinal, precision, scale))

  def put(index: Int, value: Decimal): Unit =
    if (store(index, value)) {
      validity.setBit(index)
    } else {
      appendNull(index)
    }

  private def store(index: Int, decimal: Decimal): Boolean = {
    val fits = decimal.changePrecision(precision, scale)
    if (fits) {
      val address = target(index)
      if (precision <= Decimal.MAX_LONG_DIGITS) {
        val unscaled = decimal.toUnscaledLong
        Platform.putLong(null, address, unscaled)
        Platform.putLong(null, address + 8, unscaled >> 63)
      } else {
        val unscaled = decimal.toJavaBigDecimal.unscaledValue()
        Platform.putLong(null, address, unscaled.longValue())
        Platform.putLong(null, address + 8, unscaled.shiftRight(64).longValue())
      }
    }
    fits
  }
}

/** Cột chuỗi và nhị phân, gồm bitmap, mảng offset 32 bit và vùng dữ liệu. */
private sealed abstract class VariableColumnWriter(allocator: BufferAllocator)
  extends RowColumnWriter(allocator) with DirectColumnWriter {
  private val offsets = new GrowableBuffer(allocator)
  private val data = new GrowableBuffer(allocator)
  private var dataBytes = 0L

  override def isDynamic: Boolean = true

  override def dynamicBytes(count: Int): Long = 4L * (count + 1) + dataBytes

  /** Giữ chỗ cho length byte và trả địa chỉ để chép vào. */
  protected final def reserve(length: Int): Long = {
    val needed = dataBytes + length
    if (needed > data.capacity) {
      if (needed > Int.MaxValue) {
        throw new OversizedAllocationException(s"Cột vượt quá ${Int.MaxValue} byte trong một batch")
      }
      data.resize(math.max(needed, math.min(data.capacity * 2, Int.MaxValue.toLong)), dataBytes)
    }
    data.address + dataBytes
  }

  /** Ghi offset cuối của dòng index sau khi đã chép length byte. */
  protected final def commit(index: Int, length: Int): Unit = {
    dataBytes += length
    Platform.putInt(null, offsets.address + 4L * (index + 1), dataBytes.toInt)
  }

  override protected def writeNull(index: Int): Unit = commit(index, 0)

  override def resize(rows: Int, used: Int): Unit = {
    super.resize(rows, used)
    offsets.resize(4L * (rows + 1L), 4L * (used + 1L))
    if (data.capacity == 0) {
      data.resize(rows * 8L, 0L)
    }
  }

  override def buffers: Seq[ArrowBuf] = Seq(validity.get, offsets.get, data.get)

  override def close(): Unit = {
    super.close()
    offsets.close()
    data.close()
  }
}

private final class StringColumnWriter(allocator: BufferAllocator)
  extends VariableColumnWriter(allocator) {
  override protected def writeValue(row: SpecializedGetters, ordinal: Int, index: Int): Boolean = {
    store(index, row.getUTF8String(ordinal))
    true
  }

  def put(index: Int, value: UTF8String): Unit = {
    store(index, value)
    validity.setBit(index)
  }

  private def store(index: Int, value: UTF8String): Unit = {
    val length = value.numBytes()
    value.writeToMemory(null, reserve(length))
    commit(index, length)
  }
}

private final class BinaryColumnWriter(allocator: BufferAllocator)
  extends VariableColumnWriter(allocator) {
  override protected def writeValue(row: SpecializedGetters, ordinal: Int, index: Int): Boolean = {
    store(index, row.getBinary(ordinal))
    true
  }

  def put(index: Int, value: Array[Byte]): Unit = {
    store(index, value)
    validity.setBit(index)
  }

  private def store(index: Int, value: Array[Byte]): Unit = {
    Platform.copyMemory(
      value, Platform.BYTE_ARRAY_OFFSET, null, reserve(value.length), value.length)
    commit(index, value.length)
  }
}

/** Offset của ARRAY và MAP, cùng số phần tử đã ghi vào các cột con. */
private sealed abstract class RepeatedColumnWriter(allocator: BufferAllocator)
  extends RowColumnWriter(allocator) {
  private val offsets = new GrowableBuffer(allocator)
  private var childCapacity = 0
  protected var childCount = 0

  /** Các cột con có cùng số phần tử. */
  protected def children: Seq[RowColumnWriter]

  override def isDynamic: Boolean = true

  override def dynamicBytes(count: Int): Long =
    4L * (count + 1) + children.map(_.sizeInBytes(childCount)).sum

  /** Bảo đảm các cột con chứa thêm được length phần tử. */
  protected final def reserve(length: Int): Unit = {
    val needed = childCount.toLong + length
    if (needed > childCapacity) {
      if (needed > Int.MaxValue) {
        throw new OversizedAllocationException(
          s"Cột vượt quá ${Int.MaxValue} phần tử trong một batch")
      }
      resizeChildren(math.max(needed, math.min(childCapacity * 2L, Int.MaxValue.toLong)).toInt)
    }
  }

  private def resizeChildren(capacity: Int): Unit = {
    children.foreach(_.resize(capacity, childCount))
    childCapacity = capacity
  }

  protected final def commit(index: Int, length: Int): Unit = {
    childCount += length
    Platform.putInt(null, offsets.address + 4L * (index + 1), childCount)
  }

  override protected def writeNull(index: Int): Unit = commit(index, 0)

  override def resize(rows: Int, used: Int): Unit = {
    super.resize(rows, used)
    offsets.resize(4L * (rows + 1L), 4L * (used + 1L))
    if (childCapacity == 0) {
      resizeChildren(rows)
    }
  }

  override def buffers: Seq[ArrowBuf] = Seq(validity.get, offsets.get)

  override def close(): Unit = {
    super.close()
    offsets.close()
    children.foreach(_.close())
  }
}

private final class ArrayColumnWriter(allocator: BufferAllocator, element: RowColumnWriter)
  extends RepeatedColumnWriter(allocator) {
  override protected val children: Seq[RowColumnWriter] = Seq(element)

  override protected def writeValue(
      row: SpecializedGetters, ordinal: Int, index: Int): Boolean = {
    val array = row.getArray(ordinal)
    val length = array.numElements()
    reserve(length)
    var i = 0
    while (i < length) {
      element.write(array, i, childCount + i)
      i += 1
    }
    commit(index, length)
    true
  }

  override def nodes(count: Int): Seq[ArrowFieldNode] =
    super.nodes(count) ++ element.nodes(childCount)

  override def buffers: Seq[ArrowBuf] = super.buffers ++ element.buffers
}

/** MAP trong Arrow là danh sách các struct gồm khoá và giá trị. */
private final class MapColumnWriter(
    allocator: BufferAllocator,
    key: RowColumnWriter,
    value: RowColumnWriter)
  extends RepeatedColumnWriter(allocator) {
  private val entries = new StructColumnWriter(allocator, Array(key, value))
  override protected val children: Seq[RowColumnWriter] = Seq(entries)

  override protected def writeValue(
      row: SpecializedGetters, ordinal: Int, index: Int): Boolean = {
    val map = row.getMap(ordinal)
    val keys = map.keyArray()
    val values = map.valueArray()
    val length = map.numElements()
    reserve(length)
    var i = 0
    while (i < length) {
      entries.markValid(childCount + i)
      key.write(keys, i, childCount + i)
      value.write(values, i, childCount + i)
      i += 1
    }
    commit(index, length)
    true
  }

  override def nodes(count: Int): Seq[ArrowFieldNode] =
    super.nodes(count) ++ entries.nodes(childCount)

  override def buffers: Seq[ArrowBuf] = super.buffers ++ entries.buffers
}

private class StructColumnWriter(
    allocator: BufferAllocator,
    fields: Array[RowColumnWriter])
  extends RowColumnWriter(allocator) {
  private val dynamicFields = fields.filter(_.isDynamic)

  override val width: Int = fields.map(_.width).sum
  override val bitmaps: Int = 1 + fields.map(_.bitmaps).sum
  override val isDynamic: Boolean = dynamicFields.nonEmpty
  override def dynamicBytes(count: Int): Long = dynamicFields.map(_.dynamicBytes(count)).sum

  /** Dòng khác null mà các trường do nơi gọi tự ghi. */
  final def markValid(index: Int): Unit = validity.setBit(index)

  protected def read(row: SpecializedGetters, ordinal: Int): SpecializedGetters =
    row.getStruct(ordinal, fields.length)

  override protected def writeValue(
      row: SpecializedGetters, ordinal: Int, index: Int): Boolean = {
    val struct = read(row, ordinal)
    var i = 0
    while (i < fields.length) {
      fields(i).write(struct, i, index)
      i += 1
    }
    true
  }

  // Trường của dòng null vẫn phải có chỗ, vì mọi cột con dài bằng cột cha
  override protected def writeNull(index: Int): Unit = fields.foreach(_.appendNull(index))

  override def resize(rows: Int, used: Int): Unit = {
    super.resize(rows, used)
    fields.foreach(_.resize(rows, used))
  }

  override def nodes(count: Int): Seq[ArrowFieldNode] =
    super.nodes(count) ++ fields.toSeq.flatMap(_.nodes(count))

  override def buffers: Seq[ArrowBuf] = validity.get +: fields.toSeq.flatMap(_.buffers)

  override def close(): Unit = {
    super.close()
    fields.foreach(_.close())
  }
}

/** INTERVAL lịch, timestamp nano giây và VARIANT, tách từng giá trị thành các trường. */
private final class CompositeColumnWriter(
    allocator: BufferAllocator,
    dataType: DataType,
    fields: Array[RowColumnWriter])
  extends StructColumnWriter(allocator, fields) {

  override protected def read(row: SpecializedGetters, ordinal: Int): SpecializedGetters = {
    val value = dataType match {
      case CalendarIntervalType => row.getInterval(ordinal)
      case _: VariantType => row.getVariant(ordinal)
      case _: TimestampNTZNanosType => row.getTimestampNTZNanos(ordinal)
      case _ => row.getTimestampLTZNanos(ordinal)
    }
    CompositeTypes.split(value).get
  }
}
