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

import java.io._
import java.nio.{ByteBuffer, ByteOrder}
import java.nio.channels.Channels

import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag

import org.apache.arrow.flatbuf.{Message, RecordBatch}
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.{VectorLoader, VectorSchemaRoot}
import org.apache.arrow.vector.ipc.ReadChannel
import org.apache.arrow.vector.ipc.message.MessageSerializer

import org.apache.spark._
import org.apache.spark.executor.TempShuffleReadMetrics
import org.apache.spark.rdd.{RDD, ShuffleReducePartitionMapping}
import org.apache.spark.serializer.{DeserializationStream, SerializationStream, Serializer}
import org.apache.spark.serializer.SerializerInstance
import org.apache.spark.shuffle.checksum.RowBasedChecksum
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.execution.{CoalescedMapperPartitionSpec, CoalescedPartitioner}
import org.apache.spark.sql.execution.{CoalescedPartitionSpec, PartialMapperPartitionSpec}
import org.apache.spark.sql.execution.{PartialReducerPartitionSpec, ShufflePartitionSpec}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLShuffleReadMetricsReporter}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.apache.spark.util.{NextIterator, TaskInputThreads, Utils}

/** Một thông điệp Arrow của shuffle, kèm XOR và tổng băm của các dòng bên trong. */
private[nativeengine] class Payload(val bytes: Array[Byte], val xor: Long, val sum: Long)
  extends Serializable

/** Checksum không phụ thuộc thứ tự dòng, cộng dồn từ băm engine tính sẵn cho từng payload. */
private[nativeengine] class PayloadChecksum extends RowBasedChecksum {
  private var xor = 0L
  private var sum = 0L

  override def update(key: Any, value: Any): Unit = {
    val payload = value.asInstanceOf[Payload]
    xor ^= payload.xor
    sum += payload.sum
  }

  override def getValue: Long = xor ^ java.lang.Long.rotateLeft(sum, 27)

  override protected def calculateRowChecksum(key: Any, value: Any): Long =
    throw SparkUnsupportedOperationException()
}

/**
 * Serializer của shuffle dạng cột. Mỗi bản ghi là độ dài 4 byte rồi payload, chỉ chép byte.
 * Nén và mã hoá do Spark lo ở luồng bọc ngoài.
 */
private[nativeengine] class PayloadSerializer extends Serializer with Serializable {
  override def newInstance(): SerializerInstance = new PayloadSerializerInstance
  override def supportsRelocationOfSerializedObjects: Boolean = true
}

private class PayloadSerializerInstance extends SerializerInstance {

  override def serializeStream(out: OutputStream): SerializationStream = new SerializationStream {
    private[this] val data = new DataOutputStream(new BufferedOutputStream(out))

    override def writeValue[T: ClassTag](value: T): SerializationStream = {
      val payload = value.asInstanceOf[Payload].bytes
      data.writeInt(payload.length)
      data.write(payload)
      this
    }

    // Khoá chỉ dùng để chọn partition nên không ghi
    override def writeKey[T: ClassTag](key: T): SerializationStream = this

    override def writeAll[T: ClassTag](iter: Iterator[T]): SerializationStream =
      throw SparkUnsupportedOperationException()

    override def writeObject[T: ClassTag](t: T): SerializationStream =
      throw SparkUnsupportedOperationException()

    override def flush(): Unit = data.flush()

    override def close(): Unit = data.close()
  }

  override def deserializeStream(in: InputStream): DeserializationStream = {
    new DeserializationStream {
      private[this] val data = new DataInputStream(new BufferedInputStream(in))

      private def readPayload(length: Int): Array[Byte] = {
        val payload = new Array[Byte](length)
        data.readFully(payload)
        payload
      }

      override def asKeyValueIterator: Iterator[(Int, Array[Byte])] = {
        new NextIterator[(Int, Array[Byte])] {
          override protected def getNext(): (Int, Array[Byte]) = {
            // Chỉ hết dữ liệu ngay trước độ dài, thiếu giữa payload vẫn là lỗi
            val length = try data.readInt() catch {
              case _: EOFException => -1
            }
            if (length < 0) {
              finished = true
              null
            } else {
              (0, readPayload(length))
            }
          }

          override protected def close(): Unit = data.close()
        }
      }

      override def asIterator: Iterator[Any] = throw SparkUnsupportedOperationException()

      override def readKey[T: ClassTag](): T = null.asInstanceOf[T]

      override def readValue[T: ClassTag](): T = readPayload(data.readInt()).asInstanceOf[T]

      override def readObject[T: ClassTag](): T = throw SparkUnsupportedOperationException()

      override def close(): Unit = data.close()
    }
  }

  override def serialize[T: ClassTag](t: T): ByteBuffer = throw SparkUnsupportedOperationException()
  override def deserialize[T: ClassTag](bytes: ByteBuffer): T =
    throw SparkUnsupportedOperationException()
  override def deserialize[T: ClassTag](bytes: ByteBuffer, loader: ClassLoader): T =
    throw SparkUnsupportedOperationException()
}

/**
 * Đọc số dòng từ metadata của payload và ước lượng kích thước nếu lưu bằng UnsafeRow, để số đo
 * và thống kê của AQE cùng nghĩa với shuffle dạng dòng.
 */
private[nativeengine] class PayloadStatistics(types: Array[DataType]) extends Serializable {

  // Vị trí vùng dữ liệu của các cột độ dài thay đổi trong danh sách buffer của RecordBatch
  private val variableData: Array[Int] = {
    var next = 0
    types.flatMap {
      case _: StringType | BinaryType =>
        next += 3
        Some(next - 1)
      case _ =>
        next += 2
        None
    }
  }

  private val fixedRowBytes: Long = {
    // DECIMAL dài và phần đệm của chuỗi nằm ở vùng biến đổi của UnsafeRow
    val extra = types.map {
      case d: DecimalType if d.precision > Decimal.MAX_LONG_DIGITS => 16L
      case _: StringType | BinaryType => 4L
      case _ => 0L
    }.sum
    (types.length + 63) / 64 * 8L + types.length * 8L + extra
  }

  /** Trả về số dòng và số byte ước lượng. */
  def apply(payload: Array[Byte]): (Long, Long) = {
    val header = ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN)
    if (payload.length < 8 || header.getInt(0) != -1 ||
        header.getInt(4) <= 0 || header.getInt(4) > payload.length - 8) {
      throw SparkException.internalError("Payload shuffle không phải thông điệp Arrow IPC")
    }
    val metadata = ByteBuffer.wrap(payload, 8, header.getInt(4)).slice()
    val batch = Message.getRootAsMessage(metadata).header(new RecordBatch)
      .asInstanceOf[RecordBatch]
    val rows = batch.length()
    var bytes = fixedRowBytes * rows
    variableData.foreach(i => bytes += batch.buffers(i).length())
    (rows, bytes)
  }
}

/** Shuffle reader đếm bản ghi là payload, nên bỏ số đó và đếm theo số dòng. */
private class PayloadReadMetricsReporter(
    tempMetrics: TempShuffleReadMetrics,
    metrics: Map[String, SQLMetric])
  extends SQLShuffleReadMetricsReporter(tempMetrics, metrics) {

  override def incRecordsRead(v: Long): Unit = {}

  def addRows(rows: Long): Unit = super.incRecordsRead(rows)
}

private case class PayloadShufflePartition(index: Int, spec: ShufflePartitionSpec)
  extends Partition

/** Như ShuffledRowRDD nhưng trả mỗi payload thành một ColumnarBatch Arrow. */
private[nativeengine] class NativeShuffledRDD(
    var dependency: ShuffleDependency[Int, Payload, Array[Byte]],
    metrics: Map[String, SQLMetric],
    partitionSpecs: Array[ShufflePartitionSpec],
    schema: StructType,
    timeZoneId: String)
  extends RDD[ColumnarBatch](dependency.rdd.context, Nil) with ShuffleReducePartitionMapping {

  dependency.rdd.context.setLocalProperty(
    SortShuffleManager.FETCH_SHUFFLE_BLOCKS_IN_BATCH_ENABLED_KEY,
    SQLConf.get.fetchShuffleBlocksInBatch.toString)

  override def reducePartitionIndex(partitionIndex: Int): Option[Int] = {
    partitionSpecs.lift(partitionIndex).flatMap {
      case CoalescedPartitionSpec(start, end, _) if end - start == 1 => Some(start)
      case PartialReducerPartitionSpec(reducerIndex, _, _, _) => Some(reducerIndex)
      case _ => None
    }
  }

  override def getDependencies: Seq[Dependency[_]] = List(dependency)

  override val partitioner: Option[Partitioner] =
    if (partitionSpecs.forall(_.isInstanceOf[CoalescedPartitionSpec])) {
      val indices = partitionSpecs.map(_.asInstanceOf[CoalescedPartitionSpec].startReducerIndex)
      if (indices.toSet.size == partitionSpecs.length) {
        Some(new CoalescedPartitioner(dependency.partitioner, indices))
      } else {
        None
      }
    } else {
      None
    }

  override def getPartitions: Array[Partition] =
    Array.tabulate[Partition](partitionSpecs.length) { i =>
      PayloadShufflePartition(i, partitionSpecs(i))
    }

  override def getPreferredLocations(partition: Partition): Seq[String] = {
    val tracker = SparkEnv.get.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
    partition.asInstanceOf[PayloadShufflePartition].spec match {
      case CoalescedPartitionSpec(start, end, _) =>
        start.until(end).flatMap(tracker.getPreferredLocationsForShuffle(dependency, _))
      case PartialReducerPartitionSpec(_, startMap, endMap, _) =>
        tracker.getMapLocation(dependency, startMap, endMap)
      case PartialMapperPartitionSpec(mapIndex, _, _) =>
        tracker.getMapLocation(dependency, mapIndex, mapIndex + 1)
      case CoalescedMapperPartitionSpec(startMap, endMap, _) =>
        tracker.getMapLocation(dependency, startMap, endMap)
    }
  }

  override def compute(split: Partition, context: TaskContext): Iterator[ColumnarBatch] = {
    val reporter = new PayloadReadMetricsReporter(
      context.taskMetrics().createTempShuffleReadMetrics(), metrics)
    val manager = SparkEnv.get.shuffleManagerFor(dependency)
    val handle = dependency.shuffleHandle
    val reader = split.asInstanceOf[PayloadShufflePartition].spec match {
      case CoalescedPartitionSpec(start, end, _) =>
        manager.getReader[Int, Array[Byte]](handle, start, end, context, reporter)
      case PartialReducerPartitionSpec(reducer, startMap, endMap, _) =>
        manager.getReader[Int, Array[Byte]](
          handle, startMap, endMap, reducer, reducer + 1, context, reporter)
      case PartialMapperPartitionSpec(mapIndex, start, end) =>
        manager.getReader[Int, Array[Byte]](
          handle, mapIndex, mapIndex + 1, start, end, context, reporter)
      case CoalescedMapperPartitionSpec(startMap, endMap, reducers) =>
        manager.getReader[Int, Array[Byte]](
          handle, startMap, endMap, 0, reducers, context, reporter)
    }
    val iterator = new PayloadBatchIterator(
      reader.read().map(_._2), schema, timeZoneId, context, reporter)
    context.addTaskCompletionListener[Unit](_ => iterator.close())
    iterator
  }

  override def clearDependencies(): Unit = {
    super.clearDependencies()
    dependency = null
  }
}

/** Bộ nhớ Arrow của một lần đọc. Không tham chiếu ngược tới ai để Cleaner dọn được. */
private class PayloadBuffers(val allocator: BufferAllocator, val root: VectorSchemaRoot) {
  def close(): Unit = {
    Utils.tryLogNonFatalError(root.close())
    BorrowedAllocators.close(allocator)
  }
}

/** Mỗi payload thành một batch, batch cũ hết hiệu lực khi đọc batch mới. */
private class PayloadBatchIterator(
    payloads: Iterator[Array[Byte]],
    schema: StructType,
    timeZoneId: String,
    context: TaskContext,
    reporter: PayloadReadMetricsReporter)
  extends Iterator[ColumnarBatch] {

  // Bật khi task có luồng phụ đọc đầu vào mà task không chờ, như SELECT TRANSFORM
  private val unawaitedThread = TaskInputThreads.unawaitedFlag(context)
  private val owner = new Object
  private var buffers: PayloadBuffers = _
  private var columns: Array[NativeColumnVector] = Array.empty
  private var batch: ColumnarBatch = _
  private var returned = false
  private var finished = false
  private var closed = false

  override def hasNext: Boolean = synchronized {
    if (!finished) {
      if (closed) {
        throw SparkException.internalError("Đọc dữ liệu shuffle sau khi task đã đóng")
      }
      if (!payloads.hasNext) {
        finished = true
        close()
      }
    }
    !finished
  }

  override def next(): ColumnarBatch = synchronized {
    if (!hasNext) {
      throw new NoSuchElementException("Đã đọc hết dữ liệu shuffle")
    }
    val payload = payloads.next()
    if (buffers == null) {
      open()
    }
    load(payload)
    returned = true
    reporter.addRows(batch.numRows())
    batch
  }

  private def open(): Unit = {
    val allocator = ArrowUtils.rootAllocator.newChildAllocator(
      s"native shuffle read stage ${context.stageId()} task ${context.taskAttemptId()}",
      0,
      Long.MaxValue)
    val arrowSchema = EngineSchema.toArrow(schema, timeZoneId)
    buffers = new PayloadBuffers(allocator, VectorSchemaRoot.create(arrowSchema, allocator))
    // Vector được dùng lại cho mọi batch nên Spark không được đóng chúng giữa chừng
    columns = NativeExec.columnVectors(buffers.root, schema.map(_.dataType), owner)
    batch = new ColumnarBatch(columns.toArray[ColumnVector])
  }

  private def load(payload: Array[Byte]): Unit = {
    columns.foreach(_.invalidate())
    buffers.root.getFieldVectors.asScala.foreach(_.clear())
    val channel = new ReadChannel(Channels.newChannel(new ByteArrayInputStream(payload)))
    val record = MessageSerializer.deserializeRecordBatch(channel, buffers.allocator)
    try {
      new VectorLoader(buffers.root).load(record)
    } finally {
      record.close()
    }
    columns.foreach(_.refresh())
    batch.setNumRows(buffers.root.getRowCount)
  }

  /** Đóng đúng một lần. Batch mà luồng phụ còn có thể đọc thì để Cleaner trả sau. */
  def close(): Unit = synchronized {
    if (!closed) {
      closed = true
      if (buffers != null) {
        if (returned && !finished && unawaitedThread.get()) {
          val unread = buffers
          NativeBuffers.cleaner.register(owner, () => unread.close())
        } else {
          columns.foreach(_.invalidate())
          buffers.close()
        }
      }
    }
  }
}
