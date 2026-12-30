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

import java.io.FileNotFoundException
import java.lang.foreign.MemorySegment

import scala.annotation.tailrec
import scala.util.control.NonFatal

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FSDataInputStream
import org.apache.hadoop.io.compress.CompressionCodecFactory

import org.apache.spark.{OneToOneDependency, Partition, SparkException, TaskContext}
import org.apache.spark.TaskKilledException
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.deploy.SparkHadoopUtil
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.{FileSourceOptions, InternalRow}
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.{FilePartition, FileScanRDD, PartitionedFile}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector
import org.apache.spark.sql.nativeengine.serde.{CompressionSerde, OrcScanSerde, TextScanSerde}
import org.apache.spark.sql.nativeengine.serde.{FileMetadataSerde, RebaseSerde, ScanSerde}
import org.apache.spark.sql.nativeengine.serde.SerializedPlan
import org.apache.spark.sql.types.{DataType, StructField, StructType}
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.apache.spark.util.{SerializableConfiguration, Utils}

/** Số đo của phần đọc file, cập nhật cho cả file do engine đọc lẫn file do Spark đọc. */
private[nativeengine] case class ScanMetrics(
    numInputRows: SQLMetric,
    scanOutputRows: SQLMetric,
    skippedRowGroups: SQLMetric)

/** File mà một lần chạy của engine đọc qua read_file. */
private[nativeengine] class NativeFileSource(
    val path: String,
    val split: Array[Byte],
    stream: FSDataInputStream,
    ignoreMissing: Boolean = false) {

  private val MaxChunk = 8 * 1024 * 1024

  /** Ngoại lệ gốc của lần đọc lỗi, vì qua giao diện C chỉ còn lại mã lỗi. */
  var failure: Option[Throwable] = None

  /** Vị trí engine báo để Spark đọc tiếp từ dòng ngay sau đó, None là đọc cả đoạn. */
  var resumeAfter: Option[Long] = None

  /** File bị xoá khi đang đọc và người dùng cho phép bỏ qua. */
  def skipsMissing: Boolean =
    ignoreMissing && failure.exists(_.isInstanceOf[FileNotFoundException])

  def read(offset: Long, length: Long, target: MemorySegment): Unit = {
    if (length == 0) {
      resumeAfter = Some(offset)
    }
    try {
      val chunk = new Array[Byte](math.min(length, MaxChunk.toLong).toInt)
      var done = 0L
      while (done < length) {
        val size = math.min(chunk.length.toLong, length - done).toInt
        stream.readFully(offset + done, chunk, 0, size)
        target.asSlice(done, size.toLong).asByteBuffer().put(chunk, 0, size)
        done += size
      }
    } catch {
      case e: Throwable =>
        failure = Some(e)
        throw e
    }
  }

  def close(): Unit = Utils.tryLogNonFatalError(stream.close())
}

/** Những gì một task cần để đọc file, gửi từ driver sang executor. */
private case class ParquetTaskInfo(
    parquetPlan: Array[Byte],
    inputPlan: Array[Byte],
    batchSize: Int,
    operatorCount: Int,
    plan: SerializedPlan,
    partitionTypes: Array[DataType],
    metadataNames: Seq[String],
    inputSchema: StructType,
    outputTypes: Seq[DataType],
    columnarScan: Boolean,
    textScan: Boolean,
    engineReads: Boolean,
    timeZoneId: String,
    maxBytes: Long,
    libraryPath: Option[String],
    scanMetrics: ScanMetrics,
    numOutputRows: SQLMetric,
    nativeTime: SQLMetric,
    nativeFiles: SQLMetric,
    sparkFiles: SQLMetric,
    joins: Seq[JoinInput],
    orcZone: Option[String],
    ignoreMissing: Boolean)

private[nativeengine] object NativeParquetScan {

  /** Để Spark chạy subquery và DPP của scan, phải gọi trước khi đọc bộ lọc hay danh sách file. */
  def prepare(scan: FileSourceScanExec): Unit =
    // Hai lời gọi này chỉ dựng RDD, chưa đọc file
    if (scan.supportsColumnar) scan.executeColumnar() else scan.execute()

  /** `inputPlan` và `parquetPlan` chỉ khác nhau ở lá, dùng tuỳ từng file. */
  def execute(
      native: NativeExec,
      scan: FileSourceScanExec,
      inputPlan: SerializedPlan,
      parquetPlan: SerializedPlan,
      joins: Seq[JoinInput],
      outputTypes: Seq[DataType],
      numOutputRows: SQLMetric): RDD[ColumnarBatch] = {
    val files = scan.fileRDD match {
      case rdd: FileScanRDD => rdd
      case other => throw SparkException.internalError(s"Scan không dùng FileScanRDD: $other")
    }
    val session = scan.relation.sparkSession
    val hadoopConf = SerializableConfiguration.broadcast(
      session.sparkContext,
      session.sessionState.newHadoopConfWithOptions(scan.relation.options))
    val info = ParquetTaskInfo(
      parquetPlan.fragment.toByteArray,
      inputPlan.fragment.toByteArray,
      inputPlan.fragment.getBatchSize,
      NativeExec.operatorCount(inputPlan),
      inputPlan,
      scan.output.drop(scan.requiredSchema.length).map(_.dataType).toArray,
      scan.fileConstantMetadataColumns.map(_.name),
      scan.schema,
      outputTypes,
      scan.supportsColumnar,
      TextScanSerde.handles(scan),
      // Cấu hình có thể đổi sau khi lập kế hoạch, khi đó Spark đọc mọi file
      ScanSerde.unsupportedReason(scan).isEmpty,
      native.conf.sessionLocalTimeZone,
      native.conf.arrowMaxBytesPerBatch,
      native.conf.getConf(NativeEngineConf.LIBRARY_PATH),
      ScanMetrics(
        native.longMetric("numInputRows"),
        scan.longMetric("numOutputRows"),
        native.longMetric("skippedRowGroups")),
      numOutputRows,
      native.longMetric("nativeTime"),
      native.longMetric("nativeFiles"),
      native.longMetric("sparkFiles"),
      joins,
      OrcScanSerde.requiredZone(scan),
      scan.relation.fileFormat.getClass == classOf[ParquetFileFormat] &&
        new FileSourceOptions(scan.relation.options).ignoreMissingFiles)
    new NativeParquetRDD(files, hadoopConf, info)
  }
}

/** Giữ nguyên partition và vị trí ưu tiên của FileScanRDD. */
private class NativeParquetRDD(
    files: FileScanRDD,
    hadoopConf: Broadcast[SerializableConfiguration],
    info: ParquetTaskInfo)
  extends RDD[ColumnarBatch](files.sparkContext, Seq(new OneToOneDependency(files))) {

  override protected def getPartitions: Array[Partition] = files.partitions

  override protected def getPreferredLocations(split: Partition): Seq[String] =
    files.preferredLocations(split)

  override def compute(split: Partition, context: TaskContext): Iterator[ColumnarBatch] = {
    val iterator = new NativeParquetIterator(
      files, split.asInstanceOf[FilePartition], hadoopConf.value.value, info, context)
    context.addTaskCompletionListener[Unit](_ => iterator.close())
    iterator
  }
}

/** Đọc lần lượt các file của một partition, mỗi file là một lần chạy riêng của engine. */
private class NativeParquetIterator(
    files: FileScanRDD,
    filePartition: FilePartition,
    hadoopConf: Configuration,
    info: ParquetTaskInfo,
    context: TaskContext)
  extends Iterator[ColumnarBatch] with Logging {

  private val engine = NativeEngine.load(info.libraryPath.orNull)
  private lazy val codecs = new CompressionCodecFactory(hadoopConf)
  // Đếm byte như FileScanRDD: ghi đè tổng của luồng nên không đếm đôi với phần Spark đọc
  private val inputMetrics = context.taskMetrics().inputMetrics
  private val existingBytesRead = inputMetrics.bytesRead
  private val bytesReadOnThread = SparkHadoopUtil.get.getFSBytesReadOnThreadCallback()

  private var position = 0
  private var current: NativeTaskExecution = _
  private var sparkReader: Option[AutoCloseable] = None
  private var pending: ColumnarBatch = _
  private var failure: Option[Throwable] = None
  private var returned = false
  private var exhausted = false
  private var closed = false

  override def hasNext: Boolean = synchronized {
    if (pending == null && !exhausted) {
      failure.foreach(e => throw e)
      // Luồng phụ còn đọc sau khi task đóng phải nhận lỗi, không được tưởng là hết dữ liệu
      if (closed) {
        throw SparkException.internalError("Đọc kết quả của engine native sau khi task đã đóng")
      }
      pending = load()
      exhausted = pending == null
    }
    pending != null
  }

  override def next(): ColumnarBatch = synchronized {
    if (!hasNext) {
      throw new NoSuchElementException("Engine native đã trả hết dữ liệu")
    }
    val batch = pending
    pending = null
    returned = true
    batch
  }

  def close(): Unit = synchronized {
    closed = true
    finishFile()
  }

  /** Trả về null khi đã đọc hết mọi file. */
  @tailrec
  private def load(): ColumnarBatch = {
    if (current != null) {
      if (current.hasNext) {
        val batch = current.next()
        updateBytesRead()
        batch
      } else {
        finishFile()
        load()
      }
    } else if (position < filePartition.files.length) {
      context.killTaskIfInterrupted()
      val file = filePartition.files(position)
      position += 1
      if (openNext(file)) load() else emptyBatch()
    } else {
      null
    }
  }

  /** Lỗi mở file sau khi đã trả dữ liệu được hoãn một batch rỗng, để LIMIT không lỗi oan. */
  private def openNext(file: PartitionedFile): Boolean = {
    try {
      val sameZone = info.orcZone.forall(_ == java.util.TimeZone.getDefault.getID)
      val native = if (info.engineReads && sameZone) {
        compression(file).flatMap(openNative(file, _))
      } else {
        None
      }
      current = native.getOrElse(openSpark(file))
      true
    } catch {
      case NonFatal(e) if !e.isInstanceOf[TaskKilledException] =>
        // Giữ lỗi để lần gọi sau không bỏ qua file này
        failure = Some(e)
        if (!returned) {
          throw e
        }
        false
    }
  }

  /** Cách nén cả file văn bản, None là để Spark đọc file này. */
  private def compression(file: PartitionedFile): Option[Int] = {
    if (info.textScan) {
      // Spark cắt được file bzip2, engine chỉ nhận đoạn là cả file
      CompressionSerde.kind(codecs, file.toPath).filter { kind =>
        kind != CompressionSerde.Bzip2 || (file.start == 0 && file.length == file.fileSize)
      }
    } else {
      Some(CompressionSerde.Plain)
    }
  }

  private def emptyBatch(): ColumnarBatch = {
    val schema = StructType(info.outputTypes.map(StructField("", _)))
    val columns = OnHeapColumnVector.allocateColumns(1, schema)
    new ColumnarBatch(columns.map(column => column: ColumnVector), 0)
  }

  private def finishFile(): Unit = {
    if (current != null) {
      current.close()
      current = null
    }
    sparkReader.foreach(reader => Utils.tryLogNonFatalError(reader.close()))
    sparkReader = None
    updateBytesRead()
  }

  private def updateBytesRead(): Unit =
    inputMetrics.setBytesRead(existingBytesRead + bytesReadOnThread())

  private def newExecution(scanMetrics: Option[ScanMetrics]): NativeTaskExecution =
    new NativeTaskExecution(context, info.plan.expressions, info.operatorCount,
      info.numOutputRows, info.nativeTime, info.outputTypes, scanMetrics)

  /** Lỗi khi mở thì đóng lần chạy ngay, vì không ai khác giữ nó. */
  private def closingOnError[A](execution: NativeTaskExecution)(open: => A): A = {
    try open catch {
      case e: Throwable =>
        Utils.tryLogNonFatalError(execution.close())
        throw e
    }
  }

  /** None nghĩa là Spark phải đọc file này. */
  private def openNative(
      file: PartitionedFile,
      compression: Int,
      plan: Array[Byte] = info.parquetPlan): Option[NativeTaskExecution] = {
    val path = file.urlEncodedPath
    val split = fileSplit(file, compression)
    val stream = try {
      val hadoopPath = file.toPath
      Some(hadoopPath.getFileSystem(hadoopConf).open(hadoopPath))
    } catch {
      case NonFatal(e) if !e.isInstanceOf[TaskKilledException] =>
        context.killTaskIfInterrupted()
        logInfo(s"File $path do Spark đọc vì không mở được: $e")
        None
    }
    stream.flatMap { input =>
      val execution = newExecution(Some(info.scanMetrics))
      val source = new NativeFileSource(path, split, input, info.ignoreMissing)
      val rest = if (info.textScan) Seq(restBySpark(file, source)) else Nil
      val rejected = closingOnError(execution) {
        execution.open(engine, plan, filePartition.index, rest,
          Some(source), info.joins)
      }
      rejected match {
        case Some(reason) =>
          context.killTaskIfInterrupted()
          RebaseSerde.withTable(plan, reason) match {
            // Engine xin bảng múi giờ của file này, mở lại một lần với bảng đó
            case Some(patched) => openNative(file, compression, patched)
            case None =>
              logInfo(s"File $path do Spark đọc: $reason")
              None
          }
        case None =>
          logDebug(s"Engine native đọc $file")
          info.nativeFiles.add(1)
          Some(execution)
      }
    }
  }

  /**
   * Phần còn lại của file do Spark đọc, chỉ mở khi engine gặp dòng khó. Số dòng đã được đếm ở lá
   * của engine nên không đếm lại ở đây.
   */
  private def restBySpark(
      file: PartitionedFile,
      source: NativeFileSource): BufferAllocator => ArrowReader with InputFailure = {
    lazy val rows: Iterator[InternalRow] = {
      updateBytesRead()
      info.sparkFiles.add(1)
      // Hadoop bỏ dòng đầu của đoạn không bắt đầu ở 0, nên đoạn mới bắt đầu ở dấu xuống dòng
      val rest = source.resumeAfter.fold(file) { at =>
        file.copy(start = at, length = file.start + file.length - at)
      }
      val raw = files.compute(FilePartition(filePartition.index, Array(rest)), context)
      sparkReader = Some(raw).collect { case reader: AutoCloseable => reader }
      raw.map { row =>
        inputMetrics.incRecordsRead(-1)
        row
      }
    }
    allocator => new RowToArrowReader(allocator, Iterator.single(()).flatMap(_ => rows),
      info.inputSchema, info.timeZoneId, info.batchSize, info.maxBytes, new SQLMetric("sum"))
  }

  /** Spark đọc file rồi đưa các dòng vào cùng đoạn kế hoạch qua luồng Arrow. */
  private def openSpark(file: PartitionedFile): NativeTaskExecution = {
    updateBytesRead()
    info.sparkFiles.add(1)
    val raw = files.compute(FilePartition(filePartition.index, Array(file)), context)
    sparkReader = Some(raw).collect { case reader: AutoCloseable => reader }
    val input: BufferAllocator => ArrowReader with InputFailure = if (info.columnarScan) {
      val batches = raw.asInstanceOf[Iterator[ColumnarBatch]].map { batch =>
        info.scanMetrics.scanOutputRows.add(batch.numRows())
        batch
      }
      allocator => new VectorToArrowReader(allocator, batches, info.inputSchema,
        info.timeZoneId, info.batchSize, info.maxBytes, info.scanMetrics.numInputRows)
    } else {
      val rows: Iterator[InternalRow] = raw.map { row =>
        info.scanMetrics.scanOutputRows.add(1)
        row
      }
      allocator => new RowToArrowReader(allocator, rows, info.inputSchema, info.timeZoneId,
        info.batchSize, info.maxBytes, info.scanMetrics.numInputRows)
    }
    val execution = newExecution(None)
    closingOnError(execution) {
      execution.open(engine, info.inputPlan, filePartition.index, Seq(input), joins = info.joins)
    }
    execution
  }

  private def fileSplit(file: PartitionedFile, compression: Int): Array[Byte] = {
    val builder = proto.FileSplit.newBuilder()
      .setPath(file.urlEncodedPath)
      .setFileSize(file.fileSize)
      .setStart(file.start)
      .setLength(file.length)
      .setCompression(compression)
    val values = FileMetadataSerde.values(file, info.metadataNames, info.partitionTypes)
    info.partitionTypes.zipWithIndex.foreach { case (dataType, i) =>
      val value = if (values.isNullAt(i)) null else values.get(i, dataType)
      builder.addPartitionValues(ScanSerde.literal(value, dataType))
    }
    builder.build().toByteArray
  }
}
