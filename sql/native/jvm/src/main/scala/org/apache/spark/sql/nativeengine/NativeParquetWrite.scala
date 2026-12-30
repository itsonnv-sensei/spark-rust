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

import java.io.OutputStream
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Date

import scala.util.control.NonFatal

import org.apache.arrow.memory.BufferAllocator
import org.apache.hadoop.fs.{FileAlreadyExistsException, FSDataOutputStream, Path}
import org.apache.hadoop.fs.StreamCapabilities
import org.apache.hadoop.mapreduce.{TaskAttemptContext, TaskAttemptID, TaskID, TaskType}
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl

import org.apache.spark.{TaskContext, TaskOutputFileAlreadyExistException}
import org.apache.spark.SparkException
import org.apache.spark.internal.Logging
import org.apache.spark.internal.io.{FileCommitProtocol, SparkHadoopWriterUtils}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.catalog.{BucketSpec, ExternalCatalogUtils}
import org.apache.spark.sql.catalyst.catalog.CatalogTypes.TablePartitionSpec
import org.apache.spark.sql.catalyst.expressions.{Attribute, Cast, Concat, Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.{ScalaUDF, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.connector.write.WriterCommitMessage
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.{ColumnarToRowExec, SparkPlan}
import org.apache.spark.sql.execution.datasources.{CodecStreams, DataSourceUtils}
import org.apache.spark.sql.execution.datasources.EmptyDirectoryDataWriter
import org.apache.spark.sql.execution.datasources.{FileFormat, FileFormatDataWriter, OutputWriter}
import org.apache.spark.sql.execution.datasources.{PartitioningUtils, WriteFilesExec}
import org.apache.spark.sql.execution.datasources.{WriteFilesExecBase, WriteFilesSpec}
import org.apache.spark.sql.execution.datasources.{WriteJobDescription, WriteTaskResult}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.serde.{AvroWriteSerde, BucketSerde, OrcWriteSerde}
import org.apache.spark.sql.nativeengine.serde.TextWriteSerde
import org.apache.spark.sql.nativeengine.serde.WriteSerde
import org.apache.spark.sql.types.{StringType, StructType}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.Utils

/**
 * WriteFilesExec có nội dung file do Rust mã hoá, đường dẫn và commit vẫn như Spark.
 * Cấu hình job chưa hỗ trợ thì chạy WriteFilesExec.
 */
private[sql] case class NativeWriteFilesExec(
    child: SparkPlan,
    fileFormat: FileFormat,
    partitionColumns: Seq[Attribute],
    bucketSpec: Option[BucketSpec],
    options: Map[String, String],
    staticPartitions: TablePartitionSpec) extends WriteFilesExecBase with NativePlan {

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
    "nativeTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "time in native engine"))

  override def nodeName: String = "NativeWriteFiles"

  override protected def stringArgs: Iterator[Any] = Iterator(child)

  override protected def doExecuteWrite(
      writeFilesSpec: WriteFilesSpec): RDD[WriterCommitMessage] = {
    val description = writeFilesSpec.description
    // Spark dùng writer đồng thời khi dữ liệu chưa được xếp theo partition
    def concurrent: Option[String] = Option.when(
      (description.partitionColumns.nonEmpty || description.bucketSpec.isDefined) &&
      writeFilesSpec.concurrentOutputWriterSpecFunc(child).isDefined)("writer đồng thời")
    val reason = if (TextWriteSerde.handles(fileFormat)) {
      TextWriteSerde.unsupportedReason(fileFormat, options, description, conf)
    } else if (AvroWriteSerde.handles(fileFormat)) {
      AvroWriteSerde.unsupportedReason(options, description, conf)
    } else if (OrcWriteSerde.handles(fileFormat)) {
      OrcWriteSerde.unsupportedReason(options, description, conf)
    } else {
      WriteSerde.unsupportedReason(description, conf)
    }
    reason.orElse(concurrent) match {
      case Some(reason) =>
        Fallback.record(this, Seq(Fallback(FallbackReason.OPERATOR, reason)))
        val rows = if (child.supportsColumnar) ColumnarToRowExec(child) else child
        WriteFilesExec(rows, fileFormat, partitionColumns, bucketSpec,
          options, staticPartitions).executeWrite(writeFilesSpec)
      case None => writeNative(description, writeFilesSpec.committer)
    }
  }

  private def writeNative(
      description: WriteJobDescription,
      committer: FileCommitProtocol): RDD[WriterCommitMessage] = {
    val input = WriteInput.of(child, conf.arrowMaxBytesPerBatch)
    val batchSize = conf.arrowMaxRecordsPerBatch
    // Chỉ TEXT, CSV, JSON có phần này
    val text = Option.when(TextWriteSerde.handles(fileFormat)) {
      val schema = TextWriteSerde.dataSchema(description.dataColumns)
      TextWriteSerde.content(fileFormat, options, schema, conf) match {
        case Right(content) => content
        case Left(fallback) => throw SparkException.internalError(fallback.detail)
      }
    }
    val fragment = text match {
      case Some(content) =>
        TextWriteSerde.fragment(child.output, description, content.write, conf)
      case None if AvroWriteSerde.handles(fileFormat) =>
        AvroWriteSerde.fragment(child.output, options, description, conf)
      case None if OrcWriteSerde.handles(fileFormat) =>
        OrcWriteSerde.fragment(child.output, description, conf)
      case None => WriteSerde.fragment(child.output, description, conf)
    }
    val task = NativeWriteTask(
      description,
      committer,
      SparkHadoopWriterUtils.createJobTrackerID(new Date()),
      fragment,
      conf.getConf(NativeEngineConf.LIBRARY_PATH),
      child.schema,
      conf.sessionLocalTimeZone,
      if (batchSize > 0) batchSize else 10000,
      longMetric("numInputRows"),
      longMetric("nativeTime"),
      SQLMetrics.createMetric(sparkContext, "number of write chunks"),
      text.map(_.header))
    input.mapPartitionsInternal(_.map(source => task.run(source): WriterCommitMessage))
  }

  override protected def withNewChildInternal(newChild: SparkPlan): NativeWriteFilesExec =
    copy(child = newChild)
}

private[sql] object NativeWriteFilesExec {

  /** Trả lại `write` kèm lý do nếu Rust không ghi được. */
  def replace(write: WriteFilesExec): SparkPlan = {
    val text = TextWriteSerde.handles(write.fileFormat)
    val orc = OrcWriteSerde.handles(write.fileFormat)
    val avro = AvroWriteSerde.handles(write.fileFormat)
    val (enabled, name) = if (text) {
      NativeEngineConf.TEXT_WRITE_ENABLED -> "TEXT, CSV, JSON"
    } else if (avro) {
      NativeEngineConf.AVRO_WRITE_ENABLED -> "Avro"
    } else if (orc) {
      NativeEngineConf.ORC_WRITE_ENABLED -> "ORC"
    } else {
      NativeEngineConf.PARQUET_WRITE_ENABLED -> "Parquet"
    }
    val unsupported = if (!SQLConf.get.getConf(enabled)) {
      Some(Fallback(FallbackReason.OPERATOR, s"đã tắt ghi $name bằng Rust"))
    } else if (!text && !orc && !avro &&
        write.fileFormat.getClass != classOf[ParquetFileFormat]) {
      Some(Fallback(FallbackReason.OPERATOR, "chỉ ghi được Parquet, ORC, Avro, TEXT, CSV, JSON"))
    } else if ((write.partitionColumns.nonEmpty || write.bucketSpec.isDefined) &&
        SQLConf.get.maxConcurrentOutputFileWriters > 0) {
      Some(Fallback(FallbackReason.OPERATOR, "ghi partition hoặc bucket bằng writer đồng thời"))
    } else if (!WriteInput.accepts(write)) {
      Some(Fallback(FallbackReason.OPERATOR, "dữ liệu cần ghi không do Rust tính"))
    } else if (text) {
      TextWriteSerde.unsupportedPlan(write.fileFormat, write.options, write.child.output,
        write.partitionColumns, SQLConf.get)
    } else if (avro) {
      AvroWriteSerde.unsupportedPlan(write.options, write.child.output,
        write.partitionColumns, SQLConf.get)
    } else if (orc) {
      OrcWriteSerde.unsupportedPlan(write.options, write.child.output,
        write.partitionColumns, SQLConf.get)
    } else {
      WriteSerde.unsupportedTypes(write.child.output, write.partitionColumns)
    }
    unsupported match {
      case Some(fallback) =>
        Fallback.record(write, Seq(fallback))
        write
      case None =>
        val native = NativeWriteFilesExec(write.child, write.fileFormat, write.partitionColumns,
          write.bucketSpec, write.options, write.staticPartitions)
        write.logicalLink.foreach(native.setLogicalLink)
        native
    }
  }
}

/** Mọi thứ một task ghi cần, không giữ SparkPlan hay SparkSession. */
private case class NativeWriteTask(
    description: WriteJobDescription,
    committer: FileCommitProtocol,
    jobTrackerID: String,
    plan: Array[Byte],
    libraryPath: Option[String],
    schema: StructType,
    timeZoneId: String,
    batchSize: Int,
    numInputRows: SQLMetric,
    nativeTime: SQLMetric,
    numChunks: SQLMetric,
    header: Option[Array[Byte]]) {

  /** Cùng trình tự với FileFormatWriter.executeTask. */
  def run(source: WriteInput): WriteTaskResult = {
    val context = TaskContext.get()
    val jobId = SparkHadoopWriterUtils.createJobID(jobTrackerID, context.stageId())
    val taskId = new TaskID(jobId, TaskType.MAP, context.partitionId())
    val attemptId = new TaskAttemptID(taskId, context.taskAttemptId().toInt & Int.MaxValue)
    val hadoopConf = description.serializableHadoopConf.value
    hadoopConf.set("mapreduce.job.id", jobId.toString)
    hadoopConf.set("mapreduce.task.id", attemptId.getTaskID.toString)
    hadoopConf.set("mapreduce.task.attempt.id", attemptId.toString)
    hadoopConf.setBoolean("mapreduce.task.ismap", true)
    hadoopConf.setInt("mapreduce.task.partition", 0)
    val attempt = new TaskAttemptContextImpl(hadoopConf, attemptId)

    committer.setupTask(attempt)

    var writer: FileFormatDataWriter = null
    Utils.tryWithSafeFinallyAndFailureCallbacks(block = {
      if (context.partitionId() != 0 && source.isEmpty) {
        writer = new EmptyDirectoryDataWriter(description, attempt, committer)
      } else {
        val files = new NativeFileDataWriter(description, attempt, committer, header)
        writer = files
        encode(context, source, files)
      }
      writer.commit()
    })(catchBlock = {
      if (writer != null) {
        writer.abort()
      } else {
        committer.abortTask(attempt)
      }
    }, finallyBlock = {
      if (writer != null) {
        writer.close()
      }
    })
  }

  /** Chạy Rust trên `batches` và ghi từng khúc byte nhận về. */
  private def encode(
      context: TaskContext,
      source: WriteInput,
      files: NativeFileDataWriter): Unit = {
    val engine = NativeEngine.load(libraryPath.orNull)
    val execution = new NativeTaskExecution(
      context, Array.empty[Expression], if (description.bucketSpec.isDefined) 2 else 1,
      numChunks, nativeTime)
    context.addTaskCompletionListener[Unit](_ => execution.close())
    val input = (allocator: BufferAllocator) =>
      source.reader(allocator, schema, timeZoneId, batchSize, numInputRows)
    try {
      execution.open(engine, plan, context.partitionId(), Seq(input))
      while (execution.hasNext) {
        val output = execution.next()
        var row = 0
        while (row < output.numRows()) {
          files.accept(output, row)
          row += 1
        }
      }
    } finally {
      execution.close()
    }
    files.checkComplete()
  }
}

/**
 * Ghi các khúc byte của Rust. Thứ tự mở, đóng file và gọi thống kê như SingleDirectoryDataWriter
 * và DynamicPartitionDataSingleWriter.
 */
private class NativeFileDataWriter(
    description: WriteJobDescription,
    taskAttemptContext: TaskAttemptContext,
    committer: FileCommitProtocol,
    header: Option[Array[Byte]])
  extends FileFormatDataWriter(
    description, taskAttemptContext, committer, Map.empty[String, SQLMetric]) {

  // Trùng với các mã status trong engine/src/sink/parquet.rs
  private val Chunk = 0
  private val Last = 1
  private val Rebase = 2
  private val RebaseInt96 = 3
  private val NotNull = 4
  private val Partition = 5
  // Trùng với engine/src/sink/avro/mod.rs
  private val AvroNullField = 6
  private val AvroRebase = 7

  // Ghi có bucket cũng đổi file theo giá trị như ghi có partition
  private val partitioned =
    description.partitionColumns.nonEmpty || description.bucketSpec.isDefined
  private var bucket: Option[Int] = None
  private var file: NativeBytesWriter = _
  /** Số file đã mở trong task. */
  private var opened = 0
  private var fileCounter = 0
  private var partition: Option[UnsafeRow] = None

  // Đọc giá trị partition từ dòng đầu ra của engine
  private lazy val partitionValues: InternalRow => UnsafeRow = {
    val projection = UnsafeProjection.create(
      description.partitionColumns, WriteSerde.output(description))
    row => projection(row)
  }

  // Cùng biểu thức với BaseDynamicPartitionDataWriter.partitionPathExpression
  private lazy val partitionPath: InternalRow => String = {
    val expression = Concat(description.partitionColumns.zipWithIndex.flatMap { case (c, i) =>
      val name = ScalaUDF(
        ExternalCatalogUtils.getPartitionPathString _,
        StringType,
        Seq(Literal(c.name), Cast(c, StringType, Option(description.timeZoneId))))
      if (i == 0) Seq(name) else Seq(Literal(Path.SEPARATOR), name)
    })
    val projection = UnsafeProjection.create(Seq(expression), description.partitionColumns)
    row => projection(row).getString(0)
  }

  override def write(record: InternalRow): Unit = {
    throw SparkException.internalError("Đường ghi native không nhận từng dòng")
  }

  /** Xử lý một dòng đầu ra gồm file, data, rows, status và các cột partition. */
  def accept(output: ColumnarBatch, row: Int): Unit = {
    val index = output.column(0).getInt(row)
    val data = output.column(1).getBinary(row)
    val rows = output.column(2).getLong(row)
    output.column(3).getInt(row) match {
      case Partition => startPartition(index, output.getRow(row))
      case status @ (Chunk | Last) => append(index, data, rows, status == Last)
      case Rebase => fail(DataSourceUtils.newRebaseExceptionInWrite("Parquet"))
      case RebaseInt96 => fail(DataSourceUtils.newRebaseExceptionInWrite("Parquet INT96"))
      case NotNull =>
        val path = new String(data, UTF_8)
        fail(QueryExecutionErrors.notNullAssertViolation(s"\n$path\n"))
      case AvroNullField => fail(AvroWriteSerde.nullFieldError(data))
      case AvroRebase => fail(DataSourceUtils.newRebaseExceptionInWrite("Avro"))
      case other => throw SparkException.internalError(s"Engine native gửi status lạ: $other")
    }
  }

  /** Không commit khi còn file chưa có footer. */
  def checkComplete(): Unit = {
    val unfinished = file != null && !file.completed
    // Ghi có partition mà không có dòng thì không có file nào
    if (unfinished || (!partitioned && opened == 0)) {
      throw SparkException.internalError("Engine native dừng khi file chưa trọn")
    }
  }

  private def startPartition(index: Int, row: InternalRow): Unit = {
    if (!partitioned || index != opened || (file != null && !file.completed)) {
      throw SparkException.internalError(s"Engine native đổi partition sai lúc ở file $index")
    }
    enrich(currentPath) {
      if (description.partitionColumns.nonEmpty) {
        val values = partitionValues(row).copy()
        // Chỉ đổi bucket thì không phải partition mới
        if (!partition.contains(values)) {
          partition = Some(values)
          statsTrackers.foreach(_.newPartition(values))
        }
      }
      if (description.bucketSpec.isDefined) {
        bucket = Some(row.getInt(4 + description.partitionColumns.length))
      }
      fileCounter = 0
      renew()
    }
  }

  private def append(index: Int, data: Array[Byte], rows: Long, last: Boolean): Unit = {
    if (index == opened) {
      if (!partitioned) {
        fileCounter = index
        // Spark chỉ bọc lỗi mở file từ file thứ hai, file đầu mở lúc tạo writer
        if (index == 0) renew() else enrich(currentPath)(renewChecked())
      } else {
        // File đầu của partition đã mở khi nhận giá trị, đây là file do quá số dòng
        enrich(currentPath) {
          fileCounter += 1
          renewChecked()
        }
      }
    } else if (index != opened - 1 || file == null || file.completed) {
      throw SparkException.internalError(s"Engine native gửi file $index, đã mở $opened file")
    }
    enrich(file.path) {
      file.append(data)
      if (last) {
        var row = 0L
        while (row < rows) {
          statsTrackers.foreach(_.newRow(file.path, null))
          row += 1
        }
        // Như Spark, file chỉ đóng khi mở file kế tiếp hoặc lúc commit
        file.completed = true
      }
    }
  }

  private def renewChecked(): Unit = {
    assert(fileCounter < MAX_FILE_COUNTER,
      s"File counter $fileCounter is beyond max value $MAX_FILE_COUNTER")
    renew()
  }

  /** Đóng file đang giữ rồi mở file mới, như renewCurrentWriter. */
  private def renew(): Unit = {
    if (file != null && !file.completed) {
      throw SparkException.internalError("Engine native mở file mới khi file cũ chưa trọn")
    }
    releaseCurrentWriter()
    val partDir = partition.map(partitionPath)
    partDir.foreach(updatedPartitions.add)
    val extension = description.outputWriterFactory.getFileExtension(taskAttemptContext)
    // Tên file có partition dùng dấu chấm trước bộ đếm, không có thì dùng gạch ngang
    val suffix = if (partitioned) {
      f".c$fileCounter%03d" + extension
    } else {
      f"-c$fileCounter%03d" + extension
    }
    val name = BucketSerde.fileName(description, bucket, suffix)
    val customPath = partDir.flatMap { dir =>
      description.customPartitionLocations.get(PartitioningUtils.parsePathFragment(dir))
    }
    val path = customPath match {
      case Some(custom) => committer.newTaskTempFileAbsPath(taskAttemptContext, custom, name)
      case None => committer.newTaskTempFile(taskAttemptContext, partDir, name)
    }
    file = new NativeBytesWriter(path, taskAttemptContext, header)
    currentWriter = file
    opened += 1
    statsTrackers.foreach(_.newFile(path))
  }

  private def currentPath: String =
    Option(currentWriter).map(_.path()).getOrElse(description.path)

  private def fail(error: Throwable): Nothing = enrich(currentPath)(throw error)

  /** Bọc lỗi như FileFormatDataWriter.enrichWriteError, hàm đó là private. */
  private def enrich[T](path: => String)(body: => T): T = try {
    body
  } catch {
    case e: FileAlreadyExistsException if SQLConf.get.fastFailFileFormatOutput =>
      throw new TaskOutputFileAlreadyExistException(e)
    case e: Throwable => throw QueryExecutionErrors.taskFailedWhileWritingRowsError(path, e)
  }
}

/** Một file đầu ra trên FileSystem của Hadoop, đóng đúng một lần. */
private class NativeBytesWriter(
    val path: String,
    context: TaskAttemptContext,
    header: Option[Array[Byte]])
  extends OutputWriter with Logging {

  // Có header là TEXT, CSV, JSON: mở luồng nén như Spark rồi ghi tiêu đề
  private val stream: OutputStream = header match {
    case Some(bytes) =>
      val out = CodecStreams.createOutputStream(context, new Path(path))
      if (bytes.nonEmpty) out.write(bytes)
      out
    case None =>
      val file = new Path(path)
      file.getFileSystem(context.getConfiguration).create(file, false)
  }
  private var closed = false
  /** Bật khi đã ghi xong footer. */
  var completed = false

  def append(data: Array[Byte]): Unit = if (data.nonEmpty) stream.write(data)

  override def write(row: InternalRow): Unit = {
    throw SparkException.internalError("Đường ghi native không nhận từng dòng")
  }

  override def close(): Unit = {
    if (!closed) {
      closed = true
      if (completed) stream.close() else discard()
    }
  }

  /** File dở dang: huỷ luồng nếu được để không hiện ra trên kho đối tượng. */
  private def discard(): Unit = {
    try {
      stream match {
        case out: FSDataOutputStream
            if out.hasCapability(StreamCapabilities.ABORTABLE_STREAM) => out.abort()
        case out => out.close()
      }
    } catch {
      case NonFatal(e) => logWarning("Không đóng được file ghi dở", e)
    }
  }
}
