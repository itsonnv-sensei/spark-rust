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
import java.lang.foreign.MemorySegment
import java.lang.ref.Cleaner
import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters._
import scala.jdk.OptionConverters._
import scala.reflect.ClassTag
import scala.util.control.NonFatal

import org.apache.arrow.c.{ArrowArrayStream, Data}
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.ArrowReader

import org.apache.spark.{Partition, SparkException, TaskContext, TaskKilledException}
import org.apache.spark.errors.SparkCoreErrors
import org.apache.spark.rdd.{CartesianPartition, CartesianRDD, RDD}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, ExprId, SortOrder}
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.execution.{ExplainUtils, FileSourceScanExec, ScalarSubquery, SparkPlan}
import org.apache.spark.sql.execution.datasources.v2.FileDataSourceV2
import org.apache.spark.sql.execution.joins.{CartesianProductExec, ShuffledJoin}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.nativeengine.proto.EngineError
import org.apache.spark.sql.nativeengine.serde.{JoinSerde, OrcScanSerde, PlanSerde, ScanSerde}
import org.apache.spark.sql.nativeengine.serde.{AvroScanSerde, CharScanSerde, SerializedPlan, TextScanSerde}
import org.apache.spark.sql.types.DataType
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.apache.spark.util.{TaskInputThreads, Utils}

/**
 * Chạy `operators`, xếp từ trên xuống, bằng Rust. Danh sách rỗng nghĩa là chỉ đọc file.
 * `right` là bên phải của phép nối hai luồng.
 */
private[sql] case class NativeExec(
    operators: Seq[SparkPlan],
    child: SparkPlan,
    readsParquet: Boolean = false,
    builds: Seq[SparkPlan] = Nil,
    right: Option[SparkPlan] = None,
    scalarSubqueries: Seq[ScalarSubquery] = Nil)
  extends SparkPlan with NativePlan {

  override def children: Seq[SparkPlan] = (child +: builds) ++ right

  /** Chuỗi toán tử Spark tương ứng, đọc từ các con hiện tại. */
  @transient private[nativeengine] lazy val rebuilt: SparkPlan = {
    var remaining = builds
    operators.foldRight(child) { (plan, below) =>
      plan match {
        case join if JoinSerde.isBroadcastJoin(join) =>
          // Đi từ dưới lên nên lấy bên dựng từ cuối danh sách
          val build = remaining.last
          remaining = remaining.init
          val children = if (JoinSerde.streamedIndex(join) == 0) {
            Seq(below, build)
          } else {
            Seq(build, below)
          }
          join.withNewChildren(children)
        case join @ (_: ShuffledJoin | _: CartesianProductExec) =>
          join.withNewChildren(Seq(below) ++ right)
        case _ => plan.withNewChildren(Seq(below))
      }
    }
  }

  /** Các toán tử của chuỗi có gốc `root`, xếp từ trên xuống. */
  private def chain(root: SparkPlan): Seq[SparkPlan] =
    Iterator.iterate(root)(JoinSerde.streamed).take(operators.length).toSeq

  override def output: Seq[Attribute] = rebuilt.output

  override def outputPartitioning: Partitioning = rebuilt.outputPartitioning

  override def outputOrdering: Seq[SortOrder] = rebuilt.outputOrdering

  override def supportsColumnar: Boolean = true

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
    "nativeTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "time in native engine")) ++
    (if (builds.nonEmpty) {
      Map("numBuildRows" -> SQLMetrics.createMetric(sparkContext, "number of build rows"))
    } else {
      Map.empty[String, SQLMetric]
    }) ++
    (if (readsParquet) {
      Map(
        "nativeFiles" ->
          SQLMetrics.createMetric(sparkContext, "number of files read by native engine"),
        "sparkFiles" -> SQLMetrics.createMetric(sparkContext, "number of files read by Spark"),
        "skippedRowGroups" ->
          SQLMetrics.createMetric(sparkContext, "number of skipped row groups"))
    } else {
      Map.empty[String, SQLMetric]
    })

  override def nodeName: String = {
    val source = if (readsParquet) TextScanSerde.sourceName(child) else ""
    val names = if (operators.isEmpty) "Scan" else operators.map(_.nodeName).distinct.mkString
    s"Native$source$names"
  }

  override protected def stringArgs: Iterator[Any] =
    Iterator(operators.map(_.simpleString(conf.maxToStringFields)).mkString("[", ", ", "]"))

  override def verboseStringWithOperatorId(): String = {
    val replaced = operators.map(_.simpleString(conf.maxToStringFields))
    val buildInput = if (builds.isEmpty) {
      ""
    } else {
      ExplainUtils.generateFieldString("Build", builds.flatMap(_.output)) + "\n"
    }
    s"""
       |$formattedNodeName
       |${ExplainUtils.generateFieldString("Replaced", replaced)}
       |${ExplainUtils.generateFieldString("Output", output)}
       |${ExplainUtils.generateFieldString("Input", child.output ++ right.toSeq.flatMap(_.output))}
       |$buildInput""".stripMargin
  }

  /** Dạng chuẩn của cả chuỗi, để hai đoạn cùng ngữ nghĩa bằng nhau và dùng lại được exchange. */
  override protected def doCanonicalize(): SparkPlan =
    NativeExec(
      chain(rebuilt.canonicalized),
      child.canonicalized,
      readsParquet,
      builds.map(_.canonicalized),
      right.map(_.canonicalized),
      scalarSubqueries.map(_.canonicalized.asInstanceOf[ScalarSubquery]))

  override protected def doExecute(): RDD[InternalRow] = {
    throw SparkException.internalError(s"$nodeName chỉ trả dữ liệu dạng cột")
  }

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] =
    executeChain(chain(rebuilt), longMetric("numOutputRows"))

  /** Chạy đoạn này kèm ShuffleWrite ở đầu, trả các batch có cột của NativeShuffleWriteExec. */
  private[nativeengine] def executeShuffleWrite(
      write: NativeShuffleWriteExec): RDD[ColumnarBatch] = executeQuery {
    // Dòng ra của gốc là payload, exchange tự đếm numOutputRows theo số dòng
    executeChain(
      write.withNewChildren(Seq(rebuilt)) +: chain(rebuilt),
      SQLMetrics.createMetric(sparkContext, "number of shuffle payloads"))
  }

  private def executeChain(
      plans: Seq[SparkPlan],
      numOutputRows: SQLMetric): RDD[ColumnarBatch] = {
    val serialized = serialize(plans, None)
    val joins = joinInputs(serialized)
    // Gốc có thể là đoạn ghi shuffle, khi đó cột ra khác với cột của toán tử này
    val outputTypes = plans.headOption.getOrElse(child).output.map(_.dataType)
    child match {
      case scan: FileSourceScanExec if readsParquet =>
        NativeParquetScan.prepare(scan)
        val parquet = if (TextScanSerde.handles(scan)) {
          // Lá giữ chỗ chỉ mang số cột, sau đó được đổi thành TextScan
          val columns = proto.ParquetScan.newBuilder()
            .setFileColumns(scan.requiredSchema.length).build()
          TextScanSerde.replaceLeaf(
            serialize(plans, Some(columns)), TextScanSerde.toProto(scan))
        } else if (AvroScanSerde.handles(scan)) {
          val columns = proto.ParquetScan.newBuilder()
            .setFileColumns(scan.requiredSchema.length).build()
          AvroScanSerde.replaceLeaf(
            serialize(plans, Some(columns)), AvroScanSerde.toProto(scan))
        } else if (OrcScanSerde.handles(scan)) {
          val columns = proto.ParquetScan.newBuilder()
            .setFileColumns(scan.requiredSchema.length).build()
          OrcScanSerde.replaceLeaf(
            serialize(plans, Some(columns)), OrcScanSerde.toProto(scan))
        } else {
          serialize(plans, Some(ScanSerde.parquetScan(scan)))
        }
        NativeParquetScan.execute(
          this, scan, serialized, parquet, joins, outputTypes, numOutputRows)
      case _ =>
        val batchSize = serialized.fragment.getBatchSize
        NativeExec.run(
          (child +: right.toSeq).map(inputSource(_, batchSize)),
          serialized,
          outputTypes,
          conf.getConf(NativeEngineConf.LIBRARY_PATH),
          numOutputRows,
          longMetric("nativeTime"),
          joins,
          plans.last.isInstanceOf[CartesianProductExec])
    }
  }

  /** Bảng của hai loại lá giống nhau. Bảng ở vị trí i dựng từ builds(i). */
  private def joinInputs(serialized: SerializedPlan): Seq[JoinInput] =
    serialized.tables.zip(builds).map { case (table, build) =>
      JoinInput(
        table,
        build.executeBroadcast[AnyRef](),
        conf.sessionLocalTimeZone,
        serialized.fragment.getBatchSize,
        conf.arrowMaxBytesPerBatch,
        longMetric("numBuildRows"))
    }

  /** Kết quả các subquery, Spark đã chạy xong trước khi gọi doExecuteColumnar. */
  private lazy val subqueryValues: Map[ExprId, Any] =
    scalarSubqueries.map(s => s.exprId -> s.eval()).toMap

  /** Engine đọc file thì nhận dòng thô, nên phải tự đệm CHAR như scan của Spark. */
  private def padded(plans: Seq[SparkPlan]): Seq[SparkPlan] = child match {
    case scan: FileSourceScanExec if readsParquet => CharScanSerde.withPadding(plans, scan)
    case _ => plans
  }

  private def serialize(
      plans: Seq[SparkPlan],
      parquet: Option[proto.ParquetScan]): SerializedPlan =
    PlanSerde.serialize(padded(plans), child, conf, parquet, s => subqueryValues(s.exprId)) match {
      case Right(plan) => plan
      case Left(fallbacks) => throw SparkException.internalError(
        s"Không đổi được kế hoạch sang engine native: ${fallbacks.mkString(", ")}")
    }

  /** Batch của đoạn Rust trước được đưa thẳng vào engine, nguồn khác thì đi qua từng dòng. */
  private def inputSource(plan: SparkPlan, batchSize: Int): InputSource = {
    val schema = plan.schema
    val timeZoneId = conf.sessionLocalTimeZone
    val numInputRows = longMetric("numInputRows")
    if (BatchToArrowReader.producesArrow(plan)) {
      InputSource(plan.executeColumnar()) { (allocator, batches: Iterator[ColumnarBatch]) =>
        new BatchToArrowReader(allocator, batches, schema, timeZoneId, batchSize, numInputRows)
      }
    } else if (VectorToArrowReader.accepts(plan)) {
      val maxBytes = conf.arrowMaxBytesPerBatch
      InputSource(plan.executeColumnar()) { (allocator, batches: Iterator[ColumnarBatch]) =>
        new VectorToArrowReader(
          allocator, batches, schema, timeZoneId, batchSize, maxBytes, numInputRows)
      }
    } else {
      val rows = if (plan.supportsColumnar) {
        plan.executeColumnar().mapPartitionsInternal(_.flatMap(NativeExec.batchRows))
      } else {
        plan.execute()
      }
      val maxBytes = conf.arrowMaxBytesPerBatch
      InputSource(rows) { (allocator, iterator: Iterator[InternalRow]) =>
        new RowToArrowReader(
          allocator, iterator, schema, timeZoneId, batchSize, maxBytes, numInputRows)
      }
    }
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[SparkPlan]): NativeExec = {
    val (newBuilds, newRight) = newChildren.tail.splitAt(builds.length)
    copy(child = newChildren.head, builds = newBuilds, right = newRight.headOption)
  }
}

private[sql] object NativeExec {

  /** Subquery trả một giá trị trong các biểu thức của `operators`. */
  def scalarSubqueries(operators: Seq[SparkPlan]): Seq[ScalarSubquery] =
    operators.flatMap(_.expressions).flatMap(_.collect { case s: ScalarSubquery => s })
      .distinctBy(_.exprId)

  /** Các dòng của một batch Spark, giải phóng batch sau khi đọc hết như ColumnarToRowExec. */
  def batchRows(batch: ColumnarBatch): Iterator[InternalRow] =
    batch.rowIterator().asScala ++ {
      batch.closeIfFreeable()
      Iterator.empty
    }

  /** Cột đọc bộ nhớ của `root`, `types` rỗng thì lấy kiểu từ Arrow. */
  def columnVectors(
      root: VectorSchemaRoot, types: Seq[DataType], owner: Object): Array[NativeColumnVector] = {
    val vectors = root.getFieldVectors.asScala
    if (types.isEmpty) {
      vectors.map(new NativeColumnVector(_, owner)).toArray
    } else {
      vectors.zip(types).map { case (v, t) => new NativeColumnVector(v, t, owner) }.toArray
    }
  }

  /** Số toán tử phía trên lá của kế hoạch. */
  def operatorCount(plan: SerializedPlan): Int =
    Iterator.iterate(plan.fragment.getRoot)(_.getChildren(0))
      .takeWhile(_.getChildrenCount > 0)
      .length

  /** Đặt ngoài lớp toán tử để closure gửi executor không giữ SparkPlan hay SparkSession. */
  private def run(
      sources: Seq[InputSource],
      serialized: SerializedPlan,
      outputTypes: Seq[DataType],
      libraryPath: Option[String],
      numOutputRows: SQLMetric,
      nativeTime: SQLMetric,
      joins: Seq[JoinInput],
      product: Boolean): RDD[ColumnarBatch] = {
    val plan = serialized.fragment.toByteArray
    val operators = operatorCount(serialized)
    val expressions = serialized.expressions
    val readers = sources.map(_.newReader)
    val partitions: RDD[Seq[Iterator[Any]]] = sources.map(_.rdd) match {
      case Seq(left, right) if product =>
        new NativeCartesianRDD(left, right).mapPartitionsInternal(_.map { case (l, r) =>
          Seq(l.asInstanceOf[Iterator[Any]], r.asInstanceOf[Iterator[Any]])
        })
      case Seq(left, right) => left.zipPartitions(right)((l, r) => Iterator(Seq(l, r)))
      case Seq(only) => only.mapPartitionsInternal(rows => Iterator(Seq(rows)))
    }

    partitions.mapPartitionsWithIndexInternal { (index, iterators) =>
      val inputs = iterators.next().zip(readers).map { case (iterator, newReader) =>
        (allocator: BufferAllocator) => newReader(allocator, iterator)
      }
      val context = TaskContext.get()
      val engine = NativeEngine.load(libraryPath.orNull)
      val execution = new NativeTaskExecution(
        context, expressions, operators, numOutputRows, nativeTime, outputTypes)
      context.addTaskCompletionListener[Unit](_ => execution.close())
      execution.open(engine, plan, index, inputs, joins = joins)
      execution
    }
  }
}

/** Một luồng đầu vào của đoạn Rust và cách đưa các phần tử của nó vào engine. */
private case class InputSource(
    rdd: RDD[Any],
    newReader: (BufferAllocator, Iterator[Any]) => ArrowReader with InputFailure)

private object InputSource {
  def apply[T: ClassTag](rdd: RDD[T])(
      newReader: (BufferAllocator, Iterator[T]) => ArrowReader with InputFailure): InputSource =
    InputSource(
      rdd.asInstanceOf[RDD[Any]],
      (allocator, iterator) => newReader(allocator, iterator.asInstanceOf[Iterator[T]]))
}

/** Bộ nhớ Arrow của một lần chạy. Không tham chiếu ngược tới ai để Cleaner dọn được. */
private class NativeBuffers(val allocator: BufferAllocator) {
  var inputs: Seq[ArrowReader with InputFailure] = Nil
  var inputStreams: Seq[ArrowArrayStream] = Nil
  var outputStream: ArrowArrayStream = _
  var output: ArrowReader = _

  /** Mở một đầu vào và trả về luồng C để engine đọc. */
  def addInput(create: BufferAllocator => ArrowReader with InputFailure): ArrowArrayStream = {
    val input = create(allocator)
    inputs :+= input
    val stream = ArrowArrayStream.allocateNew(allocator)
    inputStreams :+= stream
    Data.exportArrayStream(allocator, input, stream)
    stream
  }

  /** Bỏ batch cuối và luồng kết quả. */
  def closeOutput(): Unit = {
    if (output != null) {
      Utils.tryLogNonFatalError(output.close())
      output = null
    }
  }

  /** Một bước lỗi thì các bước sau vẫn chạy. */
  def close(): Unit = {
    closeOutput()
    closeStreams()
    BorrowedAllocators.close(allocator)
  }

  /** Đóng nguồn và các luồng, giữ lại allocator. Gọi một lần. */
  def closeStreams(): Unit = {
    inputs.foreach(input => Utils.tryLogNonFatalError(input.close()))
    inputs = Nil
    (inputStreams ++ Option(outputStream)).foreach(release)
    inputStreams = Nil
    outputStream = null
  }

  private def release(stream: ArrowArrayStream): Unit = {
    // Luồng đã chuyển quyền sở hữu có release bằng NULL
    Utils.tryLogNonFatalError {
      if (stream.snapshot().release != 0) {
        stream.release()
      }
    }
    Utils.tryLogNonFatalError(stream.close())
  }
}

private object NativeBuffers {
  val cleaner: Cleaner = Cleaner.create()
}

/**
 * Đóng allocator của các lần đọc. Đoạn Rust phía trên có thể còn mượn batch cuối, nên allocator
 * còn bộ nhớ thì chờ lần đóng sau.
 */
private[nativeengine] object BorrowedAllocators {
  private val waiting = new ConcurrentLinkedQueue[BufferAllocator]

  /** Bên mượn cũng đóng qua đây sau khi trả bộ nhớ, nên không allocator nào bị bỏ quên. */
  def close(allocator: BufferAllocator): Unit = synchronized {
    waiting.add(allocator)
    val iterator = waiting.iterator()
    while (iterator.hasNext) {
      val next = iterator.next()
      if (next.getAllocatedMemory == 0) {
        iterator.remove()
        Utils.tryLogNonFatalError(next.close())
      }
    }
  }
}

/**
 * Một lần chạy engine trong một task, batch cũ hết hiệu lực khi đọc batch mới.
 * `outputTypes` rỗng thì kiểu của cột suy ra từ Arrow.
 */
private[nativeengine] class NativeTaskExecution(
    context: TaskContext,
    expressions: Array[Expression],
    operatorCount: Int,
    numOutputRows: SQLMetric,
    nativeTime: SQLMetric,
    outputTypes: Seq[DataType] = Nil,
    scanMetrics: Option[ScanMetrics] = None)
  extends Iterator[ColumnarBatch] {

  // Bật khi task có luồng phụ đọc đầu vào mà task không chờ, như SELECT TRANSFORM
  private val unawaitedThread = TaskInputThreads.unawaitedFlag(context)
  private val owner = new Object
  private val memory = new NativeTaskMemory(context.taskMemoryManager(), spill)
  private val spillFiles = new NativeSpillFiles
  private var buffers: NativeBuffers = _
  private var execution: NativeEngine#Execution = _
  private var root: VectorSchemaRoot = _
  private var columns: Array[NativeColumnVector] = Array.empty
  private var batch: ColumnarBatch = _
  private var file: Option[NativeFileSource] = None
  // Giữ HashedRelation để bảng băm không bị giải phóng khi lần chạy còn dùng
  private var tableRelations: Seq[AnyRef] = Nil
  private var hosts: HostEvaluator = _
  private var failure: Option[Throwable] = None
  // Luồng đọc gần nhất, chỉ luồng này mới được ép engine ghi ra đĩa
  @volatile private var reader: Thread = _
  private var loaded = false
  private var returned = false
  private var finished = false
  private var closed = false

  /**
   * Đọc từ `newInputs`, hoặc từ file của `source`. Trả về lý do khi engine không đọc được file,
   * khi đó lần chạy đã đóng.
   */
  def open(
      engine: NativeEngine,
      plan: Array[Byte],
      partition: Int,
      newInputs: Seq[BufferAllocator => ArrowReader with InputFailure],
      source: Option[NativeFileSource] = None,
      joins: Seq[JoinInput] = Nil): Option[String] = synchronized {
    file = source
    reader = Thread.currentThread()
    // Luồng phụ có thể mở partition này khi task đã kết thúc
    checkOpen()
    val allocator = ArrowUtils.rootAllocator.newChildAllocator(
      s"native engine stage ${context.stageId()} task ${context.taskAttemptId()}",
      0,
      Long.MaxValue)
    buffers = new NativeBuffers(allocator)
    newInputs.foreach(buffers.addInput)
    hosts = new HostEvaluator(expressions, allocator)
    buffers.outputStream = ArrowArrayStream.allocateNew(allocator)
    // Dựng bảng nằm ngoài try bên dưới vì lỗi của nó đã được đổi thành lỗi Spark
    val lease = JoinTables.acquire(engine, joins, context)
    tableRelations = lease.relations
    val rejected: Option[String] = try {
      val inputs = buffers.inputStreams.map(_.memoryAddress()).toArray
      execution = engine.open(plan, inputs, partition, hooks(),
        buffers.outputStream.memoryAddress(), source.map(_.split).orNull, lease.handles)
      buffers.output = Data.importArrayStream(allocator, buffers.outputStream)
      // Nhập xong thì Arrow đã tự đóng struct này
      buffers.outputStream = null
      root = buffers.output.getVectorSchemaRoot
      checkMemory()
      None
    } catch {
      case e: NativeEngine.EngineException if source.isDefined && rejectsFile(e.error()) =>
        checkMemory()
        // Lỗi nghiêm trọng như hết bộ nhớ thì không đọc lại bằng Spark
        source.flatMap(_.failure).filterNot(NonFatal(_)).foreach(fatal => throw fatal)
        Some(e.getMessage)
      case NonFatal(e) => fail(e)
    } finally {
      lease.close()
    }
    if (rejected.isDefined) {
      close()
    } else {
      // Vector được dùng lại cho mọi batch nên Spark không được đóng chúng giữa chừng
      columns = NativeExec.columnVectors(root, outputTypes, owner)
      batch = new ColumnarBatch(columns.toArray[ColumnVector])
    }
    rejected
  }

  private def rejectsFile(error: EngineError): Boolean =
    error.getKindCase == EngineError.KindCase.UNSUPPORTED_FILE ||
      error.getKindCase == EngineError.KindCase.FILE

  private def checkOpen(): Unit = {
    if (closed) {
      throw SparkException.internalError("Đọc kết quả của engine native sau khi task đã đóng")
    }
  }

  override def hasNext: Boolean = synchronized {
    if (!finished) {
      checkOpen()
      if (!loaded) {
        failure.foreach(e => throw e)
        load()
      }
    }
    loaded
  }

  // Không synchronized, vì bên gọi giữ khoá của TaskMemoryManager
  private def spill(bytes: Long): Unit = {
    if ((Thread.currentThread() eq reader) && execution != null) {
      execution.spill(bytes)
    }
  }

  /** Xin bộ nhớ mà gặp lỗi thì task hỏng như Spark, dù engine tự xoay xở được. */
  private def checkMemory(): Unit = memory.failure.foreach { e =>
    context.killTaskIfInterrupted()
    throw e
  }

  private def load(): Unit = {
    reader = Thread.currentThread()
    // Nạp batch mới sẽ trả bộ nhớ của batch cũ
    columns.foreach(_.invalidate())
    try {
      val found = try buffers.output.loadNextBatch() catch {
        // File bị xoá giữa chừng thì dừng file này như FileScanRDD
        case NonFatal(_) if file.exists(_.skipsMissing) => false
        case NonFatal(e) => fail(e)
      }
      checkMemory()
      loaded = found
      if (loaded) {
        columns.foreach(_.refresh())
      } else {
        finished = true
        close()
      }
    } catch {
      // Spark xin batch kế trước khi xét LIMIT, nên trả một batch rỗng rồi mới báo lỗi
      case NonFatal(e) if !e.isInstanceOf[TaskKilledException] =>
        failure = Some(e)
        loaded = true
    }
  }

  override def next(): ColumnarBatch = synchronized {
    if (!hasNext) {
      throw new NoSuchElementException("Engine native đã trả hết dữ liệu")
    }
    loaded = false
    returned = true
    batch.setNumRows(if (failure.isEmpty) root.getRowCount else 0)
    batch
  }

  /** Đóng đúng một lần. Batch mà luồng phụ còn có thể đọc thì để Cleaner trả sau. */
  def close(): Unit = synchronized {
    if (!closed) {
      closed = true
      val stillRead = returned && !finished && unawaitedThread.get()
      if (buffers != null && !stillRead) {
        columns.foreach(_.invalidate())
        buffers.closeOutput()
      }
      if (execution != null) {
        Utils.tryLogNonFatalError(reportMetrics())
        Utils.tryLogNonFatalError(execution.close())
      }
      if (hosts != null) {
        hosts.close()
      }
      // Rust đã trả bộ nhớ và xoá file tạm, hai bước này chỉ dọn phần còn sót
      Utils.tryLogNonFatalError(memory.close())
      Utils.tryLogNonFatalError(spillFiles.close())
      file.foreach(_.close())
      tableRelations = Nil
      if (stillRead) {
        val unread = buffers
        NativeBuffers.cleaner.register(owner, () => unread.close())
      } else if (buffers != null) {
        buffers.close()
      }
    }
  }

  /** Số đo xếp theo thứ tự duyệt trước, nên toán tử gốc đứng đầu và luồng đầu vào đứng cuối. */
  private def reportMetrics(): Unit = {
    val all = execution.metrics().getOperatorsList.asScala
    val operators = all.take(operatorCount)
    all.headOption.foreach(top => numOutputRows.add(top.getOutputRows))
    nativeTime.add(operators.map(_.getElapsedNanos).sum)
    // Lá ParquetScan đứng ngay sau các toán tử. Dòng do Spark đọc đã được đếm ở chỗ khác
    for {
      metrics <- scanMetrics
      scan <- all.drop(operatorCount).headOption
    } {
      metrics.numInputRows.add(scan.getOutputRows)
      metrics.scanOutputRows.add(scan.getOutputRows)
      metrics.skippedRowGroups.add(scan.getSkippedRowGroups)
      context.taskMetrics().inputMetrics.incRecordsRead(scan.getOutputRows)
      nativeTime.add(scan.getElapsedNanos)
    }
  }

  private def hooks(): NativeEngine.TaskHooks = {
    val task = context
    new NativeEngine.TaskHooks {
      override def isCancelled(): Boolean = task.isInterrupted()
      override def acquireMemory(bytes: Long): Long = memory.reserve(bytes)
      override def releaseMemory(bytes: Long): Unit = memory.unreserve(bytes)
      override def newSpillFile(): String = spillFiles.newPath()
      override def evaluate(expression: Long, arguments: Long, result: Long): Long =
        hosts.evaluate(expression, arguments, result)
      override def updateAggregate(
          expression: Long,
          state: Long,
          merge: Boolean,
          arguments: Long,
          bytes: MemorySegment): Long =
        hosts.updateAggregate(expression, state, merge, arguments, bytes)
      override def finishAggregate(
          expression: Long,
          state: Long,
          groups: Long,
          evaluate: Boolean,
          result: Long): Long =
        hosts.finishAggregate(expression, state, groups, evaluate, result)
      override def readFile(offset: Long, length: Long, target: MemorySegment): Unit =
        file match {
          case Some(source) => source.read(offset, length, target)
          case None => throw new IOException("Lần chạy này không đọc file")
        }
    }
  }

  /** Đổi lỗi của engine thành đúng lỗi Spark sẽ ném. */
  private def fail(cause: Throwable): Nothing = {
    checkMemory()
    val error: Option[EngineError] = cause match {
      case e: NativeEngine.EngineException => Some(e.error())
      case _ =>
        try {
          Option(execution).flatMap(_.lastError().toScala)
        } catch {
          case NonFatal(e) =>
            cause.addSuppressed(e)
            None
        }
    }
    if (hosts != null) {
      hosts.failureFor(error.getOrElse(EngineError.getDefaultInstance)).foreach(e => throw e)
    }
    EngineFailure.raise(
      error, cause, expressions, buffers.inputs, context, file)
  }
}

/** Đổi lỗi của engine, dùng cho cả lần chạy và lúc dựng bảng băm. */
private[nativeengine] object EngineFailure {

  def raise(
      error: Option[EngineError],
      cause: Throwable,
      expressions: Array[Expression],
      inputs: Seq[InputFailure],
      context: TaskContext,
      file: Option[NativeFileSource]): Nothing = {
    error.map(e => (e.getKindCase, e)) match {
      case Some((EngineError.KindCase.EXPRESSION, e)) =>
        val expression = e.getExpression
        val id = expression.getExpressionId
        if (id < 0 || id >= expressions.length) {
          throw SparkException.internalError(s"Engine Rust gửi mã biểu thức lạ: $id", cause)
        }
        ErrorReplay.raise(expressions(id), expression.getOperandsList.asScala.toSeq)
      case Some((EngineError.KindCase.INPUT, e)) =>
        throw inputs.lift(e.getInput.getIndex).flatMap(_.failure).getOrElse(
          SparkException.internalError(
            s"Không đưa được dữ liệu vào engine Rust: ${e.getInput.getMessage}", cause))
      case Some((EngineError.KindCase.CANCELLED, _)) =>
        context.killTaskIfInterrupted()
        // Spark chạy lại không giới hạn task bị huỷ, nên chỉ báo huỷ khi task thật sự bị huỷ
        throw SparkException.internalError("Engine native dừng dù task không bị huỷ", cause)
      case Some((EngineError.KindCase.OUT_OF_MEMORY, e)) =>
        // Đang chờ bộ nhớ mà task bị huỷ thì cũng ra lỗi này
        context.killTaskIfInterrupted()
        val memory = e.getOutOfMemory
        throw SparkCoreErrors.outOfMemoryError(
          memory.getRequestedBytes, memory.getGrantedBytes, "")
      case Some((EngineError.KindCase.FILE, e)) if file.isDefined =>
        context.killTaskIfInterrupted()
        // File hỏng giữa chừng thì ném đúng lỗi Spark ném, kèm ngoại lệ đọc file nếu có
        val source = file.get
        throw FileDataSourceV2.attachFilePath(
          source.path, source.failure.getOrElse(new IOException(e.getFile)))
      case Some((EngineError.KindCase.SPARK_INTERNAL, e)) =>
        throw SparkException.internalError(e.getSparkInternal, cause)
      case Some((EngineError.KindCase.INTERNAL, e)) =>
        throw SparkException.internalError(s"Engine native bị lỗi: ${e.getInternal}", cause)
      case Some(_) =>
        throw SparkException.internalError(s"Engine native bị lỗi: ${cause.getMessage}", cause)
      case None =>
        throw SparkException.internalError(
          s"Engine native bị lỗi: ${cause.getMessage}", cause)
    }
  }
}

/** Partition như CartesianRDD, trả hai iterator chỉ mở khi đọc để bên phải được đọc trước. */
private class NativeCartesianRDD(first: RDD[Any], second: RDD[Any])
  extends CartesianRDD[Any, Any](first.sparkContext, first, second) {
  override def compute(split: Partition, context: TaskContext): Iterator[(Any, Any)] = {
    val partition = split.asInstanceOf[CartesianPartition]
    val left: Iterator[Any] = Iterator(0).flatMap(_ => rdd1.iterator(partition.s1, context))
    val right: Iterator[Any] = Iterator(0).flatMap(_ => rdd2.iterator(partition.s2, context))
    Iterator.single((left, right))
  }
}
