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

import scala.jdk.CollectionConverters._
import scala.jdk.OptionConverters._
import scala.util.control.NonFatal

import org.apache.arrow.c.{ArrowArrayStream, Data}
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.ArrowReader

import org.apache.spark.{SparkException, TaskContext, TaskKilledException}
import org.apache.spark.errors.SparkCoreErrors
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, SortOrder}
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.execution.{ExplainUtils, SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.execution.vectorized.ReusedArrowColumnVector
import org.apache.spark.sql.nativeengine.proto.EngineError
import org.apache.spark.sql.nativeengine.serde.{PlanSerde, SerializedPlan}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.apache.spark.util.Utils

/**
 * Chạy một chuỗi Project và Filter bằng engine Rust.
 *
 * `operators` là các toán tử Spark được thay, xếp từ trên xuống. Con của toán tử cuối có thể đã cũ,
 * nên mọi thuộc tính được tính từ chuỗi dựng lại trên `child` hiện tại.
 */
private[sql] case class NativeExec(operators: Seq[SparkPlan], child: SparkPlan)
  extends UnaryExecNode with NativePlan {

  @transient private lazy val rebuilt: SparkPlan =
    operators.foldRight(child)((plan, below) => plan.withNewChildren(Seq(below)))

  /** Các toán tử của chuỗi có gốc `root`, xếp từ trên xuống. */
  private def chain(root: SparkPlan): Seq[SparkPlan] =
    Iterator.iterate(root)(_.children.head).take(operators.length).toSeq

  override def output: Seq[Attribute] = rebuilt.output

  override def outputPartitioning: Partitioning = rebuilt.outputPartitioning

  override def outputOrdering: Seq[SortOrder] = rebuilt.outputOrdering

  override def supportsColumnar: Boolean = true

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
    "nativeTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "time in native engine"))

  override def nodeName: String = "Native" + operators.map(_.nodeName).distinct.mkString

  override protected def stringArgs: Iterator[Any] =
    Iterator(operators.map(_.simpleString(conf.maxToStringFields)).mkString("[", ", ", "]"))

  override def verboseStringWithOperatorId(): String = {
    val replaced = operators.map(_.simpleString(conf.maxToStringFields))
    s"""
       |$formattedNodeName
       |${ExplainUtils.generateFieldString("Replaced", replaced)}
       |${ExplainUtils.generateFieldString("Output", output)}
       |${ExplainUtils.generateFieldString("Input", child.output)}
       |""".stripMargin
  }

  /** Dạng chuẩn của cả chuỗi, để hai đoạn cùng ngữ nghĩa bằng nhau và dùng lại được exchange. */
  override protected def doCanonicalize(): SparkPlan =
    NativeExec(chain(rebuilt.canonicalized), child.canonicalized)

  override protected def doExecute(): RDD[InternalRow] = {
    throw SparkException.internalError(s"$nodeName chỉ trả dữ liệu dạng cột")
  }

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val serialized = PlanSerde.serialize(chain(rebuilt), child, conf) match {
      case Right(plan) => plan
      case Left(fallbacks) => throw SparkException.internalError(
        s"Không đổi được kế hoạch sang engine native: ${fallbacks.mkString(", ")}")
    }
    val rows = if (child.supportsColumnar) {
      child.executeColumnar().mapPartitionsInternal { batches =>
        batches.flatMap { batch =>
          // Giải phóng batch sau khi đã đọc hết dòng, như ColumnarToRowExec
          batch.rowIterator().asScala ++ {
            batch.closeIfFreeable()
            Iterator.empty
          }
        }
      }
    } else {
      child.execute()
    }
    NativeExec.run(
      rows,
      serialized,
      child.schema,
      conf.sessionLocalTimeZone,
      conf.arrowMaxBytesPerBatch,
      conf.getConf(NativeEngineConf.LIBRARY_PATH),
      longMetric("numInputRows"),
      longMetric("numOutputRows"),
      longMetric("nativeTime"))
  }

  override protected def withNewChildInternal(newChild: SparkPlan): NativeExec =
    copy(child = newChild)
}

private[sql] object NativeExec {

  /** Đặt ngoài lớp toán tử để closure gửi executor không giữ SparkPlan hay SparkSession. */
  private def run(
      rows: RDD[InternalRow],
      serialized: SerializedPlan,
      schema: StructType,
      timeZoneId: String,
      maxBytes: Long,
      libraryPath: Option[String],
      numInputRows: SQLMetric,
      numOutputRows: SQLMetric,
      nativeTime: SQLMetric): RDD[ColumnarBatch] = {
    val plan = serialized.fragment.toByteArray
    val batchSize = serialized.fragment.getBatchSize
    val operatorCount = Iterator.iterate(serialized.fragment.getRoot)(_.getChildren(0))
      .takeWhile(!_.hasInput)
      .length
    val expressions = serialized.expressions

    rows.mapPartitionsWithIndexInternal { (index, iterator) =>
      val context = TaskContext.get()
      val engine = NativeEngine.load(libraryPath.orNull)
      val execution = new NativeTaskExecution(
        context, expressions, operatorCount, numOutputRows, nativeTime)
      context.addTaskCompletionListener[Unit](_ => execution.close())
      execution.open(engine, plan, index, allocator => new RowToArrowReader(
        allocator, iterator, schema, timeZoneId, batchSize, maxBytes, numInputRows))
      execution
    }
  }
}

/**
 * Một lần chạy engine trong một task, giữ mọi tài nguyên của riêng nó.
 *
 * Mỗi lần gọi hasNext hoặc next đọc tối đa một batch, batch cũ hết hiệu lực khi đọc batch mới.
 */
private class NativeTaskExecution(
    context: TaskContext,
    expressions: Array[Expression],
    operatorCount: Int,
    numOutputRows: SQLMetric,
    nativeTime: SQLMetric)
  extends Iterator[ColumnarBatch] {

  private var allocator: BufferAllocator = _
  private var input: RowToArrowReader = _
  private var inputStream: ArrowArrayStream = _
  private var outputStream: ArrowArrayStream = _
  private var execution: NativeEngine#Execution = _
  private var output: ArrowReader = _
  private var root: VectorSchemaRoot = _
  private var batch: ColumnarBatch = _
  private var loaded = false
  private var finished = false
  private var closed = false

  def open(
      engine: NativeEngine,
      plan: Array[Byte],
      partition: Int,
      newInput: BufferAllocator => RowToArrowReader): Unit = synchronized {
    allocator = ArrowUtils.rootAllocator.newChildAllocator(
      s"native engine stage ${context.stageId()} task ${context.taskAttemptId()}",
      0,
      Long.MaxValue)
    input = newInput(allocator)
    inputStream = ArrowArrayStream.allocateNew(allocator)
    Data.exportArrayStream(allocator, input, inputStream)
    outputStream = ArrowArrayStream.allocateNew(allocator)
    try {
      execution = engine.open(plan, Array(inputStream.memoryAddress()), partition, hooks(),
        outputStream.memoryAddress())
      output = Data.importArrayStream(allocator, outputStream)
      // Nhập xong thì Arrow đã tự đóng struct này
      outputStream = null
      root = output.getVectorSchemaRoot
    } catch {
      case NonFatal(e) => fail(e)
    }
    // Vector được dùng lại cho mọi batch nên Spark không được đóng chúng giữa chừng
    val columns = root.getFieldVectors.asScala.map(new ReusedArrowColumnVector(_))
    batch = new ColumnarBatch(columns.toArray[ColumnVector])
  }

  override def hasNext: Boolean = synchronized {
    if (closed) {
      throw SparkException.internalError("Đọc kết quả của engine native sau khi task đã đóng")
    }
    if (!loaded && !finished) {
      try {
        loaded = output.loadNextBatch()
      } catch {
        case NonFatal(e) => fail(e)
      }
      finished = !loaded
    }
    loaded
  }

  override def next(): ColumnarBatch = synchronized {
    if (!hasNext) {
      throw new NoSuchElementException("Engine native đã trả hết dữ liệu")
    }
    loaded = false
    batch.setNumRows(root.getRowCount)
    batch
  }

  /** Đóng đúng một lần, một bước lỗi thì các bước sau vẫn chạy. */
  def close(): Unit = synchronized {
    if (!closed) {
      closed = true
      if (output != null) {
        Utils.tryLogNonFatalError(output.close())
      }
      if (execution != null) {
        Utils.tryLogNonFatalError(reportMetrics())
        Utils.tryLogNonFatalError(execution.close())
      }
      if (input != null) {
        Utils.tryLogNonFatalError(input.close())
      }
      Seq(inputStream, outputStream).filter(_ != null).foreach(release)
      if (allocator != null) {
        Utils.tryLogNonFatalError(allocator.close())
      }
    }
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

  /** Số đo xếp theo thứ tự duyệt trước, nên toán tử gốc đứng đầu và luồng đầu vào đứng cuối. */
  private def reportMetrics(): Unit = {
    val operators = execution.metrics().getOperatorsList.asScala.take(operatorCount)
    operators.headOption.foreach(top => numOutputRows.add(top.getOutputRows))
    nativeTime.add(operators.map(_.getElapsedNanos).sum)
  }

  private def hooks(): NativeEngine.TaskHooks = {
    val task = context
    new NativeEngine.TaskHooks {
      override def isCancelled(): Boolean = task.isInterrupted()
      // Chưa nối với TaskMemoryManager nên cấp đúng số được xin
      override def acquireMemory(bytes: Long): Long = bytes
      override def releaseMemory(bytes: Long): Unit = {}
    }
  }

  /** Đổi lỗi của engine thành đúng lỗi Spark sẽ ném. */
  private def fail(cause: Throwable): Nothing = {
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
    error.map(e => (e.getKindCase, e)) match {
      case Some((EngineError.KindCase.EXPRESSION, e)) =>
        val expression = e.getExpression
        val id = expression.getExpressionId
        if (id < 0 || id >= expressions.length) {
          throw SparkException.internalError(s"Engine Rust gửi mã biểu thức lạ: $id", cause)
        }
        ErrorReplay.raise(expressions(id), expression.getOperandsList.asScala.toSeq)
      case Some((EngineError.KindCase.INPUT, _)) =>
        throw Option(input).flatMap(_.failure).getOrElse(SparkException.internalError(
          "Engine Rust báo lỗi đầu vào nhưng phía JVM không ghi nhận lỗi nào", cause))
      case Some((EngineError.KindCase.CANCELLED, _)) =>
        context.killTaskIfInterrupted()
        throw new TaskKilledException("engine native báo task đã bị huỷ")
      case Some((EngineError.KindCase.OUT_OF_MEMORY, e)) =>
        val memory = e.getOutOfMemory
        throw SparkCoreErrors.outOfMemoryError(
          memory.getRequestedBytes, memory.getGrantedBytes, "")
      case Some((_, e)) =>
        throw SparkException.internalError(s"Engine native bị lỗi: ${e.getInternal}", cause)
      case None =>
        throw SparkException.internalError(
          s"Engine native bị lỗi: ${cause.getMessage}", cause)
    }
  }
}
