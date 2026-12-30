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

import org.apache.spark.{SparkException, TaskContext}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Expression}
import org.apache.spark.sql.catalyst.expressions.{GenericInternalRow, JoinedRow, PlanExpression}
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, FullOuter, Inner, JoinType}
import org.apache.spark.sql.catalyst.plans.{LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.execution.{BinaryExecNode, ColumnarToRowExec, ProjectExec}
import org.apache.spark.sql.execution.{RDDScanExec, SparkPlan}
import org.apache.spark.sql.execution.joins.BroadcastNestedLoopJoinExec
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.nativeengine.serde.{PlanSerde, SerializedPlan, TypeSerde}
import org.apache.spark.sql.types.{BinaryType, StructType}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.ArrayImplicits._

/**
 * BroadcastNestedLoopJoinExec phải giữ dòng bên dựng. Rust ghép cặp và tìm dòng dựng đã khớp,
 * JVM gom lại rồi phát dòng dựng theo thứ tự của Spark.
 */
private[sql] case class NativeLoopBuildExec(
    left: SparkPlan,
    right: SparkPlan,
    buildSide: BuildSide,
    joinType: JoinType,
    condition: Option[Expression])
  extends BinaryExecNode with NativePlan {

  @transient private lazy val join =
    BroadcastNestedLoopJoinExec(left, right, buildSide, joinType, condition)

  private def stream: SparkPlan = if (buildSide == BuildLeft) right else left

  private def build: SparkPlan = if (buildSide == BuildLeft) left else right

  override def output: Seq[Attribute] = join.output

  override def outputPartitioning: Partitioning = join.outputPartitioning

  override def supportsColumnar: Boolean = true

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "nativeTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "time in native engine"))

  override protected def doExecute(): RDD[InternalRow] =
    throw SparkException.internalError(s"$nodeName chỉ trả dữ liệu dạng cột")

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val relation = build.executeBroadcast[Array[InternalRow]]()
    val result = joinType match {
      case LeftSemi => existenceRows(relation, exists = true)
      case LeftAnti => existenceRows(relation, exists = false)
      case _: ExistenceJoin => flaggedRows(relation)
      case _ =>
        // Cặp khớp theo từng partition đứng trước, dòng dựng không khớp đứng cuối
        sparkContext.union(Seq(matchedPairs(), unmatchedRows(relation)))
    }
    val numOutputRows = longMetric("numOutputRows")
    result.mapPartitionsInternal(_.map { batch =>
      numOutputRows += batch.numRows()
      batch
    })
  }

  /** Nối trong, riêng FULL OUTER giữ thêm dòng quét không khớp. */
  private def matchedPairs(): RDD[ColumnarBatch] = {
    val pairs = join.copy(joinType = NativeLoopBuildExec.pairType(joinType, buildSide))
    NativeExec(Seq(pairs), stream, builds = Seq(build)).executeColumnar()
  }

  private def unmatchedRows(relation: Broadcast[Array[InternalRow]]): RDD[ColumnarBatch] = {
    val bits = matchedBits(relation)
    toColumnar(NativeLoopBuildExec.unmatched(
      bits, relation, output, stream.output, build.output))
  }

  private def existenceRows(
      relation: Broadcast[Array[InternalRow]],
      exists: Boolean): RDD[ColumnarBatch] = {
    if (condition.isEmpty) {
      // Chỉ cần biết bên quét có dòng nào không
      val first = if (stream.supportsColumnar) {
        ColumnarToRowExec(stream).executeTake(1)
      } else {
        stream.executeTake(1)
      }
      val rows = if (first.nonEmpty == exists) {
        sparkContext.makeRDD(relation.value.toImmutableArraySeq)
      } else {
        sparkContext.emptyRDD[InternalRow]
      }
      toColumnar(NativeLoopBuildExec.project(rows, output))
    } else {
      val matched = collectBits(relation)
      val buildRows = relation.value
      val rows = buildRows.indices
        .filter(i => NativeLoopBuildExec.isSet(matched, i) == exists)
        .map(i => buildRows(i).copy())
      toColumnar(NativeLoopBuildExec.project(sparkContext.makeRDD(rows), output))
    }
  }

  private def flaggedRows(relation: Broadcast[Array[InternalRow]]): RDD[ColumnarBatch] = {
    val matched = collectBits(relation)
    val buildRows = relation.value
    val rows = buildRows.indices.map { i =>
      val flag = new GenericInternalRow(Array[Any](NativeLoopBuildExec.isSet(matched, i)))
      new JoinedRow(buildRows(i).copy(), flag): InternalRow
    }
    toColumnar(NativeLoopBuildExec.project(sparkContext.makeRDD(rows), output))
  }

  private def collectBits(relation: Broadcast[Array[InternalRow]]): Array[Byte] = {
    val zero = new Array[Byte](NativeLoopBuildExec.byteLength(relation.value.length))
    matchedBits(relation).fold(zero)(NativeLoopBuildExec.or)
  }

  /** Tập dòng dựng đã khớp của từng partition bên quét. */
  private def matchedBits(relation: Broadcast[Array[InternalRow]]): RDD[Array[Byte]] = {
    // Kế hoạch nối trong cùng điều kiện, đổi sang chế độ chỉ trả tập dòng khớp
    val inner = join.copy(joinType = Inner)
    val serialized = PlanSerde.serialize(Seq(inner), stream, conf, None,
      s => throw SparkException.internalError(s"Không nhận subquery: $s")) match {
      case Right(plan) => NativeLoopBuildExec.matchedOnly(plan)
      case Left(fallbacks) => throw SparkException.internalError(
        s"Không đổi được kế hoạch sang engine native: ${fallbacks.mkString(", ")}")
    }
    val batchSize = serialized.fragment.getBatchSize
    val table = JoinInput(
      serialized.tables.head,
      build.executeBroadcast[AnyRef](),
      conf.sessionLocalTimeZone,
      batchSize,
      conf.arrowMaxBytesPerBatch,
      SQLMetrics.createMetric(sparkContext, "number of build rows"))
    val run = LoopBuildRun(
      serialized.fragment.toByteArray,
      serialized.expressions,
      table,
      conf.getConf(NativeEngineConf.LIBRARY_PATH),
      longMetric("nativeTime"),
      // Dòng tập bit không phải dòng kết quả nên đếm vào chỉ số riêng
      SQLMetrics.createMetric(sparkContext, "number of matched bitsets"))

    val schema: StructType = stream.schema
    val timeZoneId = conf.sessionLocalTimeZone
    val maxBytes = conf.arrowMaxBytesPerBatch
    val numInputRows = SQLMetrics.createMetric(sparkContext, "number of input rows")
    if (BatchToArrowReader.producesArrow(stream)) {
      run.execute(stream.executeColumnar()) { (allocator, batches: Iterator[ColumnarBatch]) =>
        new BatchToArrowReader(allocator, batches, schema, timeZoneId, batchSize, numInputRows)
      }
    } else {
      val rows = if (stream.supportsColumnar) {
        stream.executeColumnar().mapPartitionsInternal(_.flatMap(NativeExec.batchRows))
      } else {
        stream.execute()
      }
      run.execute(rows) { (allocator, iterator: Iterator[InternalRow]) =>
        new RowToArrowReader(
          allocator, iterator, schema, timeZoneId, batchSize, maxBytes, numInputRows)
      }
    }
  }

  /** Đưa các dòng JVM sinh ra thành batch Arrow qua một Project không đổi gì. */
  private def toColumnar(rows: RDD[InternalRow]): RDD[ColumnarBatch] = {
    val scan = RDDScanExec(output, rows, "NativeLoopBuild")
    NativeExec(Seq(ProjectExec(output, scan)), scan).executeColumnar()
  }

  override protected def withNewChildrenInternal(
      newLeft: SparkPlan, newRight: SparkPlan): NativeLoopBuildExec =
    copy(left = newLeft, right = newRight)
}

/** Những gì một task cần để tính tập dòng khớp, không giữ SparkPlan. */
private case class LoopBuildRun(
    plan: Array[Byte],
    expressions: Array[Expression],
    table: JoinInput,
    libraryPath: Option[String],
    nativeTime: SQLMetric,
    numBitSets: SQLMetric) {

  def execute[T: ClassTag](rdd: RDD[T])(
      newReader: (BufferAllocator, Iterator[T]) => ArrowReader with InputFailure)
      : RDD[Array[Byte]] = {
    val run = this
    rdd.mapPartitionsWithIndexInternal { (index, iterator) =>
      val context = TaskContext.get()
      val engine = NativeEngine.load(run.libraryPath.orNull)
      val execution = new NativeTaskExecution(
        context, run.expressions, 1, run.numBitSets, run.nativeTime)
      context.addTaskCompletionListener[Unit](_ => execution.close())
      val input = (allocator: BufferAllocator) => newReader(allocator, iterator)
      execution.open(engine, run.plan, index, Seq(input), joins = Seq(run.table))
      var bits: Array[Byte] = null
      // Đọc tới hết để lỗi được ném và lần chạy tự đóng
      execution.foreach { batch =>
        if (batch.numRows() > 0) {
          bits = batch.column(0).getBinary(0)
        }
      }
      if (bits == null) {
        throw SparkException.internalError("Engine native không trả tập dòng khớp")
      }
      Iterator.single(bits)
    }
  }
}

private[sql] object NativeLoopBuildExec {

  /** Phép nối phải giữ dòng bên dựng. */
  def handles(plan: SparkPlan): Boolean = plan match {
    case join: BroadcastNestedLoopJoinExec =>
      (join.joinType, join.buildSide) match {
        case (FullOuter, _) | (LeftOuter, BuildLeft) | (RightOuter, BuildRight) => true
        case (LeftSemi | LeftAnti | _: ExistenceJoin, BuildLeft) => true
        case _ => false
      }
    case _ => false
  }

  /** Lý do phải để Spark chạy, rỗng nghĩa là chạy được. */
  def unsupportedReasons(join: BroadcastNestedLoopJoinExec): Seq[Fallback] = {
    val unsafe = join.condition.exists { condition =>
      !condition.deterministic || condition.exists(_.isInstanceOf[PlanExpression[_]])
    }
    if (unsafe) {
      Seq(Fallback(FallbackReason.EXPRESSION,
        "điều kiện nối giữ bên dựng có subquery hoặc không tất định"))
    } else {
      val variants = Seq(Inner, pairType(join.joinType, join.buildSide)).distinct
      variants.flatMap(t => PlanSerde.unsupportedReasons(join.copy(joinType = t))).distinct
    }
  }

  def apply(join: BroadcastNestedLoopJoinExec, left: SparkPlan, right: SparkPlan)
      : NativeLoopBuildExec = {
    val native = new NativeLoopBuildExec(
      left, right, join.buildSide, join.joinType, join.condition)
    join.logicalLink.foreach(native.setLogicalLink)
    native
  }

  /** Loại nối cho phần cặp khớp: FULL OUTER thành nối ngoài giữ bên quét. */
  private def pairType(joinType: JoinType, buildSide: BuildSide): JoinType = joinType match {
    case FullOuter if buildSide == BuildRight => LeftOuter
    case FullOuter => RightOuter
    case _ => Inner
  }

  private def matchedOnly(plan: SerializedPlan): SerializedPlan = {
    val root = plan.fragment.getRoot
    val field = TypeSerde.toProto(AttributeReference("matched", BinaryType)()).fold(
      reason => throw SparkException.internalError(s"Không đổi được kiểu BINARY: $reason"),
      identity)
    val changed = root.toBuilder
      .setHashJoin(root.getHashJoin.toBuilder.setBuildMatched(true))
      .clearOutput()
      .addOutput(field)
    plan.copy(fragment = plan.fragment.toBuilder.setRoot(changed).build())
  }

  private def byteLength(rows: Int): Int = ((rows.toLong + 7) / 8).toInt

  private def isSet(bits: Array[Byte], row: Int): Boolean =
    (bits(row >> 3) & (1 << (row & 7))) != 0

  /** Gộp tập thứ hai vào tập thứ nhất. */
  private def or(into: Array[Byte], other: Array[Byte]): Array[Byte] = {
    if (into.length != other.length) {
      throw SparkException.internalError(
        s"Tập dòng khớp dài ${other.length} byte thay vì ${into.length}")
    }
    var i = 0
    while (i < into.length) {
      into(i) = (into(i) | other(i)).toByte
      i += 1
    }
    into
  }

  /** Đặt ngoài lớp toán tử để closure không giữ SparkPlan. */
  private def project(rows: RDD[InternalRow], output: Seq[Attribute]): RDD[InternalRow] =
    rows.mapPartitionsInternal { iterator =>
      val projection = UnsafeProjection.create(output, output)
      iterator.map(projection(_))
    }

  /** Dòng dựng chưa khớp kèm null, gom về một partition như Spark. */
  private def unmatched(
      bits: RDD[Array[Byte]],
      relation: Broadcast[Array[InternalRow]],
      output: Seq[Attribute],
      streamed: Seq[Attribute],
      build: Seq[Attribute]): RDD[InternalRow] = {
    bits
      .repartition(1)
      .mapPartitions { iterator =>
        val zero = new Array[Byte](byteLength(relation.value.length))
        Iterator.single(iterator.foldLeft(zero)(or))
      }
      .mapPartitionsInternal(_.flatMap { matched =>
        val buildRows = relation.value
        val joined = new JoinedRow
        joined.withLeft(new GenericInternalRow(streamed.length))
        val projection = UnsafeProjection.create(
          output, (streamed ++ build).map(_.withNullability(true)))
        buildRows.indices.iterator
          .filter(i => !isSet(matched, i))
          .map(i => projection(joined.withRight(buildRows(i))): InternalRow)
      })
  }
}
