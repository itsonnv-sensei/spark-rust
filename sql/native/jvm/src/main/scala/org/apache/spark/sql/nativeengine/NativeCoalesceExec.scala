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

import org.apache.spark.{SparkContext, SparkException, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, SortOrder}
import org.apache.spark.sql.catalyst.plans.logical.{Range => LogicalRange}
import org.apache.spark.sql.catalyst.plans.physical.{Partitioning, SinglePartition}
import org.apache.spark.sql.catalyst.plans.physical.UnknownPartitioning
import org.apache.spark.sql.execution.{LeafExecNode, RangeExec, SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.nativeengine.serde.SourceSerde
import org.apache.spark.sql.vectorized.ColumnarBatch

/** CoalesceExec dạng cột: gom partition và chuyển thẳng batch Arrow của con lên trên. */
private[sql] case class NativeCoalesceExec(numPartitions: Int, child: SparkPlan)
  extends UnaryExecNode with NativePlan {

  override def output: Seq[Attribute] = child.output

  override def outputPartitioning: Partitioning =
    if (numPartitions == 1) SinglePartition else UnknownPartitioning(numPartitions)

  override def supportsColumnar: Boolean = true

  override protected def doExecute(): RDD[InternalRow] =
    throw SparkException.internalError(s"$nodeName chỉ trả dữ liệu dạng cột")

  // Mỗi partition cha mở lần chạy riêng và đóng khi đọc hết, rồi mới mở partition kế
  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val rdd = child.executeColumnar()
    if (numPartitions == 1 && rdd.getNumPartitions < 1) {
      // SinglePartition thì phải có đúng một partition dù rỗng
      sparkContext.parallelize(Seq.empty[ColumnarBatch], 1)
    } else {
      rdd.coalesce(numPartitions, shuffle = false)
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): NativeCoalesceExec =
    copy(child = newChild)
}

/** RangeExec chạy bằng Rust, chia partition và đếm số đo như Spark. */
private[sql] case class NativeRangeExec(range: LogicalRange)
  extends LeafExecNode with NativePlan {

  // Giữ số partition tính lúc lập kế hoạch, giống RangeExec
  @transient private val spec = RangeExec(range)

  override def output: Seq[Attribute] = range.output

  override def outputOrdering: Seq[SortOrder] = range.outputOrdering

  override def outputPartitioning: Partitioning = spec.outputPartitioning

  override def supportsColumnar: Boolean = true

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "nativeTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "time in native engine"))

  override def simpleString(maxFields: Int): String =
    s"$nodeName (${range.start}, ${range.end}, step=${range.step}, splits=${spec.numSlices})"

  override protected def doCanonicalize(): SparkPlan =
    NativeRangeExec(range.canonicalized.asInstanceOf[LogicalRange])

  override protected def doExecute(): RDD[InternalRow] =
    throw SparkException.internalError(s"$nodeName chỉ trả dữ liệu dạng cột")

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    if (spec.isEmptyRange) {
      sparkContext.emptyRDD[ColumnarBatch]
    } else {
      NativeRangeExec.run(
        sparkContext,
        SourceSerde.rangeFragment(spec, conf).toByteArray,
        spec.numSlices,
        conf.getConf(NativeEngineConf.LIBRARY_PATH),
        longMetric("numOutputRows"),
        longMetric("nativeTime"))
    }
  }
}

private[sql] object NativeRangeExec {

  /** None khi phải để Spark sinh dãy số. */
  def replace(range: RangeExec): Option[NativeRangeExec] =
    Option.when(SourceSerde.rangeSupported(range)) {
      val native = NativeRangeExec(range.range)
      range.logicalLink.foreach(native.setLogicalLink)
      native
    }

  /** Đặt ngoài lớp toán tử để closure gửi executor không giữ SparkPlan. */
  private def run(
      sparkContext: SparkContext,
      plan: Array[Byte],
      slices: Int,
      libraryPath: Option[String],
      numOutputRows: SQLMetric,
      nativeTime: SQLMetric): RDD[ColumnarBatch] = {
    sparkContext.parallelize(0 until slices, slices).mapPartitionsWithIndexInternal {
      (index, _) =>
        val context = TaskContext.get()
        val engine = NativeEngine.load(libraryPath.orNull)
        // Một toán tử lá, không có biểu thức nào có thể lỗi
        val execution = new NativeTaskExecution(
          context, Array.empty[Expression], 1, numOutputRows, nativeTime)
        context.addTaskCompletionListener[Unit](_ => execution.close())
        execution.open(engine, plan, index, Nil)
        execution.map { batch =>
          context.taskMetrics().inputMetrics.incRecordsRead(batch.numRows())
          batch
        }
    }
  }
}
