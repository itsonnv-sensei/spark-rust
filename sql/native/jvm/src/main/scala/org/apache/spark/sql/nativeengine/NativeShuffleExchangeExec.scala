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

import scala.concurrent.Future
import scala.jdk.CollectionConverters._

import org.apache.spark.{MapOutputStatistics, PartitionIdPassthrough, ShuffleDependency}
import org.apache.spark.{SparkEnv, TaskContext}
import org.apache.spark.internal.config
import org.apache.spark.rdd.RDD
import org.apache.spark.shuffle.{ShuffleWriteMetricsReporter, ShuffleWriteProcessor}
import org.apache.spark.shuffle.checksum.RowBasedChecksum
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Literal}
import org.apache.spark.sql.catalyst.expressions.{Expression, Murmur3Hash, Pmod}
import org.apache.spark.sql.catalyst.expressions.{UnsafeProjection, XxHash64}
import org.apache.spark.sql.catalyst.plans.logical.Statistics
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, Partitioning}
import org.apache.spark.sql.catalyst.plans.physical.{RangePartitioning, RoundRobinPartitioning}
import org.apache.spark.sql.catalyst.plans.physical.SinglePartition
import org.apache.spark.sql.execution.{ShufflePartitionSpec, SparkPlan, SQLExecution}
import org.apache.spark.sql.execution.{CoalescedPartitionSpec, UnaryExecNode}
import org.apache.spark.sql.execution.exchange.{ENSURE_REQUIREMENTS, ShuffleExchangeExec}
import org.apache.spark.sql.execution.exchange.{ShuffleExchangeLike, ShuffleOrigin}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.execution.metric.{SQLShuffleReadMetricsReporter,
  SQLShuffleWriteMetricsReporter}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.serde.{CollationKeySerde, CollationSerde}
import org.apache.spark.sql.nativeengine.serde.StreamingSerde
import org.apache.spark.sql.nativeengine.serde.{CompositeTypes, ExpressionRegistry,
  ExpressionSerde, PlanSerde, RangeSerde}
import org.apache.spark.sql.types.{BinaryType, IntegerType, LongType}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.random.XORShiftRandom

/**
 * Toán tử gốc của đoạn Rust ghi shuffle, chỉ dùng để đổi sang protobuf. `bounds` là dòng biên
 * của RangePartitioning.
 */
private[sql] case class NativeShuffleWriteExec(
    partitioning: Partitioning,
    checksum: Boolean,
    child: SparkPlan,
    bounds: Seq[InternalRow] = Nil)
  extends UnaryExecNode {

  override def output: Seq[Attribute] = NativeShuffleWriteExec.Output

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException(s"$nodeName chỉ chạy bên trong NativeExec")

  override protected def withNewChildInternal(newChild: SparkPlan): NativeShuffleWriteExec =
    copy(child = newChild)
}

private[sql] object NativeShuffleWriteExec {

  val Output: Seq[Attribute] = Seq(
    AttributeReference("partition", IntegerType, nullable = false)(),
    AttributeReference("payload", BinaryType, nullable = false)(),
    AttributeReference("checksum_xor", LongType, nullable = false)(),
    AttributeReference("checksum_sum", LongType, nullable = false)())

  def toProto(
      write: NativeShuffleWriteExec,
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.ShuffleWrite] = {
    val columns = write.child.output
    val builder = proto.ShuffleWrite.newBuilder()
    def convert(expression: Expression) = ExpressionSerde.toProto(expression, columns, registry)
    val partitionErrors: Seq[Fallback] = write.partitioning match {
      case SinglePartition =>
        builder.setPartitions(1)
        Nil
      // Spark băm khoá collation còn engine băm byte gốc
      // Collation ICU và chuỗi có collation nằm trong kiểu lồng nhau
      case HashPartitioning(expressions, _)
          if !expressions.forall(e => CollationKeySerde.hashable(e.dataType)) =>
        Seq(Fallback(FallbackReason.COLLATION, "chia theo chuỗi có collation"))
      case HashPartitioning(expressions, partitions) =>
        // Băm khoá collation để cùng giá trị với partitionIdExpression của Spark
        val keys = expressions.map(CollationKeySerde.key)
        convert(Pmod(new Murmur3Hash(keys), Literal(partitions)))
          .map(builder.setPartitions(partitions).setPartitionId).left.toOption.toSeq
      case RangePartitioning(ordering, _) =>
        RangeSerde.toProto(ordering, columns, write.bounds, registry) match {
          case Left(errors) => errors
          case Right(range) =>
            builder.setPartitions(write.bounds.length + 1).setRange(range)
            Nil
        }
      // Một partition thì Spark không xếp lại và mọi dòng về đó
      case RoundRobinPartitioning(partitions) =>
        builder.setPartitions(partitions).setRoundRobin(partitions > 1)
          .setSortRows(partitions > 1 && write.conf.sortBeforeRepartition)
        Nil
      case other => Seq(unsupported(other))
    }
    val checksumErrors = if (write.checksum && columns.nonEmpty) {
      // Mã này chỉ so giữa các lần chạy lại của cùng một task nên băm theo dạng của engine là đủ
      val stored = columns.map(c =>
        c.withDataType(CollationSerde.physical(CompositeTypes.physical(c.dataType))))
      convert(new XxHash64(stored)).map(builder.setRowHash).left.toOption
    } else {
      None
    }
    val errors = partitionErrors ++ checksumErrors
    if (errors.isEmpty) Right(builder.build()) else Left(errors.distinct)
  }

  def unsupported(partitioning: Partitioning): Fallback =
    Fallback(FallbackReason.OPERATOR, partitioning.getClass.getSimpleName.stripSuffix("$"))
}

/**
 * Thay ShuffleExchangeExec khi con là một đoạn Rust. Rust chia dòng và đóng gói, Spark ghi, nén
 * và phát các gói như mọi shuffle.
 */
private[sql] case class NativeShuffleExchangeExec(
    override val outputPartitioning: Partitioning,
    child: SparkPlan,
    shuffleOrigin: ShuffleOrigin = ENSURE_REQUIREMENTS,
    advisoryPartitionSize: Option[Long] = None)
  extends ShuffleExchangeLike with NativePlan {

  import NativeShuffleExchangeExec.usesChecksum

  private lazy val writeMetrics =
    SQLShuffleWriteMetricsReporter.createShuffleWriteMetrics(sparkContext)
  private lazy val readMetrics =
    SQLShuffleReadMetricsReporter.createShuffleReadMetrics(sparkContext)

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "dataSize" -> SQLMetrics.createSizeMetric(sparkContext, "data size"),
    "numPartitions" -> SQLMetrics.createMetric(sparkContext, "number of partitions")
  ) ++ readMetrics ++ writeMetrics

  override def nodeName: String = "NativeExchange"

  // AQE đòi node shuffle giữ nguyên kiểu sau khi chèn bước chuyển dạng, nên phải đọc được dạng dòng
  override def supportsColumnar: Boolean = true

  override def supportsRowBased: Boolean = true

  private def nativeChild: NativeExec = child match {
    case native: NativeExec => native
    case other => throw new IllegalStateException(
      s"$nodeName cần con là NativeExec, nhận ${other.nodeName}")
  }

  // Lấy mẫu chạy lại phần bên dưới một lần, giống Spark
  @transient
  private lazy val rangeBounds: Seq[InternalRow] = outputPartitioning match {
    case RangePartitioning(ordering, partitions) if partitions > 1 =>
      val native = nativeChild
      val rows = NativeShuffleExchangeExec.rows(native.executeColumnar(), native.output)
      RangeSerde.sample(partitions, ordering, native.output, rows).toSeq
    case _ => Nil
  }

  // RangePartitioning có thể ra ít partition hơn yêu cầu khi có ít khoá khác nhau
  private def partitionCount: Int = outputPartitioning match {
    case _: RangePartitioning => rangeBounds.length + 1
    case other => other.numPartitions
  }

  @transient
  private lazy val inputRDD: RDD[Product2[Int, Payload]] = {
    val native = nativeChild
    val payloads = native.executeShuffleWrite(NativeShuffleWriteExec(
      outputPartitioning, usesChecksum(conf), native, rangeBounds))
    val rotation = outputPartitioning match {
      case RoundRobinPartitioning(partitions) => partitions
      case _ => 1
    }
    NativeShuffleExchangeExec.records(
      payloads,
      rotation,
      conf.sortBeforeRepartition,
      new PayloadStatistics(output.map(_.dataType).toArray),
      native.longMetric("numOutputRows"),
      writeMetrics(SQLShuffleWriteMetricsReporter.SHUFFLE_RECORDS_WRITTEN),
      longMetric("dataSize"))
  }

  @transient
  private lazy val shuffleDependency: ShuffleDependency[Int, Payload, Array[Byte]] = {
    val checksums = if (usesChecksum(conf)) partitionCount else 0
    val dependency = new ShuffleDependency[Int, Payload, Array[Byte]](
      inputRDD,
      new PartitionIdPassthrough(partitionCount),
      new PayloadSerializer,
      shuffleWriterProcessor = new PayloadWriteProcessor(writeMetrics),
      rowBasedChecksums = Array.fill[RowBasedChecksum](checksums)(new PayloadChecksum),
      _checksumMismatchFullRetryEnabled = conf.shuffleChecksumMismatchFullRetryEnabled,
      checksumMismatchQueryLevelRollbackEnabled =
        conf.shuffleChecksumMismatchQueryLevelRollbackEnabled)
    longMetric("numPartitions").set(dependency.partitioner.numPartitions)
    val executionId = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
    SQLMetrics.postDriverMetricUpdates(
      sparkContext, executionId, longMetric("numPartitions") :: Nil)
    dependency
  }

  @transient
  override lazy val mapOutputStatisticsFuture: Future[MapOutputStatistics] = {
    if (inputRDD.getNumPartitions == 0) {
      Future.successful(null)
    } else {
      sparkContext.submitMapStage(shuffleDependency)
    }
  }

  override def numMappers: Int = shuffleDependency.rdd.getNumPartitions

  override def numPartitions: Int = shuffleDependency.partitioner.numPartitions

  override def shuffleId: Int = shuffleDependency.shuffleId

  override def getShuffleRDD(partitionSpecs: Array[ShufflePartitionSpec]): RDD[ColumnarBatch] =
    new NativeShuffledRDD(
      shuffleDependency,
      readMetrics,
      partitionSpecs,
      child.schema,
      conf.sessionLocalTimeZone)

  override def runtimeStatistics: Statistics = {
    val rows = metrics(SQLShuffleWriteMetricsReporter.SHUFFLE_RECORDS_WRITTEN).value
    Statistics(metrics("dataSize").value, Some(rows))
  }

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] =
    getShuffleRDD(Array.tabulate[ShufflePartitionSpec](numPartitions)(
      i => CoalescedPartitionSpec(i, i + 1)))

  override protected def doExecute(): RDD[InternalRow] =
    NativeShuffleExchangeExec.rows(executeColumnar(), output)

  override protected def withNewChildInternal(newChild: SparkPlan): NativeShuffleExchangeExec =
    copy(child = newChild)
}

/** Các hàm đặt ngoài lớp toán tử để closure gửi executor không giữ SparkPlan. */
private[sql] object NativeShuffleExchangeExec {

  /** `exchange` đã có con được thay. Trả về chính nó khi shuffle phải do Spark làm. */
  def replace(exchange: ShuffleExchangeExec, streaming: Boolean): SparkPlan = {
    val conf = exchange.conf
    exchange.child match {
      case native: NativeExec
          if (!streaming || StreamingSerde.supportsShuffle(exchange)) && !exchange.pipelined &&
            conf.getConf(NativeEngineConf.SHUFFLE_ENABLED) =>
        val partitioning = exchange.outputPartitioning
        // Thêm RDD id vào seed thì không lấy được cùng mẫu với Spark
        val legacySeed = partitioning.isInstanceOf[RangePartitioning] &&
          SparkEnv.get.conf.get(config.LEGACY_RANGE_PARTITIONER_RDD_ID_SEED)
        val reasons = if (legacySeed) {
          Seq(NativeShuffleWriteExec.unsupported(partitioning))
        } else {
          unsupportedReasons(partitioning, native, conf)
        }
        if (reasons.isEmpty) {
          val replaced = NativeShuffleExchangeExec(
            exchange.outputPartitioning,
            native,
            exchange.shuffleOrigin,
            exchange.advisoryPartitionSize)
          replaced.copyTagsFrom(exchange)
          replaced
        } else {
          Fallback.record(exchange, reasons)
          exchange
        }
      case _ => exchange
    }
  }

  private def unsupportedReasons(
      partitioning: Partitioning,
      native: NativeExec,
      conf: SQLConf): Seq[Fallback] = {
    val supported = partitioning match {
      case SinglePartition | _: HashPartitioning | _: RangePartitioning => true
      case _: RoundRobinPartitioning => true
      case _ => false
    }
    if (!supported) {
      Seq(NativeShuffleWriteExec.unsupported(partitioning))
    } else if (native.operators.map(PlanSerde.weight).sum >= PlanSerde.MaxOperators) {
      Seq(Fallback(FallbackReason.OPERATOR, "đoạn Rust đã đủ số toán tử"))
    } else {
      PlanSerde.unsupportedReasons(
        NativeShuffleWriteExec(partitioning, usesChecksum(conf), native))
    }
  }

  /** Cùng điều kiện với ShuffleExchangeExec. */
  private def usesChecksum(conf: SQLConf): Boolean =
    conf.shuffleOrderIndependentChecksumEnabled || conf.shuffleChecksumMismatchFullRetryEnabled

  /**
   * Mỗi dòng của đoạn ghi là một bản ghi shuffle. `rotation` lớn hơn 1 khi xoay vòng, task cộng
   * thêm vị trí bắt đầu như Spark.
   */
  private def records(
      batches: RDD[ColumnarBatch],
      rotation: Int,
      sorted: Boolean,
      statistics: PayloadStatistics,
      numOutputRows: SQLMetric,
      recordsWritten: SQLMetric,
      dataSize: SQLMetric): RDD[Product2[Int, Payload]] = {
    batches.mapPartitionsWithIndexInternal((_, iterator) => {
      val context = TaskContext.get()
      val taskMetrics = context.taskMetrics().shuffleWriteMetrics
      val start = if (rotation > 1) {
        new XORShiftRandom(context.partitionId()).nextInt(rotation)
      } else {
        0
      }
      iterator.flatMap { batch =>
        // getBinary chép dữ liệu ra, nên bản ghi còn dùng được sau khi batch hết hiệu lực
        Iterator.range(0, batch.numRows()).map { i =>
          val turn = batch.column(0).getInt(i)
          val partition = if (start == 0) turn else ((turn.toLong + start) % rotation).toInt
          val payload = new Payload(
            batch.column(1).getBinary(i), batch.column(2).getLong(i), batch.column(3).getLong(i))
          val (rows, bytes) = statistics(payload.bytes)
          numOutputRows.add(rows)
          recordsWritten.add(rows)
          taskMetrics.incRecordsWritten(rows)
          dataSize.add(bytes)
          (partition, payload): Product2[Int, Payload]
        }
      }
      // Không sắp trước thì xoay vòng phụ thuộc thứ tự dòng vào, Spark phải biết khi tính lại task
    }, isOrderSensitive = rotation > 1 && !sorted)
  }

  /** Toán tử dòng của Spark phía trên đòi UnsafeRow. */
  private def rows(batches: RDD[ColumnarBatch], output: Seq[Attribute]): RDD[InternalRow] = {
    batches.mapPartitionsInternal(
      iterator => {
        val projection = UnsafeProjection.create(output, output)
        iterator.flatMap(_.rowIterator().asScala).map(row => projection(row): InternalRow)
      },
      preservesPartitioning = true)
  }
}

/** Shuffle writer đếm bản ghi là payload, nên bỏ số đó. Số dòng được đếm lúc tạo bản ghi. */
private class PayloadWriteProcessor(metrics: Map[String, SQLMetric])
  extends ShuffleWriteProcessor {

  override protected def createMetricsReporter(
      context: TaskContext): ShuffleWriteMetricsReporter = {
    new SQLShuffleWriteMetricsReporter(context.taskMetrics().shuffleWriteMetrics, metrics) {
      override def incRecordsWritten(v: Long): Unit = {}
      override def decRecordsWritten(v: Long): Unit = {}
    }
  }
}
