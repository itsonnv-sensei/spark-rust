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

package org.apache.spark.sql.nativeengine.serde

import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateFunction, Average, BitAndAgg}
import org.apache.spark.sql.catalyst.expressions.aggregate.{BitOrAgg, BitXorAgg, Count, Max}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Min, Sum}
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, SinglePartition}
import org.apache.spark.sql.execution.{ExpandExec, FileSourceScanExec, FilterExec, GenerateExec}
import org.apache.spark.sql.execution.{LimitExec, ProjectExec, SparkPlan}
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec}
import org.apache.spark.sql.execution.datasources.v2.{ContinuousScanExec, RealTimeStreamScanExec}
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, BroadcastNestedLoopJoinExec}
import org.apache.spark.sql.execution.streaming.operators.stateful.StreamingGlobalLimitExec
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason}
import org.apache.spark.sql.types._

/**
 * Phần không giữ trạng thái của truy vấn streaming mà engine được chạy.
 * Toán tử giữ state, watermark và ghi kết quả vẫn của Spark.
 */
private[sql] object StreamingSerde {

  /** Cây con có đọc nguồn streaming. Phần còn lại là dữ liệu tĩnh, chạy như batch. */
  def readsStream(plan: SparkPlan): Boolean =
    plan.exists(_.logicalLink.exists(_.isStreaming))

  /**
   * Lý do để Spark chạy cả câu truy vấn. Engine đọc trước cả batch nên không hợp với LIMIT
   * và với chế độ phải trả từng dòng ngay.
   */
  def planReason(plan: SparkPlan): Option[Fallback] = plan.collectFirst {
    case _: ContinuousScanExec | _: RealTimeStreamScanExec => "chế độ continuous và real-time"
    case limit: LimitExec if readsStream(limit) => "LIMIT trên dữ liệu streaming"
    case _: StreamingGlobalLimitExec => "LIMIT trên dữ liệu streaming"
  }.map(Fallback(FallbackReason.OPERATOR, _))

  /** Rỗng khi toán tử được phép chạy bằng Rust, hoặc không đọc nguồn streaming. */
  def unsupportedReasons(plan: SparkPlan): Seq[Fallback] =
    if (!readsStream(plan) || allowed(plan)) {
      Nil
    } else {
      Seq(Fallback(FallbackReason.OPERATOR, s"${plan.nodeName} trên dữ liệu streaming"))
    }

  private def allowed(plan: SparkPlan): Boolean = plan match {
    case _: ProjectExec | _: FilterExec | _: ExpandExec | _: GenerateExec => true
    // Điều kiện đọc file xét ở scanReason
    case _: FileSourceScanExec => true
    // Luồng ở bên trái, bảng tĩnh ở bên dựng nên thứ tự lá không đổi
    case _: BroadcastHashJoinExec | _: BroadcastNestedLoopJoinExec =>
      JoinSerde.streamedIndex(plan) == 0 && !readsStream(JoinSerde.build(plan))
    case aggregate: HashAggregateExec => supportsAggregate(aggregate)
    case _ => false
  }

  /** Bộ lọc đẩy xuống cho Spark bỏ qua dòng lúc đọc, khi đó numInputRows hai bên khác nhau. */
  def scanReason(scan: FileSourceScanExec): Option[Fallback] = {
    val streaming = scan.stream.isDefined || readsStream(scan)
    Option.when(streaming && scan.dataFilters.nonEmpty) {
      Fallback(FallbackReason.FILE_SCAN, "bộ lọc đẩy xuống trên nguồn streaming")
    }
  }

  /**
   * Bước gộp có vùng đệm cố định, state do hai bên ghi đọc lẫn được.
   * Chỉ xét trường của node vì còn được gọi lại lúc chạy.
   */
  def supportsAggregate(agg: BaseAggregateExec): Boolean = agg match {
    case hash: HashAggregateExec =>
      hash.isStreaming &&
        hash.groupingExpressions.forall(k => plainKey(k.dataType)) &&
        hash.aggregateExpressions.forall(e => plainFunction(e.aggregateFunction))
    case _ => false
  }

  /** Shuffle dưới toán tử giữ state phải chia đúng partition như Spark qua mọi lần chạy. */
  def supportsShuffle(exchange: ShuffleExchangeExec): Boolean =
    !readsStream(exchange) || (exchange.outputPartitioning match {
      case SinglePartition => true
      case HashPartitioning(keys, _) => keys.forall(k => hashKey(k.dataType))
      case _ => false
    })

  private def plainFunction(function: AggregateFunction): Boolean = function match {
    case _: Count => true
    case min: Min => plainValue(min.child.dataType)
    case max: Max => plainValue(max.child.dataType)
    case sum: Sum => plainSum(sum.child.dataType)
    case average: Average => plainSum(average.child.dataType)
    case _: BitAndAgg | _: BitOrAgg | _: BitXorAgg => true
    case _ => false
  }

  private def plainValue(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => true
    case FloatType | DoubleType | DateType | TimestampType | TimestampNTZType => true
    case _: DecimalType => true
    case _ => false
  }

  // DECIMAL quá rộng có thể tràn, cách báo tràn giữa hai bên chưa chứng minh được cho state
  private def plainSum(dataType: DataType): Boolean = dataType match {
    case decimal: DecimalType => decimal.precision + 10 <= DecimalType.MAX_PRECISION
    case ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType => true
    case _ => false
  }

  private def plainKey(dataType: DataType): Boolean = dataType match {
    case BinaryType => true
    case string: StringType => !CollationSerde.unstable(string)
    case StructType(fields) => fields.forall(f => plainKey(f.dataType))
    case other => plainValue(other)
  }

  // Khoá số thực chưa cần cho state nên để Spark chia
  private def hashKey(dataType: DataType): Boolean = dataType match {
    case FloatType | DoubleType => false
    case StructType(fields) => fields.forall(f => hashKey(f.dataType))
    case other => plainKey(other)
  }
}
