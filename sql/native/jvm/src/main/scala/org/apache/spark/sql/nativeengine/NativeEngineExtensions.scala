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

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.expressions.{InputFileBlockLength, InputFileBlockStart}
import org.apache.spark.sql.catalyst.expressions.InputFileName
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec}
import org.apache.spark.sql.execution.aggregate.{MergingSessionsExec, UpdatingSessionsExec}
import org.apache.spark.sql.execution.aggregate.{ObjectHashAggregateExec, SortAggregateExec}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AQEShuffleReadExec,
  QueryStageExec}
import org.apache.spark.sql.execution.command.{DataWritingCommandExec, ExecutedCommandExec}
import org.apache.spark.sql.execution.datasources.WriteFilesExec
import org.apache.spark.sql.execution.datasources.v2.V2CommandExec
import org.apache.spark.sql.execution.exchange.{Exchange, ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, BroadcastNestedLoopJoinExec, ShuffledHashJoinExec}
import org.apache.spark.sql.execution.joins.{CartesianProductExec, ShuffledJoin}
import org.apache.spark.sql.execution.joins.{SortMergeAsOfJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.execution.window.{WindowExec, WindowGroupLimitExec}
import org.apache.spark.sql.nativeengine.serde.{JoinSerde, PlanSerde, PositionSerde, ScanSerde}
import org.apache.spark.sql.nativeengine.serde.{SortSerde, StreamingSerde}

/** Bật engine Rust khi tên lớp này có trong spark.sql.extensions. */
class NativeEngineExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectColumnar(_ => NativeColumnarRule)
  }
}

private object NativeColumnarRule extends ColumnarRule {
  override def preColumnarTransitions: Rule[SparkPlan] = ReplaceWithNativeExec
  override def postColumnarTransitions: Rule[SparkPlan] = RemoveNativeInputTransitions
}

/** Thay mỗi chuỗi toán tử liền nhau được hỗ trợ bằng một NativeExec, và shuffle ngay trên nó. */
private object ReplaceWithNativeExec extends Rule[SparkPlan] {

  // Mã Java của module được biên dịch cho phiên bản này, không được chạm tới khi JVM cũ hơn
  private val MinJavaVersion = 22

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!conf.getConf(NativeEngineConf.ENABLED)) {
      return plan
    }
    val javaVersion = Runtime.version().feature()
    if (javaVersion < MinJavaVersion) {
      Fallback.record(plan, Seq(Fallback(FallbackReason.JAVA_VERSION, s"Java $javaVersion")))
      return plan
    }
    val loadError = if (plan.exists(p => isCandidate(p) || isScan(p))) {
      NativeLibraryCheck.error(conf.getConf(NativeEngineConf.LIBRARY_PATH))
    } else {
      None
    }
    loadError match {
      case Some(message) =>
        Fallback.record(plan, Seq(Fallback(FallbackReason.LIBRARY_NOT_FOUND, message)))
        plan
      case None =>
        val streaming = plan.exists(_.logicalLink.exists(_.isStreaming))
        val blocked = if (streaming) StreamingSerde.planReason(plan) else None
        if (plan.isInstanceOf[TakeOrderedAndProjectExec]) {
          plan.setTagValue(NativeTakeOrdered.AtRoot, ())
        }
        blocked.fold(replace(plan, streaming, inputFileAbove = false)) { reason =>
          Fallback.record(plan, Seq(reason))
          plan
        }
    }
  }

  /** Loại toán tử engine có thể chạy, từng toán tử cụ thể còn phải qua PlanSerde. */
  private def isCandidate(plan: SparkPlan): Boolean = plan match {
    case _: ProjectExec | _: FilterExec | _: ExpandExec | _: GenerateExec => true
    case _: HashAggregateExec | _: SortAggregateExec | _: ObjectHashAggregateExec => true
    case _: BroadcastHashJoinExec | _: BroadcastNestedLoopJoinExec => true
    case _: SortMergeJoinExec | _: ShuffledHashJoinExec | _: CartesianProductExec => true
    case _: SortExec | _: WindowExec | _: WindowGroupLimitExec => true
    case _: SampleExec => true
    case _: SortMergeAsOfJoinExec | _: UpdatingSessionsExec | _: MergingSessionsExec => true
    case _ => isLimit(plan)
  }

  private def isScan(plan: SparkPlan): Boolean = plan.isInstanceOf[FileSourceScanExec]

  private def isLimit(plan: SparkPlan): Boolean = plan match {
    case _: LocalLimitExec | _: GlobalLimitExec => true
    case _ => false
  }

  /** Toán tử phải thấy trọn partition, nên engine không được chạy riêng từng file Parquet. */
  private def needsWholePartition(plan: SparkPlan): Boolean = plan match {
    case project: ProjectExec => PositionSerde.isPositional(project)
    case _: UpdatingSessionsExec => true
    case _: SampleExec => true
    // Bước Partial cũng vậy: chia theo file thì tổng số thực và tổng DECIMAL khác Spark
    case _: BaseAggregateExec => true
    case _: SortExec | _: GlobalLimitExec | _: WindowExec | _: WindowGroupLimitExec => true
    case _ => false
  }

  private def readsInputFile(plan: SparkPlan): Boolean = plan.expressions.exists(_.exists {
    case _: InputFileName | _: InputFileBlockStart | _: InputFileBlockLength => true
    case _ => false
  })

  private def reasons(
      plan: SparkPlan, streaming: Boolean, inputFileAbove: Boolean): Seq[Fallback] = {
    val blocked = if (streaming) StreamingSerde.unsupportedReasons(plan) else Nil
    if (blocked.nonEmpty) {
      blocked
    } else if (inputFileAbove) {
      Seq(Fallback(FallbackReason.NON_DETERMINISTIC, "nằm dưới input_file_name"))
    } else {
      plan match {
        case scan: FileSourceScanExec => ScanSerde.unsupportedReason(scan).toSeq
        case _ => PlanSerde.unsupportedReasons(plan)
      }
    }
  }

  /** Chuỗi dài nhất các toán tử liền nhau từ `top` xuống mà engine chạy được. */
  private def nativeChain(
      top: SparkPlan, streaming: Boolean, inputFileAbove: Boolean): Seq[SparkPlan] = {
    // Phép nối hai luồng chỉ được đứng cuối đoạn, vì sau nó có hai nhánh
    val below: SparkPlan => Option[SparkPlan] = {
      case _: ShuffledJoin | _: CartesianProductExec => None
      case plan => Some(JoinSerde.streamed(plan)).filter { next =>
        isCandidate(next) && reasons(next, streaming, inputFileAbove).isEmpty
      }
    }
    var weight = 0
    Iterator.iterate(Option(top))(_.flatMap(below)).takeWhile(_.isDefined).flatten.takeWhile { p =>
      weight += PlanSerde.weight(p)
      weight <= PlanSerde.MaxOperators
    }.toSeq
  }

  /** Scan dưới `lowest` mà engine tự đọc file khi chạy cùng `operators`. */
  private def parquetScan(
      operators: Seq[SparkPlan], lowest: SparkPlan): Option[FileSourceScanExec] =
    lowest match {
      case _: ShuffledJoin | _: CartesianProductExec => None
      case _ => Some(JoinSerde.streamed(lowest)).collect {
        case scan: FileSourceScanExec
            if ScanSerde.unsupportedReason(scan).isEmpty &&
              !operators.exists(needsWholePartition) => scan
      }
    }

  /**
   * Toán tử cần trọn partition không nằm cùng đoạn với scan, vì engine đọc riêng từng file.
   * Trả về số toán tử của đoạn trên.
   */
  private def splitParquet(operators: Seq[SparkPlan]): Option[Int] = {
    val length = operators.lastIndexWhere(needsWholePartition) + 1
    // Đoạn dưới có thể chỉ còn scan
    Option(length).filter(n => n > 0 && parquetScan(operators.drop(n), operators.last).isDefined)
  }

  /**
   * `inputFileAbove`: toán tử phía trên đọc tên file của dòng hiện tại, còn engine đọc trước cả
   * batch nên tên file có thể đã khác.
   */
  private def replace(
      plan: SparkPlan, streaming: Boolean, inputFileAbove: Boolean): SparkPlan = {
    val loopBuild = !streaming && !inputFileAbove && NativeLoopBuildExec.handles(plan)
    val native = if (loopBuild) {
      replaceLoopBuild(plan.asInstanceOf[BroadcastNestedLoopJoinExec], streaming)
    } else if (isCandidate(plan) || isScan(plan)) {
      val unsupported = reasons(plan, streaming, inputFileAbove)
      if (unsupported.nonEmpty) {
        Left(unsupported)
      } else if (isScan(plan)) {
        // Đoạn chỉ đọc file, để toán tử phía trên nhận thẳng batch Arrow
        val scan = NativeExec(Nil, plan, readsParquet = true)
        plan.logicalLink.foreach(scan.setLogicalLink)
        Right(scan)
      } else {
        val operators = nativeChain(plan, streaming, inputFileAbove)
        val length = splitParquet(operators).getOrElse(operators.size)
        Right(toNative(operators.take(length), streaming, inputFileAbove))
      }
    } else if (isInfrastructure(plan)) {
      Left(Nil)
    } else {
      Left(Seq(Fallback(FallbackReason.OPERATOR, plan.nodeName)))
    }
    native match {
      case Right(replaced) => replaced
      case Left(found) =>
        if (found.nonEmpty) {
          Fallback.record(plan, found)
        }
        val inputFile = !plan.isInstanceOf[Exchange] && (inputFileAbove || readsInputFile(plan))
        plan match {
          // Scan do engine tự đọc không phải phần chạy bằng Spark
          case native: NativeExec if native.readsParquet => native
          case _ => aboveNative(plan.mapChildren(replace(_, streaming, inputFile)), streaming)
        }
    }
  }

  /** Nested loop join giữ bên dựng có toán tử riêng vì phải gom kết quả của mọi partition. */
  private def replaceLoopBuild(
      join: BroadcastNestedLoopJoinExec, streaming: Boolean): Either[Seq[Fallback], SparkPlan] = {
    val reasons = NativeLoopBuildExec.unsupportedReasons(join)
    if (reasons.nonEmpty) {
      Left(reasons)
    } else {
      Right(NativeLoopBuildExec(
        join,
        replace(join.left, streaming, inputFileAbove = false),
        replace(join.right, streaming, inputFileAbove = false)))
    }
  }

  private def toNative(
      operators: Seq[SparkPlan], streaming: Boolean, inputFileAbove: Boolean): SparkPlan = {
    // Bên dựng nằm ở stage khác nên không bị input_file_name phía trên ảnh hưởng
    val builds = operators.filter(JoinSerde.isBroadcastJoin).map { join =>
      replace(JoinSerde.build(join), streaming, inputFileAbove = false)
    }
    val subqueries = NativeExec.scalarSubqueries(operators)
    // Chỉ cắt hoặc lấy mẫu thì không đáng đổi dữ liệu dạng dòng sang Arrow
    val cheap = operators.forall(p => isLimit(p) || p.isInstanceOf[SampleExec])
    def input(source: SparkPlan): SparkPlan = (source match {
      case range: RangeExec if !cheap => NativeRangeExec.replace(range)
      case _ => None
    }).getOrElse(replace(source, streaming, inputFileAbove))
    val native = operators.last match {
      case join @ (_: ShuffledJoin | _: CartesianProductExec) =>
        NativeExec(
          operators,
          input(join.children.head),
          builds = builds,
          right = Some(input(join.children(1))),
          scalarSubqueries = subqueries)
      case last => parquetScan(operators, last) match {
        case Some(scan) => NativeExec(
          operators, scan, readsParquet = true, builds, scalarSubqueries = subqueries)
        case None => NativeExec(
          operators,
          input(JoinSerde.streamed(last)),
          builds = builds,
          scalarSubqueries = subqueries)
      }
    }
    if (cheap && !native.readsParquet &&
        !BatchToArrowReader.producesArrow(native.child)) {
      native.rebuilt
    } else {
      operators.head.logicalLink.foreach(native.setLogicalLink)
      native
    }
  }

  /** Phần Rust làm giúp cho toán tử Spark đứng ngay trên một đoạn Rust. */
  private def aboveNative(plan: SparkPlan, streaming: Boolean): SparkPlan = plan match {
    case exchange: ShuffleExchangeExec => NativeShuffleExchangeExec.replace(exchange, streaming)
    case write: WriteFilesExec if !streaming => NativeWriteFilesExec.replace(write)
    case take: TakeOrderedAndProjectExec if !streaming =>
      withTopK(take).fold(plan) { limited =>
        take.child.logicalLink.foreach(limited.setLogicalLink)
        NativeTakeOrdered.merge(take, limited).getOrElse(take.copy(child = limited))
      }
    case coalesce: CoalesceExec
        if !streaming && BatchToArrowReader.producesArrow(coalesce.child) =>
      val native = NativeCoalesceExec(coalesce.numPartitions, coalesce.child)
      coalesce.logicalLink.foreach(native.setLogicalLink)
      native
    case _ => plan
  }

  /** Đặt top K lên đoạn Rust hoặc file Parquet ngay dưới `take`. */
  private def withTopK(take: TakeOrderedAndProjectExec): Option[NativeExec] = {
    def topK(input: SparkPlan) =
      SortSerde.topK(take, input).filter(PlanSerde.unsupportedReasons(_).isEmpty)
    take.child match {
      case native: NativeExec
          if native.operators.map(PlanSerde.weight).sum < PlanSerde.MaxOperators =>
        topK(native.operators.headOption.getOrElse(native.child))
          .map(k => native.copy(operators = k +: native.operators))
      case _ => None
    }
  }

  /** Các nút chỉ nối, chuyển dạng hoặc ghi dữ liệu, không phải phép tính cần báo lý do. */
  private def isInfrastructure(plan: SparkPlan): Boolean = plan match {
    case _: NativePlan => true
    case _: Exchange | _: ReusedExchangeExec | _: QueryStageExec => true
    case _: AdaptiveSparkPlanExec | _: AQEShuffleReadExec => true
    case _: WholeStageCodegenExec | _: InputAdapter => true
    case _: ColumnarToRowTransition | _: RowToColumnarTransition => true
    case _: DataWritingCommandExec | _: ExecutedCommandExec | _: V2CommandExec => true
    case _: WriteFilesExec | _: CommandResultExec | _: BaseSubqueryExec => true
    case _ => false
  }
}

/** NativeExec tự đổi dòng sang Arrow nên bỏ bước đổi dòng sang cột mà Spark chèn bên dưới. */
private object RemoveNativeInputTransitions extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = plan.transformUp {
    case native @ (_: NativeExec | _: NativeLoopBuildExec)
        if native.children.exists(_.isInstanceOf[RowToColumnarExec]) =>
      native.withNewChildren(native.children.map {
        case RowToColumnarExec(child) => child
        case other => other
      })
    // Nút ghi đọc thẳng batch cột nên bỏ bước đổi sang dòng mà Spark chèn vào
    case write: NativeWriteFilesExec if write.child.isInstanceOf[ColumnarToRowExec] =>
      write.withNewChildren(Seq(write.child.asInstanceOf[ColumnarToRowExec].child))
  }
}

/** Tách riêng để lớp Java của engine chỉ được nạp sau khi đã kiểm tra phiên bản Java. */
private object NativeLibraryCheck {
  def error(path: Option[String]): Option[String] = {
    try {
      NativeEngine.load(path.orNull)
      None
    } catch {
      case e: NativeEngine.LoadException => Some(e.getMessage)
    }
  }
}
