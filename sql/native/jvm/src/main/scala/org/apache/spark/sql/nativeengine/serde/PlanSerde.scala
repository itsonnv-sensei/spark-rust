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

import scala.jdk.CollectionConverters._

import com.google.protobuf.Message

import org.apache.spark.sql.catalyst.expressions.{And, Attribute, AttributeReference, Cast}
import org.apache.spark.sql.catalyst.expressions.{Coalesce, DateFormatClass, Expression}
import org.apache.spark.sql.catalyst.expressions.{ExprUtils, Literal, PlanExpression}
import org.apache.spark.sql.execution.{FileSourceScanExec, FilterExec, GeneratePredicateHelper}
import org.apache.spark.sql.execution.{ExpandExec, GenerateExec, GlobalLimitExec, LocalLimitExec}
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.execution.SampleExec
import org.apache.spark.sql.execution.{ScalarSubquery, SortExec, SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec}
import org.apache.spark.sql.execution.aggregate.{MergingSessionsExec, UpdatingSessionsExec}
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, BroadcastNestedLoopJoinExec, ShuffledHashJoinExec}
import org.apache.spark.sql.execution.joins.{CartesianProductExec, SortMergeAsOfJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.execution.window.{WindowExec, WindowGroupLimitExec}
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, NativeEngineConf}
import org.apache.spark.sql.nativeengine.NativeShuffleWriteExec
import org.apache.spark.sql.nativeengine.{proto, NativeSpillFiles, TableInsertOperand}
import org.apache.spark.sql.types.{DateType, NullType, StringType}
import org.apache.spark.unsafe.types.UTF8String

/** Kế hoạch gửi Rust, biểu thức gốc theo số thứ tự và bảng của từng phép nối từ trên xuống. */
private[sql] case class SerializedPlan(
    fragment: proto.PlanFragment,
    expressions: Array[Expression],
    tables: Seq[SerializedTable])

/** Đổi chuỗi toán tử của Spark sang PlanFragment. */
private[sql] object PlanSerde {

  val PlanVersion = 1
  private val DefaultBatchSize = 10000

  // Rust dựng mỗi biểu thức thành một mảng đủ mọi dòng của batch, kể cả hằng số
  private val MaxComputedBytesPerBatch = 64L * 1024 * 1024

  // Bộ giải mã phía Rust nhận tối đa 100 tầng, tính cả các toán tử nối tiếp và thông điệp bao ngoài
  val MaxOperators = 30
  private val MaxOperatorDepth = 60

  /** Số toán tử mà engine dựng cho `plan`, để đếm vào MaxOperators. */
  def weight(plan: SparkPlan): Int = plan match {
    // Bước gộp trả kết quả có thêm hai Project, window có thể thêm một
    case _: MergingSessionsExec => 4
    // Khoá collation, khoá MAP cần thêm một Project trả lại giá trị gốc
    case agg: BaseAggregateExec
        if CollationKeySerde.regroups(agg) || MapKeySerde.regroups(agg) => 4
    case _: BaseAggregateExec => 3
    case _: WindowExec => 2
    // Có thể thêm một Project để hoãn tính cột, xem deferredColumns
    case _: FilterExec => 2
    case _ => 1
  }

  /** Mọi lý do khiến riêng toán tử này không chạy được bằng Rust, rỗng nghĩa là chạy được. */
  def unsupportedReasons(plan: SparkPlan): Seq[Fallback] =
    // Lúc lập kế hoạch subquery chưa chạy nên tạm coi kết quả là null
    operator(plan, proto.Operator.getDefaultInstance, new ExpressionRegistry(
      Some(_ => null), plan.conf.getConf(NativeEngineConf.HOST_EXPRESSIONS_ENABLED))) match {
      case Left(errors) => errors
      case Right(converted) => planningOnlyReasons(plan, converted)
    }

  /** Các lý do chỉ xét lúc lập kế hoạch, để đổi cấu hình trước khi chạy không gây lỗi. */
  private def planningOnlyReasons(plan: SparkPlan, converted: proto.Operator): Seq[Fallback] = {
    lazy val castsDateToString = plan.expressions.exists(_.exists {
      case c: Cast => c.child.dataType == DateType && c.dataType.isInstanceOf[StringType]
      case _ => false
    })
    lazy val formatsTimestamp =
      plan.expressions.exists(_.exists(_.isInstanceOf[DateFormatClass]))
    // Engine chỉ nhận một bộ quy tắc múi giờ, là của phiên
    lazy val otherZone = plan.expressions
      .flatMap(_.flatMap(e => TimeZoneSerde.zoneId(e)))
      .find(_ != plan.conf.sessionLocalTimeZone)
    val policy = plan.conf.legacyTimeParserPolicy
    val legacyTime = policy == LegacyBehaviorPolicy.LEGACY
    if (tooDeep(converted)) {
      Seq(Fallback(FallbackReason.EXPRESSION, "biểu thức lồng quá nhiều tầng"))
    } else if (otherZone.isDefined) {
      Seq(Fallback(FallbackReason.EXPRESSION, s"múi giờ ${otherZone.get} khác múi giờ phiên"))
    } else if (legacyTime && castsDateToString) {
      // Chế độ này định dạng ngày theo lịch cũ
      Seq(Fallback(FallbackReason.CAST, "date sang string khi timeParserPolicy là LEGACY"))
    } else if (legacyTime && formatsTimestamp) {
      Seq(Fallback(FallbackReason.EXPRESSION, "date_format khi timeParserPolicy là LEGACY"))
    } else if (TableInsertOperand.sharesCast(plan.expressions)) {
      Seq(Fallback(FallbackReason.EXPRESSION, "checkoverflowintableinsert dùng chung biểu thức"))
    } else if (plan.expressions.exists(_.exists(TimeFormatSerde.needsSpark(_, policy)))) {
      Seq(Fallback(FallbackReason.EXPRESSION, s"định dạng thời gian khi timeParserPolicy $policy"))
    } else {
      PositionSerde.unsupportedReason(plan).orElse(SourceSerde.sampleReason(plan)).toSeq
    }
  }

  /** Rust từ chối giải mã thông điệp lồng quá nhiều tầng. */
  def tooDeep(message: Message): Boolean = depth(message) > MaxOperatorDepth

  /** Số tầng thông điệp lồng nhau. */
  private def depth(message: Message): Int = {
    val nested = message.getAllFields.values.asScala.flatMap {
      case list: java.util.List[_] => list.asScala
      case value => Seq(value)
    }
    1 + nested.collect { case m: Message => depth(m) }.maxOption.getOrElse(0)
  }

  /**
   * `operators` xếp từ trên xuống, toán tử cuối đọc từ `child`. Lá là luồng đầu vào, hoặc `scan`
   * khi engine tự đọc file.
   */
  def serialize(
      operators: Seq[SparkPlan],
      child: SparkPlan,
      conf: SQLConf,
      scan: Option[proto.ParquetScan],
      subqueryValue: ScalarSubquery => Any): Either[Seq[Fallback], SerializedPlan] = {
    // Cấu hình chỉ xét lúc lập kế hoạch
    val registry = new ExpressionRegistry(Some(subqueryValue), hosts = true)
    val output = scan.fold(child.output) { parquet =>
      // Engine tìm cột trong file theo tên, nên lấy đúng tên trong requiredSchema
      val names = child.asInstanceOf[FileSourceScanExec].requiredSchema.fieldNames
      child.output.zipWithIndex.map { case (a, i) =>
        if (i < parquet.getFileColumns) a.withName(names(i)) else a
      }
    }
    val joins = operators.filter(JoinSerde.isBroadcastJoin)
    val (tableErrors, tables) = joins.partitionMap(JoinSerde.table(_, conf))
    val converted = operators.zipWithIndex.foldRight(leaf(output, scan)) { (entry, below) =>
      val (plan, i) = entry
      // Vị trí bảng là số phép nối đứng phía trên
      val table = operators.take(i).count(JoinSerde.isBroadcastJoin)
      below.flatMap(operator(plan, _, registry, table, !splitsGroups(plan, operators.take(i))))
    }
    converted.filterOrElse(_ => tableErrors.isEmpty, tableErrors.flatten.distinct).map { root =>
      val expressions =
        registry.expressions.map(ScalarSubqueryValue.toLiterals(_, subqueryValue))
      val fragment = proto.PlanFragment.newBuilder()
        .setVersion(PlanVersion)
        .setRoot(root)
        .setSessionTimeZone(conf.sessionLocalTimeZone)
        .setBatchSize(batchSize(conf, expressions))
      // Lấy múi giờ từ biểu thức, nên đổi cấu hình sau khi lập kế hoạch không ảnh hưởng
      expressions.iterator.flatMap(e => TimeZoneSerde.zoneId(e)).nextOption()
        .foreach(id => fragment.setTimeZoneRules(TimeZoneSerde.rules(id)))
      SerializedPlan(fragment.build(), registry.wrapInserts(expressions), tables)
    }
  }

  /**
   * Bỏ được thứ tự khi bước gộp ngay phía trên gom theo cột mã hằng của Expand, vì mỗi nhóm
   * chỉ nhận dòng của một danh sách.
   */
  private def splitsGroups(plan: SparkPlan, above: Seq[SparkPlan]): Boolean = plan match {
    case expand: ExpandExec =>
      val next = above.reverseIterator.dropWhile {
        case _: ProjectExec | _: FilterExec => true
        case _ => false
      }.nextOption()
      next.exists {
        case agg: HashAggregateExec => expand.output.indices.exists { i =>
          val marks = expand.projections.map(_(i)).collect { case Literal(v, _) if v != null => v }
          marks.size == expand.projections.size && marks.distinct.size == marks.size &&
            agg.groupingExpressions.exists(_.semanticEquals(expand.output(i)))
        }
        case _ => false
      }
    case _ => false
  }

  /** Số dòng mỗi batch, giảm bớt khi các giá trị phải tính trên mỗi dòng quá lớn. */
  private def batchSize(conf: SQLConf, expressions: Array[Expression]): Int = {
    val configured = conf.arrowMaxRecordsPerBatch
    val records = if (configured > 0) configured else DefaultBatchSize
    val bytesPerRow = expressions.map {
      // Cột đầu vào được dùng lại, không chép
      case _: Attribute => 0L
      case Literal(value: UTF8String, _) => value.numBytes.toLong
      case Literal(value: Array[Byte], _) => value.length.toLong
      case e => FunctionSerde.resultBytes(e).getOrElse(e.dataType.defaultSize.toLong)
    }.sum
    math.max(1L, math.min(records, MaxComputedBytesPerBatch / math.max(1L, bytesPerRow))).toInt
  }

  /** Lá của cây là `scan`, hoặc luồng đầu vào số `index`. */
  private def leaf(
      output: Seq[Attribute],
      scan: Option[proto.ParquetScan],
      index: Int = 0): Either[Seq[Fallback], proto.Operator] = {
    val (errors, fields) = output.partitionMap(a => TypeSerde.toProto(a))
    if (errors.nonEmpty) {
      Left(errors.distinct)
    } else {
      val builder = proto.Operator.newBuilder().addAllOutput(fields.asJava)
      scan match {
        case Some(parquet) => builder.setParquetScan(parquet)
        case None => builder.setInput(proto.Input.newBuilder().setIndex(index))
      }
      Right(builder.build())
    }
  }

  /**
   * Điều kiện lọc viết lại theo thứ tự Spark tính từng phần, vì thứ tự đó quyết định dòng nào
   * báo lỗi.
   */
  private def orderedCondition(filter: FilterExec): Expression = {
    val conf = filter.conf
    val compiled = compiles(filter)
    val evaluation = GeneratePredicateHelper.filterEvaluation(
      filter.condition,
      filter.child.output,
      compiled,
      conf,
      !ExprUtils.canEvaluateUnconditionally(_))
    val nullStops = compiled && conf.legacyFilterShortCircuitOnNullConjunct
    evaluation.steps.map { step =>
      // Chế độ cũ dừng ngay ở phần cho kết quả null, còn AND chỉ dừng ở false
      if (nullStops && step.canBeNull) {
        Coalesce(Seq(step.predicate, Literal.FalseLiteral))
      } else {
        step.predicate
      }
    }.reduceLeft(And(_, _))
  }

  /** Bảng quá nhiều cột thì Spark không sinh mã và tính đúng thứ tự viết. */
  private def compiles(plan: SparkPlan): Boolean =
    WholeStageCodegenExec.compiles(
      plan.conf, plan.expressions, plan.schema +: plan.children.map(_.schema))

  /**
   * Khi sinh mã, Spark chỉ tính cột của Project ở dòng đã qua bộ lọc, trừ cột mà bộ lọc cần.
   * Trả về None khi không cần đổi.
   */
  private def deferredColumns(
      filter: FilterExec,
      condition: Expression,
      below: proto.Operator,
      registry: ExpressionRegistry): Option[Either[Fallback, proto.Operator]] = {
    val output = filter.child.output
    val columns = below.getProject.getExpressionsList.asScala.toSeq
    val (needed, deferred) =
      output.indices.partition(i => condition.references.contains(output(i)))
    // Hàm theo vị trí phải tính trước khi bộ lọc bỏ bớt dòng
    val canDefer = below.hasProject && compiles(filter) && compiles(filter.child) &&
      filter.child.expressions.forall(_.deterministic) &&
      deferred.exists(i => !columns(i).hasColumn && !columns(i).hasLiteral)
    Option.when(canDefer) {
      val source = below.getChildren(0)
      // Project đầu giữ nguyên các cột nguồn rồi thêm cột mà bộ lọc cần
      val sourceColumns = source.getOutputList.asScala.map { field =>
        AttributeReference(field.getName, NullType)()
      }.toSeq
      val input = sourceColumns ++ needed.map(output)
      ExpressionSerde.toProto(condition, input, registry).map { predicate =>
        val fields = source.getOutputList.asScala ++ needed.map(below.getOutput(_))
        def column(i: Int) = proto.Expression.newBuilder()
          .setId(registry.register(input(i))).setType(fields(i).getType).setColumn(i).build()
        val first = proto.Project.newBuilder()
          .addAllExpressions(sourceColumns.indices.map(column).asJava)
          .addAllExpressions(needed.map(columns).asJava)
        val moved = needed.zipWithIndex.toMap
        val computed = proto.Operator.newBuilder()
          .addChildren(source).setProject(first).addAllOutput(fields.asJava)
        val filtered = proto.Operator.newBuilder()
          .addChildren(computed)
          .setFilter(proto.Filter.newBuilder().setCondition(predicate))
          .addAllOutput(fields.asJava)
        val last = proto.Project.newBuilder()
          .addAllExpressions(output.indices.map { i =>
            moved.get(i).map(k => column(sourceColumns.length + k)).getOrElse(columns(i))
          }.asJava)
        proto.Operator.newBuilder()
          .addChildren(filtered).setProject(last).addAllOutput(below.getOutputList).build()
      }
    }
  }

  /** `below` là toán tử engine của con, là con trái khi `plan` nối hai luồng. */
  private def operator(
      plan: SparkPlan,
      below: proto.Operator,
      registry: ExpressionRegistry,
      table: Int = 0,
      keepOrder: Boolean = true): Either[Seq[Fallback], proto.Operator] = {
    // Các toán tử này có thể thành nhiều toán tử của engine nên tự điền đầu ra
    val whole = plan match {
      case merging: MergingSessionsExec =>
        Some(SessionSerde.toOperator(merging, below, registry))
      case aggregate: BaseAggregateExec =>
        Some(AggregateSerde.toOperator(aggregate, below, registry))
      case window: WindowExec => Some(WindowSerde.toOperator(window, below, registry))
      case filter: FilterExec =>
        deferredColumns(filter, orderedCondition(filter), below, registry)
          .map(_.left.map(Seq(_)))
      case _ => None
    }
    val common = commonErrors(plan)
    whole match {
      case Some(Right(converted)) if common.isEmpty => Right(converted)
      case Some(converted) => Left((common ++ converted.left.getOrElse(Nil)).distinct)
      case None => simpleOperator(plan, below, registry, table, keepOrder, common)
    }
  }

  /** Subquery và kiểu của các cột vào ra. */
  private def commonErrors(plan: SparkPlan): Seq[Fallback] = {
    val subqueryErrors =
      if (plan.expressions.exists(_.exists(needsSubqueryPlan(plan, _)))) {
        Seq(Fallback(FallbackReason.EXPRESSION, "subquery"))
      } else {
        Nil
      }
    val columns = plan.children.flatMap(_.output) ++ plan.output
    subqueryErrors ++ columns.flatMap(a => TypeSerde.toProto(a).left.toOption)
  }

  /** NativeExec chỉ chạy subquery trả một giá trị nằm trong các toán tử của nó. */
  private def needsSubqueryPlan(plan: SparkPlan, expr: Expression): Boolean = expr match {
    case _: ScalarSubquery => plan.isInstanceOf[NativeShuffleWriteExec]
    case _: PlanExpression[_] => true
    case _ => false
  }

  private def simpleOperator(
      plan: SparkPlan,
      below: proto.Operator,
      registry: ExpressionRegistry,
      table: Int,
      keepOrder: Boolean,
      common: Seq[Fallback]): Either[Seq[Fallback], proto.Operator] = {
    val builder = proto.Operator.newBuilder().addChildren(below)
    // Con phải của phép nối hai luồng luôn là luồng đầu vào thứ hai
    def rightInput(plan: SparkPlan): Seq[Fallback] =
      leaf(plan.output, None, index = 1).map(builder.addChildren).left.getOrElse(Nil)
    val kindErrors: Seq[Fallback] = plan match {
      case ProjectExec(projectList, child) =>
        val (errors, expressions) =
          projectList.partitionMap(
            ExpressionSerde.toProto(_, child.output, registry, positional = true))
        builder.setProject(proto.Project.newBuilder().addAllExpressions(expressions.asJava))
        errors
      case filter @ FilterExec(_, child) =>
        ExpressionSerde.toProto(orderedCondition(filter), child.output, registry) match {
          case Left(error) => Seq(error)
          case Right(expression) =>
            builder.setFilter(proto.Filter.newBuilder().setCondition(expression))
            Nil
        }
      case expand: ExpandExec =>
        val input = expand.child.output
        val (errors, projections) = expand.projections.map { list =>
          val (failed, expressions) =
            list.partitionMap(ExpressionSerde.toProto(_, input, registry))
          if (failed.nonEmpty) {
            Left(failed)
          } else {
            Right(proto.Expand.Projection.newBuilder()
              .addAllExpressions(expressions.asJava)
              .build())
          }
        }.partitionMap(identity)
        builder.setExpand(proto.Expand.newBuilder()
          .addAllProjections(projections.asJava)
          // Streaming giữ thứ tự để tổng số thực lưu trong state giống từng bit
          .setKeepOrder(keepOrder || StreamingSerde.readsStream(expand)))
        errors.flatten
      case generate: GenerateExec =>
        GenerateSerde.toProto(generate, registry) match {
          case Left(errors) => errors
          case Right(converted) =>
            builder.setGenerate(converted)
            Nil
        }
      case join: BroadcastHashJoinExec =>
        JoinSerde.toProto(join, table, registry) match {
          case Left(errors) => errors
          case Right(converted) =>
            builder.setHashJoin(converted)
            Nil
        }
      case join: BroadcastNestedLoopJoinExec =>
        NestedLoopSerde.toProto(join, table, registry) match {
          case Left(errors) => errors
          case Right(converted) =>
            builder.setHashJoin(converted)
            Nil
        }
      case join: SortMergeJoinExec =>
        rightInput(join.right) ++ (ShuffledJoinSerde.toProto(join, registry) match {
          case Left(errors) => errors
          case Right(converted) =>
            builder.setSortMergeJoin(converted)
            Nil
        })
      case join: ShuffledHashJoinExec =>
        rightInput(join.right) ++ (ShuffledJoinSerde.toProto(join, registry) match {
          case Left(errors) => errors
          case Right(converted) =>
            builder.setShuffledHashJoin(converted)
            Nil
        })
      case join: CartesianProductExec =>
        val input = join.left.output ++ join.right.output
        val condition = join.condition.map(ExpressionSerde.toProto(_, input, registry))
        val product = proto.CartesianProduct.newBuilder()
        condition.flatMap(_.toOption).foreach(product.setCondition)
        builder.setCartesianProduct(product)
        val encrypted = if (NativeSpillFiles.encryptionEnabled) {
          Seq(Fallback(FallbackReason.OPERATOR, "tích Descartes khi bật mã hoá đĩa"))
        } else {
          Nil
        }
        rightInput(join.right) ++ condition.flatMap(_.left.toOption) ++ encrypted
      case _: SortExec | _: NativeTopKExec | _: LocalLimitExec | _: GlobalLimitExec =>
        SortSerde.fill(plan, builder, registry)
      case join: SortMergeAsOfJoinExec =>
        rightInput(join.right) ++ (AsOfJoinSerde.toProto(join, registry) match {
          case Left(errors) => errors
          case Right(converted) =>
            builder.setAsofJoin(converted)
            Nil
        })
      case sessions: UpdatingSessionsExec =>
        SessionSerde.toProto(sessions) match {
          case Left(errors) => errors
          case Right(converted) =>
            builder.setUpdatingSessions(converted)
            Nil
        }
      case limit: WindowGroupLimitExec =>
        WindowSerde.toProto(limit, registry) match {
          case Left(errors) => errors
          case Right(converted) =>
            builder.setWindowGroupLimit(converted)
            Nil
        }
      case sample: SampleExec => SourceSerde.fillSample(sample, builder)
      case write: NativeShuffleWriteExec =>
        NativeShuffleWriteExec.toProto(write, registry) match {
          case Left(errors) => errors
          case Right(converted) =>
            builder.setShuffleWrite(converted)
            Nil
        }
      case other => Seq(Fallback(FallbackReason.OPERATOR, other.nodeName))
    }

    val errors = common ++ kindErrors
    if (errors.nonEmpty) {
      Left(errors.distinct)
    } else {
      val fields = plan.output.flatMap(a => TypeSerde.toProto(a).toOption)
      Right(builder.addAllOutput(fields.asJava).build())
    }
  }
}
