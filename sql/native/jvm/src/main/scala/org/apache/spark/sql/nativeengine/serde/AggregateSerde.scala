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

import org.apache.spark.sql.catalyst.expressions.{Add, Alias, Attribute, CheckOverflowInSum}
import org.apache.spark.sql.catalyst.expressions.CollationKey
import org.apache.spark.sql.catalyst.expressions.{DecimalDivideWithOverflowCheck, EvalMode}
import org.apache.spark.sql.catalyst.expressions.{EquivalentExpressions, Expression, ExprUtils}
import org.apache.spark.sql.catalyst.expressions.{If, IsNull, KnownFloatingPointNormalized}
import org.apache.spark.sql.catalyst.expressions.{Literal, RowOrdering, UnsafeRow, XxHash64}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average}
import org.apache.spark.sql.catalyst.expressions.aggregate.{BitAndAgg, BitOrAgg, BitXorAgg}
import org.apache.spark.sql.catalyst.expressions.aggregate.{CentralMomentAgg, CollectSet, Complete}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Count, Covariance}
import org.apache.spark.sql.catalyst.expressions.aggregate.DeclarativeAggregate
import org.apache.spark.sql.catalyst.expressions.aggregate.{Final, First, HyperLogLogPlusPlus}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Last, Max, MaxBy, Min, MinBy}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Partial, PartialMerge}
import org.apache.spark.sql.catalyst.expressions.aggregate.{PearsonCorrelation, RegrIntercept}
import org.apache.spark.sql.catalyst.expressions.aggregate.{RegrSlope, Sum}
import org.apache.spark.sql.catalyst.expressions.aggregate.HistogramNumeric
import org.apache.spark.sql.catalyst.expressions.aggregate.BloomFilterAggregate
import org.apache.spark.sql.catalyst.expressions.aggregate.PivotFirst
import org.apache.spark.sql.catalyst.expressions.aggregate.CountMinSketchAgg
import org.apache.spark.sql.catalyst.expressions.aggregate.MaxMinByK
import org.apache.spark.sql.catalyst.expressions.variant.SchemaOfVariantAgg
import org.apache.spark.sql.catalyst.optimizer.{NormalizeFloatingNumbers, NormalizeNaNAndZero}
import org.apache.spark.sql.execution.{CollapseCodegenStages, WholeStageCodegenExec}
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec}
import org.apache.spark.sql.execution.aggregate.{ObjectHashAggregateExec, SortAggregateExec}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, NativeSpillFiles, proto}
import org.apache.spark.sql.types._

/**
 * Đổi các bước gộp của Spark sang protobuf. Bước trả kết quả có thêm hai Project: tính từng hàm
 * rồi tính resultExpressions.
 */
private[sql] object AggregateSerde {

  // Số cột đệm của HyperLogLog++ tăng gấp đôi theo mỗi bit, 14 bit đã là 1639 cột
  private val MaxHllPrecision = 14

  private def finalStep(agg: BaseAggregateExec): Boolean =
    agg.requiredChildDistributionExpressions.isDefined

  /** Spark trả từng nhóm theo thứ tự đã xếp, engine gộp theo luồng để giữ đúng như vậy. */
  private def sortedInput(agg: BaseAggregateExec): Boolean =
    agg.isInstanceOf[SortAggregateExec] && agg.groupingExpressions.nonEmpty

  /** Chuỗi toán tử engine thay cho `agg`, toán tử thấp nhất đọc từ `below`. */
  def toOperator(
      agg: BaseAggregateExec,
      below: proto.Operator,
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.Operator] = {
    val modes = agg.aggregateExpressions.map(_.mode).distinct
    val evaluates = modes.exists(m => m == Final || m == Complete)
    val keys = agg.groupingExpressions.map(_.toAttribute)
    // Không có hàm và đầu ra đúng là các khoá thì không cần Project
    val keysOnly = agg.resultExpressions.forall(_.isInstanceOf[Attribute]) &&
      agg.resultExpressions.map(_.toAttribute.exprId) == keys.map(_.exprId)
    val projects = evaluates || (modes.isEmpty && !keysOnly)
    val mixed = evaluates && modes.exists(m => m == Partial || m == PartialMerge)
    val known = agg.isInstanceOf[HashAggregateExec] || agg.isInstanceOf[SortAggregateExec] ||
      agg.isInstanceOf[ObjectHashAggregateExec]
    val spills = finalStep(agg) && !sortedInput(agg) && agg.groupingExpressions.nonEmpty

    val unproven = agg.isStreaming && !StreamingSerde.supportsAggregate(agg)
    if (!known || unproven || mixed || (!projects && !outputsBuffers(agg))) {
      Left(Seq(Fallback(FallbackReason.OPERATOR, agg.nodeName)))
    } else if (spills && NativeSpillFiles.encryptionEnabled) {
      Left(Seq(Fallback(FallbackReason.OPERATOR, "đổ đĩa khi bật mã hoá đĩa")))
    } else {
      toProto(agg, registry, evaluates).flatMap { case (aggregate, results) =>
        // Hàm do JVM giữ vùng đệm trả luôn kết quả ở bước cuối
        val state = keys ++ agg.aggregateExpressions.zip(results).flatMap {
          case (function, true) => Seq(function.resultAttribute)
          case (function, false) => function.aggregateFunction.aggBufferAttributes
        }
        val output = if (projects) state else agg.output
        val input = mergedInput(agg)
        MapKeySerde.aggregate(
          agg, aggregate, below, input, output, registry).flatMap { grouped =>
          if (!projects) {
            Right(grouped)
          } else if (evaluates) {
            val evaluated = keys ++ agg.aggregateAttributes
            val values = keys.map(ExpressionSerde.toProto(_, state, registry)) ++
              agg.aggregateExpressions.zip(results).map {
                case (function, true) =>
                  ExpressionSerde.toProto(function.resultAttribute, state, registry)
                case (function, false) => evaluate(function, state, registry)
              }
            project(grouped, values, evaluated)
              .flatMap(resultProject(agg, _, evaluated, registry))
          } else {
            resultProject(agg, grouped, keys, registry)
          }
        }
      }
    }
  }

  private def operator(below: proto.Operator, output: Seq[Attribute])(
      fill: proto.Operator.Builder => proto.Operator.Builder)
      : Either[Seq[Fallback], proto.Operator] = {
    val (errors, fields) = output.partitionMap(a => TypeSerde.toProto(a))
    if (errors.nonEmpty) {
      Left(errors.distinct)
    } else {
      Right(fill(proto.Operator.newBuilder().addChildren(below)).addAllOutput(fields.asJava)
        .build())
    }
  }

  private def project(
      below: proto.Operator,
      converted: Seq[Either[Fallback, proto.Expression]],
      output: Seq[Attribute]): Either[Seq[Fallback], proto.Operator] = {
    val (errors, expressions) = converted.partitionMap(identity)
    if (errors.nonEmpty) {
      Left(errors.distinct)
    } else {
      val node = proto.Project.newBuilder().addAllExpressions(expressions.asJava)
      operator(below, output)(_.setProject(node))
    }
  }

  private def resultProject(
      agg: BaseAggregateExec,
      below: proto.Operator,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.Operator] =
    project(
      below,
      agg.resultExpressions.map(ExpressionSerde.toProto(_, input, registry)),
      agg.output)

  /** evaluateExpression của một hàm trên các cột vùng đệm. */
  private def evaluate(
      aggregate: AggregateExpression,
      state: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] =
    aggregate.aggregateFunction match {
      case function: DeclarativeAggregate => evaluate(function, state, registry)
      case sketch: CountMinSketchAgg =>
        ExpressionSerde.toProto(sketch.aggBufferAttributes.head, state, registry)
      case variants: SchemaOfVariantAgg => VariantSchemaSerde.evaluate(variants, state, registry)
      case hll: HyperLogLogPlusPlus => HllSerde.estimate(hll, state, registry)
      case pivot: PivotFirst => PivotSerde.evaluate(pivot, state, registry)
      case more if AggregateMoreSerde.handles(more) =>
        AggregateMoreSerde.evaluate(more, state, registry)
      case histogram: HistogramNumeric => HistogramSerde.evaluate(histogram, state, registry)
      case top: MaxMinByK => TopBySerde.evaluate(top, state, registry)
      case vector if VectorAggregateSerde.handles(vector) =>
        VectorAggregateSerde.evaluate(vector, state, registry)
      case _ => CollectSerde.evaluate(aggregate, state, registry)
    }

  /** Bước trả kết quả của hàm này chạy được bằng Rust. */
  private def evaluable(aggregate: AggregateExpression, registry: ExpressionRegistry): Boolean = {
    val scratch = new ExpressionRegistry(registry.subqueryValue, registry.hosts)
    evaluate(aggregate, aggregate.aggregateFunction.aggBufferAttributes, scratch).isRight
  }

  private def evaluate(
      function: DeclarativeAggregate,
      state: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] = {
    // Tràn của tổng đã được HashAggregate báo nên ở đây chỉ còn lấy tổng
    val expression = function.evaluateExpression.transformUp {
      case check: CheckOverflowInSum => check.child
    }
    expression match {
      case choose @ If(condition, empty, divide: DecimalDivideWithOverflowCheck) =>
        def convert(e: Expression) = ExpressionSerde.toProto(e, state, registry)
        for {
          dataType <- TypeSerde.toProto(choose.dataType)
          when <- convert(condition)
          nothing <- convert(empty)
          sum <- convert(divide.left)
          count <- convert(divide.right)
        } yield {
          // Phép chia của Rust làm tròn như toPrecision, lỗi được Spark tính lại bằng `divide`
          val mode = if (divide.nullOnOverflow) proto.EvalMode.LEGACY else proto.EvalMode.ANSI
          val division = proto.Expression.newBuilder()
            .setId(registry.register(divide))
            .setType(dataType)
            .setBinaryArithmetic(proto.BinaryArithmetic.newBuilder()
              .setOp(proto.BinaryArithmetic.Op.DIVIDE)
              .setMode(mode)
              .setLeft(sum)
              .setRight(count))
          proto.Expression.newBuilder()
            .setId(registry.register(choose))
            .setType(dataType)
            .setCaseWhen(proto.CaseWhen.newBuilder()
              .addBranches(
                proto.CaseWhen.Branch.newBuilder().setCondition(when).setValue(nothing))
              .setOtherwise(division))
            .build()
        }
      case other => ExpressionSerde.toProto(other, state, registry)
    }
  }

  /** Cột vào của toán tử, vùng đệm cần gộp nằm ở cuối như `BaseAggregateExec.inputAttributes`. */
  private def mergedInput(agg: BaseAggregateExec): Seq[Attribute] = {
    val merged = agg.aggregateExpressions.filter(merges)
      .flatMap(_.aggregateFunction.inputAggBufferAttributes)
    agg.child.output.dropRight(merged.length) ++ merged
  }

  private def merges(aggregate: AggregateExpression): Boolean =
    aggregate.mode == PartialMerge || aggregate.mode == Final

  /** Kèm theo từng hàm có trả luôn kết quả thay cho vùng đệm hay không. */
  private def toProto(
      agg: BaseAggregateExec,
      registry: ExpressionRegistry,
      evaluates: Boolean): Either[Seq[Fallback], (proto.HashAggregate, Seq[Boolean])] = {
    val input = mergedInput(agg)
    // Sau bước đầu tiên khoá số thực là cột đã được chuẩn hoá từ trước
    val normalized = finalStep(agg) ||
      agg.aggregateExpressions.exists(a => a.mode != Partial || a.isDistinct)
    // Spark tính các khoá trước rồi tới đối số của từng hàm, số thứ tự biểu thức theo đúng vậy
    val (keyErrors, keys) =
      agg.groupingExpressions.partitionMap(
        key(_, input, registry, normalized, CollationKeySerde.groupable(agg)))
    val lateOverflow = keepsSumInVariable(agg)
    val (callErrors, grouped) = agg.aggregateExpressions.partitionMap { aggregate =>
      val native = aggregate.aggregateFunction match {
        case compared if CollationMoreSerde.rejects(compared) =>
          Left(Fallback(FallbackReason.COLLATION, compared.prettyName))
        case pivot: PivotFirst => PivotSerde.calls(aggregate, pivot, input, registry)
        case _ => call(aggregate, input, registry, lateOverflow).map(Seq(_))
      }
      if (native.isRight &&
          (!evaluates || BloomSerde.handles(aggregate.aggregateFunction) ||
            evaluable(aggregate, registry))) {
        native
      } else {
        // Rust không làm được trọn vẹn thì để JVM giữ vùng đệm
        HostAggregateSerde.call(aggregate, input, registry) match {
          case Some(Right(hosted)) => Right(Seq(hosted))
          case _ => native
        }
      }
    }
    val calls = grouped.flatten
    val filterErrors =
      if (raisesOnFilteredRows(agg.aggregateExpressions.filterNot(merges))) {
        Seq(Fallback(FallbackReason.EXPRESSION, "đối số có thể lỗi của hàm có FILTER"))
      } else {
        Nil
      }
    val errors = keyErrors ++ callErrors ++ filterErrors ++
      CollectSerde.unsupportedReason(agg) ++ HostAggregateSerde.unsupportedReason(agg, calls)
    if (errors.nonEmpty) {
      Left(errors.distinct)
    } else {
      val planned = if (CollectSerde.mergesByElement(agg)) {
        calls
      } else {
        calls.map(_.toBuilder.setBulkMerge(true).build())
      }
      val aggregate = proto.HashAggregate.newBuilder()
        .addAllKeys(keys.asJava)
        .addAllCalls(planned.asJava)
        .setUniqueKeys(finalStep(agg))
        .setSortedInput(sortedInput(agg))
        .build()
      Right((aggregate, grouped.map(_.exists(HostAggregateSerde.returnsResult))))
    }
  }

  /** Spark ghi khoá rồi vùng đệm theo vị trí. Không có hàm nào thì đầu ra phải đúng là các khoá. */
  private def outputsBuffers(agg: BaseAggregateExec): Boolean = {
    val keys = agg.groupingExpressions.map(_.toAttribute)
    val buffers = agg.aggregateExpressions.flatMap(_.aggregateFunction.aggBufferAttributes)
    val (keyResults, bufferResults) = agg.resultExpressions.splitAt(keys.length)
    agg.resultExpressions.forall(_.isInstanceOf[Attribute]) &&
      keyResults.map(_.toAttribute.exprId) == keys.map(_.exprId) &&
      bufferResults.map(_.dataType) == buffers.map(_.dataType)
  }

  /**
   * Khi sinh mã, Spark giữ tổng DECIMAL trong biến nên tổng trung gian vượt 38 chữ số vẫn đúng.
   * Các trường hợp khác cắt sau mỗi dòng.
   */
  private def keepsSumInVariable(agg: BaseAggregateExec): Boolean = {
    lazy val generated = CollapseCodegenStages()(agg).isInstanceOf[WholeStageCodegenExec]
    agg.aggregateExpressions.map(_.aggregateFunction).exists {
      case sum: Sum => canOverflow(sum.child.dataType)
      case average: Average => canOverflow(average.child.dataType)
      case _ => false
    } && (agg match {
      case sorted: SortAggregateExec =>
        val buffers = sorted.aggregateExpressions
          .flatMap(_.aggregateFunction.aggBufferAttributes)
        !buffers.forall(a => UnsafeRow.isMutable(a.dataType)) || generated
      case _ => agg.groupingExpressions.isEmpty && generated
    })
  }

  /** Tổng rộng hơn đối số 10 chữ số, trừ khi đã chạm mức tối đa. */
  private def canOverflow(dataType: DataType): Boolean = dataType match {
    case decimal: DecimalType => decimal.precision + 10 > DecimalType.MAX_PRECISION
    case _ => false
  }

  /**
   * Spark tính biểu thức con dùng chung trước mọi hàm, kể cả ở dòng bị FILTER loại. Khi biểu thức
   * đó có thể lỗi, Spark báo lỗi còn engine thì không.
   */
  private def raisesOnFilteredRows(aggregates: Seq[AggregateExpression]): Boolean = {
    val raising = aggregates.filter(_.filter.isDefined).flatMap(_.aggregateFunction.children)
      .filterNot(ExprUtils.canEvaluateUnconditionally)
    raising.nonEmpty && {
      val equivalence = new EquivalentExpressions()
      aggregates.map(_.aggregateFunction).foreach {
        case f: DeclarativeAggregate => f.updateExpressions.foreach(equivalence.addExprTree(_))
        case _ =>
      }
      val common = equivalence.getCommonSubexpressions
        .filterNot(ExprUtils.canEvaluateUnconditionally)
      // Phần dùng chung có thể nằm trong đối số, hoặc bọc cả đối số
      raising.exists { arg =>
        common.exists(c => arg.exists(_.semanticEquals(c)) || c.exists(_.semanticEquals(arg)))
      }
    }
  }

  private def key(
      expr: Expression,
      input: Seq[Attribute],
      registry: ExpressionRegistry,
      normalized: Boolean,
      collates: Boolean): Either[Fallback, proto.Expression] =
    (expr, expr.dataType) match {
      case (_, dataType) if collates && CollationKeySerde.keyed(dataType) =>
        ExpressionSerde.toProto(CollationKey(expr), input, registry)
      case (_, dataType) if CollationSerde.unstable(dataType) =>
        Left(Fallback(FallbackReason.COLLATION, dataType.sql))
      // Khoá MAP gộp theo mảng các cặp
      case (_, map: MapType) => MapKeySerde.toKeyProto(expr, map, input, registry, normalized)
      // Engine so khoá theo từng bit, nên Spark phải chuẩn hoá NaN và số 0 âm trước
      case (Alias(_: KnownFloatingPointNormalized, _), _) =>
        ExpressionSerde.toProto(expr, input, registry)
      // Chuẩn hoá lại không đổi giá trị đã chuẩn hoá
      case (a: Attribute, FloatType | DoubleType) if normalized =>
        ExpressionSerde.toProto(
          KnownFloatingPointNormalized(NormalizeNaNAndZero(a)), input, registry)
      case (_, FloatType | DoubleType) =>
        Left(Fallback(FallbackReason.EXPRESSION, "khoá số thực chưa chuẩn hoá"))
      // Khoá lồng nhau chứa số thực chỉ nhận khi là cột đã chuẩn hoá từ bước trước
      case (_, nested) if TypeSerde.isNested(nested) &&
          NormalizeFloatingNumbers.needNormalize(nested) &&
          !(normalized && expr.isInstanceOf[Attribute]) =>
        Left(Fallback(FallbackReason.EXPRESSION, "khoá số thực chưa chuẩn hoá"))
      case _ => ExpressionSerde.toKeyProto(expr, input, registry)
    }

  /** Biểu thức Spark ném lỗi khi tổng DECIMAL tràn ở chế độ ANSI. */
  private def overflowCheck(aggregate: AggregateExpression): Option[Expression] =
    aggregate.aggregateFunction match {
      case sum: Sum => sum.evaluateExpression.collectFirst {
        case check: CheckOverflowInSum if !check.nullOnOverflow => check
      }
      case average: Average => average.evaluateExpression.collectFirst {
        case divide: DecimalDivideWithOverflowCheck if !divide.nullOnOverflow => divide
      }
      case _ => None
    }

  private def call(
      aggregate: AggregateExpression,
      input: Seq[Attribute],
      registry: ExpressionRegistry,
      lateOverflow: Boolean): Either[Fallback, proto.AggregateCall] = {
    import proto.AggregateCall.Function._

    val function = aggregate.aggregateFunction
    val merge = merges(aggregate)
    val evaluates = aggregate.mode == Final || aggregate.mode == Complete
    def reject(reason: FallbackReason.Value): Left[Fallback, Nothing] =
      Left(Fallback(reason, function.prettyName))

    def build(
        kind: proto.AggregateCall.Function,
        args: Seq[Expression],
        mode: proto.EvalMode = proto.EvalMode.LEGACY,
        errorId: => Int = 0,
        ignoreNulls: Boolean = false,
        hllPrecision: Int = 0,
        interval: Boolean = false): Either[Fallback, proto.AggregateCall] = {
      val late = lateOverflow && function.children.exists(c => canOverflow(c.dataType))
      val builder = proto.AggregateCall.newBuilder()
        .setFunction(kind)
        .setIgnoreNulls(ignoreNulls)
        .setLateOverflow(late)
        .setMerge(merge)
        .setHllPrecision(hllPrecision)
        .setInterval(interval)
      overflowCheck(aggregate).filter(_ => evaluates) match {
        case Some(check) =>
          builder.setMode(proto.EvalMode.ANSI).setExpressionId(registry.register(check))
        case None => builder.setMode(mode).setExpressionId(errorId)
      }
      // Spark xét điều kiện FILTER trước đối số, số thứ tự biểu thức theo đúng vậy
      val filtered: Either[Fallback, proto.AggregateCall.Builder] =
        aggregate.filter.filterNot(_ => merge) match {
          case Some(condition) =>
            ExpressionSerde.toProto(condition, input, registry).map(c => builder.setFilter(c))
          case None => Right(builder)
        }
      val inputs = if (merge) function.inputAggBufferAttributes else args
      inputs.foldLeft(filtered) { (done, arg) =>
        done.flatMap { b =>
          ExpressionSerde.toProto(arg, input, registry).map(a => b.addArgs(a))
        }
      }.map(_.build())
    }

    // Kiểu của đối số được xét trước, như khi đổi biểu thức
    def checked(arg: Expression, supported: DataType => Boolean)(
        next: => Either[Fallback, proto.AggregateCall]): Either[Fallback, proto.AggregateCall] =
      TypeSerde.toProto(arg.dataType).flatMap { _ =>
        if (supported(arg.dataType)) next else reject(FallbackReason.DATA_TYPE)
      }

    // Đối số Spark chỉ tính ở một số dòng thì không được có khả năng lỗi. Gộp vùng đệm không tính
    def whenSafe(lazyArg: Expression)(
        next: => Either[Fallback, proto.AggregateCall]): Either[Fallback, proto.AggregateCall] =
      if (merge || ExprUtils.canEvaluateUnconditionally(lazyArg)) next
      else reject(FallbackReason.EXPRESSION)

    def pair(kind: proto.AggregateCall.Function, x: Expression, y: Expression) =
      checked(x, _ == DoubleType) {
        checked(y, _ == DoubleType) {
          // Spark bỏ qua y khi x null
          if (x.nullable) whenSafe(y)(build(kind, Seq(x, y))) else build(kind, Seq(x, y))
        }
      }

    // Hàm so chuỗi có collation gửi mã collation, hàm khác là 0
    lazy val collation = CollationMoreSerde.aggregateCode(function)

    def byOrdering(kind: proto.AggregateCall.Function, value: Expression, ordering: Expression) =
      checked(value, isCarried) {
        checked(ordering, isExtreme) {
          whenSafe(value)(build(kind, Seq(value, ordering), hllPrecision = collation))
        }
      }

    def approximate(hll: HyperLogLogPlusPlus): Either[Fallback, proto.AggregateCall] = {
      val precision =
        math.ceil(2.0d * math.log(1.106d / hll.relativeSD) / math.log(2.0d)).toInt
      if (precision > MaxHllPrecision) {
        reject(FallbackReason.EXPRESSION)
      } else {
        checked(hll.child, isOrdered) {
          // Spark cập nhật hàm này sau mọi hàm khác, và engine tính đối số hai lần
          whenSafe(hll.child) {
            val hash = XxHash64(Seq(hll.child), 42L)
            // XxHash64 không trả null nên phải giữ null của đối số
            val argument = if (hll.child.nullable) {
              If(IsNull(hll.child), Literal(null, LongType), hash)
            } else {
              hash
            }
            build(APPROX_COUNT_DISTINCT, Seq(argument), hllPrecision = precision)
          }
        }
      }
    }

    def intervalSum(kind: proto.AggregateCall.Function, child: Expression,
        expressions: Seq[Expression]) =
      checked(child, IntervalSerde.isInterval) {
        expressions.head.collectFirst { case add: Add => add } match {
          case Some(add) =>
            build(kind, Seq(child), proto.EvalMode.ANSI, registry.register(add), interval = true)
          case None => reject(FallbackReason.EXPRESSION)
        }
      }

    // DISTINCT không cần xử lý riêng: tới bước này Spark đã bỏ trùng đối số
    function match {
      case count: Count =>
        // Spark không tính đối số không null, và dừng ở đối số null đầu tiên của mỗi dòng
        val args = count.children.filter(_.nullable)
        if (merge || args.drop(1).forall(ExprUtils.canEvaluateUnconditionally)) {
          build(COUNT, args)
        } else {
          reject(FallbackReason.EXPRESSION)
        }
      // try_sum DECIMAL, số thực và try_avg số đi theo đường thường như LEGACY
      case sum: Sum if sum.evalContext.evalMode == EvalMode.TRY &&
          (isIntegral(sum.child.dataType) || IntervalSerde.isInterval(sum.child.dataType)) =>
        val interval = IntervalSerde.isInterval(sum.child.dataType)
        checked(sum.child, _ => true)(build(TRY_SUM, Seq(sum.child), interval = interval))
      case average: Average if average.evalMode == EvalMode.TRY &&
          IntervalSerde.isInterval(average.child.dataType) =>
        checked(average.child, _ => true) {
          build(TRY_AVG_INTERVAL, Seq(average.child), interval = true)
        }
      case sum: Sum if IntervalSerde.isInterval(sum.child.dataType) =>
        intervalSum(SUM, sum.child, if (merge) sum.mergeExpressions else sum.updateExpressions)
      case average: Average if IntervalSerde.isInterval(average.child.dataType) =>
        intervalSum(AVG, average.child,
          if (merge) average.mergeExpressions else average.updateExpressions)
      case sum: Sum =>
        checked(sum.child, isNumber) {
          sum.child.dataType match {
            case _: IntegralType =>
              // Phép cộng Spark dùng trên vùng đệm, ErrorReplay tính lại đúng phép đó
              val expressions = if (merge) sum.mergeExpressions else sum.updateExpressions
              expressions.head.collectFirst { case add: Add => add } match {
                case Some(add) =>
                  val mode = if (sum.evalContext.evalMode == EvalMode.ANSI) {
                    proto.EvalMode.ANSI
                  } else {
                    proto.EvalMode.LEGACY
                  }
                  build(SUM, Seq(sum.child), mode, registry.register(add))
                case None => reject(FallbackReason.EXPRESSION)
              }
            case _ => build(SUM, Seq(sum.child))
          }
        }
      case average: Average =>
        checked(average.child, isNumber) {
          // Spark chia tổng trong biến có thể quá 38 chữ số, engine không giữ được sau khi trả
          if (evaluates && lateOverflow && canOverflow(average.child.dataType)) {
            reject(FallbackReason.EXPRESSION)
          } else {
            build(AVG, Seq(average.child))
          }
        }
      case min: Min =>
        checked(min.child, isExtreme)(build(MIN, Seq(min.child), hllPrecision = collation))
      case max: Max =>
        checked(max.child, isExtreme)(build(MAX, Seq(max.child), hllPrecision = collation))
      case first: First =>
        checked(first.child, isCarried) {
          // Đã có giá trị thì Spark không tính đối số nữa
          whenSafe(first.child) {
            build(FIRST, Seq(first.child), ignoreNulls = first.ignoreNulls)
          }
        }
      case last: Last =>
        checked(last.child, isCarried) {
          build(LAST, Seq(last.child), ignoreNulls = last.ignoreNulls)
        }
      case bit: BitAndAgg => checked(bit.child, isIntegral)(build(BIT_AND, Seq(bit.child)))
      case bit: BitOrAgg => checked(bit.child, isIntegral)(build(BIT_OR, Seq(bit.child)))
      case bit: BitXorAgg => checked(bit.child, isIntegral)(build(BIT_XOR, Seq(bit.child)))
      case moment: CentralMomentAgg =>
        // Số cột đệm là bậc moment cộng một
        val kind = moment.aggBufferAttributes.length match {
          case 3 => CENTRAL_MOMENT_2
          case 4 => CENTRAL_MOMENT_3
          case _ => CENTRAL_MOMENT_4
        }
        checked(moment.child, _ == DoubleType)(build(kind, Seq(moment.child)))
      case covariance: Covariance => pair(COVARIANCE, covariance.left, covariance.right)
      case corr: PearsonCorrelation => pair(CORRELATION, corr.left, corr.right)
      // Hai hàm nhận (y, x), vùng đệm tính theo x trước
      case slope: RegrSlope => pair(REGRESSION, slope.right, slope.left)
      case intercept: RegrIntercept => pair(REGRESSION, intercept.right, intercept.left)
      case by: MaxBy => byOrdering(MAX_BY, by.valueExpr, by.orderingExpr)
      case by: MinBy => byOrdering(MIN_BY, by.valueExpr, by.orderingExpr)
      case top: MaxMinByK =>
        TopBySerde.plan(top).flatMap { k =>
          // Spark chỉ tính giá trị khi khoá khác null, và cập nhật sau các hàm khai báo
          whenSafe(top.valueExpr) {
            whenSafe(top.orderingExpr) {
              val kind = if (top.reverse) MIN_BY_K else MAX_BY_K
              build(kind, Seq(top.valueExpr, top.orderingExpr), hllPrecision = k)
            }
          }
        }
      case bloom: BloomFilterAggregate =>
        BloomSerde.plan(bloom).flatMap { p =>
          TypeSerde.toProto(BinaryType).flatMap { binary =>
            build(BLOOM_FILTER, Seq(p.argument), errorId = p.encoded, hllPrecision = p.words)
              .map(c => if (evaluates) c.toBuilder.setValueType(binary).build() else c)
          }
        }
      case sketch: CountMinSketchAgg =>
        CountMinSerde.plan(sketch).flatMap { p =>
          whenSafe(p.argument) {
            build(COUNT_MIN_SKETCH, Seq(p.argument), errorId = p.seed, hllPrecision = p.shape)
          }
        }
      case variants: SchemaOfVariantAgg if variants.dataType == StringType =>
        whenSafe(variants.child) {
          build(SCHEMA_OF_VARIANT_AGG, Seq(variants.child),
            errorId = registry.register(VariantSchemaSerde.step))
        }
      case hll: HyperLogLogPlusPlus => approximate(hll)
      case vector if VectorAggregateSerde.handles(vector) =>
        VectorAggregateSerde.plan(vector).flatMap { planned =>
          whenSafe(planned.argument) {
            build(planned.kind, Seq(planned.argument),
              errorId = registry.register(planned.error), hllPrecision = planned.width)
          }
        }
      // Kiểu khác thì engine chưa tính lại được mã băm quyết định thứ tự phần tử
      case set: CollectSet if evaluates && !CollectSerde.ordersSet(set.child.dataType) =>
        reject(FallbackReason.EXPRESSION)
      case more if AggregateMoreSerde.handles(more) =>
        AggregateMoreSerde.plan(more).flatMap { planned =>
          whenSafe(planned.argument) {
            build(planned.function, Seq(planned.argument), hllPrecision = planned.parameter)
          }
        }
      case histogram: HistogramNumeric =>
        HistogramSerde.bins(histogram).flatMap { count =>
          whenSafe(histogram.child)(build(HISTOGRAM, Seq(histogram.child), hllPrecision = count))
        }
      case typed if CollectSerde.handles(typed) =>
        CollectSerde.call(typed).flatMap { planned =>
          build(planned.function, Seq(planned.argument), ignoreNulls = planned.ignoreNulls,
              hllPrecision = collation)
            .map(_.toBuilder.setValueType(planned.valueType).build())
        }
      case _ => reject(FallbackReason.EXPRESSION)
    }
  }

  private def isCarried(dataType: DataType): Boolean =
    isOrdered(dataType) || TypeSerde.isNested(dataType) || CompositeTypes.isComposite(dataType)

  private def isIntegral(dataType: DataType): Boolean = dataType.isInstanceOf[IntegralType]

  private def isNumber(dataType: DataType): Boolean = dataType match {
    case _: IntegralType | FloatType | DoubleType | _: DecimalType => true
    case _ => false
  }

  private def isExtreme(dataType: DataType): Boolean =
    isOrdered(dataType) || isCarried(dataType) && RowOrdering.isOrderable(dataType)

  // Hàm gộp so chuỗi có collation đã bị CollationSerde chặn trước đó
  private def isOrdered(dataType: DataType): Boolean = dataType match {
    case BooleanType | DateType | TimestampType | TimestampNTZType | BinaryType | NullType => true
    case _: StringType => true
    case _: YearMonthIntervalType | _: DayTimeIntervalType | _: TimeType => true
    case other => isNumber(other)
  }
}
