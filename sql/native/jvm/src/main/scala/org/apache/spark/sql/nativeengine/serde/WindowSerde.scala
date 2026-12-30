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

import java.math.BigInteger

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.expressions.{Add, Alias, Ascending, Attribute}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Cast, CheckOverflowInSum}
import org.apache.spark.sql.catalyst.expressions.CollationKey
import org.apache.spark.sql.catalyst.expressions.{CumeDist, CurrentRow, DateAddYMInterval}
import org.apache.spark.sql.catalyst.expressions.{DenseRank, Divide}
import org.apache.spark.sql.catalyst.expressions.{EvalMode, Expression, ExprUtils, IntegerLiteral}
import org.apache.spark.sql.catalyst.expressions.{Lag, Lead, Literal, MakeDecimal, Multiply}
import org.apache.spark.sql.catalyst.expressions.{NamedExpression, NthValue, NTile, NullsFirst}
import org.apache.spark.sql.catalyst.expressions.{PercentRank, Rank, RowFrame, RowNumber}
import org.apache.spark.sql.catalyst.expressions.{SortOrder, SpecifiedWindowFrame}
import org.apache.spark.sql.catalyst.expressions.{TimestampAddInterval, TimestampAddYMInterval}
import org.apache.spark.sql.catalyst.expressions.{UnboundedFollowing, UnboundedPreceding}
import org.apache.spark.sql.catalyst.expressions.If
import org.apache.spark.sql.catalyst.expressions.{CounterDiffBase, InterpolateBFill}
import org.apache.spark.sql.catalyst.expressions.{InterpolateFFill, InterpolateFunction}
import org.apache.spark.sql.catalyst.expressions.{UnscaledValue, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Count}
import org.apache.spark.sql.catalyst.expressions.aggregate.{First, Last, Max, Min, Sum}
import org.apache.spark.sql.catalyst.util.DateTimeConstants.MICROS_PER_DAY
import org.apache.spark.sql.execution.window.{WindowExec, WindowGroupLimitExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, NativeSpillFiles, proto}
import org.apache.spark.sql.types._

/** Đổi WindowExec và WindowGroupLimitExec sang protobuf. */
private[sql] object WindowSerde {

  import proto.WindowCall.Function

  /** Một phần tử của windowExpression sau khi tách các lớp do DecimalAggregates thêm vào. */
  private case class Item(
      call: proto.WindowCall,
      raw: Attribute,
      result: Expression,
      streaming: Boolean)

  /** Window, thêm một Project phía trên khi Spark còn tính tiếp trên kết quả của hàm. */
  def toOperator(
      window: WindowExec,
      below: proto.Operator,
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.Operator] = {
    val input = window.child.output
    val (keyErrors, keys) =
      window.partitionSpec.partitionMap(CollationKeySerde.toKeyProto(_, input, registry))
    val (orderErrors, order) = window.orderSpec.partitionMap(sortKey(_, input, registry))
    val (itemErrors, items) = window.windowExpression.zipWithIndex.partitionMap {
      case (expr, i) => item(expr, i, input, registry)
    }
    // Hàm phải giữ cả nhóm thì có thể đổ đĩa
    val spillErrors =
      if (items.exists(!_.streaming) && NativeSpillFiles.encryptionEnabled) {
        Seq(Fallback(FallbackReason.OPERATOR, "window khi bật mã hoá đĩa"))
      } else {
        Nil
      }
    val raw = input ++ items.map(_.raw)
    val (typeErrors, rawFields) = raw.partitionMap(a => TypeSerde.toProto(a))
    val (outputErrors, fields) = window.output.partitionMap(a => TypeSerde.toProto(a))
    val projects = items.exists(i => i.result ne i.raw)
    val (projectErrors, results) = if (projects) {
      (input ++ items.map(_.result)).partitionMap(ExpressionSerde.toProto(_, raw, registry))
    } else {
      (Nil, Nil)
    }
    val errors = keyErrors ++ orderErrors ++ itemErrors ++ spillErrors ++ typeErrors ++
      outputErrors ++ projectErrors
    if (errors.nonEmpty) {
      Left(errors.distinct)
    } else {
      val converted = proto.Operator.newBuilder()
        .addChildren(below)
        .addAllOutput((if (projects) rawFields else fields).asJava)
        .setWindow(proto.Window.newBuilder()
          .addAllPartitionKeys(keys.asJava)
          .addAllOrderKeys(order.asJava)
          .addAllCalls(items.map(_.call).asJava))
        .build()
      if (projects) {
        Right(proto.Operator.newBuilder()
          .addChildren(converted)
          .addAllOutput(fields.asJava)
          .setProject(proto.Project.newBuilder().addAllExpressions(results.asJava))
          .build())
      } else {
        Right(converted)
      }
    }
  }

  def toProto(
      limit: WindowGroupLimitExec,
      registry: ExpressionRegistry): Either[Seq[Fallback], proto.WindowGroupLimit] = {
    val input = limit.child.output
    val (keyErrors, keys) =
      limit.partitionSpec.partitionMap(
        CollationKeySerde.toBytewiseKeyProto(_, input, registry))
    val (orderErrors, order) = limit.orderSpec.partitionMap(sortKey(_, input, registry))
    val rank = limit.rankLikeFunction match {
      case _: RowNumber => Right(Function.ROW_NUMBER)
      case _: Rank => Right(Function.RANK)
      case _: DenseRank => Right(Function.DENSE_RANK)
      case other => Left(Fallback(FallbackReason.EXPRESSION, other.prettyName))
    }
    val errors = keyErrors ++ orderErrors ++ rank.left.toSeq
    rank match {
      case Right(function) if errors.isEmpty =>
        Right(proto.WindowGroupLimit.newBuilder()
          .addAllPartitionKeys(keys.asJava)
          .addAllOrderKeys(order.asJava)
          .setRank(function)
          .setLimit(math.max(0, limit.limit))
          .build())
      case _ => Left(errors.distinct)
    }
  }

  private def sortKey(
      order: SortOrder,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.SortKey] =
    CollationKeySerde.toKeyProto(order.child, input, registry).map { expression =>
      proto.SortKey.newBuilder()
        .setExpression(expression)
        .setDescending(order.direction != Ascending)
        .setNullsFirst(order.nullOrdering == NullsFirst)
        .build()
    }

  private def reject(expr: Expression, reason: FallbackReason.Value = FallbackReason.EXPRESSION)
      : Left[Fallback, Nothing] =
    Left(Fallback(reason, expr.prettyName))

  /** Hàm gộp mà bản Rust từ chối thì để JVM tính trong engine. */
  private def item(
      named: NamedExpression,
      index: Int,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, Item] =
    nativeItem(named, index, input, registry).left.flatMap { reason =>
      named match {
        case Alias(window @ WindowExpression(_: AggregateExpression, _), _) =>
          WindowHostSerde.call(window, input, registry).map { converted =>
            val attribute = AttributeReference(s"_window$index", window.dataType)()
            Item(converted, attribute, attribute, streaming = false)
          }.toRight(reason)
        case _ => Left(reason)
      }
    }

  private def nativeItem(
      named: NamedExpression,
      index: Int,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, Item] = {
    def raw(dataType: DataType): Attribute = AttributeReference(s"_window$index", dataType)()

    def plain(window: WindowExpression): Either[Fallback, Item] =
      call(window, window.windowFunction, input, registry).map { case (converted, streaming) =>
        val attribute = raw(window.dataType)
        Item(converted, attribute, attribute, streaming)
      }

    named match {
      case Alias(window: WindowExpression, _)
          if WindowAggregateSerde.buffered(window).isDefined =>
        val (rawType, result) = WindowAggregateSerde.buffered(window).get
        call(window, window.windowFunction, input, registry).map { case (converted, streaming) =>
          val attribute = raw(rawType)
          Item(converted, attribute, result(attribute), streaming)
        }
      case Alias(window: WindowExpression, _) => plain(window)
      // Tổng DECIMAL nhỏ bị viết thành tổng số nguyên, engine cộng thẳng DECIMAL cho cùng kết quả
      case Alias(MakeDecimal(window: WindowExpression, precision, scale, _), _) =>
        window.windowFunction match {
          case aggregate @ AggregateExpression(sum: Sum, _, _, _, _) =>
            sum.child match {
              case UnscaledValue(value) if value.dataType.isInstanceOf[DecimalType] =>
                val decimal = value.dataType.asInstanceOf[DecimalType]
                if (decimal.precision + 10 == precision && decimal.scale == scale) {
                  val rewritten = aggregate.copy(aggregateFunction = sum.copy(child = value))
                  call(window, rewritten, input, registry).map { case (converted, streaming) =>
                    val attribute = raw(DecimalType(precision, scale))
                    Item(converted, attribute, attribute, streaming)
                  }
                } else {
                  reject(named)
                }
              case _ => reject(named)
            }
          case _ => reject(named)
        }
      // Trung bình DECIMAL nhỏ tính bằng DOUBLE, nên Project chia và đổi kiểu đúng như Spark
      case Alias(cast @ Cast(divide @ Divide(window: WindowExpression, _: Literal, _),
          _: DecimalType, _, _), _) =>
        window.windowFunction match {
          case aggregate @ AggregateExpression(average: Average, _, _, _, _) =>
            average.child match {
              case UnscaledValue(value) =>
                unscaled(value) match {
                  case Some(replacement) =>
                    val rewritten = aggregate.copy(
                      aggregateFunction = average.copy(child = replacement))
                    call(window, rewritten, input, registry).map { case (converted, streaming) =>
                      val attribute = raw(DoubleType)
                      val result = cast.copy(child = divide.copy(left = attribute))
                      Item(converted, attribute, result, streaming)
                    }
                  case None => reject(named)
                }
              case _ => reject(named)
            }
          case _ => reject(named)
        }
      case _ => reject(named)
    }
  }

  private[serde] def bound(
      edge: Expression,
      rows: Boolean,
      order: Seq[SortOrder],
      registry: ExpressionRegistry): Option[proto.Bound] = {
    def builder = proto.Bound.newBuilder()
    edge match {
      case UnboundedPreceding | UnboundedFollowing => Some(builder.setUnbounded(true).build())
      case CurrentRow => Some(builder.setCurrentRow(true).build())
      case IntegerLiteral(n) if rows => Some(builder.setRows(n.toLong).build())
      case value if !rows && order.length == 1 && value.foldable =>
        rangeOffset(value, order.head, registry).map(o => builder.setOffset(o).build())
      case _ => None
    }
  }

  /** Độ lệch RANGE đã đổi dấu theo thứ tự, kèm biểu thức để JVM ném lại lỗi cộng. */
  private def rangeOffset(
      offset: Expression,
      order: SortOrder,
      registry: ExpressionRegistry): Option[proto.RangeOffset] = {
    val key = order.child.dataType
    val descending = order.direction != Ascending
    val zone = Some(SQLConf.get.sessionLocalTimeZone)
    val builder = proto.RangeOffset.newBuilder()
      .setDescending(descending)
      .setNullsFirst(order.nullOrdering == NullsFirst)
      .setAnsi(SQLConf.get.ansiEnabled)
    def ref(name: String, dataType: DataType) = AttributeReference(name, dataType)()
    def signed(number: BigInteger) = {
      val value = if (descending) number.negate() else number
      Some(builder.setHigh(value.shiftRight(64).longValue).setLow(value.longValue).build())
    }
    def whole(number: Long) = signed(BigInteger.valueOf(number))
    def replay(expr: Expression) = builder.setExpressionId(registry.register(expr))
    val day = DayTimeIntervalType(DayTimeIntervalType.DAY, DayTimeIntervalType.DAY)

    // Giá trị nhỏ nhất không đảo dấu được nên để Spark làm
    (key, offset.dataType, offset.eval()) match {
      case (_, _, null) => None
      case (DateType, IntegerType, days: Int) => whole(days)
      case (DateType, interval, micros: Long) if interval == day => whole(micros / MICROS_PER_DAY)
      case (DateType, _: YearMonthIntervalType, months: Int) if months != Int.MinValue =>
        replay(DateAddYMInterval(ref("date", DateType), ref("months", IntegerType)))
        builder.setMonths(true)
        whole(months)
      case (TimestampType | TimestampNTZType, _: YearMonthIntervalType, months: Int)
          if months != Int.MinValue =>
        replay(TimestampAddYMInterval(ref("ts", key), ref("months", IntegerType), zone))
        builder.setMonths(true)
        whole(months)
      case (TimestampType | TimestampNTZType, _: DayTimeIntervalType, micros: Long)
          if micros != Long.MinValue =>
        replay(TimestampAddInterval(ref("ts", key), ref("micros", DayTimeIntervalType()), zone))
        whole(micros)
      case (decimal: DecimalType, other: DecimalType, value: Decimal) if decimal == other =>
        signed(value.toJavaBigDecimal.setScale(decimal.scale).unscaledValue)
      case (ByteType | ShortType | IntegerType | LongType, other, value: Number) if other == key =>
        val smallest = key match {
          case ByteType => Byte.MinValue.toLong
          case ShortType => Short.MinValue.toLong
          case IntegerType => Int.MinValue.toLong
          case _ => Long.MinValue
        }
        if (descending && value.longValue == smallest) {
          None
        } else {
          replay(Add(ref("key", key), ref("offset", key)))
          whole(value.longValue)
        }
      case (FloatType | DoubleType, other, value: Number) if other == key =>
        val number = value.doubleValue
        Some(builder.setFloating(if (descending) -number else number).build())
      case _ => None
    }
  }

  /** Thay UnscaledValue bằng phép nhân 10^scale rồi đổi sang BIGINT, không thể tràn. */
  private def unscaled(value: Expression): Option[Expression] = value.dataType match {
    case DecimalType.Fixed(precision, scale) if precision <= 11 && scale >= 0 =>
      val factorType = DecimalType(scale + 1, 0)
      val factor = Decimal(BigDecimal(10).pow(scale), scale + 1, 0)
      Some(Cast(Multiply(value, Literal(factor, factorType)), LongType))
    case _ => None
  }

  /** Lời gọi hàm và việc Rust có chạy được hàm đó theo luồng, không giữ cả nhóm. */
  private def call(
      window: WindowExpression,
      function: Expression,
      input: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, (proto.WindowCall, Boolean)] = {
    val spec = window.windowSpec.frameSpecification

    // Spark chỉ tính đối số ở một số dòng nên đối số không được có khả năng lỗi
    def build(
        kind: Function,
        args: Seq[Expression] = Nil,
        offset: Long = 0L,
        ignoreNulls: Boolean = false,
        frame: Option[proto.Frame] = None,
        mode: proto.EvalMode = proto.EvalMode.LEGACY,
        errorId: Int = 0,
        streaming: Boolean = false): Either[Fallback, (proto.WindowCall, Boolean)] = {
      val inputs = WindowExtraSerde.filterOf(function) match {
        case None => args
        case Some(condition) =>
          WindowExtraSerde.filtered(kind, args, ignoreNulls, condition) match {
            case Some(wrapped) => wrapped
            case None => return reject(function)
          }
      }
      // Phép đổi UnscaledValue ở trên không thể lỗi, FILTER thì xét riêng điều kiện và giá trị
      def unsafe(arg: Expression): Boolean = arg match {
        case Cast(Multiply(value, _: Literal, _), LongType, _, _) =>
          !ExprUtils.canEvaluateUnconditionally(value)
        case branch: If => branch.children.exists(unsafe)
        case key: CollationKey => key.children.exists(unsafe)
        case _ => !ExprUtils.canEvaluateUnconditionally(arg)
      }
      val unsafeArg = inputs.find(unsafe)
      if (unsafeArg.isDefined) {
        return reject(unsafeArg.get)
      }
      val builder = proto.WindowCall.newBuilder()
        .setFunction(kind)
        .setOffset(offset)
        .setIgnoreNulls(ignoreNulls)
        .setMode(mode)
        .setExpressionId(errorId)
      frame.foreach(f => builder.setFrame(f))
      inputs.foldLeft[Either[Fallback, Unit]](Right(())) { (done, arg) =>
        done.flatMap { _ =>
          // MIN, MAX và khoá của MAX_BY phải so được, hàm chọn dòng chỉ chép giá trị
          val checked = kind match {
            // Giá trị có collation chỉ bị chép, Rust so bằng cột khoá gửi kèm
            case Function.MIN | Function.MAX if CollationSerde.unit(arg.dataType).isDefined =>
              TypeSerde.toProto(arg.dataType)
            case Function.MIN | Function.MAX => TypeSerde.comparable(arg.dataType)
            case Function.MAX_BY | Function.MIN_BY if builder.getArgsCount > 0 =>
              TypeSerde.comparable(arg.dataType)
            case Function.MAX_BY | Function.MIN_BY | Function.LAG | Function.LEAD |
                Function.NTH_VALUE | Function.FIRST_VALUE | Function.LAST_VALUE |
                Function.INTERVAL_SUM | Function.INTERVAL_AVG | Function.TRY_SUM |
                Function.TRY_AVG_INTERVAL =>
              TypeSerde.toProto(arg.dataType)
            case Function.INTERPOLATE_FFILL | Function.INTERPOLATE_BFILL =>
              TypeSerde.toProto(arg.dataType)
            case _ => TypeSerde.atomic(arg.dataType)
          }
          checked.flatMap(_ => ExpressionSerde.toProto(arg, input, registry)).map { converted =>
            builder.addArgs(converted)
            ()
          }
        }
      }.map(_ => (builder.build(), streaming))
    }

    // Khung của Spark, kèm việc khung có dừng ở dòng hiện tại theo ROWS từ đầu nhóm
    def anyFrame: Either[Fallback, (proto.Frame, Boolean)] = spec match {
      case SpecifiedWindowFrame(frameType, lower, upper)
          // Cây phân đoạn cộng theo thứ tự khác nên số thực có thể lệch
          if lower == UnboundedPreceding || !SQLConf.get.windowSegmentTreeEnabled ||
            WindowExtraSerde.imperative(window.windowFunction) ||
            WindowHostSerde.orderFree(window.windowFunction) =>
        val rows = frameType == RowFrame
        val order = window.windowSpec.orderSpec
        val bounds = for {
          start <- bound(lower, rows, order, registry)
          end <- bound(upper, rows, order, registry)
        } yield {
          val frame = proto.Frame.newBuilder()
            .setUnit(if (rows) proto.Frame.Unit.ROWS else proto.Frame.Unit.RANGE)
            .setLower(start)
            .setUpper(end)
            .build()
          val current = upper == CurrentRow || upper == Literal(0)
          (frame, rows && lower == UnboundedPreceding && current)
        }
        bounds.map(Right(_)).getOrElse(reject(window.windowFunction))
      case _ => reject(window.windowFunction)
    }

    def framed(
        kind: Function,
        args: Seq[Expression],
        offset: Long = 0L,
        ignoreNulls: Boolean = false,
        mode: proto.EvalMode = proto.EvalMode.LEGACY,
        errorId: Int = 0): Either[Fallback, (proto.WindowCall, Boolean)] =
      anyFrame.flatMap { case (frame, streaming) =>
        build(kind, args, offset, ignoreNulls, Some(frame), mode, errorId, streaming)
      }

    def shift(
        kind: Function,
        value: Expression,
        offset: Expression,
        default: Expression,
        ignoreNulls: Boolean): Either[Fallback, (proto.WindowCall, Boolean)] = {
      if (!offset.foldable) {
        return reject(function)
      }
      offset.eval() match {
        case distance: Int =>
          val noDefault = default.foldable && default.eval() == null
          if (noDefault) {
            build(kind, Seq(value), distance, ignoreNulls)
          } else if (default.dataType == value.dataType) {
            build(kind, Seq(value, default), distance, ignoreNulls)
          } else {
            reject(function)
          }
        case _ => reject(function)
      }
    }

    function match {
      case _: RowNumber => build(Function.ROW_NUMBER, streaming = true)
      case _: Rank => build(Function.RANK, streaming = true)
      case _: DenseRank => build(Function.DENSE_RANK, streaming = true)
      case _: PercentRank => build(Function.PERCENT_RANK)
      case _: CumeDist => build(Function.CUME_DIST)
      case ntile: NTile =>
        ntile.buckets match {
          case IntegerLiteral(buckets) if buckets > 0 => build(Function.NTILE, offset = buckets)
          case _ => reject(function)
        }
      case lag: Lag =>
        shift(Function.LAG, lag.input, lag.offset, lag.default, lag.ignoreNulls)
      case lead: Lead =>
        shift(Function.LEAD, lead.input, lead.offset, lead.default, lead.ignoreNulls)
      case nth: NthValue =>
        nth.offset match {
          case IntegerLiteral(position) if position > 0 =>
            framed(Function.NTH_VALUE, Seq(nth.input), position, nth.ignoreNulls)
          case _ => reject(function)
        }
      case diff: CounterDiffBase =>
        val replay = registry.register(CounterDiffReplay(diff))
        build(Function.COUNTER_DIFF, diff.children, errorId = replay, streaming = true)
      case fill: InterpolateFunction if fill.order.length == 1 =>
        val kind = fill match {
          case _: InterpolateFFill => Function.INTERPOLATE_FFILL
          case _: InterpolateBFill => Function.INTERPOLATE_BFILL
          case _ => Function.INTERPOLATE_LINEAR
        }
        build(kind, Seq(fill.child, fill.order.head))
      case aggregate: AggregateExpression
          if CollationSerde.comparesStrings(aggregate.aggregateFunction) =>
        CollationMoreSerde.window(aggregate, spec) match {
          case Some((kind, args)) => framed(kind, args)
          case None => reject(aggregate.aggregateFunction, FallbackReason.COLLATION)
        }
      case aggregate: AggregateExpression if !aggregate.isDistinct =>
        aggregate.aggregateFunction match {
          case WindowAggregateSerde(planned) =>
            framed(planned.function, planned.args, planned.offset,
              errorId = planned.add.map(registry.register).getOrElse(0))
          case WindowExtraSerde(planned) =>
            // Các hàm này luôn giữ cả nhóm
            framed(planned.function, planned.args, planned.offset, planned.ignoreNulls)
              .map { case (converted, _) => (converted, false) }
          case count: Count =>
            framed(Function.COUNT, count.children.filter(_.nullable))
          case sum: Sum =>
            val ansi = sum.evalContext.evalMode == EvalMode.ANSI
            val mode = if (ansi) proto.EvalMode.ANSI else proto.EvalMode.LEGACY
            sum.child.dataType match {
              case _: IntegralType =>
                // ErrorReplay tính lại đúng phép cộng Spark dùng để cập nhật vùng đệm
                sum.updateExpressions.head.collectFirst { case add: Add => add } match {
                  case Some(add) =>
                    framed(Function.SUM, Seq(sum.child), mode = mode,
                      errorId = registry.register(add))
                  case None => reject(sum)
                }
              case FloatType | DoubleType => framed(Function.SUM, Seq(sum.child))
              case decimal: DecimalType =>
                val result = sum.dataType.asInstanceOf[DecimalType]
                // Đối số trên 28 chữ số thì tổng có thể vượt 128 bit, engine không báo lỗi được
                if (ansi && decimal.precision + 10 > DecimalType.MAX_PRECISION) {
                  reject(sum, FallbackReason.EVAL_MODE)
                } else {
                  sum.evaluateExpression.collectFirst { case c: CheckOverflowInSum => c } match {
                    case Some(check) =>
                      // Toán hạng gửi về có thể vượt precision của kết quả
                      val wide = DecimalType(DecimalType.MAX_PRECISION, result.scale)
                      val replay = check.copy(child = AttributeReference("sum", wide)())
                      framed(Function.SUM, Seq(sum.child), mode = mode,
                        errorId = registry.register(replay))
                    case None => reject(sum)
                  }
                }
              case _ => reject(sum, FallbackReason.DATA_TYPE)
            }
          case average: Average =>
            average.child.dataType match {
              case decimal: DecimalType
                  if average.evalMode == EvalMode.ANSI && decimal.precision > 34 =>
                reject(average, FallbackReason.EVAL_MODE)
              case _: IntegralType | FloatType | DoubleType | _: DecimalType =>
                val mode = if (average.evalMode == EvalMode.ANSI) {
                  proto.EvalMode.ANSI
                } else {
                  proto.EvalMode.LEGACY
                }
                framed(Function.AVG, Seq(average.child), mode = mode)
              case _ => reject(average, FallbackReason.DATA_TYPE)
            }
          case min: Min => framed(Function.MIN, Seq(min.child))
          case max: Max => framed(Function.MAX, Seq(max.child))
          case first: First =>
            framed(Function.FIRST_VALUE, Seq(first.child), ignoreNulls = first.ignoreNulls)
          case last: Last =>
            framed(Function.LAST_VALUE, Seq(last.child), ignoreNulls = last.ignoreNulls)
          case other => reject(other)
        }
      case other => reject(other)
    }
  }
}
