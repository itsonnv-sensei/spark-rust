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

import com.google.protobuf.ByteString

import org.apache.spark.sql.catalyst.expressions.{Attribute, Descending, Expression, ExprUtils}
import org.apache.spark.sql.catalyst.expressions.{Literal, NullsFirst, SortOrder}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Average, BufferElementSizer}
import org.apache.spark.sql.catalyst.expressions.aggregate.{CollectList, CollectSet, CollectUnion}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Final, ListAgg, Mode, PartialMerge}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Percentile, PercentileDisc, Sum}
import org.apache.spark.sql.catalyst.expressions.aggregate.HistogramNumeric
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, ObjectHashAggregateExec}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Hàm gộp của Spark có vùng đệm là một cột BINARY: gom danh sách, percentile và mode. */
private[serde] object CollectSerde {

  /** Phần riêng của một lời gọi hàm gộp và biểu thức tính kết quả của nó. */
  case class Call(
      function: proto.AggregateCall.Function,
      argument: Expression,
      valueType: proto.DataType,
      ignoreNulls: Boolean,
      result: proto.BufferResult.Builder)

  def handles(function: AggregateFunction): Boolean = function match {
    case _: CollectList | _: CollectSet | _: CollectUnion | _: ListAgg => true
    case _: Percentile | _: PercentileDisc | _: Mode => true
    case _ => false
  }

  /** Lý do xét trên cả bước gộp, không riêng một hàm. */
  def unsupportedReason(agg: BaseAggregateExec): Option[Fallback] = {
    val (typed, others) =
      agg.aggregateExpressions.partition(a => handles(a.aggregateFunction))
    val raising = typed.filterNot(a => a.mode == PartialMerge || a.mode == Final)
      .flatMap(_.aggregateFunction.children)
      .map {
        case order: SortOrder => order.child
        case other => other
      }
      .exists(!ExprUtils.canEvaluateUnconditionally(_))
    // Spark cập nhật hàm khai báo trước các hàm này nên lỗi của cùng một dòng có thể khác
    if (raising && others.nonEmpty) {
      Some(Fallback(FallbackReason.EXPRESSION, "đối số có thể lỗi của hàm gom đi cùng hàm khác"))
    } else if (agg.groupingExpressions.nonEmpty &&
        agg.aggregateExpressions.exists(a => globalOnly(a.aggregateFunction))) {
      Some(Fallback(FallbackReason.EXPRESSION, "mode, histogram_numeric cùng GROUP BY"))
    } else if (agg.isInstanceOf[ObjectHashAggregateExec] &&
        others.map(_.aggregateFunction).exists(keepsWideSum)) {
      Some(Fallback(FallbackReason.EXPRESSION, "tổng DECIMAL rộng trong ObjectHashAggregate"))
    } else {
      None
    }
  }

  // Vùng đệm đối tượng không cắt tổng DECIMAL sau mỗi dòng, engine chưa làm theo ở đây
  private def keepsWideSum(function: AggregateFunction): Boolean = {
    def wide(dataType: DataType): Boolean = dataType match {
      case decimal: DecimalType => decimal.precision + 10 > DecimalType.MAX_PRECISION
      case _ => false
    }
    function match {
      case sum: Sum => wide(sum.child.dataType)
      case average: Average => wide(average.child.dataType)
      case _ => false
    }
  }

  /** Kiểu mà engine xếp được đúng thứ tự mutable.HashSet của Spark. */
  def ordersSet(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => true
    case FloatType | DoubleType | DateType | TimestampType | TimestampNTZType => true
    case _: StringType => true
    case _ => false
  }

  /**
   * Spark thêm từng phần tử khi đang đo cỡ vùng đệm, ngược lại thì gộp cả tập. Bảng băm nới
   * khác nhau nên thứ tự của collect_set cũng khác.
   */
  def mergesByElement(agg: BaseAggregateExec): Boolean = agg match {
    case grouped: ObjectHashAggregateExec =>
      grouped.groupingExpressions.nonEmpty &&
        grouped.conf.objectAggSortBasedFallbackSizeThreshold > 0 &&
        BufferElementSizer.loadJvmLayout()
    case _ => false
  }

  def call(function: AggregateFunction): Either[Fallback, Call] = {
    import proto.AggregateCall.Function._
    import proto.BufferResult.Form._

    def reject(reason: FallbackReason.Value = FallbackReason.EXPRESSION): Either[Fallback, Call] =
      Left(Fallback(reason, function.prettyName))

    def build(
        kind: proto.AggregateCall.Function,
        argument: Expression,
        form: proto.BufferResult.Form,
        valueType: DataType,
        ignoreNulls: Boolean = true)(
        fill: proto.BufferResult.Builder => Unit = _ => ()): Either[Fallback, Call] =
      TypeSerde.toProto(valueType).flatMap { converted =>
        if (!encodable(valueType)) {
          reject(FallbackReason.DATA_TYPE)
        } else {
          val result = proto.BufferResult.newBuilder().setForm(form)
          fill(result)
          Right(Call(kind, argument, converted, ignoreNulls, result))
        }
      }

    def ordered(
        child: Expression,
        orders: Seq[SortOrder],
        form: proto.BufferResult.Form,
        ignoreNulls: Boolean)(
        fill: proto.BufferResult.Builder => Unit = _ => ()): Either[Fallback, Call] =
      OrderedListSerde.argument(child, orders, ignoreNulls).fold(reject()) { element =>
        build(COLLECT_LIST, element, form, element.dataType, ignoreNulls) { result =>
          OrderedListSerde.addKeys(result, orders)
          fill(result)
        }
      }

    function match {
      case list: CollectList
          if list.orderExpressions.nonEmpty && list.needSaveOrderValue =>
        ordered(list.child, list.orderExpressions, FORM_COLLECT, list.ignoreNulls)()
      case agg: ListAgg if agg.orderExpressions.nonEmpty && agg.needSaveOrderValue &&
          agg.delimiter.foldable =>
        ordered(agg.child, agg.orderExpressions, FORM_LIST_AGG, ignoreNulls = true) { result =>
          result.setDelimiter(delimiter(agg.delimiter))
        }
      case list: CollectList =>
        val order = list.orderExpressions.headOption
        // Trường hợp sắp theo biểu thức khác đã xử lý ở trên
        if (order.isDefined && (list.needSaveOrderValue || !isFlat(list.child.dataType))) {
          reject()
        } else {
          build(COLLECT_LIST, list.child, FORM_COLLECT, list.child.dataType, list.ignoreNulls) {
            result =>
              order.foreach { o =>
                result.setSorted(true)
                  .setDescending(o.direction == Descending)
                  .setNullsFirst(o.nullOrdering == NullsFirst)
              }
          }
        }
      case set: CollectSet =>
        val elementType = set.child.dataType match {
          case BinaryType => ArrayType(ByteType, containsNull = false)
          case other => other
        }
        build(COLLECT_SET, set.child, FORM_COLLECT, elementType, set.ignoreNulls)()
      case agg: ListAgg =>
        val order = agg.orderExpressions.headOption
        if (order.isDefined && agg.needSaveOrderValue || !agg.delimiter.foldable) {
          reject()
        } else {
          build(COLLECT_LIST, agg.child, FORM_LIST_AGG, agg.child.dataType) { result =>
            result.setDelimiter(delimiter(agg.delimiter))
            order.foreach(o => result.setSorted(true).setDescending(o.direction == Descending))
          }
        }
      case union: CollectUnion =>
        union.child.dataType match {
          case ArrayType(element, _) if ordersSet(element) =>
            build(COLLECT_UNION, union.child, FORM_COLLECT, element, union.ignoreNulls)()
          case _ => reject(FallbackReason.DATA_TYPE)
        }
      case percentile: Percentile =>
        percentile.frequencyExpression match {
          // Cột tần suất có thể âm và phải báo lỗi, để Spark chạy
          case Literal(frequency: Long, _) if frequency == 1L =>
            percentages(percentile.percentageExpression).fold(reject()) { values =>
              numeric(percentile.child, reject(FallbackReason.DATA_TYPE)) {
                build(COUNTED_VALUES, percentile.child, FORM_PERCENTILE,
                    percentile.child.dataType) { result =>
                  values.foreach(result.addPercentages)
                  result.setDescending(percentile.reverse)
                }
              }
            }
          case _ => reject()
        }
      case disc: PercentileDisc =>
        percentages(disc.percentageExpression).fold(reject()) { values =>
          numeric(disc.child, reject(FallbackReason.DATA_TYPE)) {
            build(COUNTED_VALUES, disc.child, FORM_PERCENTILE, disc.child.dataType) { result =>
              values.foreach(result.addPercentages)
              result.setDescending(disc.reverse).setDiscrete(true)
                .setLegacy(disc.legacyCalculation)
            }
          }
        }
      case mode: Mode =>
        mode.reverseOpt match {
          case Some(reverse) if isFlat(mode.child.dataType) =>
            build(MODE_VALUES, mode.child, FORM_MODE, mode.child.dataType) { result =>
              result.setDescending(!reverse)
            }
          case None if hashesLikeSpark(mode.child.dataType) =>
            build(MODE_HASH, mode.child, FORM_MODE, mode.child.dataType) { result =>
              result.setDiscrete(true)
            }
          case _ => reject()
        }
      case _ => reject()
    }
  }

  /** evaluateExpression của hàm trên cột vùng đệm. */
  def evaluate(
      aggregate: AggregateExpression,
      state: Seq[Attribute],
      registry: ExpressionRegistry): Either[Fallback, proto.Expression] = {
    val function = aggregate.aggregateFunction
    for {
      planned <- call(function)
      resultType <- TypeSerde.toProto(function.dataType)
      buffer <- ExpressionSerde.toProto(function.aggBufferAttributes.head, state, registry)
    } yield proto.Expression.newBuilder()
      .setId(registry.register(function))
      .setType(resultType)
      .setBufferResult(planned.result.setBuffer(buffer).setValueType(planned.valueType))
      .build()
  }

  private def delimiter(expression: Expression): ByteString = expression.eval() match {
    case text: UTF8String => ByteString.copyFrom(text.getBytes)
    case bytes: Array[Byte] => ByteString.copyFrom(bytes)
    case _ => ByteString.EMPTY
  }

  private def percentages(expression: Expression): Option[Seq[Double]] = expression.eval() match {
    case value: Double => Some(Seq(value))
    case values: ArrayData => Some(values.toDoubleArray().toSeq)
    case _ => None
  }

  private def numeric(child: Expression, otherwise: => Either[Fallback, Call])(
      next: => Either[Fallback, Call]): Either[Fallback, Call] = child.dataType match {
    case _: IntegralType | FloatType | DoubleType | _: DecimalType => next
    case _: YearMonthIntervalType | _: DayTimeIntervalType | _: TimeType => next
    case _ => otherwise
  }

  // Gộp theo sắp xếp đổi thứ tự gộp nên chỉ nhận khi không GROUP BY
  private def globalOnly(function: AggregateFunction): Boolean = function match {
    case mode: Mode => mode.reverseOpt.isEmpty
    case _: HistogramNumeric => true
    case _ => false
  }

  /** Kiểu mà engine tính lại được hashCode của khoá trong OpenHashMap. */
  private def hashesLikeSpark(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => true
    case FloatType | DoubleType | DateType | TimestampType | TimestampNTZType => true
    case _: StringType | _: YearMonthIntervalType | _: DayTimeIntervalType | _: TimeType => true
    case _ => false
  }

  private def isFlat(dataType: DataType): Boolean = dataType match {
    case _: ArrayType | _: MapType | _: StructType => false
    case _ => true
  }

  /** Kiểu mà engine ghi được vào UnsafeArrayData, chưa gồm MAP. */
  private def encodable(dataType: DataType): Boolean = dataType match {
    case ArrayType(elementType, _) => encodable(elementType)
    case StructType(fields) => fields.forall(field => encodable(field.dataType))
    case _: MapType => false
    // UnsafeArrayData xếp các kiểu này khác STRUCT
    case _ => !CompositeTypes.isComposite(dataType)
  }
}
