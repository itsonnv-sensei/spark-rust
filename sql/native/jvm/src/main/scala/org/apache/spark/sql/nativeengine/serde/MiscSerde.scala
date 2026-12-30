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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.NormalizeNaNAndZero
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Biểu thức phụ trợ do bộ tối ưu chèn, split_part và width_bucket. */
private[sql] object MiscSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: NormalizeNaNAndZero =>
      val supported = e.child.dataType == FloatType || e.child.dataType == DoubleType
      accept(NORMALIZE_NAN_AND_ZERO, expr, supported)
    case e: UnscaledValue =>
      val supported = e.child.dataType match {
        case d: DecimalType => d.precision <= Decimal.MAX_LONG_DIGITS
        case _ => false
      }
      accept(UNSCALED_VALUE, expr, supported)
    case e: MakeDecimal =>
      val mode = if (e.nullOnOverflow) proto.EvalMode.LEGACY else proto.EvalMode.ANSI
      accept(MAKE_DECIMAL, expr, e.child.dataType == LongType && e.scale >= 0, mode)
    case e: AtLeastNNonNulls => accept(AT_LEAST_N_NON_NULLS, expr, count = e.n)
    // Dạng Spark sinh ra từ split_part
    case ElementAt(split: StringSplitSQL, part, Some(default), false) =>
      splitPart(expr, split, part, default)
    case e: WidthBucket =>
      val types = Seq(e.value, e.minValue, e.maxValue).map(_.dataType)
      val sameGroup = types.forall(_ == DoubleType) ||
        types.forall(_.isInstanceOf[YearMonthIntervalType]) ||
        types.forall(_.isInstanceOf[DayTimeIntervalType]) ||
        types.forall(_.isInstanceOf[TimeType])
      val supported = sameGroup && e.numBucket.dataType == LongType
      accept(WIDTH_BUCKET, expr, supported)
    case _ => None
  }

  /** Số thứ tự phải là hằng khác 0 và giá trị ngoài phạm vi là chuỗi rỗng. */
  private def splitPart(
      expr: Expression,
      split: StringSplitSQL,
      part: Expression,
      default: Literal): FunctionSerde.Selected = {
    val constantPart = part match {
      case Literal(value: Int, IntegerType) => value != 0
      case _ => false
    }
    val emptyDefault = default.value match {
      case value: UTF8String => value.numBytes() == 0
      case _ => false
    }
    val strings = Seq(split.str, split.delimiter).forall(_.dataType.isInstanceOf[StringType])
    accept(SPLIT_PART, expr, constantPart && emptyDefault && strings,
      args = Some(Seq(split.str, split.delimiter, part)))
  }

  private def accept(
      function: Function,
      expr: Expression,
      supported: Boolean = true,
      mode: proto.EvalMode = proto.EvalMode.LEGACY,
      count: Int = 0,
      args: Option[Seq[Expression]] = None): FunctionSerde.Selected =
    Some(Either.cond(
      supported,
      NativeFunction(function, mode, escape = "", unit = "", seed = 0L,
        count = count, args = args),
      Fallback(FallbackReason.EXPRESSION, expr.prettyName)))
}
