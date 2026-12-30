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

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction}
import org.apache.spark.sql.catalyst.expressions.aggregate.{CollectSet, Max, MaxBy, Min, MinBy}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Hàm và hàm gộp trên chuỗi có collation LCASE, RTRIM. Collation ICU để Spark chạy. */
private[sql] object CollationMoreSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  /** `split_part` được Spark viết thành `element_at` trên `StringSplitSQL`, gom lại làm một. */
  object CollatedSplit {
    def unapply(expr: Expression): Option[CollatedSplitPart] = expr match {
      case ElementAt(split: StringSplitSQL, part @ Literal(index: Int, IntegerType),
          Some(Literal(empty: UTF8String, _)), false)
          if index != 0 && empty.numBytes() == 0 &&
            CollationSerde.unit(split.str.dataType).isDefined &&
            split.str.dataType == split.delimiter.dataType =>
        Some(CollatedSplitPart(split.str, split.delimiter, part))
      case _ => None
    }
  }

  /** Hàm có kernel riêng cho collation, phải đứng đầu chuỗi `FunctionSerde.toFunction`. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case _: CollatedSplitPart => onText(expr, COLLATION_SPLIT_PART)
    case _: Greatest => extreme(expr, COLLATION_GREATEST)
    case _: Least => extreme(expr, COLLATION_LEAST)
    case _: FindInSet => onText(expr, COLLATION_FIND_IN_SET)
    // count cho Rust biết đầu bị cắt: 0 là hai đầu, 1 là đầu, 2 là cuối
    case _: StringTrim if expr.children.length == 2 => onText(expr, COLLATION_TRIM)
    case _: StringTrimLeft if expr.children.length == 2 => onText(expr, COLLATION_TRIM, 1)
    case _: StringTrimRight if expr.children.length == 2 => onText(expr, COLLATION_TRIM, 2)
    case _: StringLocate => locate(expr)
    case _: StringTranslate => onText(expr, COLLATION_TRANSLATE)
    case _: ArrayContains => onArray(expr, COLLATION_ARRAY_CONTAINS)
    case _: ArrayPosition => onArray(expr, COLLATION_ARRAY_POSITION)
    case _: ArrayMin => onArray(expr, COLLATION_ARRAY_MIN)
    case _: ArrayMax => onArray(expr, COLLATION_ARRAY_MAX)
    case _: ArrayRemove => onArray(expr, COLLATION_ARRAY_REMOVE)
    case _: ArrayDistinct | _: ArrayUnion => onArray(expr, COLLATION_ARRAY_UNIQUE)
    case _: ArrayIntersect => onArray(expr, COLLATION_ARRAY_INTERSECT)
    case _: ArrayExcept => onArray(expr, COLLATION_ARRAY_EXCEPT)
    case _: ArraysOverlap => onArray(expr, COLLATION_ARRAYS_OVERLAP)
    // Chiều sắp là hằng nên đi qua count, chỉ gửi mảng
    case SortArray(base, Literal(ascending: Boolean, BooleanType)) =>
      elementUnit(base.dataType).map { name =>
        val count = if (ascending) 1 else 0
        val function = selected(COLLATION_SORT_ARRAY, name, count)
        Right(function.copy(nested = true, args = Some(Seq(base))))
      }
    case _ => None
  }

  /** Chạy được trên chuỗi có collation: có kernel riêng, hoặc kết quả không phụ thuộc collation. */
  def permits(expr: Expression): Boolean =
    (expr.children :+ expr).forall(e => known(e.dataType)) &&
      (toFunction(expr).exists(_.isRight) || passes(expr))

  private def passes(expr: Expression): Boolean = expr match {
    // Chỉ ghép, cắt theo ký tự hay đếm nên không so chuỗi
    case _: Concat | _: ConcatWs | _: Substring | _: Length | _: OctetLength | _: BitLength |
        _: Reverse | _: StringRepeat | _: StringLPad | _: StringRPad => bytewise(expr)
    // Không có tập ký tự thì chỉ cắt dấu cách, giống mọi collation
    case _: StringTrim | _: StringTrimLeft | _: StringTrimRight =>
      expr.children.length == 1 && bytewise(expr)
    // BINARY_RTRIM viết hoa chữ đầu như UTF8_BINARY
    case _: InitCap => named(expr).contains("BINARY_RTRIM") && bytewise(expr)
    // hash và xxhash64 băm byte gốc, trừ khi bật cấu hình cũ băm theo collation
    case _: Murmur3Hash | _: XxHash64 =>
      !SQLConf.get.getConf(SQLConf.COLLATION_AWARE_HASHING_ENABLED) && bytewise(expr)
    // Đổi giữa chuỗi và số, ngày, giờ, BOOLEAN chỉ khác kiểu khai báo
    case cast: Cast => castable(cast.child.dataType, cast.dataType)
    case _ => false
  }

  private def bytewise(expr: Expression): Boolean =
    FunctionSerde.toFunction(expr).exists(_.isRight)

  private def castable(from: DataType, to: DataType): Boolean = (from, to) match {
    case (_: StringType, target) => plain(target)
    case (source, _: StringType) => plain(source)
    case _ => false
  }

  private def plain(dataType: DataType): Boolean = dataType match {
    case BooleanType | DateType | TimestampType | TimestampNTZType => true
    case _: NumericType => true
    case _ => false
  }

  /** Mọi chuỗi lồng bên trong là UTF8_BINARY hoặc collation mà Rust làm được. */
  private def known(dataType: DataType): Boolean = !dataType.existsRecursively {
    case s: StringType => !s.supportsBinaryEquality && CollationSerde.unit(s).isEmpty
    case _ => false
  }

  private def named(expr: Expression): Option[String] =
    expr.children.headOption.flatMap(child => CollationSerde.unit(child.dataType))

  private def elementUnit(dataType: DataType): Option[String] = dataType match {
    case ArrayType(element: StringType, _) => CollationSerde.unit(element)
    case _ => None
  }

  private def selected(function: Function, name: String, count: Int = 0): NativeFunction =
    NativeFunction(function, proto.EvalMode.LEGACY, "", name, 0L, count = count)

  private def onText(
      expr: Expression,
      function: Function,
      count: Int = 0): FunctionSerde.Selected =
    named(expr).map(name => Right(selected(function, name, count)))

  private def onArray(expr: Expression, function: Function): FunctionSerde.Selected =
    elementUnit(expr.children.head.dataType)
      .map(name => Right(selected(function, name).copy(nested = true)))

  private def extreme(expr: Expression, function: Function): FunctionSerde.Selected =
    CollationSerde.unit(expr.dataType)
      .filter(_ => expr.children.forall(_.dataType == expr.dataType))
      .map(name => Right(selected(function, name)))

  // Rust có đường nhờ JVM nên start phải là hằng khác null để null được xử lý như Spark
  private def locate(expr: Expression): FunctionSerde.Selected =
    named(expr).map { name =>
      expr.children match {
        case Seq(_, _, Literal(_: Int, IntegerType)) => Right(selected(COLLATION_LOCATE, name))
        case _ => Left(Fallback(FallbackReason.EXPRESSION, expr.prettyName))
      }
    }

  /** Mã collation ghi vào `hll_precision` cho hàm gộp phải so chuỗi, 0 khi không dùng. */
  def aggregateCode(function: AggregateFunction): Int = {
    val compared = function match {
      case min: Min => Some(min.child)
      case max: Max => Some(max.child)
      case by: MinBy => Some(by.orderingExpr)
      case by: MaxBy => Some(by.orderingExpr)
      case set: CollectSet => Some(set.child)
      case _ => None
    }
    compared.flatMap(child => CollationSerde.unit(child.dataType)) match {
      case Some("LCASE") => 1
      case Some("LCASE_RTRIM") => 2
      case Some("BINARY_RTRIM") => 3
      case _ => 0
    }
  }

  /** Hàm gộp còn phải để Spark vì so chuỗi có collation theo cách Rust chưa làm. */
  def rejects(function: AggregateFunction): Boolean =
    CollationSerde.comparesStrings(function) && aggregateCode(function) == 0 &&
      !carriesOnly(function)

  // MIN_BY, MAX_BY theo khoá so được bằng byte thì giá trị chỉ được chép nguyên
  private def carriesOnly(function: AggregateFunction): Boolean = function match {
    case by: MinBy => !CollationSerde.unstable(by.orderingExpr.dataType)
    case by: MaxBy => !CollationSerde.unstable(by.orderingExpr.dataType)
    case _ => false
  }

  /** Hàm window so chuỗi có collation: gửi thêm khoá collation để Rust so theo khoá. */
  def window(
      aggregate: AggregateExpression,
      frame: WindowFrame): Option[(proto.WindowCall.Function, Seq[Expression])] = {
    import proto.WindowCall.Function.{MAX, MAX_BY, MIN, MIN_BY}

    // Khung trượt có thể đi cây phân đoạn, thứ tự gộp khác nên chỉ nhận khung từ đầu nhóm
    val growing = frame match {
      case SpecifiedWindowFrame(_, UnboundedPreceding, _) => true
      case _ => false
    }
    def keyed(compared: Expression): Option[Expression] =
      CollationSerde.unit(compared.dataType).map(_ => CollationKey(compared))

    if (!growing || aggregate.isDistinct || aggregate.filter.isDefined) {
      None
    } else {
      aggregate.aggregateFunction match {
        case min: Min => keyed(min.child).map(key => (MIN, Seq(min.child, key)))
        case max: Max => keyed(max.child).map(key => (MAX, Seq(max.child, key)))
        case by: MinBy => keyed(by.orderingExpr).map(key => (MIN_BY, Seq(by.valueExpr, key)))
        case by: MaxBy => keyed(by.orderingExpr).map(key => (MAX_BY, Seq(by.valueExpr, key)))
        case _ => None
      }
    }
  }
}

/** `split_part` trên chuỗi có collation, JVM tính lại được khi Rust không làm nổi một dòng. */
private[sql] case class CollatedSplitPart(
    str: Expression,
    delimiter: Expression,
    part: Expression)
  extends TernaryExpression with CodegenFallback {

  override def first: Expression = str
  override def second: Expression = delimiter
  override def third: Expression = part
  override def dataType: DataType = str.dataType
  override def nullIntolerant: Boolean = true
  override def prettyName: String = "split_part"

  override protected def nullSafeEval(text: Any, separator: Any, index: Any): Any = {
    val split = StringSplitSQL(Literal(text, str.dataType), Literal(separator, delimiter.dataType))
    val empty = Literal.create("", str.dataType)
    ElementAt(split, Literal(index, IntegerType), Some(empty), false).eval()
  }

  override protected def withNewChildrenInternal(
      newFirst: Expression,
      newSecond: Expression,
      newThird: Expression): CollatedSplitPart =
    copy(str = newFirst, delimiter = newSecond, part = newThird)
}
