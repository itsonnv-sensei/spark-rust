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

import com.ibm.icu.lang.UCharacter

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateFunction, CollectList}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Count, First, Last}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.util.{CharVarcharCodegenUtils, CollationFactory, UnsafeRowUtils}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/**
 * Chuỗi có collation khác nhị phân. Engine giữ chúng như STRING thường nên chỉ biểu thức kê ở
 * `permits` được chạy, còn khoá so theo byte thì bị từ chối.
 */
private[sql] object CollationSerde {

  import proto.ScalarFunction.Function._

  /** Có chuỗi mà so theo byte sẽ sai, ở bất kỳ tầng lồng nào. */
  def unstable(dataType: DataType): Boolean = !UnsafeRowUtils.isBinaryStable(dataType)

  /** Tên collation gửi cho Rust, None khi là UTF8_BINARY hoặc ICU. */
  private[serde] def unit(dataType: DataType): Option[String] = dataType match {
    case s: StringType if !s.supportsBinaryEquality =>
      val collation = CollationFactory.fetchCollation(s.collationId)
      val suffix = if (collation.supportsSpaceTrimming) "_RTRIM" else ""
      if (collation.isUtf8BinaryType) {
        Some("BINARY" + suffix)
      } else if (collation.isUtf8LcaseType && UCharacter.getUnicodeVersion.getMajor == 17) {
        // Engine đổi chữ thường theo bảng Unicode 17 như ICU
        Some("LCASE" + suffix)
      } else {
        None
      }
    case _ => None
  }

  private def unitOf(expr: Expression): Option[String] =
    expr.children.headOption.flatMap(child => unit(child.dataType))

  /** So sánh và IN chuỗi có collation được đổi thành so khoá collation theo byte. */
  object Keyed {
    def unapply(expr: Expression): Option[Expression] = expr match {
      case c: BinaryComparison if sameCollation(c.left.dataType, c.right.dataType) =>
        Some(c.withNewChildren(Seq(CollationKey(c.left), CollationKey(c.right))))
      case In(value, list)
          if unit(value.dataType).isDefined && list.nonEmpty &&
            list.forall(_.isInstanceOf[Literal]) =>
        val keys = list.map { case Literal(item, _) => key(item, value.dataType) }
        Some(In(CollationKey(value), keys))
      case InSet(child, set) if unit(child.dataType).isDefined && set.nonEmpty =>
        // Tập không có thứ tự, sắp lại để cùng một biểu thức luôn cho cùng kế hoạch
        val items = set.toSeq.sortBy(item => Option(item).map(_.toString))
        Some(In(CollationKey(child), items.map(key(_, child.dataType))))
      case _ => None
    }
  }

  private def sameCollation(left: DataType, right: DataType): Boolean = (left, right) match {
    case (l: StringType, r: StringType) =>
      l.collationId == r.collationId && unit(l).isDefined
    case _ => false
  }

  private def key(value: Any, dataType: DataType): Literal = {
    val id = dataType.asInstanceOf[StringType].collationId
    val bytes = Option(value)
      .map(v => CollationFactory.getCollationKeyBytes(v.asInstanceOf[UTF8String], id))
    Literal(bytes.orNull, BinaryType)
  }

  /** Hàm riêng cho collation, phải đứng đầu chuỗi `FunctionSerde.toFunction`. */
  def toFunction(expr: Expression): FunctionSerde.Selected =
    unitOf(expr).flatMap { name =>
      val function = expr match {
        case _: CollationKey => Some(COLLATION_KEY)
        case _: Contains => Some(COLLATION_CONTAINS)
        case _: StartsWith => Some(COLLATION_STARTS_WITH)
        case _: EndsWith => Some(COLLATION_ENDS_WITH)
        case _: StringInstr => Some(COLLATION_INSTR)
        // Collation nhị phân có RTRIM thay chuỗi như UTF8_BINARY
        case _: StringReplace if name.startsWith("LCASE") => Some(COLLATION_REPLACE)
        case _: SubstringIndex => Some(COLLATION_SUBSTRING_INDEX)
        case _ => None
      }
      function.map(f => Right(NativeFunction(f, proto.EvalMode.LEGACY, "", name, 0L)))
    }

  /** Biểu thức không dính tới các collation này, hoặc chạy trên byte vẫn đúng. */
  def permits(expr: Expression): Boolean = {
    val involved = unstable(expr.dataType) || expr.children.exists(c => unstable(c.dataType))
    !involved || CollationMoreSerde.permits(expr) || (expr match {
      case _: Attribute | _: NamedLambdaVariable | _: Literal => true
      case ScalarSubqueryValue(_, _) => true
      case _: IsNull | _: IsNotNull | _: Coalesce | _: If | _: CaseWhen => true
      // Engine gộp hai hàm làm một và tách chuỗi theo byte
      case _: GetArrayItem | _: ElementAt | _: Size if mergesText(expr) => false
      // Đệm và kiểm tra độ dài CHAR, VARCHAR chỉ đếm ký tự, không phụ thuộc collation
      case e: StaticInvoke if e.staticObject == classOf[CharVarcharCodegenUtils] => true
      case _: CreateArray | _: CreateNamedStruct | _: GetStructField => true
      case _: GetArrayItem | _: GetArrayStructFields => true
      case _: Size | _: MapKeys | _: MapValues => true
      case _: ArrayTransform | _: ArrayFilter | _: ArrayExists | _: ArrayForAll => true
      // Tạo và tra MAP phải so khoá
      case _: CreateMap => stableKeys(expr.dataType)
      case _: GetMapValue | _: ElementAt => stableKeys(expr.children.head.dataType)
      // Đổi hoa thường không phụ thuộc collation LCASE và RTRIM
      case _: Upper | _: Lower => unitOf(expr).isDefined && bytewise(expr)
      case _: StringReplace if unitOf(expr).contains("BINARY_RTRIM") => bytewise(expr)
      case other => toFunction(other).exists(_.isRight)
    })
  }

  private def mergesText(expr: Expression): Boolean = expr.children.head match {
    case _: StringSplit | _: StringSplitSQL | _: RegExpExtractAll => true
    case _ => false
  }

  private def bytewise(expr: Expression): Boolean =
    FunctionSerde.toFunction(expr).exists(_.isRight)

  private def stableKeys(dataType: DataType): Boolean = dataType match {
    case MapType(keyType, _, _) => !unstable(keyType)
    case _ => true
  }

  /** Hàm gộp phải so chuỗi, chỉ đếm, lấy đầu cuối và gom danh sách là không so. */
  def comparesStrings(function: AggregateFunction): Boolean = function match {
    case list: CollectList => list.orderExpressions.exists(o => unstable(o.child.dataType))
    case _: Count | _: First | _: Last => false
    case _ =>
      function.children.exists(c => unstable(c.dataType)) ||
        function.aggBufferAttributes.exists(a => unstable(a.dataType))
  }

  /** Spark đọc bảng có cột thuộc các collation này. */
  def unsupportedColumns(attributes: Seq[Attribute]): Option[Fallback] =
    attributes.collectFirst {
      case a if unstable(a.dataType) => Fallback(FallbackReason.COLLATION, a.name)
    }

  /** Bỏ collation khỏi kiểu, chỉ dùng khi không cần đúng ngữ nghĩa của Spark. */
  def physical(dataType: DataType): DataType = dataType match {
    case s: StringType if !s.isUTF8BinaryCollation => StringType
    case ArrayType(element, nullable) => ArrayType(physical(element), nullable)
    case MapType(keyType, valueType, nullable) =>
      MapType(physical(keyType), physical(valueType), nullable)
    case StructType(fields) =>
      StructType(fields.map(f => f.copy(dataType = physical(f.dataType))))
    case other => other
  }
}
