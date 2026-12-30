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
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** regexp_instr, regexp_extract_all và format_string. */
private[sql] object TextMoreSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  // Một chỉ định hoặc dấu phần trăm: cờ, độ rộng, phép đổi
  private val Specifier = "%(?:%|([-0,+]*)([1-9][0-9]{0,3})?([sdxXob]))".r

  private val MaxWidth = 1000

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: RegExpInStr =>
      select(expr, RegexSerde.searchPattern(e.regexp).map(native(REGEXP_INSTR, _)))
    case e: RegExpExtractAll =>
      val pattern = e.idx match {
        case Literal(group: Int, IntegerType) => RegexSerde.groupPattern(e.regexp, group)
        case _ => None
      }
      select(expr, pattern.map(native(REGEXP_EXTRACT_ALL, _)))
    case e: FormatString =>
      select(expr, Some(native(FORMAT_STRING, "")).filter(_ => isSupportedFormat(e.children)))
    case _ => None
  }

  /** Mẫu phải là hằng khác null, mỗi chỉ định có đối số đúng kiểu. */
  private def isSupportedFormat(children: Seq[Expression]): Boolean = children match {
    case Seq(Literal(value: UTF8String, _: StringType), args @ _*) if value.isValid =>
      val pattern = value.toString
      val specifiers = Specifier.findAllMatchIn(pattern).filter(_.group(3) != null).toSeq
      // Còn dấu phần trăm sau khi bỏ các chỉ định hợp lệ là có phần ngoài danh sách
      Specifier.replaceAllIn(pattern, "").indexOf('%') < 0 &&
        specifiers.length <= args.length &&
        specifiers.zip(args).forall { case (found, arg) =>
          isSupportedSpecifier(
            found.group(1), Option(found.group(2)), found.group(3).head, arg.dataType)
        }
    case _ => false
  }

  private def isSupportedSpecifier(
      flags: String,
      width: Option[String],
      conversion: Char,
      dataType: DataType): Boolean = {
    val left = flags.contains('-')
    val zero = flags.contains('0')
    val allowed = conversion match {
      case 'd' => "-0,+"
      case 'x' | 'X' | 'o' => "-0"
      case _ => "-"
    }
    val integral = dataType.isInstanceOf[IntegralType]
    val typed = conversion match {
      case 's' | 'b' =>
        integral || dataType == BooleanType || dataType.isInstanceOf[StringType]
      case _ => integral
    }
    // Các tổ hợp còn lại Java báo lỗi nên để Spark chạy
    typed && flags.distinct == flags && flags.forall(allowed.indexOf(_) >= 0) &&
      (!(left || zero) || width.isDefined) && !(left && zero) &&
      width.forall(_.toInt <= MaxWidth)
  }

  private def select(expr: Expression, chosen: Option[NativeFunction]): FunctionSerde.Selected =
    Some(chosen.toRight(Fallback(FallbackReason.EXPRESSION, expr.prettyName)))

  private def native(function: Function, pattern: String): NativeFunction =
    NativeFunction(function, proto.EvalMode.LEGACY, escape = "", unit = "", seed = 0L,
      pattern = pattern)
}
