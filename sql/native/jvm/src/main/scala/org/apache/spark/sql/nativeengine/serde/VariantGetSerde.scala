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

import java.nio.charset.StandardCharsets.UTF_8

import org.apache.spark.sql.catalyst.expressions.{Cast, EvalMode, Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.variant.{VariantGet, VariantPathParser}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** variant_get, try_variant_get và CAST từ VARIANT, sang VARIANT. */
private[sql] object VariantGetSerde {

  import proto.ScalarFunction.Function

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: VariantGet => Some(variantGet(e))
    case c: Cast if isVariant(c.child.dataType) && !isVariant(c.dataType) => Some(fromVariant(c))
    case c: Cast if isVariant(c.dataType) && !isVariant(c.child.dataType) => Some(toVariant(c))
    case _ => None
  }

  private def isVariant(dataType: DataType): Boolean = dataType.isInstanceOf[VariantType]

  // Đường dẫn phải là hằng đúng cú pháp, sai thì Spark báo lỗi cả khi đầu vào null
  private def variantGet(expr: VariantGet): Either[Fallback, NativeFunction] = {
    val legacy = expr.legacyPathBackslashAsLiteral
    val constant = expr.path match {
      case Literal(path: UTF8String, _) =>
        path.isValid && VariantPathParser.parse(path.toString, legacy).isDefined
      case _ => false
    }
    describe(expr.dataType).filter(_ => constant)
      .map(call(Function.VARIANT_GET, mode(expr.failOnError), _, if (legacy) 1 else 0))
      .toRight(Fallback(FallbackReason.EXPRESSION, expr.prettyName))
  }

  private def fromVariant(cast: Cast): Either[Fallback, NativeFunction] =
    describe(cast.dataType)
      .map(call(Function.VARIANT_CAST, mode(cast.evalMode != EvalMode.TRY), _))
      .toRight(rejected(cast))

  // Chỉ nhận kiểu vô hướng
  private def toVariant(cast: Cast): Either[Fallback, NativeFunction] =
    describe(cast.child.dataType)
      .filter(_.length == 1)
      .map(call(Function.CAST_TO_VARIANT, proto.EvalMode.LEGACY, _))
      .toRight(rejected(cast))

  private def rejected(cast: Cast): Fallback = Fallback(FallbackReason.CAST,
    s"${cast.child.dataType.catalogString} sang ${cast.dataType.catalogString}")

  /** Mô tả kiểu cho Rust, vì Arrow không phân biệt STRING, BINARY, VARIANT và tên trường. */
  private def describe(dataType: DataType): Option[String] = dataType match {
    case BooleanType => Some("b")
    case ByteType => Some("y")
    case ShortType => Some("h")
    case IntegerType => Some("i")
    case LongType => Some("l")
    case FloatType => Some("f")
    case DoubleType => Some("d")
    case DecimalType.Fixed(_, scale) if scale >= 0 => Some("m")
    case _: CharType | _: VarcharType => None
    case s: StringType => Option.when(s.isUTF8BinaryCollation)("s")
    case BinaryType => Some("x")
    case DateType => Some("a")
    case TimestampType => Some("t")
    case TimestampNTZType => Some("n")
    case _: VariantType => Some("v")
    case ArrayType(element, _) => describe(element).map("A" + _)
    case MapType(key: StringType, value, _) if describe(key).contains("s") =>
      describe(value).map("M" + _)
    case StructType(fields) if fields.nonEmpty =>
      val parts = fields.toSeq.map(describeField)
      Option.when(parts.forall(_.isDefined))(s"S${fields.length};${parts.flatten.mkString}")
    case _ => None
  }

  // Độ dài tên tính theo byte UTF-8
  private def describeField(field: StructField): Option[String] = {
    val bytes = field.name.getBytes(UTF_8)
    describe(field.dataType)
      .filter(_ => new String(bytes, UTF_8) == field.name)
      .map(kind => s"${bytes.length}:${field.name}$kind")
  }

  private def mode(failOnError: Boolean): proto.EvalMode =
    if (failOnError) proto.EvalMode.ANSI else proto.EvalMode.TRY

  // Đối số là đúng các con của biểu thức để JVM tính lại được cả batch
  private def call(
      function: Function,
      mode: proto.EvalMode,
      pattern: String,
      count: Int = 0): NativeFunction =
    NativeFunction(function, mode, escape = "", unit = "", seed = 0L, count = count,
      pattern = pattern, nested = true)
}
