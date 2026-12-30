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

import java.nio.charset.StandardCharsets

import scala.util.Try

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.expressions.json.StructsToJsonEvaluator
import org.apache.spark.sql.catalyst.expressions.objects.{Invoke, StaticInvoke}
import org.apache.spark.sql.catalyst.expressions.variant._
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** Hàm VARIANT trừ variant_get và CAST, canonicalize_variant vẫn do Spark chạy. */
private[sql] object VariantSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  // Rust dựng và duyệt kiểu lồng bằng đệ quy trên luồng task nên giới hạn số tầng
  private val MaxShapeDepth = 32

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: StaticInvoke => staticInvoke(e)
    case e: Invoke if e.functionName == "evaluate" =>
      e.targetObject match {
        case Literal(evaluator: StructsToJsonEvaluator, _)
            if evaluator.inputSchema == VariantType =>
          Some(toJson(e, evaluator))
        case _ => None
      }
    case e: VariantInsert =>
      Some(edit(VARIANT_INSERT, e, e.path, e.value, e.failOnError,
        e.legacyPathBackslashAsLiteral, allowRoot = false))
    case e: VariantSet =>
      Some(edit(VARIANT_SET, e, e.path, e.value, e.failOnError,
        e.legacyPathBackslashAsLiteral, allowRoot = false))
    case e: VariantArrayAppend =>
      Some(edit(VARIANT_ARRAY_APPEND, e, e.path, e.value, e.failOnError,
        e.legacyPathBackslashAsLiteral, allowRoot = true))
    case e: VariantDelete =>
      Some(paths(VARIANT_DELETE, e, e.legacyPathBackslashAsLiteral, allowRoot = false))
    case e: VariantPick =>
      Some(paths(VARIANT_PICK, e, e.legacyPathBackslashAsLiteral, allowRoot = true))
    case e: ToVariantObject => Some(shaped(TO_VARIANT_OBJECT, e, e.child.dataType))
    case e: VariantFromArrays =>
      e.right.dataType match {
        case ArrayType(element, _) => Some(shaped(VARIANT_FROM_ARRAYS, e, element))
        case _ => None
      }
    case e: VariantFromEntries =>
      e.child.dataType match {
        case ArrayType(StructType(Array(_, value)), _) =>
          Some(shaped(VARIANT_FROM_ENTRIES, e, value.dataType))
        case _ => None
      }
    case _ => None
  }

  private def staticInvoke(e: StaticInvoke): FunctionSerde.Selected = {
    val owner: Class[_] = e.staticObject
    val utils: Class[_] = VariantExpressionEvalUtils.getClass
    val schema: Class[_] = SchemaOfVariant.getClass
    if (owner == utils) {
      e.functionName match {
        case "parseJson" => parseJson(e)
        case "isVariantNull" => Some(Right(native(VARIANT_IS_NULL)))
        case "isValidVariant" => Some(Right(native(VARIANT_IS_VALID)))
        case "stripNulls" => Some(Right(native(VARIANT_STRIP_NULLS)))
        case _ => None
      }
    } else if (owner == schema && e.functionName == "schemaOfVariant") {
      Some(Right(native(VARIANT_SCHEMA_OF)))
    } else {
      None
    }
  }

  // Cờ kiểm tra Unicode không cần gửi vì Rust nhờ JVM mọi chuỗi có surrogate lẻ
  private def parseJson(e: StaticInvoke): FunctionSerde.Selected = e.arguments match {
    case Seq(_, Literal(duplicates: Boolean, _), Literal(fail: Boolean, _), _) =>
      Some(Right(native(VARIANT_PARSE_JSON, errorMode(fail), index = flag(duplicates))))
    case _ => Some(fallback(e))
  }

  private def toJson(
      e: Invoke,
      evaluator: StructsToJsonEvaluator): Either[Fallback, NativeFunction] = {
    // Từ Java 19, Double.toString viết số ngắn nhất như engine
    val supported = evaluator.options.isEmpty && e.arguments.length == 1 &&
      Runtime.version().feature() >= 19
    val rules = evaluator.timeZoneId.flatMap(id => Try(TimeZoneSerde.rules(id)).toOption)
    rules.filter(_ => supported)
      .map { zone =>
        native(VARIANT_TO_JSON).copy(args = Some(e.arguments), zones = Seq(zone))
      }
      .toRight(Fallback(FallbackReason.EXPRESSION, "to_json"))
  }

  private def edit(
      function: Function,
      expr: Expression,
      path: Expression,
      value: Expression,
      failOnError: Boolean,
      legacy: Boolean,
      allowRoot: Boolean): Either[Fallback, NativeFunction] =
    shape(value.dataType)
      .filter(_ => isValidPath(path, expr.prettyName, legacy, allowRoot))
      .map { pattern =>
        native(function, errorMode(failOnError), pattern = pattern, index = flag(legacy))
      }
      .toRight(Fallback(FallbackReason.EXPRESSION, expr.prettyName))

  private def paths(
      function: Function,
      expr: Expression,
      legacy: Boolean,
      allowRoot: Boolean): Either[Fallback, NativeFunction] = {
    val supported = expr.children.length >= 2 &&
      expr.children.tail.forall(isValidPath(_, expr.prettyName, legacy, allowRoot))
    Either.cond(
      supported,
      native(function, index = flag(legacy)),
      Fallback(FallbackReason.EXPRESSION, expr.prettyName))
  }

  /** Đường dẫn hằng sai cú pháp thì Spark báo lỗi cả khi không có dòng nào, nên để Spark. */
  private def isValidPath(
      path: Expression,
      name: String,
      legacy: Boolean,
      allowRoot: Boolean): Boolean =
    !path.foldable || Try(
      VariantManipulationExpressionUtils.foldablePath(path, name, legacy, allowRoot)).isSuccess

  private def shaped(
      function: Function,
      expr: Expression,
      dataType: DataType): Either[Fallback, NativeFunction] =
    shape(dataType)
      .map(pattern => native(function, pattern = pattern))
      .toRight(Fallback(FallbackReason.EXPRESSION, expr.prettyName))

  /** Mã kiểu gửi cho Rust, None khi có kiểu chưa hỗ trợ. */
  private def shape(dataType: DataType, depth: Int = 0): Option[String] =
    if (depth > MaxShapeDepth) {
      None
    } else {
      dataType match {
        case _: CharType | _: VarcharType => None
        case _: StringType => Some("s")
        case BinaryType => Some("x")
        case _: VariantType => Some("v")
        case BooleanType | ByteType | ShortType | IntegerType | LongType => Some("p")
        case FloatType | DoubleType | DateType | TimestampType | TimestampNTZType => Some("p")
        case d: DecimalType if d.scale >= 0 => Some("p")
        case ArrayType(element, _) => shape(element, depth + 1).map("L" + _)
        case MapType(_: StringType, value, _) => shape(value, depth + 1).map("M" + _)
        case StructType(fields) =>
          val encoder = StandardCharsets.UTF_8.newEncoder()
          val parts = fields.toSeq.map { field =>
            shape(field.dataType, depth + 1)
              .filter(_ => encoder.canEncode(field.name))
              .map { child =>
                s"${field.name.getBytes(StandardCharsets.UTF_8).length}:${field.name}$child"
              }
          }
          if (parts.forall(_.isDefined)) {
            Some(s"S${parts.length};${parts.flatten.mkString}")
          } else {
            None
          }
        case _ => None
      }
    }

  // Mọi hàm ở đây nhận hoặc trả VARIANT nên đều đặt nested
  private def native(
      function: Function,
      mode: proto.EvalMode = proto.EvalMode.LEGACY,
      pattern: String = "",
      index: Int = 0): NativeFunction =
    NativeFunction(function, mode, escape = "", unit = "", seed = 0L,
      pattern = pattern, index = index, nested = true)

  private def fallback(expr: Expression): Either[Fallback, NativeFunction] =
    scala.util.Left(Fallback(FallbackReason.EXPRESSION, expr.prettyName))

  private def errorMode(failOnError: Boolean): proto.EvalMode =
    if (failOnError) proto.EvalMode.ANSI else proto.EvalMode.TRY

  private def flag(value: Boolean): Int = if (value) 1 else 0
}
