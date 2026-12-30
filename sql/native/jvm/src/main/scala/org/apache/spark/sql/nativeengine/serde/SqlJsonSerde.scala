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
import java.util.Locale

import scala.util.Try

import org.apache.spark.sql.catalyst.expressions.{Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.{JsonConstructorNullBehavior, JsonObjectExpr}
import org.apache.spark.sql.catalyst.expressions.{JsonExists, JsonExistsBehavior}
import org.apache.spark.sql.catalyst.expressions.{JsonQuery, JsonQueryBehavior}
import org.apache.spark.sql.catalyst.expressions.{JsonQueryQuotes, JsonQueryWrapper}
import org.apache.spark.sql.catalyst.expressions.{JsonToStructs, JsonValue, JsonValueBehavior}
import org.apache.spark.sql.catalyst.expressions.json.{JsonPathParser, PathInstruction}
import org.apache.spark.sql.catalyst.expressions.json.StructsToJsonEvaluator
import org.apache.spark.sql.catalyst.expressions.objects.Invoke
import org.apache.spark.sql.catalyst.types.DataTypeUtils.sameType
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** Các hàm SQL/JSON, cùng những tuỳ chọn của from_json và to_json mà engine làm được. */
private[sql] object SqlJsonSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  private val ExistsDefault = "EXISTS_DEFAULT"

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: JsonValue => select(e, jsonValue(e))
    case e: JsonQuery => select(e, jsonQuery(e))
    case e: JsonExists => select(e, jsonExists(e))
    case e: JsonObjectExpr => select(e, jsonObject(e))
    // Không có tuỳ chọn thì JsonSerde nhận
    case e: JsonToStructs if e.options.nonEmpty => fromJson(e)
    case e: Invoke if e.functionName == "evaluate" =>
      e.targetObject match {
        case Literal(evaluator: StructsToJsonEvaluator, _) if evaluator.options.nonEmpty =>
          toJson(e, evaluator)
        case _ => None
      }
    case _ => None
  }

  private def select(expr: Expression, function: Option[NativeFunction]): FunctionSerde.Selected =
    Some(function.toRight(Fallback(FallbackReason.EXPRESSION, expr.prettyName)))

  private def native(function: Function, pattern: String, index: Int): NativeFunction =
    NativeFunction(function, proto.EvalMode.LEGACY, escape = "", unit = "", seed = 0L,
      pattern = pattern, index = index)

  private def jsonValue(e: JsonValue): Option[NativeFunction] = {
    def behavior(value: JsonValueBehavior): Int = value match {
      case JsonValueBehavior.Null => 0
      case JsonValueBehavior.Error => 1
      case JsonValueBehavior.Default => 2
    }
    // DEFAULT phải là hằng cùng kiểu để không phải ép kiểu
    val defaults = (e.emptyDefault ++ e.errorDefault).forall {
      case Literal(value, dataType) => value != null && sameType(dataType, e.returning)
      case _ => false
    }
    if (defaults && isReturnable(e.returning)) {
      val index = behavior(e.onEmpty) | (behavior(e.onError) << 2)
      path(e.path).map(native(JSON_VALUE, _, index))
    } else {
      None
    }
  }

  private def isString(dataType: DataType): Boolean = dataType match {
    case _: CharType | _: VarcharType => false
    case _: StringType => true
    case _ => false
  }

  // TIMESTAMP còn phụ thuộc múi giờ nên để Spark chạy
  private def isReturnable(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => true
    case FloatType | DoubleType | DateType => true
    case d: DecimalType => d.scale >= 0
    case other => isString(other)
  }

  private def jsonQuery(e: JsonQuery): Option[NativeFunction] = {
    def behavior(value: JsonQueryBehavior): Int = value match {
      case JsonQueryBehavior.Null => 0
      case JsonQueryBehavior.Error => 1
      case JsonQueryBehavior.EmptyArray => 2
      case JsonQueryBehavior.EmptyObject => 3
    }
    val wrapper = e.wrapper match {
      case JsonQueryWrapper.Without => 0
      case JsonQueryWrapper.Conditional => 1
      case JsonQueryWrapper.Unconditional => 2
    }
    val omit = if (e.quotes == JsonQueryQuotes.Omit) 1 else 0
    val index = behavior(e.onEmpty) | (behavior(e.onError) << 2) | (wrapper << 4) | (omit << 6)
    if (isString(e.returning)) path(e.path).map(native(JSON_QUERY, _, index)) else None
  }

  private def jsonExists(e: JsonExists): Option[NativeFunction] = {
    val onError = e.onError match {
      case JsonExistsBehavior.False => 0
      case JsonExistsBehavior.True => 1
      case JsonExistsBehavior.Unknown => 2
      case JsonExistsBehavior.Error => 3
    }
    path(e.path).map(native(JSON_EXISTS, _, onError))
  }

  /** Đường dẫn gửi cho Rust, None khi sai cú pháp hoặc tên không đổi được sang UTF-8. */
  private def path(text: String): Option[String] =
    JsonPathParser.parse(text).flatMap(steps => encode(steps, new StringBuilder))

  // Các lớp của PathInstruction đa số là private nên phải phân biệt theo tên
  private def tag(step: PathInstruction): String = step.asInstanceOf[Product].productPrefix

  @scala.annotation.tailrec
  private def encode(steps: List[PathInstruction], out: StringBuilder): Option[String] =
    steps match {
      case Nil => Some(out.toString)
      case key :: PathInstruction.Named(name) :: rest if tag(key) == "Key" =>
        if (StandardCharsets.UTF_8.newEncoder().canEncode(name)) {
          out.append('N').append(name.getBytes(StandardCharsets.UTF_8).length)
          encode(rest, out.append(':').append(name))
        } else {
          None
        }
      case subscript :: operand :: rest if tag(subscript) == "Subscript" =>
        operand.asInstanceOf[Product] match {
          case index if index.productPrefix == "Index" =>
            encode(rest, out.append('I').append(index.productElement(0)).append(';'))
          case all if all.productPrefix == "Wildcard" => encode(rest, out.append('W'))
          case _ => None
        }
      case member :: rest if tag(member) == "Wildcard" => encode(rest, out.append('M'))
      case _ => None
    }

  private def jsonObject(e: JsonObjectExpr): Option[NativeFunction] = {
    // Khoá null phải báo lỗi giữa chừng, FORMAT JSON của người dùng phải được kiểm tra
    val supported = isString(e.returning) && !e.needsValidation.contains(true) &&
      e.members.zip(e.rawJson).forall { case ((key, value), raw) =>
        !key.nullable && key.dataType.isInstanceOf[StringType] &&
          (if (raw) value.dataType.isInstanceOf[StringType] else isWritable(value.dataType))
      }
    if (supported) {
      val raw = e.rawJson.map(flag => if (flag) '1' else '0').mkString
      val keepNulls = if (e.nullBehavior == JsonConstructorNullBehavior.Null) 1 else 0
      Some(native(JSON_OBJECT, raw, index = 0).copy(count = keepNulls))
    } else {
      None
    }
  }

  private def isWritable(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => true
    // Từ Java 19, Double.toString và Float.toString viết số ngắn nhất như engine
    case FloatType | DoubleType => Runtime.version().feature() >= 19
    case d: DecimalType => d.scale >= 0
    case DateType => SQLConf.get.legacyTimeParserPolicy != LegacyBehaviorPolicy.LEGACY
    case _: StringType => true
    case _ => false
  }

  /** Tuỳ chọn không phân biệt hoa thường, None khi có hai khoá chỉ khác hoa thường. */
  private def lowerKeys(options: Map[String, String]): Option[Map[String, String]] = {
    val lowered = options.map { case (key, value) => key.toLowerCase(Locale.ROOT) -> value }
    Some(lowered).filter(_.size == options.size)
  }

  private def isBoolean(text: String): Boolean =
    text != null && (text.equalsIgnoreCase("true") || text.equalsIgnoreCase("false"))

  // Chỉ nhận tuỳ chọn không làm đổi kết quả với những schema engine đọc được
  private def fromJson(e: JsonToStructs): FunctionSerde.Selected = {
    val fields = e.dataType match {
      case StructType(all) => all.map(_.name).toSet
      case _ => Set.empty[String]
    }
    val harmless = lowerKeys(e.options).exists(_.forall {
      case ("mode", value) => value != null && value.equalsIgnoreCase("PERMISSIVE")
      case ("ignorenullfields", value) => isBoolean(value)
      case ("columnnameofcorruptrecord", value) => value != null && !fields.contains(value)
      case _ => false
    })
    if (harmless) JsonSerde.toFunction(e.copy(options = Map.empty[String, String])) else None
  }

  private def toJson(e: Invoke, evaluator: StructsToJsonEvaluator): FunctionSerde.Selected =
    lowerKeys(evaluator.options).flatMap { options =>
      val known = options.forall {
        case ("ignorenullfields", value) => isBoolean(value)
        case ("timezone", value) => value != null && Try(DateTimeUtils.getZoneId(value)).isSuccess
        case _ => false
      }
      val ignoreNull = options.get("ignorenullfields").map(_.equalsIgnoreCase("true"))
      // Giá trị mặc định của cột làm trường null vẫn được ghi
      val defaults = ignoreNull.contains(true) && hasExistsDefault(evaluator.inputSchema)
      if (known && !defaults) {
        val plain = evaluator.copy(
          options = Map.empty[String, String],
          timeZoneId = options.get("timezone").orElse(evaluator.timeZoneId))
        val target = Literal(plain, ObjectType(classOf[StructsToJsonEvaluator]))
        JsonSerde.toFunction(e.copy(targetObject = target)).map(_.map { function =>
          // Bit 0 của index là bỏ trường null
          ignoreNull.fold(function) { ignore =>
            function.copy(index = (function.index & ~1) | (if (ignore) 1 else 0))
          }
        })
      } else {
        None
      }
    }

  private def hasExistsDefault(dataType: DataType): Boolean = dataType.existsRecursively {
    case StructType(fields) => fields.exists(_.metadata.contains(ExistsDefault))
    case _ => false
  }
}
