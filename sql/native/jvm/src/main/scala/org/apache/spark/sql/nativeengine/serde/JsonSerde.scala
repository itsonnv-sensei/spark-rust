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

import org.apache.spark.sql.catalyst.expressions.{Expression, JsonToStructs, Literal}
import org.apache.spark.sql.catalyst.expressions.json.{JsonExpressionUtils, StructsToJsonEvaluator}
import org.apache.spark.sql.catalyst.expressions.objects.{Invoke, StaticInvoke}
import org.apache.spark.sql.catalyst.util.{CaseInsensitiveMap, DateTimeUtils}
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** json_array_length, json_object_keys, from_json và to_json. */
private[sql] object JsonSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  // Khoá metadata của giá trị mặc định cho cột đã có dữ liệu
  private val ExistsDefault = "EXISTS_DEFAULT"

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: StaticInvoke if isJsonUtils(e) =>
      e.functionName match {
        case "lengthOfJsonArray" => Some(Right(native(JSON_ARRAY_LENGTH)))
        case "jsonObjectKeys" => Some(Right(native(JSON_OBJECT_KEYS)))
        case _ => None
      }
    case e: JsonToStructs => Some(fromJson(e).toRight(fallback(e.prettyName)))
    case e: Invoke if e.functionName == "evaluate" =>
      e.targetObject match {
        case Literal(evaluator: StructsToJsonEvaluator, _) =>
          Some(toJson(e, evaluator).toRight(fallback("to_json")))
        case _ => None
      }
    case _ => None
  }

  private def isJsonUtils(e: StaticInvoke): Boolean = {
    val owner: Class[_] = e.staticObject
    owner == classOf[JsonExpressionUtils]
  }

  private def native(function: Function): NativeFunction =
    NativeFunction(function, proto.EvalMode.LEGACY, escape = "", unit = "", seed = 0L)

  private def fallback(name: String): Fallback = Fallback(FallbackReason.EXPRESSION, name)

  // Từ Java 19, Double.toString và Float.toString viết số ngắn nhất như engine
  private def shortestDigits: Boolean = Runtime.version().feature() >= 19

  private def fromJson(e: JsonToStructs): Option[NativeFunction] = {
    val supported = e.options.isEmpty &&
      !SQLConf.get.getConf(SQLConf.LEGACY_ALLOW_EMPTY_STRING_IN_JSON) &&
      isReadable(e.dataType)
    if (supported) {
      shape(e.dataType, legacyBinaryKeys = false)
        .map(pattern => native(FROM_JSON).copy(pattern = pattern))
    } else {
      None
    }
  }

  /** STRUCT phẳng không có trường STRING, hoặc ARRAY, MAP của giá trị vô hướng. */
  private def isReadable(dataType: DataType): Boolean = dataType match {
    case StructType(fields) =>
      val corrupt = SQLConf.get.getConf(SQLConf.COLUMN_NAME_OF_CORRUPT_RECORD)
      val names = fields.map(_.name)
      fields.nonEmpty && names.distinct.length == names.length && !names.contains(corrupt) &&
        fields.forall(f => isScalar(f.dataType) && !f.metadata.contains(ExistsDefault))
    case ArrayType(element, _) => isItem(element)
    case MapType(StringType, value, _) => isItem(value)
    case _ => false
  }

  private def isScalar(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | DoubleType => true
    case d: DecimalType => d.scale >= 0
    case _ => false
  }

  // Phần tử STRING có thể phải viết lại số thực
  private def isItem(dataType: DataType): Boolean = dataType match {
    case StringType => shortestDigits
    case other => isScalar(other)
  }

  // Option ghi mà engine hiểu, khoá không phân biệt hoa thường
  private val WriteOptions = Set(
    "timestampformat", "dateformat", "timestampntzformat", "timezone", "ignorenullfields", "pretty",
    "sortkeys", "writenonasciicharacterascodepoint", "linesep")

  /** Ba mẫu ngày giờ khi ghi, rỗng là mặc định. None khi có mẫu phải để Spark. */
  private[serde] def writeFormats(options: CaseInsensitiveMap[String]): Option[String] = {
    def pattern(name: String, valid: String => Boolean): Option[String] =
      options.get(name).fold(Option(""))(v => Some(v).filter(p =>
        p.nonEmpty && StandardCharsets.UTF_8.newEncoder().canEncode(p) && valid(p)))
    for {
      date <- pattern("dateFormat", CsvSerde.isDatePattern)
      timestamp <- pattern("timestampFormat", CsvSerde.isTimestampPattern(_, zoned = true))
      ntz <- pattern("timestampNTZFormat", CsvSerde.isTimestampPattern(_, zoned = false))
    } yield {
      val parts = Seq(date, timestamp, ntz)
      if (parts.forall(_.isEmpty)) {
        ""
      } else {
        parts.map(p => s"${p.getBytes(StandardCharsets.UTF_8).length}:$p").mkString
      }
    }
  }

  /** Các bit tuỳ chọn, múi giờ và ba mẫu định dạng; None khi có option phải để Spark. */
  private def writeOptions(
      evaluator: StructsToJsonEvaluator): Option[(Int, Option[String], String)] = {
    val options = CaseInsensitiveMap(evaluator.options)
    def flag(name: String, default: Boolean): Option[Boolean] =
      options.get(name).fold(Option(default))(v => Try(v.toBoolean).toOption)
    val zone = options.get("timeZone")
    val known =
      evaluator.options.keys.forall(k => WriteOptions.contains(k.toLowerCase(Locale.ROOT)))
    if (!known || !flag("pretty", default = false).contains(false) ||
        options.get("lineSep").exists(_.isEmpty) ||
        zone.exists(z => Try(DateTimeUtils.getZoneId(z)).isFailure)) {
      None
    } else {
      for {
        ignoreNull <- flag("ignoreNullFields", SQLConf.get.jsonGeneratorIgnoreNullFields)
        formats <- writeFormats(options)
        sortKeys <- flag("sortKeys", default = false)
        ascii <- flag("writeNonAsciiCharacterAsCodePoint", default = false)
      } yield {
        val flags =
          (if (ignoreNull) 1 else 0) | (if (sortKeys) 4 else 0) | (if (ascii) 8 else 0)
        (flags, zone.orElse(evaluator.timeZoneId), formats)
      }
    }
  }

  private def toJson(e: Invoke, evaluator: StructsToJsonEvaluator): Option[NativeFunction] = {
    val conf = SQLConf.get
    val schema = evaluator.inputSchema
    writeOptions(evaluator).flatMap { case (options, zone, formats) =>
      // Trường null có giá trị mặc định vẫn được ghi, engine chưa làm
      val writesDefaults =
        (options & 1) != 0 && conf.jsonWriteNullIfWithDefaultValue && hasExistsDefault(schema)
      val supported = e.arguments.length == 1 && !writesDefaults &&
        conf.legacyTimeParserPolicy != LegacyBehaviorPolicy.LEGACY
      val legacyKeys = conf.getConf(SQLConf.LEGACY_JSON_BINARY_MAP_KEY_TO_STRING)
      val zones = if (schema.existsRecursively(_ == TimestampType)) {
        zone.map(TimeZoneSerde.rules).toSeq
      } else {
        Nil
      }
      val flags = options | (if (conf.supportSecondOffsetFormat) 2 else 0)
      if (supported) {
        shape(schema, legacyKeys).map { pattern =>
          native(TO_JSON).copy(args = Some(e.arguments), pattern = pattern, unit = formats,
            index = flags, nested = true, zones = zones)
        }
      } else {
        None
      }
    }
  }

  private[serde] def hasExistsDefault(dataType: DataType): Boolean = dataType.existsRecursively {
    case StructType(fields) => fields.exists(_.metadata.contains(ExistsDefault))
    case _ => false
  }

  /** Cây tên trường gửi cho Rust, None khi có kiểu chưa hỗ trợ. */
  private[serde] def shape(dataType: DataType, legacyBinaryKeys: Boolean): Option[String] =
    dataType match {
      case _: StringType => Some("s")
      case BinaryType => Some("x")
      case BooleanType | ByteType | ShortType | IntegerType | LongType => Some("p")
      case DateType | TimestampType | TimestampNTZType => Some("p")
      case d: DecimalType if d.scale >= 0 => Some("p")
      case FloatType | DoubleType if shortestDigits => Some("p")
      case ArrayType(element, _) => shape(element, legacyBinaryKeys).map("L" + _)
      case MapType(keyType, valueType, _) =>
        val supportedKey = keyType match {
          case _: ArrayType | _: MapType | _: StructType => false
          case BinaryType => !legacyBinaryKeys
          case _ => true
        }
        for {
          key <- shape(keyType, legacyBinaryKeys) if supportedKey
          value <- shape(valueType, legacyBinaryKeys)
        } yield "M" + key + value
      case StructType(fields) =>
        val encoder = StandardCharsets.UTF_8.newEncoder()
        val parts = fields.toSeq.map { field =>
          shape(field.dataType, legacyBinaryKeys)
            .filter(_ => encoder.canEncode(field.name))
            .map { child =>
              s"${field.name.getBytes(StandardCharsets.UTF_8).length}:${field.name}$child"
            }
        }
        if (parts.forall(_.isDefined)) Some(s"S${parts.length};${parts.flatten.mkString}") else None
      case _ => None
    }
}
