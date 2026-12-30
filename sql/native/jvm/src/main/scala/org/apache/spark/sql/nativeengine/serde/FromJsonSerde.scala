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

import org.apache.spark.sql.catalyst.expressions.{Expression, JsonToStructs}
import org.apache.spark.sql.catalyst.util.{DropMalformedMode, FailFastMode, ParseMode}
import org.apache.spark.sql.catalyst.util.PermissiveMode
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types._

/** `from_json` với kiểu lồng nhau, kiểu chuỗi, ngày giờ và các tuỳ chọn đọc. */
private[sql] object FromJsonSerde {

  import proto.ScalarFunction.Function._

  private val MaxDepth = 32

  private val BooleanOptions = Set("primitivesasstring", "prefersdecimal", "dropfieldifallnull",
    "ignorenullfields", "allowunquotedfieldnames", "allowsinglequotes",
    "allownumericleadingzeros", "allownonnumericnumbers")
  private val TextOptions = Set("mode", "columnnameofcorruptrecord", "timezone") ++ ReadFormats.Keys

  /** None khi không thuộc nhóm này hoặc để đường cũ xét tiếp. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: JsonToStructs =>
      // Kiểu đơn giản không tuỳ chọn vẫn do bộ đọc cũ nhận
      if (JsonSerde.toFunction(e).exists(_.isRight)) {
        None
      } else {
        fromJson(e).map(Right(_))
      }
    case _ => None
  }

  /** Khoá tuỳ chọn hạ về chữ thường, None khi có hai khoá chỉ khác hoa thường. */
  private def lowered(options: Map[String, String]): Option[Map[String, String]] = {
    val result = options.map { case (key, value) => key.toLowerCase(Locale.ROOT) -> value }
    Some(result).filter(_.size == options.size)
  }

  private def isBoolean(value: String): Boolean =
    value.equalsIgnoreCase("true") || value.equalsIgnoreCase("false")

  private def known(options: Map[String, String]): Boolean = options.forall {
    case (key, value) =>
      value != null &&
        (TextOptions.contains(key) || (BooleanOptions.contains(key) && isBoolean(value)))
  }

  private def fromJson(e: JsonToStructs): Option[NativeFunction] = {
    val conf = SQLConf.get
    lowered(e.options).filter(o => known(o) && ReadFormats.supported(o)).flatMap { options =>
      val corrupt = options.getOrElse("columnnameofcorruptrecord",
        conf.getConf(SQLConf.COLUMN_NAME_OF_CORRUPT_RECORD))
      val mode = options.get("mode").fold[ParseMode](PermissiveMode)(ParseMode.fromString)
      val schema = e.dataType
      // Spark ném lỗi với DROPMALFORMED, để Spark báo
      val supported = mode != DropMalformedMode &&
        !conf.getConf(SQLConf.LEGACY_ALLOW_EMPTY_STRING_IN_JSON) &&
        isAccepted(schema, corrupt) && !JsonSerde.hasExistsDefault(schema) &&
        (conf.legacyTimeParserPolicy != LegacyBehaviorPolicy.LEGACY || !hasDatetime(schema))
      if (supported) {
        JsonSerde.shape(schema, legacyBinaryKeys = false).map { tree =>
          val corruptAt = schema match {
            case s: StructType => s.fieldNames.indexOf(corrupt)
            case _ => -1
          }
          val zones = if (schema.existsRecursively(_ == TimestampType)) {
            val zone = options.getOrElse("timezone",
              e.timeZoneId.getOrElse(conf.sessionLocalTimeZone))
            Seq(TimeZoneSerde.rules(zone))
          } else {
            Nil
          }
          NativeFunction(FROM_JSON_STRUCT, proto.EvalMode.LEGACY, escape = "", unit = "",
            seed = 0L, count = corruptAt, pattern = patterns(options) + tree,
            index = flags(options, mode), nested = true, zones = zones)
        }
      } else {
        None
      }
    }
  }

  /** Ba mẫu ngày giờ, mỗi mẫu dạng `<số byte>:<mẫu>`, rỗng là không đặt. */
  private def patterns(options: Map[String, String]): String =
    Seq("dateformat", "timestampformat", "timestampntzformat").map { key =>
      val pattern = options.getOrElse(key, "")
      s"${pattern.getBytes(StandardCharsets.UTF_8).length}:$pattern"
    }.mkString

  /** Các bit cùng số với `json_struct.rs`. */
  private def flags(options: Map[String, String], mode: ParseMode): Int = {
    def option(key: String, default: Boolean): Boolean =
      options.get(key).fold(default)(_.equalsIgnoreCase("true"))
    def bit(set: Boolean, value: Int): Int = if (set) value else 0

    bit(mode == FailFastMode, 1) |
      bit(SQLConf.get.jsonEnablePartialResults, 2) |
      bit(option("allowunquotedfieldnames", default = false) ||
        option("allownumericleadingzeros", default = false), 4) |
      bit(!option("allowsinglequotes", default = true), 8) |
      bit(!option("allownonnumericnumbers", default = true), 16) |
      // Từ Java 19, Double.toString viết số ngắn nhất như engine
      bit(Runtime.version().feature() >= 19, 32)
  }

  private def isAccepted(schema: DataType, corrupt: String): Boolean = schema match {
    case s: StructType =>
      s.fields.exists(_.name != corrupt) &&
        s.fields.forall(f => f.name != corrupt || f.dataType == StringType) && isReadable(s, 0)
    // Schema không phải STRUCT được Spark bọc trong trường `value`
    case _: ArrayType | _: MapType => corrupt != "value" && isReadable(schema, 0)
    case _ => false
  }

  private def isReadable(dataType: DataType, depth: Int): Boolean =
    depth <= MaxDepth && (dataType match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType => true
      case FloatType | DoubleType | DateType | TimestampType | TimestampNTZType => true
      case d: DecimalType => d.scale >= 0
      case ArrayType(element, _) => isReadable(element, depth + 1)
      case MapType(key, value, _) => key == StringType && isReadable(value, depth + 1)
      case StructType(fields) =>
        fields.nonEmpty && fields.map(_.name).distinct.length == fields.length &&
          fields.forall(f => isReadable(f.dataType, depth + 1))
      // So bằng đối tượng nên loại CHAR, VARCHAR và collation khác nhị phân
      case other => other == StringType
    })

  private def hasDatetime(schema: DataType): Boolean = schema.existsRecursively { t =>
    t == DateType || t == TimestampType || t == TimestampNTZType
  }
}
