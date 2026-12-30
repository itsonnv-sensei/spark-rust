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

import org.apache.spark.sql.catalyst.expressions.{Expression, Literal, StructsToXml, XmlToStructs}
import org.apache.spark.sql.catalyst.expressions.objects.Invoke
import org.apache.spark.sql.catalyst.expressions.xml.{XPathBooleanEvaluator, XPathDoubleEvaluator,
  XPathEvaluator, XPathFloatEvaluator, XPathIntEvaluator, XPathListEvaluator, XPathLongEvaluator,
  XPathShortEvaluator, XPathStringEvaluator}
import org.apache.spark.sql.catalyst.util.{FailFastMode, ParseMode, PermissiveMode}
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** from_xml, to_xml và các hàm xpath. */
private[sql] object XmlSerde {

  import proto.ScalarFunction.Function
  import proto.ScalarFunction.Function._

  private val MaxDepth = 32

  // Tên thẻ được nhận, dùng cho cả rowTag lẫn một bước của đường dẫn xpath
  private val Name = "[A-Za-z_][A-Za-z0-9_.-]*"
  private val Location = s"/?($Name(?:/$Name)*(?:/(?:text\\(\\)|@$Name))?)".r
  private val Aggregate = "(sum|count)\\((.*)\\)".r

  // Khoá tuỳ chọn đã hạ về chữ thường
  private val ReadOptions = Set("attributeprefix", "valuetag", "nullvalue", "mode", "rowtag",
    "ignoresurroundingspaces", "excludeattribute", "columnnameofcorruptrecord", "ignorenamespace",
    "wildcardcolname")
  private val ReadFlags = Set("ignoresurroundingspaces", "excludeattribute", "ignorenamespace")
  private val WriteOptions =
    Set("rowtag", "attributeprefix", "valuetag", "nullvalue", "indent", "arrayelementname")

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: XmlToStructs => Some(fromXml(e).toRight(fallback(e.prettyName)))
    case e: StructsToXml => Some(toXml(e).toRight(fallback(e.prettyName)))
    case e: Invoke if e.functionName == "evaluate" =>
      e.targetObject match {
        case Literal(evaluator: XPathEvaluator, _) =>
          pathOf(evaluator).map(path => xpath(e, path).toRight(fallback("xpath")))
        case _ => None
      }
    case _ => None
  }

  private def native(function: Function): NativeFunction =
    NativeFunction(function, proto.EvalMode.LEGACY, escape = "", unit = "", seed = 0L,
      nested = true)

  private def fallback(name: String): Fallback = Fallback(FallbackReason.EXPRESSION, name)

  private def encodable(text: String): Boolean =
    StandardCharsets.UTF_8.newEncoder().canEncode(text)

  /** Một phần dạng `<số byte>:<nội dung>`. */
  private def part(text: String): String =
    s"${text.getBytes(StandardCharsets.UTF_8).length}:$text"

  private def bit(set: Boolean, value: Int): Int = if (set) value else 0

  /** Hạ khoá về chữ thường, None khi có khoá lạ, khoá trùng hay giá trị không dùng được. */
  private def lowered(
      options: Map[String, String], known: Set[String]): Option[Map[String, String]] = {
    val result = options.map { case (key, value) => key.toLowerCase(Locale.ROOT) -> value }
    Some(result).filter(r => r.size == options.size && r.forall { case (key, value) =>
      known.contains(key) && value != null && encodable(value)
    })
  }

  private def isBoolean(value: String): Boolean =
    value.equalsIgnoreCase("true") || value.equalsIgnoreCase("false")

  private def isAscii(text: String): Boolean = text.forall(_ < 128)

  private def hasDatetime(dataType: DataType): Boolean = dataType.existsRecursively {
    case DateType | TimestampType | TimestampNTZType => true
    case _ => false
  }

  // Cách đọc ghi ngày giờ kiểu cũ để Spark chạy
  private def legacyDatetime(schema: DataType): Boolean =
    SQLConf.get.legacyTimeParserPolicy == LegacyBehaviorPolicy.LEGACY && hasDatetime(schema)

  private def zones(schema: DataType, zone: Option[String]): Seq[proto.TimeZoneRules] =
    if (schema.existsRecursively(_ == TimestampType)) {
      Seq(TimeZoneSerde.rules(zone.getOrElse(SQLConf.get.sessionLocalTimeZone)))
    } else {
      Nil
    }

  /** Cây tên trường cùng dạng mà Rust đọc, kiểu đã được kiểm tra trước. */
  private def shape(dataType: DataType): String = dataType match {
    case StructType(fields) =>
      fields.map(f => part(f.name) + shape(f.dataType)).mkString(s"S${fields.length};", "", "")
    case ArrayType(element, _) => "L" + shape(element)
    case MapType(key, value, _) => "M" + shape(key) + shape(value)
    case _: StringType => "s"
    case _ => "p"
  }

  private def fromXml(e: XmlToStructs): Option[NativeFunction] = {
    val conf = SQLConf.get
    lowered(e.options, ReadOptions).flatMap { options =>
      val prefix = options.getOrElse("attributeprefix", "_")
      val valueTag = options.getOrElse("valuetag", "_VALUE")
      val rowTag = options.get("rowtag").fold("ROW")(_.trim)
      val mode = options.get("mode").fold[ParseMode](PermissiveMode)(ParseMode.fromString)
      val corrupt = options.getOrElse("columnnameofcorruptrecord",
        conf.getConf(SQLConf.COLUMN_NAME_OF_CORRUPT_RECORD))
      val wildcard = options.getOrElse("wildcardcolname", "xs_any")
      // Các điều kiện đầu là chỗ XmlOptions hay from_xml báo lỗi, để Spark báo
      val valid = ReadFlags.forall(key => options.get(key).forall(isBoolean)) &&
        valueTag.nonEmpty && valueTag != prefix && rowTag.nonEmpty &&
        !rowTag.startsWith("<") && !rowTag.endsWith(">") &&
        (mode == PermissiveMode || mode == FailFastMode) &&
        prefix.nonEmpty && isAscii(prefix)
      def flag(name: String, default: Boolean): Boolean =
        options.get(name).fold(default)(_.equalsIgnoreCase("true"))

      e.dataType match {
        case schema: StructType if valid && isReadable(schema, corrupt, wildcard) &&
            !JsonSerde.hasExistsDefault(schema) && !legacyDatetime(schema) =>
          val flags = bit(flag("excludeattribute", default = false), 1) |
            bit(flag("ignoresurroundingspaces", default = true), 2) |
            bit(conf.caseSensitiveAnalysis, 4) |
            bit(options.contains("nullvalue"), 8)
          val texts = Seq(prefix, valueTag, options.getOrElse("nullvalue", ""))
          Some(native(FROM_XML).copy(
            pattern = shape(schema),
            unit = texts.map(part).mkString,
            count = schema.fieldNames.indexOf(corrupt),
            index = flags,
            zones = zones(schema, e.timeZoneId)))
        case _ => None
      }
    }
  }

  /** STRUCT đọc được: còn trường ngoài cột bản ghi hỏng, cột đó nếu có phải là STRING. */
  private def isReadable(schema: StructType, corrupt: String, wildcard: String): Boolean =
    schema.fields.exists(_.name != corrupt) &&
      schema.fields.forall(f => f.name != corrupt || f.dataType == StringType) &&
      isRecord(schema, wildcard, 0)

  // Tên trùng khi bỏ hoa thường hay ngoài ASCII có cách khớp riêng, để Spark chạy
  private def isRecord(schema: StructType, wildcard: String, depth: Int): Boolean = {
    val names = schema.fieldNames
    depth < MaxDepth && names.nonEmpty && names.forall(n => isAscii(n) && n != wildcard) &&
      names.map(_.toLowerCase(Locale.ROOT)).distinct.length == names.length &&
      schema.fields.forall(f => isValue(f.dataType, wildcard, depth + 1))
  }

  private def isValue(dataType: DataType, wildcard: String, depth: Int): Boolean =
    dataType match {
      case ArrayType(element, _) =>
        !element.isInstanceOf[ArrayType] && isValue(element, wildcard, depth + 1)
      case struct: StructType => isRecord(struct, wildcard, depth)
      case BooleanType | ByteType | ShortType | IntegerType | LongType => true
      case FloatType | DoubleType | DateType | TimestampType | TimestampNTZType => true
      case d: DecimalType => d.scale >= 0
      // CHAR, VARCHAR và collation khác nhị phân không bằng StringType
      case other => other == StringType
    }

  private def toXml(e: StructsToXml): Option[NativeFunction] = {
    lowered(e.options, WriteOptions).flatMap { options =>
      val prefix = options.getOrElse("attributeprefix", "_")
      val valueTag = options.getOrElse("valuetag", "_VALUE")
      val rowTag = options.get("rowtag").fold("ROW")(_.trim)
      val item = options.getOrElse("arrayelementname", "item")
      val indent = options.getOrElse("indent", "    ")
      val valid = prefix.nonEmpty && valueTag.nonEmpty && valueTag != prefix &&
        rowTag.matches(Name) && !rowTag.regionMatches(true, 0, "xml", 0, 3) &&
        rowTag != valueTag && item != valueTag && !item.startsWith(prefix) &&
        indent.forall(c => c == ' ' || c == '\t')

      e.child.dataType match {
        case schema: StructType
            if valid && isWritable(schema, prefix, valueTag, 0) && !legacyDatetime(schema) =>
          val flags = bit(options.contains("nullvalue"), 1) |
            bit(SQLConf.get.supportSecondOffsetFormat, 2)
          val nullValue = options.getOrElse("nullvalue", "")
          val texts = Seq(rowTag, prefix, valueTag, indent, item, nullValue)
          Some(native(TO_XML).copy(
            pattern = shape(schema),
            unit = texts.map(part).mkString,
            index = flags,
            zones = zones(schema, e.timeZoneId)))
        case _ => None
      }
    }
  }

  /** Kiểu Rust ghi giống StaxXmlGenerator. Thuộc tính và trường valueTag phải là vô hướng. */
  private def isWritable(
      dataType: DataType, prefix: String, valueTag: String, depth: Int): Boolean = {
    def child(inner: DataType): Boolean = isWritable(inner, prefix, valueTag, depth + 1)
    depth < MaxDepth && (dataType match {
      case StructType(fields) =>
        fields.nonEmpty && fields.forall { f =>
          val plain = f.name != valueTag && !f.name.startsWith(prefix)
          encodable(f.name) && child(f.dataType) && (plain || isScalar(f.dataType))
        }
      case ArrayType(element, _) => child(element)
      case MapType(key, value, _) => key == StringType && child(value)
      case other => isScalar(other)
    })
  }

  private def isScalar(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => true
    case DateType | TimestampType | TimestampNTZType => true
    // Từ Java 19, Double.toString và Float.toString viết số ngắn nhất như engine
    case FloatType | DoubleType => Runtime.version().feature() >= 19
    case d: DecimalType => d.scale >= 0
    case other => other == StringType
  }

  private def pathOf(evaluator: XPathEvaluator): Option[UTF8String] = evaluator match {
    case XPathBooleanEvaluator(path) => Some(path)
    case XPathShortEvaluator(path) => Some(path)
    case XPathIntEvaluator(path) => Some(path)
    case XPathLongEvaluator(path) => Some(path)
    case XPathFloatEvaluator(path) => Some(path)
    case XPathDoubleEvaluator(path) => Some(path)
    case XPathStringEvaluator(path) => Some(path)
    case XPathListEvaluator(path) => Some(path)
    case _ => None
  }

  /** Chỉ nhận đường dẫn gồm tên thẻ, đường dẫn khác hay sai cú pháp để Spark chạy. */
  private def xpath(e: Invoke, path: UTF8String): Option[NativeFunction] = {
    // Đổi kết quả của sum, count sang chuỗi hay tập nút thì để Spark
    val textual = e.dataType match {
      case _: StringType | _: ArrayType => true
      case _ => false
    }
    val pattern = Option(path).map(_.toString).flatMap {
      case Location(location) => Some(location)
      case Aggregate(function, Location(location)) if !textual => Some(s"$function($location)")
      case _ => None
    }
    pattern.filter(_ => e.arguments.length == 1)
      .map(found => native(XPATH).copy(args = Some(e.arguments), pattern = found))
  }
}
