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

import java.io.StringWriter
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Locale

import scala.util.control.NonFatal

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.csv.{CSVOptions, UnivocityGenerator}
import org.apache.spark.sql.catalyst.expressions.{Expression, StructsToCsv}
import org.apache.spark.sql.catalyst.util.{DateFormatter, DateTimeUtils, TimeFormatter}
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.internal.SQLConf.BinaryOutputStyle
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/**
 * Cấu hình ghi CSV cho `to_csv` và ghi file, đọc bằng `csv_text.rs`.
 * from_csv để Spark vì một dòng không chắc chắn không chuyển riêng cho Spark được.
 */
private[sql] object CsvSerde {

  import proto.ScalarFunction.Function.TO_CSV

  /** None khi biểu thức không thuộc nhóm này. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: StructsToCsv =>
      val function = toCsv(e).map { settings =>
        NativeFunction(TO_CSV, proto.EvalMode.LEGACY, escape = "", unit = "", seed = 0L,
          pattern = settings, nested = true)
      }
      Some(function.toRight(Fallback(FallbackReason.EXPRESSION, e.prettyName)))
    case _ => None
  }

  /** Múi giờ mà engine cần để tính `to_csv`, None nếu kết quả không phụ thuộc. */
  def zoneId(expr: Expression): Option[String] = expr match {
    case e: StructsToCsv if hasTimestamp(e.child.dataType) => e.timeZoneId
    case _ => None
  }

  private def hasTimestamp(dataType: DataType): Boolean = dataType match {
    case StructType(fields) => fields.exists(_.dataType == TimestampType)
    case _ => false
  }

  private def toCsv(e: StructsToCsv): Option[String] = e.child.dataType match {
    case schema: StructType if schema.nonEmpty =>
      try {
        val conf = SQLConf.get
        val zone = e.timeZoneId.getOrElse(conf.sessionLocalTimeZone)
        val csv = new CSVOptions(e.options, true, zone)
        // Option timeZone khác múi giờ của biểu thức thì engine không có quy tắc của nó
        if (hasTimestamp(schema) && csv.zoneId != DateTimeUtils.getZoneId(zone)) {
          None
        } else {
          settings(csv, schema.map(_.dataType), conf).toOption
        }
      } catch {
        // Tuỳ chọn sai thì để Spark tự báo lỗi
        case NonFatal(_) => None
      }
    case _ => None
  }

  /** Kiểu số, BOOLEAN và DATE được viết giống `toString` của Java. */
  private[serde] def isWritable(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | DateType => true
    case d: DecimalType => d.scale >= 0
    // Từ Java 19, Double.toString và Float.toString viết số ngắn nhất như engine
    case FloatType | DoubleType => Runtime.version().feature() >= 19
    case _ => false
  }

  /** Mốc ký tự trắng của Univocity là -1 hoặc 1, thử bằng chính Spark. */
  private lazy val whitespaceStart: String = {
    val schema = StructType(Seq(StructField("a", StringType), StructField("b", StringType)))
    val options = new CSVOptions(Map.empty[String, String], true, "UTC")
    val generator = new UnivocityGenerator(schema, new StringWriter, options)
    val row = InternalRow(UTF8String.fromString("\u0001a"), UTF8String.fromString("b"))
    if (generator.writeToString(row) == "a,b") "-1" else "1"
  }

  /** Chuỗi cấu hình gồm các phần `<số byte>:<nội dung>`, Left là lý do để Spark ghi. */
  private[serde] def settings(
      csv: CSVOptions,
      types: Seq[DataType],
      conf: SQLConf): Either[String, String] = {
    val format = csv.asWriterSettings.getFormat
    val lineSeparator = new String(format.getLineSeparator)
    val quote = format.getQuote
    val escape = format.getQuoteEscape
    val escapeEscape = format.getCharToEscapeQuoteEscaping
    val comment = format.getComment
    val nullAsString = csv.treatNullAsEmptyString.getOrElse(
      conf.getConf(SQLConf.LEGACY_NULL_VALUE_WRITTEN_AS_QUOTED_EMPTY_STRING_CSV))
    val flags = Seq(csv.quoteAll, csv.escapeQuotes, csv.ignoreLeadingWhiteSpaceFlagInWrite,
      csv.ignoreTrailingWhiteSpaceFlagInWrite, nullAsString)
    // Thứ tự phải khớp CsvRows::parse
    val head = Seq(
      csv.delimiter,
      quote.toString,
      escape.toString,
      escapeEscape.toString,
      comment.toString,
      lineSeparator,
      flags.map(flag => if (flag) '1' else '0').mkString,
      whitespaceStart,
      csv.nullValue,
      csv.emptyValueInWrite,
      csv.dateFormatInWrite,
      csv.timestampFormatInWrite,
      csv.timestampNTZFormatInWrite)

    // Ký tự một byte, không phải ký tự xuống dòng
    def plain(c: Char): Boolean = c < 128 && c != '\n' && c != '\r'
    val reasons = Seq(
      head.exists(s => s == null || !UTF_8.newEncoder().canEncode(s)) -> "giá trị tuỳ chọn",
      (csv.delimiter.isEmpty || csv.delimiter.exists(c => c == '\n' || c == '\r')) -> "sep",
      !plain(quote) -> "quote",
      !plain(escape) -> "escape",
      !plain(escapeEscape) -> "charToEscapeQuoteEscaping",
      !plain(comment) -> "comment",
      (lineSeparator.isEmpty || lineSeparator.length > 2 ||
        lineSeparator.exists(c => c == 0 || c >= 128)) -> "lineSep",
      (csv.locale != Locale.US) -> "locale",
      (conf.legacyTimeParserPolicy == LegacyBehaviorPolicy.LEGACY) -> "timeParserPolicy LEGACY")

    reasons.collectFirst { case (true, name) => name }.toLeft(()).flatMap { _ =>
      val (errors, codes) = types.partitionMap(code(_, csv, conf))
      errors.headOption.toLeft(
        (head ++ codes).map(part => s"${part.getBytes(UTF_8).length}:$part").mkString)
    }
  }

  /** Mã của một cột, khớp hàm `kind` trong `csv_text.rs`. */
  private def code(dataType: DataType, csv: CSVOptions, conf: SQLConf): Either[String, String] =
    dataType match {
      case DateType if csv.dateFormatInWrite != DateFormatter.defaultPattern =>
        Either.cond(isDatePattern(csv.dateFormatInWrite), "da", "dateFormat")
      case t if isWritable(t) => Right("p")
      // CHAR và VARCHAR là lớp con của StringType nên phải loại trước
      case _: CharType | _: VarcharType => Left("kiểu cột")
      case s: StringType if StringHelper.isPlainString(s) => Right("s")
      case BinaryType =>
        Right(conf.getConf(SQLConf.BINARY_OUTPUT_STYLE) match {
          case Some(BinaryOutputStyle.UTF8) => "xu"
          case Some(BinaryOutputStyle.BASIC) => "xb"
          case Some(BinaryOutputStyle.BASE64) => "x6"
          case Some(BinaryOutputStyle.HEX) => "xh"
          case _ => "xs"
        })
      case TimestampType =>
        Either.cond(
          isTimestampPattern(csv.timestampFormatInWrite, zoned = true), "ts", "timestampFormat")
      case TimestampNTZType =>
        Either.cond(isTimestampPattern(csv.timestampNTZFormatInWrite, zoned = false), "tn",
          "timestampNTZFormat")
      case _: TimeType =>
        Either.cond(csv.timeFormatInWrite == TimeFormatter.defaultPattern, "tm", "timeFormat")
      case YearMonthIntervalType(start, end) => Right(s"y$start$end")
      case DayTimeIntervalType(start, end) => Right(s"d$start$end")
      case _ => Left("kiểu cột")
    }

  /** Mẫu DATE không được có trường giờ, Spark báo lỗi khi gặp. */
  private[serde] def isDatePattern(pattern: String): Boolean = {
    // Các đoạn ở vị trí chẵn nằm ngoài nháy đơn
    val outside = pattern.split("'", -1).zipWithIndex.collect { case (s, i) if i % 2 == 0 => s }
    TimeFormatSerde.isOutputPattern(pattern, timeOnly = false) &&
      !outside.exists(_.exists(c => "HkhKmsSa".indexOf(c.toInt) >= 0))
  }

  // Cùng cách bỏ chênh lệch múi giờ và đoạn tuỳ chọn như timestamp_pattern trong csv_text.rs
  private[serde] def isTimestampPattern(pattern: String, zoned: Boolean): Boolean = {
    val offset = Seq("[XXXXX]", "XXXXX", "[XXX]", "XXX").filter(_ => zoned)
      .find(pattern.endsWith).getOrElse("")
    val body = pattern.stripSuffix(offset)
    val plain = if (body.endsWith("[.SSS]")) body.stripSuffix("[.SSS]") + ".SSS" else body
    TimeFormatSerde.isOutputPattern(plain, timeOnly = false)
  }
}
