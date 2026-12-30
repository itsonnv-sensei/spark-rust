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

import java.util.Locale

import scala.jdk.CollectionConverters._
import scala.util.Try

import org.apache.spark.sql.catalyst.csv.CSVOptions
import org.apache.spark.sql.catalyst.expressions.FileSourceMetadataAttribute
import org.apache.spark.sql.catalyst.util.{DropMalformedMode, FailFastMode, PermissiveMode}
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.csv.CSVFileFormat
import org.apache.spark.sql.internal.LegacyBehaviorPolicy
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** Quyết định engine có tự đọc được bảng CSV không. */
private[sql] object CsvScanSerde {

  // Tuỳ chọn ngoài danh sách này có thể đổi cách đọc nên để Spark
  private val KnownOptions = Set("path", "paths", "sep", "delimiter", "quote", "escape",
    "comment", "header", "nullvalue", "emptyvalue", "ignoreleadingwhitespace",
    "ignoretrailingwhitespace", "nanvalue", "positiveinf", "negativeinf", "mode",
    "columnnameofcorruptrecord", "enforceschema", "columnpruning", "inferschema",
    "samplingratio", "preferdate", "timezone", "multiline", "encoding",
    "charset") ++ ReadFormats.Keys

  // Chuỗi thay thế dài có thể làm cột chuỗi của một batch vượt giới hạn offset
  private[serde] val MaxReplacement = 64

  /** Lý do Spark phải đọc cả bảng, None nghĩa là engine tự đọc. */
  def unsupportedReason(scan: FileSourceScanExec): Option[Fallback] =
    limitation(scan).map(Fallback(FallbackReason.FILE_SCAN, _))

  private def options(scan: FileSourceScanExec): CSVOptions = new CSVOptions(
    scan.relation.options,
    scan.conf.csvColumnPruning,
    scan.conf.sessionLocalTimeZone,
    scan.conf.columnNameOfCorruptRecord)

  private def limitation(scan: FileSourceScanExec): Option[String] = {
    val relation = scan.relation
    val unknown = relation.options.keys
      .filterNot(key => KnownOptions.contains(key.toLowerCase(Locale.ROOT)))
    if (relation.fileFormat.getClass != classOf[CSVFileFormat]) {
      Some(s"định dạng ${relation.fileFormat.getClass.getName}")
    } else if (unknown.nonEmpty) {
      Some(s"tuỳ chọn CSV ${unknown.mkString(", ")}")
    } else if (!ReadFormats.supported(lowerCased(relation.options))) {
      Some("mẫu ngày giờ")
    } else {
      // Tuỳ chọn sai giá trị thì để Spark báo lỗi
      Try(options(scan)).toOption match {
        case Some(parsed) => tableLimitation(scan, parsed)
        case None => Some("tuỳ chọn CSV không hợp lệ")
      }
    }
  }

  private def lowerCased(raw: Map[String, String]): Map[String, String] =
    raw.map { case (key, value) => key.toLowerCase(Locale.ROOT) -> value }

  private def tableLimitation(scan: FileSourceScanExec, csv: CSVOptions): Option[String] = {
    val conf = scan.conf
    val corrupt = csv.columnNameOfCorruptRecord
    val required = scan.requiredSchema.filterNot(_.name == corrupt)
    val data = scan.relation.dataSchema.filterNot(_.name == corrupt)
    val sources = required.map(data.indexOf(_))
    if (csv.multiLine && (csv.inputBufferSize.isDefined ||
        csv.isColumnPruningEnabled(scan.requiredSchema))) {
      Some("CSV multiLine có đặt inputBufferSize hoặc columnPruning")
    } else if (TextScanSerde.charsetCode(lowerCased(scan.relation.options)).isEmpty) {
      Some("bảng mã khác UTF-8, ISO-8859-1, US-ASCII")
    } else if (!hasSupportedCharacters(csv)) {
      Some("ký tự phân cách, ngoặc kép, thoát hoặc chú thích")
    } else if (Seq(csv.nullValue, csv.emptyValueInRead).exists(_.length > MaxReplacement)) {
      Some("nullValue hoặc emptyValue quá dài")
    } else if (csv.ignoreCorruptFiles || csv.ignoreMissingFiles) {
      Some("bỏ qua file hỏng hoặc thiếu đang bật")
    } else if (csv.archiveFormatEnabled) {
      Some("đọc file nén kiểu archive đang bật")
    } else if (scan.output.exists(a => FileSourceMetadataAttribute.isValid(a.metadata)) ||
        scan.output.length !=
          scan.requiredSchema.length + scan.relation.partitionSchema.length) {
      Some("đọc cột _metadata")
    } else if (scan.requiredSchema.exists(
        _.metadata.contains(ResolveDefaultColumns.EXISTS_DEFAULT_COLUMN_METADATA_KEY))) {
      Some("cột thêm sau có giá trị mặc định")
    } else if (scan.requiredSchema.exists(f => f.name == corrupt && f.dataType != StringType)) {
      Some("cột bản ghi hỏng không phải STRING")
    } else if (sources.exists(_ < 0) || sources != sources.sorted) {
      Some("thứ tự cột cần đọc khác schema của file")
    } else if (!required.forall(f => isReadable(f.dataType))) {
      Some("đọc cột có kiểu chưa hỗ trợ")
    } else if (required.exists(f => isDatetime(f.dataType)) &&
        conf.legacyTimeParserPolicy != LegacyBehaviorPolicy.CORRECTED) {
      Some("đọc ngày giờ khi timeParserPolicy không phải CORRECTED")
    } else if (csv.headerFlag && !csv.enforceSchema && required.isEmpty) {
      Some("kiểm tra tiêu đề khi không cần cột nào")
    } else if (scan.useSingleTaskExecution) {
      Some("bị ép chạy trong một task")
    } else {
      None
    }
  }

  private[serde] def hasSupportedCharacters(csv: CSVOptions): Boolean = {
    def usable(c: Char): Boolean = c > 0 && c < 128 && c != '\r' && c != '\n'
    def blank(c: Char): Boolean = c == ' ' || c == '\t'
    csv.delimiter.length == 1 && {
      val delimiter = csv.delimiter.charAt(0)
      val trims = csv.ignoreLeadingWhiteSpaceInRead || csv.ignoreTrailingWhiteSpaceInRead
      usable(delimiter) && usable(csv.quote) && usable(csv.escape) &&
      delimiter != csv.quote && delimiter != csv.escape && !(trims && blank(delimiter)) &&
      !blank(csv.quote) && !blank(csv.escape) &&
      (!csv.isCommentSet || (usable(csv.comment) && !blank(csv.comment) &&
        csv.comment != csv.quote && csv.comment != delimiter))
    }
  }

  private[serde] def isReadable(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => true
    case FloatType | DoubleType | DateType | TimestampType | TimestampNTZType => true
    case d: DecimalType => d.scale >= 0
    // Nhận mọi collation vì chỉ chép byte, loại CHAR và VARCHAR
    case s: StringType => StringHelper.isPlainString(s)
    case _ => false
  }

  private def isDatetime(dataType: DataType): Boolean =
    dataType == DateType || dataType == TimestampType || dataType == TimestampNTZType

  /** Chỉ gọi khi [[unsupportedReason]] trả None. */
  def toProto(scan: FileSourceScanExec): proto.CsvFormat = {
    val csv = options(scan)
    val corrupt = csv.columnNameOfCorruptRecord
    val data = scan.relation.dataSchema.filterNot(_.name == corrupt)
    val sources = scan.requiredSchema.filterNot(_.name == corrupt).map(data.indexOf(_))
    val mode = csv.parseMode match {
      case PermissiveMode => proto.CsvFormat.Mode.MODE_PERMISSIVE
      case DropMalformedMode => proto.CsvFormat.Mode.MODE_DROP_MALFORMED
      case FailFastMode => proto.CsvFormat.Mode.MODE_FAIL_FAST
    }
    val builder = proto.CsvFormat.newBuilder()
      .setDelimiter(csv.delimiter.charAt(0).toInt)
      .setQuote(csv.quote.toInt)
      .setEscape(csv.escape.toInt)
      .setHeader(csv.headerFlag)
      .setIgnoreLeading(csv.ignoreLeadingWhiteSpaceInRead)
      .setIgnoreTrailing(csv.ignoreTrailingWhiteSpaceInRead)
      .setNullValue(csv.nullValue)
      .setEmptyValue(csv.emptyValueInRead)
      .setNanValue(csv.nanValue)
      .setPositiveInf(csv.positiveInf)
      .setNegativeInf(csv.negativeInf)
      .setMode(mode)
      .addAllDataColumns(data.map(_.name).asJava)
      .addAllColumns(sources.map(Int.box).asJava)
      .setColumnPruning(csv.isColumnPruningEnabled(scan.requiredSchema))
      .setEnforceSchema(csv.enforceSchema)
      .setCaseSensitive(scan.conf.caseSensitiveAnalysis)
      .setMaxColumns(csv.maxColumns)
      .setZone(TimeZoneSerde.rules(csv.zoneId.getId))
    val formats = lowerCased(scan.relation.options)
    builder.setDateFormat(formats.getOrElse("dateformat", ""))
      .setTimestampFormat(formats.getOrElse("timestampformat", ""))
      .setTimestampNtzFormat(formats.getOrElse("timestampntzformat", ""))
    if (csv.isCommentSet) {
      builder.setComment(csv.comment.toInt)
    }
    val position = scan.requiredSchema.indexWhere(_.name == corrupt)
    if (position >= 0) {
      builder.setCorruptColumn(position)
    }
    builder.build()
  }
}
