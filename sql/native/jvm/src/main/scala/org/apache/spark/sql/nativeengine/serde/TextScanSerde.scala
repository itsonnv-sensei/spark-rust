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
import java.util.Locale

import scala.jdk.CollectionConverters._

import com.google.protobuf.ByteString

import org.apache.spark.sql.catalyst.FileSourceOptions
import org.apache.spark.sql.catalyst.expressions.FileSourceMetadataAttribute
import org.apache.spark.sql.catalyst.util.{DropMalformedMode, FailFastMode, ParseMode}
import org.apache.spark.sql.catalyst.util.{PermissiveMode, ResolveDefaultColumns}
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.datasources.csv.CSVFileFormat
import org.apache.spark.sql.execution.datasources.json.JsonFileFormat
import org.apache.spark.sql.execution.datasources.text.TextFileFormat
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, NativeEngineConf, proto}
import org.apache.spark.sql.types._

/** Quyết định engine có tự đọc được file TEXT, JSON hay CSV không. */
private[sql] object TextScanSerde {

  private val MaxLineLengthKey = "mapreduce.input.linerecordreader.line.maxlength"

  // Tuỳ chọn không đổi kết quả đọc khi lược đồ đã biết
  private val CommonOptions = Set("path", "linesep", "compression", "serialization.format")

  private val JsonOptions = CommonOptions ++ Set("mode", "columnnameofcorruptrecord",
    "samplingratio", "primitivesasstring", "prefersdecimal", "dropfieldifallnull",
    "infertimestamp", "timezone", "multiline", "encoding", "charset") ++ ReadFormats.Keys

  // Các tuỳ chọn này chỉ được nhận khi mang đúng giá trị mặc định
  private val JsonDefaults = Map(
    "allowsinglequotes" -> "true",
    "allownonnumericnumbers" -> "true",
    "allownumericleadingzeros" -> "false",
    "allowcomments" -> "false",
    "allowunquotedfieldnames" -> "false",
    "allowbackslashescapinganycharacter" -> "false",
    "allowunquotedcontrolchars" -> "false")

  def handles(scan: FileSourceScanExec): Boolean = scan.relation.fileFormat match {
    case _: TextFileFormat | _: JsonFileFormat | _: CSVFileFormat => true
    case _ => false
  }

  /** Spark bỏ bớt dòng ngay trong bộ đọc, nên số dòng nó trả khác số dòng của file. */
  def filtersEarly(scan: FileSourceScanExec): Boolean =
    scan.dataFilters.nonEmpty && (scan.relation.fileFormat match {
      case _: JsonFileFormat => scan.conf.jsonFilterPushDown
      case _: CSVFileFormat => scan.conf.csvFilterPushDown
      case _ => false
    })

  /** Tên định dạng dùng trong nodeName của NativeExec. */
  def sourceName(child: SparkPlan): String = child match {
    case scan: FileSourceScanExec
        if handles(scan) || OrcScanSerde.handles(scan) || AvroScanSerde.handles(scan) =>
      scan.relation.fileFormat.toString
    case _ => "Parquet"
  }

  /** Lý do Spark phải đọc cả bảng, None nghĩa là engine tự đọc. */
  def unsupportedReason(scan: FileSourceScanExec): Option[Fallback] =
    scan.relation.fileFormat match {
      case _: CSVFileFormat if scan.conf.getConf(NativeEngineConf.TEXT_ENABLED) =>
        CsvScanSerde.unsupportedReason(scan)
      case _ => limitation(scan).map(Fallback(FallbackReason.FILE_SCAN, _))
    }

  /** Lá của kế hoạch khi engine tự đọc file. */
  def toProto(scan: FileSourceScanExec): proto.TextScan = scan.relation.fileFormat match {
    case _: CSVFileFormat =>
      val options = lowerCased(scan)
      val multiLine = isTrue(options, "multiline")
      proto.TextScan.newBuilder()
        .setFileColumns(scan.requiredSchema.length)
        .setCharset(charsetCode(options).getOrElse(0))
        .setWholeFile(multiLine)
        .setValidateFirst(filtersEarly(scan))
        .setCsv(CsvScanSerde.toProto(scan))
        .build()
    case format =>
      val options = lowerCased(scan)
      val builder = proto.TextScan.newBuilder().setFileColumns(scan.requiredSchema.length)
      options.get("linesep").foreach { separator =>
        builder.setLineSeparator(ByteString.copyFrom(separator.getBytes(UTF_8)))
      }
      builder.setCharset(charsetCode(options).getOrElse(0))
      builder.setWholeFile(isTrue(options, "multiline") || isTrue(options, "wholetext"))
      builder.setValidateFirst(filtersEarly(scan))
      if (format.isInstanceOf[JsonFileFormat]) {
        builder.setJson(jsonFormat(scan, options))
      } else {
        builder.setText(proto.TextFormat.getDefaultInstance)
      }
      builder.build()
  }

  private def isBoolean(value: String): Boolean =
    value.equalsIgnoreCase("true") || value.equalsIgnoreCase("false")

  private def isTrue(options: Map[String, String], key: String): Boolean =
    options.get(key).exists(_.equalsIgnoreCase("true"))

  /** Số của `TextScan.charset`, 0 là không đặt, None là bảng mã để Spark đọc. */
  private[serde] def charsetCode(options: Map[String, String]): Option[Int] =
    options.get("encoding").orElse(options.get("charset")) match {
      case None => Some(0)
      case Some(name) =>
        Map("UTF-8" -> 1, "ISO-8859-1" -> 2, "US-ASCII" -> 3).get(name.toUpperCase(Locale.ROOT))
    }

  /** Đổi lá ParquetScan giữ chỗ trong kế hoạch thành TextScan. */
  def replaceLeaf(plan: SerializedPlan, scan: proto.TextScan): SerializedPlan = {
    def replace(operator: proto.Operator): proto.Operator = {
      if (operator.hasParquetScan) {
        operator.toBuilder.setTextScan(scan).build()
      } else if (operator.getChildrenCount > 0) {
        operator.toBuilder.setChildren(0, replace(operator.getChildren(0))).build()
      } else {
        operator
      }
    }
    val fragment = plan.fragment.toBuilder.setRoot(replace(plan.fragment.getRoot)).build()
    plan.copy(fragment = fragment)
  }

  private def lowerCased(scan: FileSourceScanExec): Map[String, String] =
    scan.relation.options.map { case (key, value) => key.toLowerCase(Locale.ROOT) -> value }

  private def corruptName(conf: SQLConf, options: Map[String, String]): String =
    options.getOrElse(
      "columnnameofcorruptrecord", conf.getConf(SQLConf.COLUMN_NAME_OF_CORRUPT_RECORD))

  private def limitation(scan: FileSourceScanExec): Option[String] = {
    val conf = scan.conf
    val relation = scan.relation
    val format = relation.fileFormat.getClass
    lazy val fileOptions = new FileSourceOptions(relation.options)
    lazy val hadoopConf =
      relation.sparkSession.sessionState.newHadoopConfWithOptions(relation.options)
    if (!conf.getConf(NativeEngineConf.TEXT_ENABLED)) {
      Some(s"${NativeEngineConf.TEXT_ENABLED.key} đang tắt")
    } else if (format != classOf[TextFileFormat] && format != classOf[JsonFileFormat]) {
      Some(s"định dạng ${format.getName}")
    } else if (scan.output.exists(a => FileSourceMetadataAttribute.isValid(a.metadata)) ||
        scan.output.length != scan.requiredSchema.length + relation.partitionSchema.length) {
      Some("đọc cột _metadata")
    } else if (scan.output.exists(a =>
        IntervalSerde.hasSpecialType(a.dataType) || CompositeTypes.contains(a.dataType) ||
          TypeSerde.toProto(a).isLeft)) {
      Some("đọc cột có kiểu chưa hỗ trợ")
    } else if (scan.storageFilters.nonEmpty) {
      Some("storage filter")
    } else if (fileOptions.ignoreCorruptFiles) {
      Some("ignoreCorruptFiles đang bật")
    } else if (fileOptions.ignoreMissingFiles) {
      Some("ignoreMissingFiles đang bật")
    } else if (fileOptions.archiveFormatEnabled) {
      Some("đọc file nén kiểu archive đang bật")
    } else if (scan.useSingleTaskExecution) {
      Some("bị ép chạy trong một task")
    } else if (hadoopConf.get(MaxLineLengthKey) != null) {
      Some(s"có đặt $MaxLineLengthKey")
    } else if (format == classOf[TextFileFormat]) {
      textLimitation(scan, lowerCased(scan))
    } else {
      jsonLimitation(scan, lowerCased(scan))
    }
  }

  private def textLimitation(
      scan: FileSourceScanExec,
      options: Map[String, String]): Option[String] = {
    val unknown = options.collectFirst {
      case (key, value) if !CommonOptions.contains(key) &&
        !(key == "wholetext" && isBoolean(value)) => key
    }
    if (unknown.isDefined) {
      Some(s"tuỳ chọn ${unknown.get}")
    } else if (scan.requiredSchema.length > 1 ||
        scan.requiredSchema.exists(_.dataType != StringType)) {
      Some("lược đồ TEXT khác một cột STRING")
    } else {
      None
    }
  }

  private def jsonLimitation(
      scan: FileSourceScanExec,
      options: Map[String, String]): Option[String] = {
    val conf = scan.conf
    val corrupt = corruptName(conf, options)
    val schema = scan.requiredSchema
    val unknown = options.collectFirst {
      case (key, value) if !JsonOptions.contains(key) &&
        !JsonDefaults.get(key).exists(value.equalsIgnoreCase) => key
    }
    def hasTime(dataType: DataType): Boolean = dataType.existsRecursively {
      case DateType | TimestampType | TimestampNTZType => true
      case _ => false
    }
    if (unknown.isDefined) {
      Some(s"tuỳ chọn ${unknown.get}")
    } else if (options.get("multiline").exists(!isBoolean(_))) {
      Some("multiLine không phải true hay false")
    } else if (charsetCode(options).isEmpty) {
      Some("bảng mã khác UTF-8, ISO-8859-1, US-ASCII")
    } else if (!isTrue(options, "multiline") && charsetCode(options).exists(_ > 0) &&
        schema.fieldNames.contains(corrupt)) {
      Some("bảng mã kèm cột bản ghi hỏng")
    } else if (!isTrue(options, "multiline") && charsetCode(options).exists(_ > 1) &&
        !options.get("linesep").exists(_.forall(_ < 128))) {
      Some("bảng mã khác UTF-8 cần lineSep ASCII")
    } else if (!ReadFormats.supported(options)) {
      Some("mẫu ngày giờ")
    } else if (!conf.jsonEnablePartialResults) {
      Some("spark.sql.json.enablePartialResults đang tắt")
    } else if (!conf.getConf(SQLConf.JSON_EXACT_STRING_PARSING)) {
      Some("spark.sql.json.enableExactStringParsing đang tắt")
    } else if (conf.getConf(SQLConf.LEGACY_ALLOW_EMPTY_STRING_IN_JSON)) {
      Some("chế độ cũ cho chuỗi rỗng đang bật")
    } else if (conf.legacyTimeParserPolicy == LegacyBehaviorPolicy.LEGACY && hasTime(schema)) {
      Some("đọc ngày giờ khi timeParserPolicy là LEGACY")
    } else if (schema.length == 1 && schema.head.name == corrupt) {
      // Spark báo lỗi cho trường hợp này
      Some("chỉ đọc cột bản ghi hỏng")
    } else if (scan.relation.dataSchema.exists(f =>
        f.name == corrupt && (f.dataType != StringType || !f.nullable))) {
      Some("cột bản ghi hỏng sai kiểu")
    } else if (schema.fieldNames.distinct.length != schema.length) {
      Some("lược đồ có tên trường trùng nhau")
    } else if (!schema.forall(f => validName(f.name) && supported(f.dataType))) {
      Some("kiểu JSON chưa hỗ trợ")
    } else {
      None
    }
  }

  /** Tên chứa surrogate lẻ không gửi nguyên vẹn qua protobuf được. */
  private def validName(name: String): Boolean = UTF_8.newEncoder().canEncode(name)

  private def supported(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | DoubleType => true
    case DateType | TimestampType | TimestampNTZType => true
    case decimal: DecimalType => decimal.scale >= 0
    // Nhận mọi collation vì chỉ chép byte, loại CHAR và VARCHAR
    case s: StringType => StringHelper.isPlainString(s)
    case ArrayType(element, _) => supported(element)
    case MapType(key: StringType, value, _) => StringHelper.isPlainString(key) && supported(value)
    case struct: StructType =>
      struct.nonEmpty && struct.fieldNames.distinct.length == struct.length &&
        struct.forall { f =>
          validName(f.name) && supported(f.dataType) &&
            !f.metadata.contains(ResolveDefaultColumns.EXISTS_DEFAULT_COLUMN_METADATA_KEY)
        }
    case _ => false
  }

  private def jsonFormat(
      scan: FileSourceScanExec,
      options: Map[String, String]): proto.JsonFormat = {
    val conf = scan.conf
    val mode = options.get("mode").map(ParseMode.fromString).getOrElse(PermissiveMode)
    val code = mode match {
      case DropMalformedMode => 1
      case FailFastMode => 2
      case _ => 0
    }
    val fields = scan.requiredSchema.map(f => field(f.name, f.dataType))
    val builder = proto.JsonFormat.newBuilder()
      .addAllFields(fields.asJava)
      .setMode(code)
      .setHasFilters(conf.jsonFilterPushDown && scan.dataFilters.nonEmpty)
    val corrupt = corruptName(conf, options)
    val index = scan.requiredSchema.fieldNames.indexOf(corrupt)
    if (index >= 0) {
      builder.setCorruptColumn(index)
    }
    builder.setDateFormat(options.getOrElse("dateformat", ""))
      .setTimestampFormat(options.getOrElse("timestampformat", ""))
      .setTimestampNtzFormat(options.getOrElse("timestampntzformat", ""))
    if (options.contains("timestampformat")) {
      builder.setZone(TimeZoneSerde.rules(options.getOrElse("timezone", conf.sessionLocalTimeZone)))
    }
    builder.build()
  }

  /** Tên các trường con, ARRAY và MAP ghép theo vị trí. */
  private def field(name: String, dataType: DataType): proto.ParquetField = {
    val children = dataType match {
      case struct: StructType => struct.map(f => field(f.name, f.dataType))
      case ArrayType(element, _) => Seq(field("element", element))
      case MapType(key, value, _) => Seq(field("key", key), field("value", value))
      case _ => Nil
    }
    proto.ParquetField.newBuilder().setName(name).addAllChildren(children.asJava).build()
  }
}
