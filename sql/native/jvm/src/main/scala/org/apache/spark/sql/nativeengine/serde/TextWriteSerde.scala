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

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.google.protobuf.ByteString

import org.apache.spark.sql.catalyst.csv.{CSVOptions, UnivocityGenerator}
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.json.JSONOptions
import org.apache.spark.sql.execution.datasources.{BasicWriteJobStatsTracker, FileFormat}
import org.apache.spark.sql.execution.datasources.WriteJobDescription
import org.apache.spark.sql.execution.datasources.csv.CSVFileFormat
import org.apache.spark.sql.execution.datasources.json.JsonFileFormat
import org.apache.spark.sql.execution.datasources.text.{TextFileFormat, TextOptions}
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** Đổi cấu hình ghi TEXT, CSV, JSON của một job sang yêu cầu cho engine Rust. */
private[sql] object TextWriteSerde {

  private val DefaultBatchSize = 10000

  /** Phần nội dung của yêu cầu ghi và byte tiêu đề ở đầu mỗi file. */
  case class Content(write: proto.TextWrite.Builder, header: Array[Byte])

  def handles(format: FileFormat): Boolean = {
    val owner: Class[_] = format.getClass
    owner == classOf[CSVFileFormat] || owner == classOf[JsonFileFormat] ||
      owner == classOf[TextFileFormat]
  }

  /** Chỉ gọi khi [[handles]] đúng. Left khi có kiểu hoặc tuỳ chọn Rust chưa làm giống Spark. */
  def content(
      format: FileFormat,
      options: Map[String, String],
      schema: StructType,
      conf: SQLConf): Either[Fallback, Content] = try {
    format match {
      case _: CSVFileFormat => csv(options, schema, conf)
      case _: JsonFileFormat => json(options, schema, conf)
      case _ => text(options, schema)
    }
  } catch {
    // Tuỳ chọn sai thì để Spark tự báo lỗi
    case NonFatal(e) => unsupported(s"tuỳ chọn ghi không hợp lệ: ${e.getMessage}")
  }

  private def unsupported(detail: String): Either[Fallback, Content] =
    Left(Fallback(FallbackReason.OPERATOR, detail))

  private def csv(
      options: Map[String, String],
      schema: StructType,
      conf: SQLConf): Either[Fallback, Content] = {
    val csv = new CSVOptions(options, conf.csvColumnPruning, conf.sessionLocalTimeZone,
      conf.columnNameOfCorruptRecord)
    val settings = if (csv.charset != "UTF-8") {
      Left("encoding")
    } else {
      CsvSerde.settings(csv, schema.map(_.dataType), conf)
    }
    settings match {
      case Left(name) => unsupported(s"ghi CSV: $name")
      case Right(encoded) =>
        val separator = new String(csv.asWriterSettings.getFormat.getLineSeparator)
        val write = proto.TextWrite.newBuilder()
          .setFormat(proto.TextWriteFormat.TEXT_WRITE_FORMAT_CSV)
          .setCsvSettings(encoded)
          .setLineSeparator(ByteString.copyFromUtf8(separator))
        if (schema.exists(_.dataType == TimestampType)) {
          write.setZone(TimeZoneSerde.rules(csv.zoneId.getId))
        }
        val header = if (csv.headerFlag) csvHeader(schema, csv) else Array.emptyByteArray
        Right(Content(write, header))
    }
  }

  /** Dòng tiêu đề do chính Univocity của Spark ghi để giữ đúng cách đặt ngoặc kép. */
  private def csvHeader(schema: StructType, options: CSVOptions): Array[Byte] = {
    val out = new StringWriter
    val generator = new UnivocityGenerator(schema, out, options)
    generator.writeHeaders()
    generator.close()
    out.toString.getBytes(UTF_8)
  }

  private def json(
      options: Map[String, String],
      schema: StructType,
      conf: SQLConf): Either[Fallback, Content] = {
    val json = new JSONOptions(options, conf.sessionLocalTimeZone, conf.columnNameOfCorruptRecord)
    // Trường null có giá trị mặc định vẫn được ghi, engine chưa làm
    val writesDefaults = json.ignoreNullFields && json.writeNullIfWithDefaultValue &&
      JsonSerde.hasExistsDefault(schema)
    val formats = JsonSerde.writeFormats(json.parameters)
    val reasons = Seq(
      json.pretty -> "pretty",
      json.encoding.exists(_ != "UTF-8") -> "encoding",
      formats.isEmpty -> "định dạng ngày giờ",
      (json.locale != Locale.US) -> "locale",
      !UTF_8.newEncoder().canEncode(json.lineSeparatorInWrite) -> "lineSep",
      writesDefaults -> "cột null có giá trị mặc định",
      (conf.legacyTimeParserPolicy == LegacyBehaviorPolicy.LEGACY) -> "timeParserPolicy LEGACY")
    reasons.collectFirst { case (true, name) => name } match {
      case Some(name) => unsupported(s"ghi JSON: $name")
      case None =>
        JsonSerde.shape(schema, json.legacyBinaryMapKeyToString) match {
          case None => unsupported("ghi JSON: kiểu cột")
          case Some(shape) =>
            val write = proto.TextWrite.newBuilder()
              .setFormat(proto.TextWriteFormat.TEXT_WRITE_FORMAT_JSON)
              .setLineSeparator(ByteString.copyFromUtf8(json.lineSeparatorInWrite))
              .setShape(shape)
              .setIgnoreNullFields(json.ignoreNullFields)
              .setJsonFormats(formats.getOrElse(""))
              .setSortKeys(json.sortKeys)
              .setEscapeNonAscii(json.writeNonAsciiCharacterAsCodePoint)
              .setSecondOffset(conf.supportSecondOffsetFormat)
            if (schema.existsRecursively(_ == TimestampType)) {
              write.setZone(TimeZoneSerde.rules(json.zoneId.getId))
            }
            Right(Content(write, Array.emptyByteArray))
        }
    }
  }

  private def text(
      options: Map[String, String],
      schema: StructType): Either[Fallback, Content] = {
    val text = new TextOptions(options)
    if (schema.length != 1 || !schema.head.dataType.isInstanceOf[StringType]) {
      unsupported("ghi TEXT cần đúng một cột STRING")
    } else if (text.encoding.exists(!_.equalsIgnoreCase("UTF-8"))) {
      unsupported("ghi TEXT: encoding")
    } else {
      val write = proto.TextWrite.newBuilder()
        .setFormat(proto.TextWriteFormat.TEXT_WRITE_FORMAT_TEXT)
        .setLineSeparator(ByteString.copyFrom(text.lineSeparatorInWrite))
      Right(Content(write, Array.emptyByteArray))
    }
  }

  /** Schema của các cột ghi vào file, giữ metadata như WriteJobDescription.dataColumns. */
  def dataSchema(columns: Seq[Attribute]): StructType =
    StructType(columns.map(a => StructField(a.name, a.dataType, a.nullable, a.metadata)))

  /** Lý do xét được lúc lập kế hoạch. */
  def unsupportedPlan(
      format: FileFormat,
      options: Map[String, String],
      output: Seq[Attribute],
      partitionColumns: Seq[Attribute],
      conf: SQLConf): Option[Fallback] = {
    val partitions = partitionColumns.map(_.exprId).toSet
    val data = output.filterNot(a => partitions.contains(a.exprId))
    if (data.isEmpty) {
      Some(Fallback(FallbackReason.OPERATOR, "ghi file không có cột"))
    } else {
      content(format, options, dataSchema(data), conf).left.toOption
        .orElse(data.iterator.map(a => TypeSerde.toProto(a.dataType).left.toOption)
          .collectFirst { case Some(fallback) => fallback })
        .orElse(partitionColumns.iterator
          .map(a => WriteSerde.unsupportedPartition(a.dataType))
          .collectFirst { case Some(fallback) => fallback })
    }
  }

  /** Lý do xét khi job đã chuẩn bị xong. None nghĩa là Rust ghi được. */
  def unsupportedReason(
      format: FileFormat,
      options: Map[String, String],
      description: WriteJobDescription,
      conf: SQLConf): Option[String] = {
    if (!description.statsTrackers.forall(_.getClass == classOf[BasicWriteJobStatsTracker])) {
      Some("bộ thống kê ghi cần đọc từng dòng")
    } else if (!BucketSerde.supported(description)) {
      Some("biểu thức bucket chưa tính được bằng Rust")
    } else {
      unsupportedPlan(format, options, description.allColumns, description.partitionColumns, conf)
        .map(_.detail)
    }
  }

  /** Kế hoạch gồm lá đọc luồng đầu vào và toán tử ghi ngay trên nó. */
  def fragment(
      input: Seq[Attribute],
      description: WriteJobDescription,
      write: proto.TextWrite.Builder,
      conf: SQLConf): Array[Byte] = {
    write.addAllDataColumns(
      WriteSerde.positions(description.dataColumns, description).asJava)
    write.addAllPartitionColumns(
      WriteSerde.positions(description.partitionColumns, description).asJava)
    // Mã bucket là cột cuối do Project thêm vào, chia file như một cột partition
    description.bucketSpec.foreach(_ => write.addPartitionColumns(description.allColumns.length))
    write.setMaxRecordsPerFile(math.max(description.maxRecordsPerFile, 0L))

    val leaf = proto.Operator.newBuilder()
      .addAllOutput(WriteSerde.fields(input).asJava)
      .setInput(proto.Input.newBuilder().setIndex(0))
    val root = proto.Operator.newBuilder()
      .addChildren(BucketSerde.addColumn(leaf, description))
      .addAllOutput(WriteSerde.fields(WriteSerde.output(description)).asJava)
      .setTextWrite(write)
    val batchSize = conf.arrowMaxRecordsPerBatch
    proto.PlanFragment.newBuilder()
      .setVersion(PlanSerde.PlanVersion)
      .setRoot(root)
      .setSessionTimeZone(conf.sessionLocalTimeZone)
      .setBatchSize(if (batchSize > 0) batchSize else DefaultBatchSize)
      .build()
      .toByteArray
  }
}
