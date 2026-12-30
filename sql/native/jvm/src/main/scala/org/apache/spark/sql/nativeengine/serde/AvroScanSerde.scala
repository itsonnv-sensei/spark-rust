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

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.util.Locale

import scala.jdk.CollectionConverters._
import scala.util.Try

import org.apache.avro.Schema
import org.apache.avro.generic.GenericDatumReader
import org.apache.avro.io.{DecoderFactory, EncoderFactory}

import org.apache.spark.sql.avro.{AvroFileFormat, AvroOptions}
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, NativeEngineConf, proto}
import org.apache.spark.sql.types._

/** Quyết định engine có tự đọc được bảng Avro không, chỉ nhận AvroFileFormat của sql/core. */
private[sql] object AvroScanSerde {

  // Các tuỳ chọn đổi cách ghép trường hoặc kiểu, có đặt thì để Spark
  private val UnsupportedOptions = Seq(
    "avroSchema",
    "avroSchemaUrl",
    "positionalFieldMatching",
    "recursiveFieldMaxDepth",
    "enableStableIdentifiersForUnionType")

  def handles(scan: FileSourceScanExec): Boolean =
    scan.relation.fileFormat.isInstanceOf[AvroFileFormat]

  /** Lý do Spark phải đọc cả bảng, None nghĩa là engine tự đọc. */
  def unsupportedReason(scan: FileSourceScanExec): Option[Fallback] =
    limitation(scan).map(Fallback(FallbackReason.FILE_SCAN, _))

  private def limitation(scan: FileSourceScanExec): Option[String] = {
    val conf = scan.conf
    val relation = scan.relation
    val keys = relation.options.keySet.map(_.toLowerCase(Locale.ROOT))
    lazy val options = parsedOptions(scan)
    lazy val hasMap = scan.requiredSchema.existsRecursively(_.isInstanceOf[MapType])
    if (!conf.getConf(NativeEngineConf.AVRO_ENABLED)) {
      Some(s"${NativeEngineConf.AVRO_ENABLED.key} đang tắt")
    } else if (relation.fileFormat.getClass != classOf[AvroFileFormat]) {
      Some(s"định dạng ${relation.fileFormat.getClass.getName}")
    } else if (UnsupportedOptions.exists(o => keys.contains(o.toLowerCase(Locale.ROOT)))) {
      Some("tuỳ chọn Avro chưa hỗ trợ")
    } else if (!FileMetadataSerde.supported(scan)) {
      Some("đọc cột _metadata")
    } else if (scan.output.exists(a =>
        CompositeTypes.contains(a.dataType) || TypeSerde.toProto(a).isLeft) ||
        relation.partitionSchema.exists(f => IntervalSerde.hasSpecialType(f.dataType)) ||
        !scan.requiredSchema.forall(f => supported(f.dataType))) {
      Some("đọc cột có kiểu chưa hỗ trợ")
    } else if (scan.requiredSchema.exists(f => hasDefault(f))) {
      Some("cột thêm sau có giá trị mặc định")
    } else if (scan.storageFilters.nonEmpty) {
      Some("storage filter")
    } else if (options.isEmpty) {
      Some("tuỳ chọn Avro không hợp lệ")
    } else if (options.exists(_.ignoreCorruptFiles)) {
      Some("ignoreCorruptFiles đang bật")
    } else if (options.exists(_.ignoreMissingFiles)) {
      Some("ignoreMissingFiles đang bật")
    } else if (options.exists(_.archiveFormatEnabled)) {
      Some("đọc file nén kiểu archive đang bật")
    } else if (scan.useSingleTaskExecution) {
      Some("bị ép chạy trong một task")
    } else if (hasMap && mapHashSeed.isEmpty) {
      Some("không xác định được thứ tự khoá của MAP")
    } else {
      None
    }
  }

  /** None khi tuỳ chọn sai, lúc chạy Spark sẽ báo đúng lỗi. */
  private def parsedOptions(scan: FileSourceScanExec): Option[AvroOptions] = Try {
    val relation = scan.relation
    val hadoopConf =
      relation.sparkSession.sessionState.newHadoopConfWithOptions(relation.options)
    new AvroOptions(relation.options, hadoopConf)
  }.toOption

  private def supported(dataType: DataType): Boolean = dataType match {
    case BooleanType | IntegerType | LongType => true
    case FloatType | DoubleType | BinaryType | DateType => true
    case TimestampType | TimestampNTZType => true
    case _: YearMonthIntervalType | _: DayTimeIntervalType | _: TimeType => true
    case decimal: DecimalType => decimal.scale >= 0
    // Loại CHAR, VARCHAR và chuỗi có collation
    case string if string == StringType => true
    case ArrayType(element, _) => supported(element)
    case MapType(key, value, _) => key == StringType && supported(value)
    case struct: StructType =>
      struct.nonEmpty && struct.forall(f => supported(f.dataType) && !hasDefault(f))
    case _ => false
  }

  private def hasDefault(field: StructField): Boolean =
    field.metadata.contains(ResolveDefaultColumns.EXISTS_DEFAULT_COLUMN_METADATA_KEY)

  /**
   * Thứ tự khoá MAP phụ thuộc hàm băm Utf8 và cỡ HashMap của bản Avro. Dò bằng chính bộ đọc
   * rồi gửi giá trị đầu của phép băm cho Rust.
   */
  private lazy val mapHashSeed: Option[Int] = {
    val probes = Seq(
      Seq("b", "a"),
      // Bảng 4 ô và bảng 16 ô cho thứ tự khác nhau
      Seq("é7", "é0", "é14"),
      Seq("k7", "é", "zz", "a1", "abc", "q", "mmmm"),
      (1 to 13).map(i => "k" * (i % 4 + 1) + i))
    val decoded = probes.map(decodedOrder)
    Seq(0, 1).find(seed => probes.map(hashOrder(_, seed)) == decoded)
  }

  private def decodedOrder(keys: Seq[String]): Seq[String] = {
    val out = new ByteArrayOutputStream()
    val encoder = EncoderFactory.get().binaryEncoder(out, null)
    encoder.writeMapStart()
    encoder.setItemCount(keys.length)
    keys.foreach { key =>
      encoder.startItem()
      encoder.writeString(key)
      encoder.writeInt(0)
    }
    encoder.writeMapEnd()
    encoder.flush()
    val schema = Schema.createMap(Schema.create(Schema.Type.INT))
    val decoder = DecoderFactory.get().binaryDecoder(out.toByteArray, null)
    val map = new GenericDatumReader[AnyRef](schema).read(null, decoder)
    map.asInstanceOf[java.util.Map[AnyRef, AnyRef]].keySet().asScala.toSeq.map(_.toString)
  }

  /** Thứ tự HashMap bắt đầu ở 16 ô, khi không ô nào quá đầy. */
  private def hashOrder(keys: Seq[String], seed: Int): Seq[String] = {
    var capacity = 16
    while (keys.length > capacity * 3 / 4) capacity *= 2
    keys.sortBy { key =>
      val hash = key.getBytes(StandardCharsets.UTF_8).foldLeft(seed)((h, b) => h * 31 + b)
      (hash ^ (hash >>> 16)) & (capacity - 1)
    }
  }

  /** Lá của kế hoạch khi engine tự đọc file. Chỉ gọi khi [[unsupportedReason]] trả None. */
  @scala.annotation.nowarn("cat=deprecation")
  def toProto(scan: FileSourceScanExec): proto.AvroScan = {
    val options = parsedOptions(scan).get
    val builder = proto.AvroScan.newBuilder()
      .setFileColumns(scan.requiredSchema.length)
      .setCaseSensitive(scan.conf.caseSensitiveAnalysis)
      .setIgnoreExtension(options.ignoreExtension)
      .setRebaseCorrected(options.datetimeRebaseModeInRead == "CORRECTED")
      .addAllColumns(scan.requiredSchema.map(f => column(f.name, f.dataType)).asJava)
    val mode = options.datetimeRebaseModeInRead
    RebaseSerde.read(mode, mode).foreach(read => builder.setRebase(read))
    mapHashSeed.foreach(seed => builder.setMapHashSeed(seed))
    builder.build()
  }

  private def column(name: String, dataType: DataType): proto.AvroColumn = {
    val children = dataType match {
      case struct: StructType => struct.map(f => column(f.name, f.dataType))
      case ArrayType(element, _) => Seq(column("element", element))
      case MapType(key, value, _) => Seq(column("key", key), column("value", value))
      case _ => Nil
    }
    val kind = dataType match {
      case BinaryType => proto.AvroColumn.Kind.KIND_BINARY
      case _: StringType => proto.AvroColumn.Kind.KIND_TEXT
      case _: TimeType => proto.AvroColumn.Kind.KIND_TIME
      case _: YearMonthIntervalType => proto.AvroColumn.Kind.KIND_YEAR_MONTH
      case _: DayTimeIntervalType => proto.AvroColumn.Kind.KIND_DAY_TIME
      case _ => proto.AvroColumn.Kind.KIND_PLAIN
    }
    proto.AvroColumn.newBuilder()
      .setName(name)
      .setKind(kind)
      .addAllChildren(children.asJava)
      .build()
  }

  /** Đổi lá ParquetScan giữ chỗ trong kế hoạch thành AvroScan. */
  def replaceLeaf(plan: SerializedPlan, scan: proto.AvroScan): SerializedPlan = {
    def replace(operator: proto.Operator): proto.Operator = {
      if (operator.hasParquetScan) {
        operator.toBuilder.setAvroScan(scan).build()
      } else if (operator.getChildrenCount > 0) {
        operator.toBuilder.setChildren(0, replace(operator.getChildren(0))).build()
      } else {
        operator
      }
    }
    val fragment = plan.fragment.toBuilder.setRoot(replace(plan.fragment.getRoot)).build()
    plan.copy(fragment = fragment)
  }
}
