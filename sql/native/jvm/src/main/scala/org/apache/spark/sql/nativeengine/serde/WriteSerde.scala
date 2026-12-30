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

import org.apache.hadoop.conf.Configuration

import org.apache.spark.SPARK_VERSION_SHORT
import org.apache.spark.sql.SPARK_VERSION_METADATA_KEY
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference}
import org.apache.spark.sql.catalyst.util.RebaseDateTime
import org.apache.spark.sql.execution.datasources.{BasicWriteJobStatsTracker, WriteJobDescription}
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** Đổi cấu hình ghi Parquet của một job sang yêu cầu cho engine Rust. */
private[sql] object WriteSerde {

  // Khoá và giá trị mặc định của parquet-java
  private val RowMetadataKey = "org.apache.spark.sql.parquet.row.metadata"
  private val RowSchemaKey = "org.apache.spark.sql.parquet.row.attributes"
  private val DefaultBatchSize = 10000

  /** Lý do xét được lúc lập kế hoạch, chỉ dựa vào kiểu cột. */
  def unsupportedTypes(
      output: Seq[Attribute],
      partitionColumns: Seq[Attribute]): Option[Fallback] = {
    val partitions = partitionColumns.map(_.exprId).toSet
    val data = output.filterNot(a => partitions.contains(a.exprId))
    if (data.isEmpty) {
      Some(Fallback(FallbackReason.OPERATOR, "ghi Parquet không có cột"))
    } else {
      data.iterator.map(a => unsupportedData(a.dataType))
        .collectFirst { case Some(fallback) => fallback }
        .orElse(partitionColumns.iterator.map(a => unsupportedPartition(a.dataType))
          .collectFirst { case Some(fallback) => fallback })
    }
  }

  private def unsupportedData(dataType: DataType): Option[Fallback] =
    if (dataType.existsRecursively(t => t == NullType ||
        (CompositeTypes.isComposite(t) && !(t.isInstanceOf[VariantType] && plainVariant)))) {
      Some(Fallback(FallbackReason.DATA_TYPE, dataType.catalogString))
    } else {
      TypeSerde.toProto(dataType).left.toOption
    }

  /** Engine chỉ ghi nhóm value, metadata trần, tức khi Spark không shred và không chú thích. */
  private def plainVariant: Boolean = {
    val conf = SQLConf.get
    !conf.getConf(SQLConf.VARIANT_WRITE_SHREDDING_ENABLED) &&
      !conf.getConf(SQLConf.PARQUET_ANNOTATE_VARIANT_LOGICAL_TYPE)
  }

  /** Cấu hình Hadoop của job có thể ghi đè việc chú thích VARIANT của phiên. */
  private def annotatedVariant(description: WriteJobDescription, hadoop: Configuration): Boolean =
    description.dataColumns.exists(_.dataType.existsRecursively(_.isInstanceOf[VariantType])) &&
      !"false".equalsIgnoreCase(hadoop.get(SQLConf.PARQUET_ANNOTATE_VARIANT_LOGICAL_TYPE.key))

  /** Số thực để Spark vì UnsafeRow có thể chuẩn hoá NaN và số 0 âm khi so partition. */
  private[serde] def unsupportedPartition(dataType: DataType): Option[Fallback] = dataType match {
    case collated if CollationSerde.unstable(collated) =>
      Some(Fallback(FallbackReason.COLLATION, collated.sql))
    case BooleanType | ByteType | ShortType | IntegerType | LongType | DateType |
        TimestampType | TimestampNTZType | BinaryType | _: DecimalType | _: StringType =>
      TypeSerde.toProto(dataType).left.toOption
    case other =>
      Some(Fallback(FallbackReason.DATA_TYPE, s"cột partition ${other.catalogString}"))
  }

  /** Lý do chỉ biết được khi job đã chuẩn bị xong cấu hình. None nghĩa là Rust ghi được. */
  def unsupportedReason(description: WriteJobDescription, conf: SQLConf): Option[String] = {
    val hadoop = description.serializableHadoopConf.value
    val codec = compressionName(hadoop)
    val writer = Option(hadoop.get("parquet.writer.version"))
    val timestamp = hadoop.get(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key)
    val rebaseModes = Seq(
      conf.getConf(SQLConf.PARQUET_REBASE_MODE_IN_WRITE),
      conf.getConf(SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE))
    val badFieldId = hadoop.getBoolean(SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key, false) &&
      ParquetWriteOptions.fieldIds(description.dataColumns).isEmpty
    if (!description.statsTrackers.forall(_.getClass == classOf[BasicWriteJobStatsTracker])) {
      Some("bộ thống kê ghi cần đọc từng dòng")
    } else if (!BucketSerde.supported(description)) {
      Some("biểu thức bucket chưa tính được bằng Rust")
    } else if (rebaseModes.exists(_.toString == LegacyBehaviorPolicy.LEGACY.toString)) {
      Some("chế độ rebase LEGACY")
    } else if (compression(codec).isEmpty) {
      Some(s"kiểu nén $codec")
    } else if (writer.exists(v => v != "PARQUET_1_0" && v != "v1")) {
      Some("parquet.writer.version khác v1")
    } else if (timestampType(timestamp).isEmpty) {
      // Cấu hình viết thường tới đây còn nguyên, Spark báo lỗi nên để Spark ghi
      Some(s"kiểu timestamp $timestamp")
    } else if (hadoop.get("parquet.crypto.factory.class") != null) {
      Some("mã hoá Parquet")
    } else if (badFieldId) {
      Some("field ID không phải số nguyên 32 bit")
    } else if (annotatedVariant(description, hadoop)) {
      Some("VARIANT được chú thích trong schema Parquet")
    } else {
      ParquetWriteOptions.unsupportedKey(hadoop).map(key => s"cấu hình $key")
    }
  }

  private def compressionName(hadoop: Configuration): String =
    hadoop.get("parquet.compression", "UNCOMPRESSED").toUpperCase(Locale.ROOT)

  private def compression(name: String): Option[proto.ParquetCompression] = name match {
    case "UNCOMPRESSED" => Some(proto.ParquetCompression.PARQUET_COMPRESSION_UNCOMPRESSED)
    case "SNAPPY" => Some(proto.ParquetCompression.PARQUET_COMPRESSION_SNAPPY)
    case "GZIP" => Some(proto.ParquetCompression.PARQUET_COMPRESSION_GZIP)
    case "ZSTD" => Some(proto.ParquetCompression.PARQUET_COMPRESSION_ZSTD)
    case _ => None
  }

  private def timestampType(name: String): Option[proto.ParquetTimestampType] = name match {
    case "INT96" => Some(proto.ParquetTimestampType.PARQUET_TIMESTAMP_TYPE_INT96)
    case "TIMESTAMP_MICROS" => Some(proto.ParquetTimestampType.PARQUET_TIMESTAMP_TYPE_MICROS)
    case "TIMESTAMP_MILLIS" => Some(proto.ParquetTimestampType.PARQUET_TIMESTAMP_TYPE_MILLIS)
    case _ => None
  }

  /** Cây tên và tính null theo schema Spark, Arrow trong Rust không giữ hai thông tin này. */
  private def writeColumn(
      name: String,
      dataType: DataType,
      nullable: Boolean): proto.ParquetWriteColumn = {
    val children = dataType match {
      case ArrayType(element, containsNull) =>
        Seq(writeColumn("element", element, containsNull))
      case MapType(key, value, valueContainsNull) =>
        Seq(writeColumn("key", key, false), writeColumn("value", value, valueContainsNull))
      case StructType(fields) =>
        fields.toSeq.map(f => writeColumn(f.name, f.dataType, f.nullable))
      case _: VariantType =>
        Seq(writeColumn("value", BinaryType, false), writeColumn("metadata", BinaryType, false))
      case _ => Nil
    }
    val column = proto.ParquetWriteColumn.newBuilder()
      .setName(name)
      .setNullable(nullable)
      .setUtf8(dataType.isInstanceOf[StringType])
      .addAllChildren(children.asJava)
    dataType match {
      case time: TimeType => column.setTimePrecision(time.precision).build()
      case _ => column.build()
    }
  }

  /** Vị trí trong đầu vào, khớp theo exprId như UnsafeProjection của Spark. */
  private[serde] def positions(
      columns: Seq[Attribute],
      description: WriteJobDescription): Seq[Integer] =
    columns.map { column =>
      Int.box(description.allColumns.indexWhere(_.exprId == column.exprId))
    }

  /** Chỉ gọi khi [[unsupportedReason]] trả None. */
  private def parquetWrite(
      description: WriteJobDescription,
      conf: SQLConf): proto.ParquetWrite = {
    val hadoop = description.serializableHadoopConf.value
    val write = proto.ParquetWrite.newBuilder()
    description.dataColumns.foreach { column =>
      write.addColumns(writeColumn(column.name, column.dataType, column.nullable))
    }
    write.addAllDataColumns(positions(description.dataColumns, description).asJava)
    write.addAllPartitionColumns(positions(description.partitionColumns, description).asJava)
    // Mã bucket là cột cuối do Project thêm vào, chia file như một cột partition
    description.bucketSpec.foreach(_ => write.addPartitionColumns(description.allColumns.length))
    // Metadata trong footer như ParquetWriteSupport.init
    Seq(
      SPARK_VERSION_METADATA_KEY -> SPARK_VERSION_SHORT,
      RowMetadataKey -> hadoop.get(RowSchemaKey)).foreach { case (key, value) =>
      write.addMetadata(proto.ParquetKeyValue.newBuilder().setKey(key).setValue(value))
    }
    val codec = compression(compressionName(hadoop)).get
    write.setCompression(codec)
    if (codec == proto.ParquetCompression.PARQUET_COMPRESSION_ZSTD) {
      write.setCompressionLevel(hadoop.getInt("parquet.compression.codec.zstd.level", 3))
    } else if (codec == proto.ParquetCompression.PARQUET_COMPRESSION_GZIP) {
      write.setCompressionLevel(6)
    }
    write.setTimestampType(
      timestampType(hadoop.get(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key)).get)
    // Cờ này cũng quyết định tên nhóm của ARRAY và MAP
    write.setLegacyDecimal(hadoop.get(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key).toBoolean)

    val exception = LegacyBehaviorPolicy.EXCEPTION.toString
    if (conf.getConf(SQLConf.PARQUET_REBASE_MODE_IN_WRITE).toString == exception) {
      write.setMinDate(RebaseDateTime.lastSwitchGregorianDay)
      write.setMinTimestamp(RebaseDateTime.lastSwitchGregorianTs)
    }
    if (conf.getConf(SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE).toString == exception) {
      write.setMinInt96(RebaseDateTime.lastSwitchGregorianTs)
    }

    ParquetWriteOptions.addTo(write, hadoop)
    if (hadoop.getBoolean(SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key, false)) {
      ParquetWriteOptions.fieldIds(description.dataColumns)
        .foreach(ids => write.addAllFieldIds(ids.asJava))
    }
    val truncate = hadoop.getInt("parquet.statistics.truncate.length", Int.MaxValue)
    write
      .setBlockSize(hadoop.getLong("parquet.block.size", 128L * 1024 * 1024))
      .setBlockRows(hadoop.getLong("parquet.block.row.count.limit", Int.MaxValue))
      .setPageSize(hadoop.getLong("parquet.page.size", 1024L * 1024))
      .setPageRows(hadoop.getLong("parquet.page.row.count.limit", 20000))
      .setDictionaryPageSize(hadoop.getLong("parquet.dictionary.page.size", 1024L * 1024))
      .setDictionary(hadoop.getBoolean("parquet.enable.dictionary", true))
      .setStatisticsTruncate(if (truncate == Int.MaxValue) 0 else truncate)
      .setColumnIndexTruncate(hadoop.getInt("parquet.columnindex.truncate.length", 64))
      .setMaxRecordsPerFile(math.max(description.maxRecordsPerFile, 0L))
      .build()
  }

  /** Đầu ra của toán tử ghi: bốn cột điều khiển rồi các cột partition. */
  def output(description: WriteJobDescription): Seq[Attribute] =
    Seq(
      AttributeReference("file", IntegerType)(),
      AttributeReference("data", BinaryType)(),
      AttributeReference("rows", LongType)(),
      AttributeReference("status", IntegerType)()) ++
      // Dòng dữ liệu để trống các cột này nên phải cho null
      description.partitionColumns.map(_.withNullability(true)) ++
      BucketSerde.column(description)

  /** Kế hoạch gồm lá đọc luồng đầu vào và toán tử ghi ngay trên nó. */
  def fragment(
      input: Seq[Attribute],
      description: WriteJobDescription,
      conf: SQLConf): Array[Byte] = {
    val leaf = proto.Operator.newBuilder()
      .addAllOutput(fields(input).asJava)
      .setInput(proto.Input.newBuilder().setIndex(0))
    val root = proto.Operator.newBuilder()
      .addChildren(BucketSerde.addColumn(leaf, description))
      .addAllOutput(fields(output(description)).asJava)
      .setParquetWrite(parquetWrite(description, conf))
    val batchSize = conf.arrowMaxRecordsPerBatch
    proto.PlanFragment.newBuilder()
      .setVersion(PlanSerde.PlanVersion)
      .setRoot(root)
      .setSessionTimeZone(conf.sessionLocalTimeZone)
      .setBatchSize(if (batchSize > 0) batchSize else DefaultBatchSize)
      .build()
      .toByteArray
  }

  private[serde] def fields(attributes: Seq[Attribute]): Seq[proto.Field] =
    attributes.map { attribute =>
      TypeSerde.toProto(attribute).fold(
        fallback => throw new IllegalStateException(s"Kiểu chưa hỗ trợ: ${fallback.detail}"),
        identity)
    }
}
