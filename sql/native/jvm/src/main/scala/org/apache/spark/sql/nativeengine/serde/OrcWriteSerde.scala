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
import java.util.TimeZone

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.google.protobuf.ByteString
import org.apache.hadoop.conf.Configuration
import org.apache.orc.TypeDescription
import org.apache.orc.TypeDescription.Category

import org.apache.spark.{SPARK_VERSION_SHORT, SparkException}
import org.apache.spark.sql.SPARK_VERSION_METADATA_KEY
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.util.RebaseDateTime
import org.apache.spark.sql.execution.datasources.{BasicWriteJobStatsTracker, FileFormat}
import org.apache.spark.sql.execution.datasources.WriteJobDescription
import org.apache.spark.sql.execution.datasources.orc.{OrcFileFormat, OrcOptions, OrcUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** Đổi cấu hình ghi ORC của một job sang yêu cầu cho engine Rust. */
private[sql] object OrcWriteSerde {

  private val DefaultBatchSize = 10000
  // Giá trị mặc định của OrcConf
  private val DefaultStripeSize = 64L * 1024 * 1024
  private val DefaultBlockSize = 256L * 1024
  private val DefaultStride = 10000L
  // Số của CompressionKind trong orc_proto
  private val Codecs = Map("NONE" -> 0, "ZLIB" -> 1, "SNAPPY" -> 2, "LZ4" -> 4, "ZSTD" -> 5)
  private val CompressKey = "orc.compress"
  private val StripeSizeKey = "orc.stripe.size"
  private val BlockSizeKey = "orc.compress.size"
  private val StrideKey = "orc.row.index.stride"
  private val ThresholdKey = "orc.dictionary.key.threshold"

  def handles(format: FileFormat): Boolean = {
    val owner: Class[_] = format.getClass
    owner == classOf[OrcFileFormat]
  }

  /** Kích thước đã đọc từ cấu hình Hadoop. */
  private case class Sizes(codec: Int, stripe: Long, block: Long, stride: Long)

  // Bảng mà Spark dùng để đổi thời điểm sang lịch lai trước khi ghi
  private lazy val rebaseTables =
    RebaseDateTime.loadRebaseRecords("gregorian-julian-rebase-micros.json")

  /** Engine đổi lịch được cho TIMESTAMP ở múi giờ của JVM. */
  private def knownZone: Boolean = {
    val zone = TimeZone.getDefault
    zone.toZoneId.getRules.isFixedOffset || rebaseTables.contains(zone.getID)
  }

  private def supported(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
        BinaryType | DateType | TimestampNTZType => true
    case TimestampType => knownZone
    case _: CharType | _: VarcharType => false
    case _: StringType => true
    case d: DecimalType => d.scale >= 0
    case _: YearMonthIntervalType | _: DayTimeIntervalType | _: TimeType => true
    case ArrayType(element, _) => supported(element)
    case MapType(key, value, _) => supported(key) && supported(value)
    case StructType(fields) => fields.nonEmpty && fields.forall(f => supported(f.dataType))
    case _ => false
  }

  /** Lý do xét được lúc lập kế hoạch. */
  def unsupportedPlan(
      options: Map[String, String],
      output: Seq[Attribute],
      partitionColumns: Seq[Attribute],
      conf: SQLConf): Option[Fallback] = {
    def reason(detail: String) = Some(Fallback(FallbackReason.OPERATOR, detail))
    val partitions = partitionColumns.map(_.exprId).toSet
    val data = output.filterNot(a => partitions.contains(a.exprId))
    val codec = try {
      Some(new OrcOptions(options, conf).compressionCodec)
    } catch {
      // Tuỳ chọn sai thì để Spark tự báo lỗi
      case NonFatal(_) => None
    }
    if (data.isEmpty) {
      reason("ghi ORC không có cột")
    } else if (!codec.exists(Codecs.contains)) {
      reason(s"ghi ORC: kiểu nén ${codec.getOrElse("không hợp lệ")}")
    } else {
      data.find(a => !supported(a.dataType))
        .map(a => Fallback(FallbackReason.DATA_TYPE, a.dataType.catalogString))
        .orElse(partitionColumns.iterator
          .map(a => WriteSerde.unsupportedPartition(a.dataType))
          .collectFirst { case Some(fallback) => fallback })
    }
  }

  /** Lý do xét khi job đã chuẩn bị xong. None nghĩa là Rust ghi được. */
  def unsupportedReason(
      options: Map[String, String],
      description: WriteJobDescription,
      conf: SQLConf): Option[String] = {
    if (!description.statsTrackers.forall(_.getClass == classOf[BasicWriteJobStatsTracker])) {
      Some("bộ thống kê ghi cần đọc từng dòng")
    } else if (!BucketSerde.supported(description)) {
      Some("biểu thức bucket chưa tính được bằng Rust")
    } else {
      unsupportedPlan(options, description.allColumns, description.partitionColumns, conf)
        .map(_.detail)
        .orElse(sizes(description.serializableHadoopConf.value).left.toOption)
    }
  }

  /** Bloom filter, mã hoá và mọi cấu hình ORC khác ngoài bốn khoá đã biết đều để Spark. */
  private def sizes(hadoop: Configuration): Either[String, Sizes] = {
    val known = Set(CompressKey, StripeSizeKey, BlockSizeKey, StrideKey)
    val unknown = hadoop.iterator().asScala.map(_.getKey).find { key =>
      (key.startsWith("orc.") || key.startsWith("hive.exec.orc.")) && !known.contains(key) &&
        !(key == ThresholdKey && hadoop.get(key).trim == "0.8")
    }
    def number(key: String, default: Long): Option[Long] =
      Option(hadoop.get(key)).fold(Option(default))(_.trim.toLongOption)

    val codec = Option(hadoop.get(CompressKey)).flatMap(Codecs.get)
    val stripe = number(StripeSizeKey, DefaultStripeSize).filter(_ > 0)
    val block = number(BlockSizeKey, DefaultBlockSize).filter(s => s > 0 && s < (1L << 23))
    // ORC yêu cầu bước chỉ mục từ 1000 trở lên, 0 là không ghi chỉ mục
    val stride = number(StrideKey, DefaultStride)
      .filter(s => s == 0 || (s >= 1000 && s <= Int.MaxValue))
    unknown match {
      case Some(key) => Left(s"cấu hình $key")
      case None =>
        (for (c <- codec; s <- stripe; b <- block; r <- stride) yield Sizes(c, s, b, r))
          .toRight("cấu hình ghi ORC không hợp lệ")
    }
  }

  /** Cây kiểu lấy từ chính TypeDescription mà Spark dựng nên trùng tên và thuộc tính. */
  private def writeType(description: TypeDescription): proto.OrcWriteType = {
    val category = description.getCategory
    val kind = category match {
      case Category.BOOLEAN => 0
      case Category.BYTE => 1
      case Category.SHORT => 2
      case Category.INT => 3
      case Category.LONG => 4
      case Category.FLOAT => 5
      case Category.DOUBLE => 6
      case Category.STRING => 7
      case Category.BINARY => 8
      case Category.TIMESTAMP => 9
      case Category.LIST => 10
      case Category.MAP => 11
      case Category.STRUCT => 12
      case Category.DECIMAL => 14
      case Category.DATE => 15
      case other => throw SparkException.internalError(s"Kiểu ORC chưa ghi được: $other")
    }
    val builder = proto.OrcWriteType.newBuilder().setKind(kind)
    if (category == Category.STRUCT) {
      builder.addAllFieldNames(description.getFieldNames)
    }
    if (category == Category.DECIMAL) {
      builder.setPrecision(description.getPrecision).setScale(description.getScale)
    }
    description.getAttributeNames.asScala.foreach { name =>
      builder.addAttributes(proto.OrcAttribute.newBuilder()
        .setKey(name)
        .setValue(description.getAttributeValue(name)))
    }
    // Kiểu lá trả null thay vì danh sách rỗng
    Option(description.getChildren).foreach(_.asScala.foreach { child =>
      builder.addChildren(writeType(child))
    })
    builder.build()
  }

  /** Chỉ gọi khi [[unsupportedReason]] trả None. */
  private def orcWrite(description: WriteJobDescription): proto.OrcWrite = {
    val settings = sizes(description.serializableHadoopConf.value)
      .fold(detail => throw SparkException.internalError(detail), identity)
    val schema = TextWriteSerde.dataSchema(description.dataColumns)
    val zone = TimeZone.getDefault.getID
    val write = proto.OrcWrite.newBuilder()
      .addAllDataColumns(WriteSerde.positions(description.dataColumns, description).asJava)
      .addAllPartitionColumns(
        WriteSerde.positions(description.partitionColumns, description).asJava)
      .setMaxRecordsPerFile(math.max(description.maxRecordsPerFile, 0L))
      .setCompression(settings.codec)
      .setCompressionBlockSize(settings.block)
      .setStripeSize(settings.stripe)
      .setRowIndexStride(settings.stride.toInt)
      .setSchema(writeType(OrcUtils.orcTypeDescription(schema)))
      // Như OrcUtils.addSparkVersionMetadata
      .addMetadata(proto.OrcUserMetadata.newBuilder()
        .setName(SPARK_VERSION_METADATA_KEY)
        .setValue(ByteString.copyFrom(SPARK_VERSION_SHORT.getBytes(UTF_8))))
      .setJvmTimeZone(zone)
    // Mã bucket là cột cuối do Project thêm vào, chia file như một cột partition
    description.bucketSpec.foreach(_ => write.addPartitionColumns(description.allColumns.length))
    if (schema.existsRecursively(_ == TimestampType)) {
      write.setZone(TimeZoneSerde.rules(zone))
      if (!TimeZone.getDefault.toZoneId.getRules.isFixedOffset) {
        val table = rebaseTables(zone)
        table.switches.foreach(write.addRebaseSwitches(_))
        table.diffs.foreach(write.addRebaseDiffs(_))
      }
    }
    write.build()
  }

  /** Kế hoạch gồm lá đọc luồng đầu vào và toán tử ghi ngay trên nó. */
  def fragment(
      input: Seq[Attribute],
      description: WriteJobDescription,
      conf: SQLConf): Array[Byte] = {
    val leaf = proto.Operator.newBuilder()
      .addAllOutput(WriteSerde.fields(input).asJava)
      .setInput(proto.Input.newBuilder().setIndex(0))
    val root = proto.Operator.newBuilder()
      .addChildren(BucketSerde.addColumn(leaf, description))
      .addAllOutput(WriteSerde.fields(WriteSerde.output(description)).asJava)
      .setOrcWrite(orcWrite(description))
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
