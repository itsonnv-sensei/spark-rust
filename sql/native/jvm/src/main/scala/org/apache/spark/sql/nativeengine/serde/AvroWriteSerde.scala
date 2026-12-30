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
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Locale

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.google.protobuf.ByteString
import org.apache.avro.Schema
import org.apache.avro.file.{CodecFactory, DataFileWriter}
import org.apache.avro.generic.GenericDatumWriter
import org.apache.avro.mapreduce.AvroJob

import org.apache.spark.{SPARK_VERSION_SHORT, SparkException, SparkRuntimeException}
import org.apache.spark.sql.SPARK_VERSION_METADATA_KEY
import org.apache.spark.sql.avro.{AvroFileFormat, AvroOptions, SchemaConverters}
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.util.RebaseDateTime
import org.apache.spark.sql.errors.DataTypeErrors.toSQLId
import org.apache.spark.sql.execution.datasources.{BasicWriteJobStatsTracker, FileFormat}
import org.apache.spark.sql.execution.datasources.WriteJobDescription
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, proto}
import org.apache.spark.sql.types._

/** Đổi cấu hình ghi Avro của một job sang yêu cầu cho engine Rust. */
private[sql] object AvroWriteSerde {

  private val DefaultBatchSize = 10000
  // Giá trị mặc định của DataFileConstants và CodecFactory trong Avro
  private val DefaultSyncInterval = 64000
  private val DefaultDeflateLevel = -1
  private val DefaultZstdLevel = 3
  // Khoá cấu hình Hadoop của avro-mapred
  private val SyncIntervalKey = "avro.mapred.sync.interval"
  private val DeflateLevelKey = "avro.mapred.deflate.level"
  private val ZstdLevelKey = "avro.mapred.zstd.level"
  private val DataModelKey = "avro.serialization.data.model"
  private val CompressKey = "mapreduce.output.fileoutputformat.compress"
  // Tuỳ chọn đưa schema riêng, đã viết thường
  private val SchemaOptions = Seq("avroschema", "avroschemaurl")

  /** Cấu hình đã đọc từ job, codecName là tên ghi trong tiêu đề file. */
  private case class Settings(
      schema: Schema,
      codecName: String,
      codec: proto.AvroCodec,
      level: Int,
      syncInterval: Int)

  def handles(format: FileFormat): Boolean = {
    val owner: Class[_] = format.getClass
    owner == classOf[AvroFileFormat]
  }

  private def supported(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
        BinaryType | DateType | TimestampType | TimestampNTZType => true
    case _: CharType | _: VarcharType => false
    case _: StringType => true
    case d: DecimalType => d.scale >= 0 && d.scale <= d.precision
    case _: YearMonthIntervalType | _: DayTimeIntervalType | _: TimeType => true
    case ArrayType(element, _) => supported(element)
    // Spark chỉ ghi được MAP có khoá là chuỗi
    case MapType(key, value, _) =>
      key.isInstanceOf[StringType] && supported(key) && supported(value)
    // Trùng tên khi bỏ hoa thường thì AvroSerializer báo lỗi, để Spark ghi
    case StructType(fields) =>
      fields.nonEmpty && fields.forall(f => supported(f.dataType)) &&
        (SQLConf.get.caseSensitiveAnalysis ||
          fields.map(_.name.toLowerCase(Locale.ROOT)).distinct.length == fields.length)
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
    val keys = options.keys.map(_.toLowerCase(Locale.ROOT)).toSet
    val rebase = conf.getConf(SQLConf.AVRO_REBASE_MODE_IN_WRITE).toString
    if (data.isEmpty) {
      reason("ghi Avro không có cột")
    } else if (SchemaOptions.exists(keys.contains)) {
      reason("ghi Avro theo schema do người dùng đưa")
    } else if (rebase == LegacyBehaviorPolicy.LEGACY.toString) {
      reason("ghi Avro: chế độ rebase LEGACY")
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
        .orElse(settings(options, description).left.toOption)
    }
  }

  /** Đọc cấu hình mà AvroUtils.prepareWrite đã đặt vào job. */
  private def settings(
      options: Map[String, String],
      description: WriteJobDescription): Either[String, Settings] = try {
    val hadoop = description.serializableHadoopConf.value
    val parsed = new AvroOptions(options, hadoop)
    val schema = AvroJob.getOutputKeySchema(hadoop)
    val expected = SchemaConverters.toAvroType(
      TextWriteSerde.dataSchema(description.dataColumns),
      nullable = false,
      parsed.recordName,
      parsed.recordNamespace)
    // Như AvroKeyOutputFormat.getCompressionCodec
    val name = if (hadoop.getBoolean(CompressKey, false)) {
      hadoop.get(AvroJob.CONF_OUTPUT_CODEC)
    } else {
      "null"
    }
    val codec = name match {
      case "null" => Some((proto.AvroCodec.AVRO_CODEC_NULL, 0))
      case "deflate" =>
        val level = hadoop.getInt(DeflateLevelKey, DefaultDeflateLevel)
        Option.when(level >= -1 && level <= 9)((proto.AvroCodec.AVRO_CODEC_DEFLATE, level))
      case "snappy" => Some((proto.AvroCodec.AVRO_CODEC_SNAPPY, 0))
      case "zstandard" =>
        val level = hadoop.getInt(ZstdLevelKey, DefaultZstdLevel)
        Option.when(level <= 22)((proto.AvroCodec.AVRO_CODEC_ZSTANDARD, level))
      case _ => None
    }
    val interval = hadoop.getInt(SyncIntervalKey, DefaultSyncInterval)
    if (hadoop.get(DataModelKey) != null) {
      Left("ghi Avro: mô hình dữ liệu riêng")
    } else if (schema != expected) {
      Left("ghi Avro: schema khác schema Spark tự dựng")
    } else if (interval < 32 || interval > (1 << 30)) {
      // DataFileWriter.setSyncInterval tự báo lỗi
      Left(s"ghi Avro: $SyncIntervalKey không hợp lệ")
    } else {
      codec
        .map { case (kind, level) => Settings(schema, name, kind, level, interval) }
        .toRight(s"ghi Avro: kiểu nén $name")
    }
  } catch {
    case NonFatal(e) => Left(s"cấu hình ghi Avro không hợp lệ: ${e.getMessage}")
  }

  /** Tiêu đề do chính DataFileWriter ghi nên thứ tự metadata giống Spark. */
  private def header(settings: Settings): Array[Byte] = {
    val out = new ByteArrayOutputStream()
    val writer = new DataFileWriter[AnyRef](new GenericDatumWriter[AnyRef](settings.schema))
    writer.setMeta(SPARK_VERSION_METADATA_KEY, SPARK_VERSION_SHORT)
    writer.setCodec(CodecFactory.fromString(settings.codecName))
    writer.setSyncInterval(settings.syncInterval)
    writer.create(settings.schema, out)
    writer.close()
    out.toByteArray
  }

  /** Cây kiểu đi song song với schema Avro, union luôn có nhánh null đứng sau. */
  private def writeType(dataType: DataType, schema: Schema): proto.AvroWriteType.Builder = {
    import proto.AvroWriteType.Kind._
    val nullable = schema.getType == Schema.Type.UNION
    val value = if (nullable) schema.getTypes.get(0) else schema
    val builder = proto.AvroWriteType.newBuilder().setNullable(nullable)
    dataType match {
      case BooleanType => builder.setKind(KIND_BOOLEAN)
      case ByteType | ShortType | IntegerType | _: YearMonthIntervalType =>
        builder.setKind(KIND_INT)
      case LongType | TimestampNTZType | _: DayTimeIntervalType => builder.setKind(KIND_LONG)
      case FloatType => builder.setKind(KIND_FLOAT)
      case DoubleType => builder.setKind(KIND_DOUBLE)
      case _: DecimalType => builder.setKind(KIND_DECIMAL).setSize(value.getFixedSize)
      case _: StringType | BinaryType => builder.setKind(KIND_BYTES)
      case _: TimeType => builder.setKind(KIND_TIME)
      case DateType => builder.setKind(KIND_DATE)
      case TimestampType => builder.setKind(KIND_TIMESTAMP)
      case ArrayType(element, _) =>
        builder.setKind(KIND_ARRAY).addChildren(writeType(element, value.getElementType))
      case MapType(_, valueType, _) =>
        builder.setKind(KIND_MAP).addChildren(writeType(valueType, value.getValueType))
      case StructType(fields) =>
        builder.setKind(KIND_STRUCT)
        fields.zip(value.getFields.asScala).foreach { case (field, avro) =>
          val child = writeType(field.dataType, avro.schema())
          // Chỉ trường không cho null mới cần tên và schema để dựng lỗi
          if (!child.getNullable) {
            child.setFieldName(avro.name()).setFieldSchema(avro.schema().toString)
          }
          builder.addChildren(child)
        }
        builder
      case other =>
        throw SparkException.internalError(s"Kiểu chưa ghi được vào Avro: $other")
    }
  }

  /** Chỉ gọi khi [[unsupportedReason]] trả None. */
  private def avroWrite(
      options: Map[String, String],
      description: WriteJobDescription,
      conf: SQLConf): proto.AvroWrite = {
    val chosen = settings(options, description)
      .fold(detail => throw SparkException.internalError(detail), identity)
    val columns = TextWriteSerde.dataSchema(description.dataColumns)
    val write = proto.AvroWrite.newBuilder()
      .setSchema(writeType(columns, chosen.schema))
      .addAllDataColumns(WriteSerde.positions(description.dataColumns, description).asJava)
      .addAllPartitionColumns(
        WriteSerde.positions(description.partitionColumns, description).asJava)
      .setMaxRecordsPerFile(math.max(description.maxRecordsPerFile, 0L))
      .setHeader(ByteString.copyFrom(header(chosen)))
      .setCodec(chosen.codec)
      .setLevel(chosen.level)
      .setSyncInterval(chosen.syncInterval)
    // Mã bucket là cột cuối do Project thêm vào, chia file như một cột partition
    description.bucketSpec.foreach(_ => write.addPartitionColumns(description.allColumns.length))
    val rebase = conf.getConf(SQLConf.AVRO_REBASE_MODE_IN_WRITE).toString
    if (rebase == LegacyBehaviorPolicy.EXCEPTION.toString) {
      write.setMinDate(RebaseDateTime.lastSwitchGregorianDay)
      write.setMinTimestamp(RebaseDateTime.lastSwitchGregorianTs)
    }
    write.build()
  }

  /** Kế hoạch gồm lá đọc luồng đầu vào và toán tử ghi ngay trên nó. */
  def fragment(
      input: Seq[Attribute],
      options: Map[String, String],
      description: WriteJobDescription,
      conf: SQLConf): Array[Byte] = {
    val leaf = proto.Operator.newBuilder()
      .addAllOutput(WriteSerde.fields(input).asJava)
      .setInput(proto.Input.newBuilder().setIndex(0))
    val root = proto.Operator.newBuilder()
      .addChildren(BucketSerde.addColumn(leaf, description))
      .addAllOutput(WriteSerde.fields(WriteSerde.output(description)).asJava)
      .setAvroWrite(avroWrite(options, description, conf))
    val batchSize = conf.arrowMaxRecordsPerBatch
    proto.PlanFragment.newBuilder()
      .setVersion(PlanSerde.PlanVersion)
      .setRoot(root)
      .setSessionTimeZone(conf.sessionLocalTimeZone)
      .setBatchSize(if (batchSize > 0) batchSize else DefaultBatchSize)
      .build()
      .toByteArray
  }

  /** Dựng đúng lỗi của AvroSerializer từ tên và schema trường do Rust trả về. */
  def nullFieldError(data: Array[Byte]): SparkRuntimeException = {
    val parts = new String(data, UTF_8).split("\n", 2)
    new SparkRuntimeException(
      errorClass = "AVRO_CANNOT_WRITE_NULL_FIELD",
      messageParameters = Map("name" -> toSQLId(parts(0)), "dataType" -> parts(1)))
  }
}
