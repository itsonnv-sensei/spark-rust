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

import java.util.TimeZone

import scala.jdk.CollectionConverters._
import scala.util.Try

import org.apache.orc.{OrcConf, TypeDescription}

import org.apache.spark.sql.catalyst.FileSourceOptions
import org.apache.spark.sql.catalyst.expressions.{AttributeSet, Expression, InSet, Literal}
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.orc.{OrcFileFormat, OrcUtils}
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, NativeEngineConf, proto}
import org.apache.spark.sql.types._

/** Quyết định engine có tự đọc được bảng ORC không, chỉ nhận OrcFileFormat của sql/core. */
private[sql] object OrcScanSerde {

  // Các cài đặt đổi cách thư viện ORC đọc file, có đặt thì để Spark
  private val ReaderKeys = Seq(
    "orc.proleptic.gregorian",
    "orc.proleptic.gregorian.default",
    "orc.skip.corrupt.data",
    "hive.exec.orc.skip.corrupt.data",
    "orc.tolerate.missing.schema",
    "hive.exec.orc.tolerate.missing.schema",
    "orc.max.file.length")

  def handles(scan: FileSourceScanExec): Boolean =
    scan.relation.fileFormat.isInstanceOf[OrcFileFormat]

  /** Lý do Spark phải đọc cả bảng, None nghĩa là engine tự đọc. */
  def unsupportedReason(scan: FileSourceScanExec): Option[Fallback] =
    limitation(scan).map(Fallback(FallbackReason.FILE_SCAN, _))

  private def limitation(scan: FileSourceScanExec): Option[String] = {
    val conf = scan.conf
    val relation = scan.relation
    lazy val options = new FileSourceOptions(relation.options)
    lazy val hadoopConf =
      relation.sparkSession.sessionState.newHadoopConfWithOptions(relation.options)
    if (!conf.getConf(NativeEngineConf.ORC_ENABLED)) {
      Some(s"${NativeEngineConf.ORC_ENABLED.key} đang tắt")
    } else if (relation.fileFormat.getClass != classOf[OrcFileFormat]) {
      Some(s"định dạng ${relation.fileFormat.getClass.getName}")
    } else if (!FileMetadataSerde.supported(scan)) {
      Some("đọc cột _metadata")
    } else if (scan.output.exists(a =>
        CompositeTypes.contains(a.dataType) || TypeSerde.toProto(a).isLeft) ||
        relation.partitionSchema.exists(f => IntervalSerde.hasSpecialType(f.dataType)) ||
        !scan.requiredSchema.forall(f =>
          f.dataType.isInstanceOf[TimeType] || supported(f.dataType))) {
      Some("đọc cột có kiểu chưa hỗ trợ")
    } else if (!parsesReadSchema(scan)) {
      Some("thư viện ORC không đọc được lược đồ có collation")
    } else if (relation.dataSchema.exists(f => hasNanos(f.dataType))) {
      Some("bảng có TIMESTAMP nano giây")
    } else if (scan.requiredSchema.exists(f =>
        hasDefault(f) && TypeSerde.atomic(f.dataType).isLeft)) {
      Some("giá trị mặc định có kiểu chưa hỗ trợ")
    } else if (conf.orcFilterPushDown && scan.dataFilters.exists(comparesSpecial)) {
      Some("điều kiện so sánh với NaN hoặc -0.0")
    } else if (scan.requiredSchema.exists(
        f => !relation.dataSchema.fieldNames.contains(f.name))) {
      Some("cột cần đọc không có trong lược đồ của bảng")
    } else if (scan.storageFilters.nonEmpty) {
      Some("storage filter")
    } else if (options.ignoreCorruptFiles) {
      Some("ignoreCorruptFiles đang bật")
    } else if (options.ignoreMissingFiles) {
      Some("ignoreMissingFiles đang bật")
    } else if (options.archiveFormatEnabled) {
      Some("đọc file nén kiểu archive đang bật")
    } else if (scan.useSingleTaskExecution) {
      Some("bị ép chạy trong một task")
    } else {
      ReaderKeys.find(hadoopConf.get(_) != null).map(key => s"có đặt $key")
    }
  }

  private def supported(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => true
    case FloatType | DoubleType | BinaryType | DateType => true
    case TimestampType | TimestampNTZType => true
    case _: YearMonthIntervalType | _: DayTimeIntervalType => true
    case decimal: DecimalType => decimal.scale >= 0
    // Nhận mọi collation vì chỉ chép byte, loại CHAR và VARCHAR
    case s: StringType => StringHelper.isPlainString(s)
    case ArrayType(element, _) => supported(element)
    case MapType(key, value, _) => supported(key) && supported(value)
    case struct: StructType =>
      struct.nonEmpty && struct.forall(f => supported(f.dataType) && !hasDefault(f))
    case _ => false
  }

  /** Spark gửi lược đồ đọc cho ORC dạng chuỗi, thư viện ORC có thể không hiểu chữ collate. */
  private def parsesReadSchema(scan: FileSourceScanExec): Boolean = {
    val schema = StructType(scan.requiredSchema.fields ++ scan.relation.partitionSchema.fields)
    !schema.catalogString.contains(" collate ") ||
      Try(TypeDescription.fromString(OrcUtils.getOrcSchemaString(schema))).isSuccess
  }

  private def hasDefault(field: StructField): Boolean =
    field.metadata.contains(ResolveDefaultColumns.EXISTS_DEFAULT_COLUMN_METADATA_KEY)

  private def hasNanos(dataType: DataType): Boolean = dataType.existsRecursively {
    case _: AnyTimestampNanoType => true
    case _ => false
  }

  /** Lá của kế hoạch khi engine tự đọc file. Chỉ gọi khi [[unsupportedReason]] trả None. */
  def toProto(scan: FileSourceScanExec): proto.OrcScan = {
    val relation = scan.relation
    val hadoopConf =
      relation.sparkSession.sessionState.newHadoopConfWithOptions(relation.options)
    val data = relation.dataSchema
    val zoneId = TimeZone.getDefault.getID
    val builder = proto.OrcScan.newBuilder()
      .setFileColumns(scan.requiredSchema.length)
      .setCaseSensitive(scan.conf.caseSensitiveAnalysis)
      .setForcePositional(OrcConf.FORCE_POSITIONAL_EVOLUTION.getBoolean(hadoopConf))
      .addAllColumns(readColumns(scan).asJava)
      .addAllPredicates(orcPredicates(scan).asJava)
      .addAllDataIndexes(
        scan.requiredSchema.map(f => Int.box(data.fieldNames.indexOf(f.name))).asJava)
      .addAllDataColumns(data.map(f => column(f.name, f.dataType, widen = false)).asJava)
      .setJvmTimeZone(zoneId)
    // Không lấy được quy tắc thì Rust để Spark đọc file có TIMESTAMP
    if (readsTimestamp(scan)) {
      Try(TimeZoneSerde.rules(zoneId)).foreach(rules => builder.setZone(rules))
    }
    builder.build()
  }

  /** Múi giờ JVM mà kế hoạch đã dùng, executor khác múi giờ này thì Spark đọc. */
  def requiredZone(scan: FileSourceScanExec): Option[String] =
    Option.when(handles(scan) && readsTimestamp(scan))(TimeZone.getDefault.getID)

  private def readsTimestamp(scan: FileSourceScanExec): Boolean =
    scan.requiredSchema.existsRecursively(_ == TimestampType)

  private def column(name: String, dataType: DataType, widen: Boolean): proto.OrcColumn = {
    val children = dataType match {
      case struct: StructType => struct.map(f => column(f.name, f.dataType, widen))
      case ArrayType(element, _) => Seq(column("element", element, widen))
      case MapType(key, value, _) =>
        Seq(column("key", key, widen), column("value", value, widen))
      case _ => Nil
    }
    val time = dataType match {
      case TimestampType => 1
      case TimestampNTZType => 2
      case _ => 0
    }
    val widening = dataType match {
      case ByteType | ShortType | IntegerType | LongType | _: DecimalType => widen
      case _ => false
    }
    proto.OrcColumn.newBuilder()
      .setName(name)
      .setBinary(dataType == BinaryType)
      .setTime(time)
      .setWiden(widening)
      .addAllChildren(children.asJava)
      .build()
  }

  /** Cột cần đọc kèm giá trị mặc định, phép nới kiểu và việc có bị lọc. */
  private def readColumns(scan: FileSourceScanExec): Seq[proto.OrcColumn] = {
    lazy val defaults = ResolveDefaultColumns.existenceDefaultValues(scan.requiredSchema)
    val filtered = AttributeSet(scan.dataFilters.flatMap(_.references))
    scan.requiredSchema.zipWithIndex.map { case (f, i) =>
      val builder = column(f.name, f.dataType, scan.supportsColumnar).toBuilder
        .setFiltered(scan.conf.orcFilterPushDown && filtered.contains(scan.output(i)))
      if (hasDefault(f) && defaults(i) != null) {
        builder.setMissingValue(ScanSerde.literal(defaults(i), f.dataType))
      }
      builder.build()
    }
  }

  // Chỉ đẩy điều kiện của kiểu mà thống kê ORC so giống Spark
  private def orcPredicates(scan: FileSourceScanExec): Seq[proto.ColumnPredicate] =
    if (scan.conf.orcFilterPushDown) {
      ScanSerde.predicates(scan, {
        case ByteType | ShortType | IntegerType | LongType => true
        case DateType | FloatType | DoubleType => true
        case s: StringType => s == StringType
        case _ => false
      })
    } else {
      Nil
    }

  // ORC so NaN và -0.0 khác Spark
  private def special(value: Any): Boolean = value match {
    case f: Float => f.isNaN || java.lang.Float.compare(f, -0.0f) == 0
    case d: Double => d.isNaN || java.lang.Double.compare(d, -0.0d) == 0
    case _ => false
  }

  private def comparesSpecial(filter: Expression): Boolean = filter.exists {
    case literal: Literal => special(literal.value)
    case InSet(_, values) => values.exists(special)
    case _ => false
  }

  /** Đổi lá ParquetScan giữ chỗ trong kế hoạch thành OrcScan. */
  def replaceLeaf(plan: SerializedPlan, scan: proto.OrcScan): SerializedPlan = {
    def replace(operator: proto.Operator): proto.Operator = {
      if (operator.hasParquetScan) {
        operator.toBuilder.setOrcScan(scan).build()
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
