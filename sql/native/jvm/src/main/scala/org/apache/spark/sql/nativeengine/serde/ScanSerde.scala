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

import scala.jdk.CollectionConverters._
import scala.util.Try

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.FileSourceOptions
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, EqualTo, Expression}
import org.apache.spark.sql.catalyst.expressions.GreaterThan
import org.apache.spark.sql.catalyst.expressions.{GreaterThanOrEqual, In, InSet, IsNotNull}
import org.apache.spark.sql.catalyst.expressions.{LessThan, LessThanOrEqual, Literal}
import org.apache.spark.sql.catalyst.types.DataTypeUtils.sameType
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns
import org.apache.spark.sql.execution.{FileSourceScanExec, ScalarSubquery}
import org.apache.spark.sql.execution.datasources.parquet.{ParquetFileFormat, ParquetOptions}
import org.apache.spark.sql.execution.datasources.parquet.ParquetUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.{Fallback, FallbackReason, NativeEngineConf, proto}
import org.apache.spark.sql.types._

/** Quyết định engine có tự đọc được bảng Parquet không, theo mục 10 của HO_TRO.md. */
private[sql] object ScanSerde {

  import proto.ColumnPredicate.Op

  /** Lý do Spark phải đọc cả bảng, None nghĩa là engine tự đọc. */
  def unsupportedReason(scan: FileSourceScanExec): Option[Fallback] =
    collatedPartition(scan)
      .orElse(CharScanSerde.unsupportedReason(scan))
      .orElse(formatReason(scan))
      .orElse(StreamingSerde.scanReason(scan))

  /** Giá trị cột partition lấy từ tên thư mục, collation khác nhị phân thì để Spark. */
  private def collatedPartition(scan: FileSourceScanExec): Option[Fallback] =
    scan.relation.partitionSchema.collectFirst {
      case f if CollationSerde.unstable(f.dataType) => Fallback(FallbackReason.COLLATION, f.name)
    }

  private def formatReason(scan: FileSourceScanExec): Option[Fallback] = {
    if (TextScanSerde.handles(scan)) {
      TextScanSerde.unsupportedReason(scan)
    } else if (AvroScanSerde.handles(scan)) {
      AvroScanSerde.unsupportedReason(scan)
    } else if (OrcScanSerde.handles(scan)) {
      OrcScanSerde.unsupportedReason(scan)
    } else if (!scan.relation.fileFormat.isInstanceOf[ParquetFileFormat]) {
      Some(Fallback(FallbackReason.OPERATOR, scan.nodeName))
    } else {
      tableLimitation(scan).map(Fallback(FallbackReason.FILE_SCAN, _))
    }
  }

  /** Điều kiện đầu tiên ở mục 10.1 mà bảng không đạt. */
  private def tableLimitation(scan: FileSourceScanExec): Option[String] = {
    val conf = scan.conf
    val relation = scan.relation
    lazy val options = new FileSourceOptions(relation.options)
    if (!conf.getConf(NativeEngineConf.PARQUET_ENABLED)) {
      Some(s"${NativeEngineConf.PARQUET_ENABLED.key} đang tắt")
    } else if (relation.fileFormat.getClass != classOf[ParquetFileFormat]) {
      Some(s"định dạng ${relation.fileFormat.getClass.getName}")
    } else if (!FileMetadataSerde.supported(scan)) {
      Some("đọc cột _metadata")
    } else if (scan.output.zipWithIndex.exists { case (a, i) =>
        (IntervalSerde.hasSpecialType(a.dataType) &&
          !(i < scan.requiredSchema.length && readsSpecial(a.dataType))) ||
          !VariantScanSerde.readable(a.dataType, conf) || TypeSerde.toProto(a).isLeft
      }) {
      // Kiểu chưa hỗ trợ ở mọi tầng lồng nhau, gồm cả CHAR, VARCHAR và VARIANT dạng trích
      Some("đọc cột có kiểu chưa hỗ trợ")
    } else if (scan.requiredSchema.exists(f =>
        f.name.equalsIgnoreCase(ParquetFileFormat.ROW_INDEX_TEMPORARY_COLUMN_NAME) &&
          !isRowIndex(f))) {
      Some("đọc cột số thứ tự dòng")
    } else if (scan.requiredSchema.exists(f => structFields(f.dataType).exists(hasDefault))) {
      Some("trường lồng nhau thêm sau có giá trị mặc định")
    } else if (scan.requiredSchema.exists(f =>
        hasDefault(f) && TypeSerde.atomic(f.dataType).isLeft)) {
      Some("giá trị mặc định có kiểu chưa hỗ trợ")
    } else if (conf.parquetFieldIdReadEnabled && hasInvalidFieldId(scan.requiredSchema)) {
      Some("field ID không phải số nguyên 32 bit")
    } else if (scan.storageFilters.nonEmpty) {
      Some("storage filter")
    } else if (options.ignoreCorruptFiles) {
      Some("ignoreCorruptFiles đang bật")
    } else if (options.archiveFormatEnabled) {
      Some("đọc file nén kiểu archive đang bật")
    } else if (conf.isParquetINT96TimestampConversion) {
      Some("int96TimestampConversion đang bật")
    } else if (scan.useSingleTaskExecution) {
      Some("bị ép chạy trong một task")
    } else {
      None
    }
  }

  /** INTERVAL ANSI và TIME đọc được ở mọi tầng lồng nhau, VOID thì không. */
  private def readsSpecial(dataType: DataType): Boolean = dataType match {
    case ArrayType(element, _) => readsSpecial(element)
    case MapType(key, value, _) => readsSpecial(key) && readsSpecial(value)
    case StructType(fields) => fields.forall(f => readsSpecial(f.dataType))
    case other => other != NullType
  }

  private def hasInvalidFieldId(schema: StructType): Boolean =
    structFields(schema)
      .exists(f => ParquetUtils.hasFieldId(f) && Try(ParquetUtils.getFieldId(f)).isFailure)

  /** Field ID chỉ được gửi khi Spark đọc theo field ID. */
  private def withId(
      builder: proto.ParquetField.Builder,
      field: StructField,
      byId: Boolean): proto.ParquetField.Builder =
    if (byId && ParquetUtils.hasFieldId(field)) {
      builder.setFieldId(ParquetUtils.getFieldId(field))
    } else {
      builder
    }

  /** Mọi trường của STRUCT ở mọi tầng, gồm cả cột gốc. */
  private def structFields(dataType: DataType): Seq[StructField] = dataType match {
    case struct: StructType => struct.flatMap(f => f +: structFields(f.dataType))
    case ArrayType(element, _) => structFields(element)
    case MapType(key, value, _) => structFields(key) ++ structFields(value)
    case _ => Nil
  }

  /** Spark sinh số thứ tự dòng cho cột đúng tên này. */
  private def isRowIndex(field: StructField): Boolean =
    field.name == ParquetFileFormat.ROW_INDEX_TEMPORARY_COLUMN_NAME && field.dataType == LongType

  private def hasDefault(field: StructField): Boolean =
    field.metadata.contains(ResolveDefaultColumns.EXISTS_DEFAULT_COLUMN_METADATA_KEY)

  /** Tên các trường con để Rust tìm trong file, ARRAY và MAP ghép theo vị trí. */
  private def parquetField(
      name: String,
      dataType: DataType,
      byId: Boolean): proto.ParquetField.Builder = {
    val children = dataType match {
      case struct: StructType =>
        struct.map { f =>
          withId(parquetField(f.name, f.dataType, byId), f, byId).setRequired(!f.nullable).build()
        }
      case ArrayType(element, _) => Seq(parquetField("element", element, byId).build())
      case MapType(key, value, _) =>
        Seq(parquetField("key", key, byId).build(), parquetField("value", value, byId).build())
      case _ => Nil
    }
    val builder = proto.ParquetField.newBuilder().setName(name).addAllChildren(children.asJava)
    if (IntervalSerde.isInterval(dataType)) {
      builder.setExact(true)
    }
    dataType match {
      case time: TimeType => builder.setTimePrecision(time.precision)
      case _ => VariantScanSerde.mark(builder, dataType)
    }
  }

  /** Trường của từng cột đọc từ file, kèm giá trị mặc định như bộ đọc vector của Spark. */
  private def columnFields(
      scan: FileSourceScanExec,
      byId: Boolean): Seq[proto.ParquetField] = {
    lazy val defaults = ResolveDefaultColumns.existenceDefaultValues(scan.requiredSchema)
    scan.requiredSchema.zipWithIndex.map { case (f, i) =>
      val field = withId(parquetField(f.name, f.dataType, byId), f, byId)
      if (hasDefault(f) && defaults(i) != null) {
        field.setMissingValue(literal(defaults(i), f.dataType))
      }
      field.build()
    }
  }

  /** Lá của kế hoạch khi engine tự đọc file, dùng chung cho mọi file của bảng. */
  def parquetScan(scan: FileSourceScanExec): proto.ParquetScan = {
    val conf = scan.relation.sparkSession.sessionState.conf
    val options = new ParquetOptions(scan.relation.options, conf)
    val byId = conf.parquetFieldIdReadEnabled
    val requireIds = byId && !conf.getConf(SQLConf.IGNORE_MISSING_PARQUET_FIELD_ID) &&
      ParquetUtils.hasFieldIds(scan.requiredSchema)
    val hadoop = scan.relation.sparkSession.sessionState
      .newHadoopConfWithOptions(scan.relation.options)
    val fields = columnFields(scan, byId)
    val builder = proto.ParquetScan.newBuilder()
    RebaseSerde.read(options.datetimeRebaseModeInRead, options.int96RebaseModeInRead)
      .foreach(read => builder.setRebase(read))
    builder
      .setFileColumns(scan.requiredSchema.length)
      .setCaseSensitive(conf.caseSensitiveAnalysis)
      .addAllPredicates(parquetPredicates(scan, conf).asJava)
      .setTrustDatetime(options.datetimeRebaseModeInRead == "CORRECTED")
      .setTrustInt96(options.int96RebaseModeInRead == "CORRECTED")
      .addAllFields(fields.asJava)
      .setWiden(scan.supportsColumnar)
      .setBloomFilter(hadoop.getBoolean("parquet.filter.bloom.enabled", true))
      .setRequireFieldIds(requireIds)
      .build()
  }

  /** Giá trị hằng dạng protobuf, đổi bằng đúng cách của biểu thức. */
  def literal(value: Any, dataType: DataType): proto.Literal =
    ExpressionSerde.toProto(Literal(value, dataType), Nil, new ExpressionRegistry) match {
      case scala.util.Right(expression) => expression.getLiteral
      case scala.util.Left(fallback) =>
        throw SparkException.internalError(s"Không đổi được hằng số: $fallback")
    }

  /** Điều kiện của bảng Parquet theo các cài đặt đẩy bộ lọc. */
  private def parquetPredicates(
      scan: FileSourceScanExec,
      conf: SQLConf): Seq[proto.ColumnPredicate] =
    if (conf.parquetFilterPushDown) {
      predicates(scan, {
        case ByteType | ShortType | IntegerType | LongType | BinaryType => true
        case DateType => conf.parquetFilterPushDownDate
        case _: CharType | _: VarcharType => false
        case s: StringType => s.isUTF8BinaryCollation
        case _ => false
      })
    } else {
      Nil
    }

  /** Các phần nối bằng AND dùng được để bỏ qua dữ liệu. Phần khác thì bỏ qua. */
  private[serde] def predicates(
      scan: FileSourceScanExec,
      supported: DataType => Boolean): Seq[proto.ColumnPredicate] = {
    val columns = scan.output.take(scan.requiredSchema.length)

    def predicate(
        attribute: Attribute,
        op: Op,
        values: Seq[Any]): Option[proto.ColumnPredicate] = {
      val column = columns.indexWhere(_.exprId == attribute.exprId)
      Option.when(column >= 0 && supported(attribute.dataType)) {
        proto.ColumnPredicate.newBuilder()
          .setColumn(column)
          .setOp(op)
          .addAllValues(values.map(literal(_, attribute.dataType)).asJava)
          .build()
      }
    }

    def compare(attribute: Attribute, op: Op, constant: Literal) =
      if (constant.value != null && sameType(attribute.dataType, constant.dataType)) {
        predicate(attribute, op, Seq(constant.value))
      } else {
        None
      }

    // Giá trị null trong danh sách không làm dòng nào thành true nên được bỏ
    def oneOf(attribute: Attribute, values: Seq[Any]) = {
      val present = values.filter(_ != null)
      if (present.isEmpty) None else predicate(attribute, Op.IN, present)
    }

    def convert(filter: Expression): Seq[proto.ColumnPredicate] = filter match {
      case And(left, right) => convert(left) ++ convert(right)
      case EqualTo(a: Attribute, l: Literal) => compare(a, Op.EQUAL, l).toSeq
      case EqualTo(l: Literal, a: Attribute) => compare(a, Op.EQUAL, l).toSeq
      case LessThan(a: Attribute, l: Literal) => compare(a, Op.LESS_THAN, l).toSeq
      case LessThan(l: Literal, a: Attribute) => compare(a, Op.GREATER_THAN, l).toSeq
      case LessThanOrEqual(a: Attribute, l: Literal) =>
        compare(a, Op.LESS_THAN_OR_EQUAL, l).toSeq
      case LessThanOrEqual(l: Literal, a: Attribute) =>
        compare(a, Op.GREATER_THAN_OR_EQUAL, l).toSeq
      case GreaterThan(a: Attribute, l: Literal) => compare(a, Op.GREATER_THAN, l).toSeq
      case GreaterThan(l: Literal, a: Attribute) => compare(a, Op.LESS_THAN, l).toSeq
      case GreaterThanOrEqual(a: Attribute, l: Literal) =>
        compare(a, Op.GREATER_THAN_OR_EQUAL, l).toSeq
      case GreaterThanOrEqual(l: Literal, a: Attribute) =>
        compare(a, Op.LESS_THAN_OR_EQUAL, l).toSeq
      case In(a: Attribute, list) =>
        val constants = list.collect {
          case l: Literal if sameType(a.dataType, l.dataType) => l.value
        }
        if (constants.length == list.length) oneOf(a, constants).toSeq else Nil
      case InSet(a: Attribute, set) => oneOf(a, set.toSeq).toSeq
      case IsNotNull(a: Attribute) => predicate(a, Op.IS_NOT_NULL, Nil).toSeq
      case _ => Nil
    }

    // Subquery đã chạy xong từ lúc Spark lấy danh sách file
    scan.dataFilters.map(ScalarSubquery.replaceWithLiterals).flatMap(convert)
  }
}
