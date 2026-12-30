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

import java.util.{Base64, Locale}

import scala.jdk.CollectionConverters._
import scala.util.Try

import org.apache.spark.sql.catalyst.csv.CSVOptions
import org.apache.spark.sql.catalyst.expressions.{CsvToStructs, Expression}
import org.apache.spark.sql.catalyst.util.{DropMalformedMode, FailFastMode}
import org.apache.spark.sql.catalyst.util.ResolveDefaultColumns
import org.apache.spark.sql.internal.{LegacyBehaviorPolicy, SQLConf}
import org.apache.spark.sql.nativeengine.proto
import org.apache.spark.sql.types._

/** `from_csv`, dùng lại bộ đọc file CSV của engine. */
private[sql] object FromCsvSerde {

  import proto.ScalarFunction.Function._

  // Tuỳ chọn ngoài danh sách này có thể đổi cách đọc nên để Spark
  private val KnownOptions = Set("sep", "delimiter", "quote", "escape", "comment", "nullvalue",
    "emptyvalue", "ignoreleadingwhitespace", "ignoretrailingwhitespace", "nanvalue",
    "positiveinf", "negativeinf", "mode", "columnnameofcorruptrecord", "timezone") ++
    ReadFormats.Keys

  /** None khi không thuộc nhóm này hoặc engine chưa làm được. */
  def toFunction(expr: Expression): FunctionSerde.Selected = expr match {
    case e: CsvToStructs => fromCsv(e).map(Right(_))
    case _ => None
  }

  private def fromCsv(e: CsvToStructs): Option[NativeFunction] = {
    val conf = SQLConf.get
    val options = e.options.map { case (key, value) => key.toLowerCase(Locale.ROOT) -> value }
    val known = options.size == e.options.size &&
      options.forall { case (key, value) => value != null && KnownOptions.contains(key) }
    if (known && ReadFormats.supported(options)) {
      // Tuỳ chọn sai giá trị thì để Spark báo lỗi
      Try(new CSVOptions(e.options, true, e.timeZoneId.getOrElse(conf.sessionLocalTimeZone),
        conf.columnNameOfCorruptRecord)).toOption.flatMap(format(e, _, options)).map { spec =>
        NativeFunction(FROM_CSV, proto.EvalMode.LEGACY, escape = "", unit = "", seed = 0L,
          pattern = Base64.getEncoder.encodeToString(spec.toByteArray), nested = true)
      }
    } else {
      None
    }
  }

  private def format(
      e: CsvToStructs,
      csv: CSVOptions,
      options: Map[String, String]): Option[proto.CsvFormat] = {
    val corrupt = csv.columnNameOfCorruptRecord
    val output = e.requiredSchema.getOrElse(e.schema)
    val data = e.schema.filterNot(_.name == corrupt)
    val required = StructType(output.filterNot(_.name == corrupt))
    val sources = required.map(field => data.indexWhere(_.name == field.name))
    val corruptAt = output.indexWhere(_.name == corrupt)
    val names = e.schema.fieldNames
    // Lược đồ đã tỉa mà còn cột bản ghi hỏng thì Spark ghép cột theo cách khác
    val corruptUsable = e.schema.forall(f => f.name != corrupt || f.dataType == StringType) &&
      (e.requiredSchema.isEmpty || !names.contains(corrupt))
    val columnsUsable = data.nonEmpty && output.nonEmpty && names.distinct.length == names.length &&
      sources.forall(_ >= 0) && sources == sources.sorted &&
      required.forall(f => CsvScanSerde.isReadable(f.dataType)) &&
      !output.exists(
        _.metadata.contains(ResolveDefaultColumns.EXISTS_DEFAULT_COLUMN_METADATA_KEY))
    val datetime = required.exists { f =>
      f.dataType == DateType || f.dataType == TimestampType || f.dataType == TimestampNTZType
    }
    val supported = corruptUsable && columnsUsable &&
      csv.parseMode != DropMalformedMode && CsvScanSerde.hasSupportedCharacters(csv) &&
      Seq(csv.nullValue, csv.emptyValueInRead).forall(_.length <= CsvScanSerde.MaxReplacement) &&
      (!datetime || SQLConf.get.legacyTimeParserPolicy == LegacyBehaviorPolicy.CORRECTED)
    if (supported) {
      val mode = if (csv.parseMode == FailFastMode) {
        proto.CsvFormat.Mode.MODE_FAIL_FAST
      } else {
        proto.CsvFormat.Mode.MODE_PERMISSIVE
      }
      val builder = proto.CsvFormat.newBuilder()
        .setDelimiter(csv.delimiter.charAt(0).toInt)
        .setQuote(csv.quote.toInt)
        .setEscape(csv.escape.toInt)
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
        .setColumnPruning(csv.isColumnPruningEnabled(required))
        .setEnforceSchema(true)
        .setMaxColumns(csv.maxColumns)
        .setZone(TimeZoneSerde.rules(csv.zoneId.getId))
        .setDateFormat(options.getOrElse("dateformat", ""))
        .setTimestampFormat(options.getOrElse("timestampformat", ""))
        .setTimestampNtzFormat(options.getOrElse("timestampntzformat", ""))
      if (csv.isCommentSet) {
        builder.setComment(csv.comment.toInt)
      }
      if (corruptAt >= 0) {
        builder.setCorruptColumn(corruptAt)
      }
      Some(builder.build())
    } else {
      None
    }
  }
}
