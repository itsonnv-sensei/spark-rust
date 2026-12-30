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

package org.apache.spark.sql.nativeengine

import java.io.File
import java.math.BigInteger
import java.util.Locale

import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path
import org.apache.parquet.column.Encoding
import org.apache.parquet.column.ParquetProperties.WriterVersion
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.{ParquetFileReader, ParquetOutputFormat}
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.{ColumnChunkMetaData, CompressionCodecName}
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.MessageTypeParser
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.internal.SQLConf

/** Mọi kiểu ở bảng 10.2 của hợp đồng phải được Rust đọc đúng như Spark, với mọi cách mã hoá. */
class ParquetTypeSuite extends ParquetTestBase {

  // Tên cột, kiểu và các giá trị biên viết dạng SQL
  private case class Field(name: String, sqlType: String, values: Seq[String]) {
    def isDecimal: Boolean = sqlType.startsWith("decimal")
  }

  private def quoted(values: String*): Seq[String] = values.map(v => s"'$v'") :+ "null"

  private def decimal(name: String, precision: Int, scale: Int): Field = {
    val largest = BigInteger.TEN.pow(precision).subtract(BigInteger.ONE)
    val max = new java.math.BigDecimal(largest, scale)
    val unit = java.math.BigDecimal.ONE.movePointLeft(scale)
    Field(name, s"decimal($precision,$scale)",
      quoted(max.negate.toPlainString, max.toPlainString, "0", unit.toPlainString,
        unit.negate.toPlainString))
  }

  private val timestamps = Seq(
    "0001-01-01 00:00:00", "9999-12-31 23:59:59.999999", "1969-12-31 23:59:59.999999",
    "1970-01-01 00:00:00", "1900-01-01 00:00:00.000001", "1582-10-10 12:34:56.000007",
    // Hai đầu của khoảng nanô giây vừa trong 64 bit và ngay ngoài khoảng đó
    "1677-09-21 00:12:43.145224", "1677-09-20 23:59:59", "2262-04-11 23:47:16.854775",
    "2262-04-12 00:00:00", "2024-03-10 10:30:00.123456")

  private val fields: Seq[Field] = Seq(
    Field("bool", "boolean", Seq("true", "false", "null")),
    Field("i8", "tinyint", quoted("-128", "127", "0", "-1", "1")),
    Field("i16", "smallint", quoted("-32768", "32767", "0", "-1", "128")),
    Field("i32", "int", quoted("-2147483648", "2147483647", "0", "-1", "32768")),
    Field("i64", "bigint",
      quoted("-9223372036854775808", "9223372036854775807", "0", "-1", "2147483648")),
    Field("f32", "float",
      quoted("NaN", "-0.0", "0.0", "-Infinity", "Infinity", "1.4E-45", "3.4028235E38", "-1.5")),
    Field("f64", "double",
      quoted("NaN", "-0.0", "0.0", "-Infinity", "Infinity", "4.9E-324",
        "-1.7976931348623157E308", "1.5")),
    Field("str", "string",
      Seq("''", "'a'", "'tiếng Việt 漢字 😀'", "X'ff00c3'", "X'80'", "X'00'", "'  '", "null")),
    Field("bin", "binary", Seq("X''", "X'00'", "X'ff00c3'", "X'7f80'", "X'ff'", "null")),
    Field("dt", "date",
      quoted("0001-01-01", "9999-12-31", "1582-10-04", "1582-10-10", "1582-10-15",
        "1969-12-31", "1970-01-01")),
    Field("ts", "timestamp", quoted(timestamps.map(_ + "Z"): _*)),
    Field("ntz", "timestamp_ntz", quoted(timestamps: _*)),
    decimal("dec1", 1, 0),
    decimal("dec9", 9, 2),
    decimal("dec10", 10, 0),
    decimal("dec18", 18, 4),
    decimal("dec19", 19, 0),
    decimal("dec38", 38, 10),
    decimal("dec38s", 38, 38))

  private val valueRows = 12
  private val copies = 64
  private val selectAll = "select * from v where id >= 0"

  // Mỗi cột có ba dạng: có null, không null (hậu tố _n) và toàn null (hậu tố _z)
  private def data(columns: Seq[Field]): DataFrame = {
    val rows = (0 until valueRows).map { row =>
      columns.map(f => s"cast(${f.values(row % f.values.size)} as ${f.sqlType})")
        .mkString(s"(${row}L, ", ", ", ")")
    }.mkString(", ")
    val names = columns.map(_.name).mkString(", ")
    val selected = columns.map { f =>
      val first = s"cast(${f.values.head} as ${f.sqlType})"
      s"${f.name}, coalesce(${f.name}, $first) as ${f.name}_n, " +
        s"cast(null as ${f.sqlType}) as ${f.name}_z"
    }.mkString(", ")
    // Lặp mỗi dòng nhiều lần để bộ ghi giữ từ điển
    spark.sql(
      s"with t as (select * from values $rows as t(row_id, $names)) " +
        s"select row_id * 1000 + k as id, k % 3 = 0 as flag, $selected " +
        s"from t cross join range($copies) as r(k)").coalesce(1)
  }

  private def withData(input: => DataFrame, options: Map[String, String] = Map.empty)(
      f: File => Unit): Unit = withTempPath { dir =>
    writeParquet(input, dir, options)
    withTempView("v") {
      spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("v")
      f(dir)
    }
  }

  // Phép so sánh và điều kiện trên DECIMAL chưa thuộc Rust nên chỉ cho cột đi qua
  private def checkPredicates(columns: Seq[Field], confs: (String, String)*): Unit = {
    columns.filterNot(_.isDecimal).grouped(4).foreach { group =>
      val expressions = group.map(_.name).map { c =>
        s"$c is null, ${c}_n is not null, ${c}_z is null, coalesce($c, ${c}_n), " +
          s"coalesce(${c}_z, $c), if(flag, $c, ${c}_n), $c = ${c}_n, $c < ${c}_n, $c <=> ${c}_z"
      }.mkString(", ")
      checkReadByRust(s"select id, $expressions from v where id >= 0", confs: _*)
    }
    columns.filterNot(_.isDecimal).filterNot(_.sqlType == "boolean").foreach { f =>
      checkReadByRust(s"select id, ${f.name} from v where ${f.name} < ${f.name}_n", confs: _*)
    }
  }

  private def chunks(dir: File): Seq[ColumnChunkMetaData] = {
    val files = dir.listFiles().toSeq.filter(_.getName.endsWith(".parquet"))
    assert(files.nonEmpty, s"Không có file Parquet trong $dir")
    files.flatMap { file =>
      val input = HadoopInputFile.fromPath(
        new Path(file.toURI), spark.sessionState.newHadoopConf())
      val reader = ParquetFileReader.open(input)
      try {
        reader.getFooter.getBlocks.asScala.toSeq.flatMap(_.getColumns.asScala)
      } finally {
        reader.close()
      }
    }
  }

  private def chunksOf(dir: File, column: String): Seq[ColumnChunkMetaData] = {
    val found = chunks(dir).filter(_.getPath.toDotString == column)
    assert(found.nonEmpty, s"Không thấy cột $column")
    found
  }

  private def usesDictionary(chunk: ColumnChunkMetaData): Boolean =
    chunk.getEncodings.asScala.exists(_.usesDictionary())

  private val versions =
    Seq("V1" -> WriterVersion.PARQUET_1_0, "V2" -> WriterVersion.PARQUET_2_0)

  private def writerOptions(dictionary: Boolean, version: WriterVersion): Map[String, String] =
    Map(
      ParquetOutputFormat.ENABLE_DICTIONARY -> dictionary.toString,
      ParquetOutputFormat.WRITER_VERSION -> version.toString)

  for (dictionary <- Seq(true, false); (versionName, version) <- versions) {
    test(s"mọi kiểu, trang $versionName, từ điển $dictionary: đi qua, so sánh và lọc") {
      withData(data(fields), writerOptions(dictionary, version)) { dir =>
        Seq("i32", "i64", "str", "dt").foreach { column =>
          assert(chunksOf(dir, column).forall(usesDictionary(_) == dictionary), column)
        }
        if (!dictionary && version == WriterVersion.PARQUET_2_0) {
          assert(chunksOf(dir, "i32").forall(
            _.getEncodings.contains(Encoding.DELTA_BINARY_PACKED)))
        }
        checkReadByRust(selectAll)
        checkPredicates(fields)
      }
    }
  }

  for (codec <- Seq("uncompressed", "snappy", "gzip", "zstd", "lz4_raw");
      (versionName, version) <- versions) {
    test(s"mọi kiểu, codec $codec, trang $versionName") {
      val options = writerOptions(dictionary = true, version) + ("compression" -> codec)
      withData(data(fields), options) { dir =>
        assert(chunks(dir).forall(_.getCodec.name.toLowerCase(Locale.ROOT) == codec))
        checkReadByRust(selectAll)
      }
    }
  }

  for (dictionary <- Seq(true, false); (versionName, version) <- versions) {
    test(s"mọi kiểu, nhiều trang nhỏ $versionName, từ điển $dictionary") {
      val options = writerOptions(dictionary, version) ++ Map(
        ParquetOutputFormat.PAGE_SIZE -> "128",
        "parquet.page.row.count.limit" -> "20",
        "parquet.page.size.row.check.min" -> "10",
        "parquet.page.size.row.check.max" -> "10")
      withData(data(fields), options) { _ =>
        checkReadByRust(selectAll)
      }
    }
  }

  private val timeZones =
    Seq("UTC", "America/Los_Angeles", "Asia/Ho_Chi_Minh", "Asia/Kathmandu", "+14:00")

  for (outputType <- Seq("INT96", "TIMESTAMP_MICROS"); dictionary <- Seq(true, false)) {
    test(s"TIMESTAMP ghi dạng $outputType, từ điển $dictionary, nhiều múi giờ phiên") {
      val columns = fields.filter(f => f.name == "ts" || f.name == "ntz")
      val options = Map(ParquetOutputFormat.ENABLE_DICTIONARY -> dictionary.toString)
      withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> outputType) {
        withData(data(columns), options) { dir =>
          val physical =
            if (outputType == "INT96") PrimitiveTypeName.INT96 else PrimitiveTypeName.INT64
          assert(chunksOf(dir, "ts").forall(_.getPrimitiveType.getPrimitiveTypeName == physical))
          timeZones.foreach { zone =>
            withClue(s"múi giờ $zone: ") {
              val conf = SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone
              checkReadByRust(selectAll, conf)
              checkPredicates(columns, conf)
            }
          }
        }
      }
    }
  }

  for (legacy <- Seq(true, false); dictionary <- Seq(true, false);
      (versionName, version) <- versions) {
    test(s"DECIMAL, writeLegacyFormat $legacy, từ điển $dictionary, trang $versionName") {
      val columns = fields.filter(_.isDecimal)
      withSQLConf(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> legacy.toString) {
        withData(data(columns), writerOptions(dictionary, version)) { dir =>
          val small =
            if (legacy) PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY else PrimitiveTypeName.INT32
          assert(chunksOf(dir, "dec9").forall(_.getPrimitiveType.getPrimitiveTypeName == small))
          checkReadByRust(selectAll)
        }
      }
    }
  }

  test("mọi kiểu khi tắt sinh mã toàn giai đoạn") {
    withData(data(fields)) { _ =>
      val conf = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"
      checkReadByRust(selectAll, conf)
      checkPredicates(fields, conf)
    }
  }

  for (batch <- Seq("1", "7", "100")) {
    test(s"mọi kiểu với batch $batch dòng") {
      withData(data(fields)) { _ =>
        checkReadByRust(selectAll,
          SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> batch,
          SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> batch)
      }
    }
  }

  for (dictionary <- Seq(true, false)) {
    test(s"STRING và BINARY dài 1 MB, từ điển $dictionary") {
      // Chỉ vài dòng vì so từng byte của chuỗi lớn khá chậm
      def large = spark.sql(
        "with t as (select * from values " +
          "(1L, repeat('a', 1048576), cast(repeat('ế', 349526) as binary)), " +
          "(2L, '', cast(repeat(cast(X'ff00' as string), 524288) as binary)), " +
          "(3L, cast(null as string), cast(null as binary)) as t(id, s, b)) " +
          "select id, s, b, s as s2, b as b2 from t").coalesce(1)
      withData(large, Map(ParquetOutputFormat.ENABLE_DICTIONARY -> dictionary.toString)) { _ =>
        checkReadByRust("select id, s, b, s = s2, b < b2 from v where id >= 0")
      }
    }
  }

  test("chuỗi 300 KB lặp lại 8000 dòng trong file không có thống kê kích thước") {
    // Cả cột giải nén ra 2,4 GB, quá mức một mảng Arrow chứa được, còn file chỉ có một bản
    def repeated = spark.range(0, 8000, 1, 1).selectExpr("id", "repeat('x', 300000) as s")
    withData(repeated, Map(ParquetOutputFormat.SIZE_STATISTICS_ENABLED -> "false")) { _ =>
      checkReadByRust("select sum(length(s)), count(s) from v where id >= 0")
    }
  }

  // Ghi bằng parquet-mr để có cột required và các kiểu vật lý mà Spark không ghi ra
  private def withRawFile(
      message: String, tableSchema: String, dictionary: Boolean, version: WriterVersion)(
      fill: (Group, Int) => Unit)(f: => Unit): Unit = withTempPath { dir =>
    val schema = MessageTypeParser.parseMessageType(message)
    // Vài bản Spark 5.0.0-SNAPSHOT đọc sai trang V2 mã hoá DELTA_BYTE_ARRAY khi file không nén
    val deltaStrings = version == WriterVersion.PARQUET_2_0 && !dictionary
    val codec = if (deltaStrings) CompressionCodecName.SNAPPY else CompressionCodecName.UNCOMPRESSED
    val writer = ExampleParquetWriter.builder(new Path(new File(dir, "part-0.parquet").toURI))
      .withType(schema)
      .withDictionaryEncoding(dictionary)
      .withWriterVersion(version)
      .withCompressionCodec(codec)
      .withConf(spark.sessionState.newHadoopConf())
      .build()
    try {
      val factory = new SimpleGroupFactory(schema)
      (0 until 500).foreach { i =>
        val group = factory.newGroup()
        group.add("id", i.toLong)
        fill(group, i)
        writer.write(group)
      }
    } finally {
      writer.close()
    }
    withTempView("v") {
      spark.read.schema(s"id bigint, $tableSchema").parquet(dir.getCanonicalPath)
        .createOrReplaceTempView("v")
      f
    }
  }

  private def pick[T](values: Seq[T], i: Int): T = values(i % values.size)

  private val bytes8 = Seq(-128, 127, 0, -1, 1)
  private val bytes16 = Seq(-32768, 32767, 0, -1, 128)
  private val ints = Seq(Int.MinValue, Int.MaxValue, 0, -1, 1)
  private val longs = Seq(Long.MinValue, Long.MaxValue, 0L, -1L, 1L)

  for (dictionary <- Seq(true, false); (versionName, version) <- versions) {
    test(s"số nguyên required, có và không chú thích, $versionName, từ điển $dictionary") {
      val message =
        """message m {
          |  required int64 id;
          |  required int32 p8;
          |  required int32 p16;
          |  required int32 p32;
          |  required int64 p64;
          |  required int32 s8 (INTEGER(8,true));
          |  optional int32 s16 (INTEGER(16,true));
          |  optional int32 s32 (INTEGER(32,true));
          |  optional int64 s64 (INTEGER(64,true));
          |  optional int32 wide (INTEGER(8,true));
          |}""".stripMargin
      val table = "p8 tinyint, p16 smallint, p32 int, p64 bigint, s8 tinyint, " +
        "s16 smallint, s32 int, s64 bigint, wide int"
      withRawFile(message, table, dictionary, version) { (group, i) =>
        group.add("p8", pick(bytes8, i))
        group.add("p16", pick(bytes16, i))
        group.add("p32", pick(ints, i))
        group.add("p64", pick(longs, i))
        group.add("s8", pick(bytes8, i))
        if (i % 7 != 0) {
          group.add("s16", pick(bytes16, i))
          group.add("s32", pick(ints, i))
          group.add("s64", pick(longs, i))
          group.add("wide", pick(bytes8, i))
        }
      } {
        checkReadByRust(selectAll)
      }
    }

    test(s"INT32 vượt biên đọc thành số hẹp hơn, $versionName, từ điển $dictionary") {
      val message =
        """message m {
          |  required int64 id;
          |  required int32 p8;
          |  optional int32 p16;
          |  optional int32 s8 (INTEGER(16,true));
          |}""".stripMargin
      val outside = Seq(128, -129, 256, 32768, -32769, 65536, Int.MaxValue, Int.MinValue)
      withRawFile(message, "p8 tinyint, p16 smallint, s8 tinyint", dictionary, version) {
        (group, i) =>
          group.add("p8", pick(outside, i))
          if (i % 7 != 0) {
            group.add("p16", pick(outside, i))
            group.add("s8", pick(bytes16, i))
          }
      } {
        checkReadByRust(selectAll)
      }
    }

    test(s"BYTE_ARRAY các chú thích khác nhau, $versionName, từ điển $dictionary") {
      val message =
        """message m {
          |  required int64 id;
          |  required binary plain;
          |  optional binary choice (ENUM);
          |  optional binary doc (JSON);
          |  optional binary text (UTF8);
          |}""".stripMargin
      val values = Seq(
        Array.emptyByteArray, Array[Byte](0), Array[Byte](-1, 0, -61), Array[Byte](-128),
        "tiếng Việt".getBytes("UTF-8"))
      withRawFile(message, "plain string, choice string, doc string, text binary",
          dictionary, version) { (group, i) =>
        val value = Binary.fromConstantByteArray(pick(values, i))
        group.add("plain", value)
        if (i % 7 != 0) {
          group.add("choice", value)
          group.add("doc", value)
          group.add("text", value)
        }
      } {
        checkReadByRust(selectAll)
        checkReadByRust("select id, plain, choice = doc, plain <= choice from v where id >= 0")
      }
    }

    test(s"DECIMAL mọi kiểu vật lý, $versionName, từ điển $dictionary") {
      val message =
        """message m {
          |  required int64 id;
          |  required int64 l9 (DECIMAL(9,2));
          |  optional fixed_len_byte_array(4) f9 (DECIMAL(9,2));
          |  optional fixed_len_byte_array(16) w9 (DECIMAL(9,2));
          |  required fixed_len_byte_array(16) f38 (DECIMAL(38,10));
          |}""".stripMargin
      val table = "l9 decimal(9,2), f9 decimal(9,2), w9 decimal(9,2), f38 decimal(38,10)"
      withRawFile(message, table, dictionary, version) { (group, i) =>
        group.add("l9", pick(unscaled(9), i).longValueExact())
        group.add("f38", fixed(pick(unscaled(38), i), 16))
        if (i % 7 != 0) {
          group.add("f9", fixed(pick(unscaled(9), i), 4))
          group.add("w9", fixed(pick(unscaled(9), i), 16))
        }
      } {
        checkReadByRust(selectAll)
      }
    }

    // Số byte nhiều hơn 16 vẫn hợp lệ khi phần thừa chỉ là phần mở rộng dấu
    test(s"DECIMAL có thể dài hơn 16 byte do Spark đọc, $versionName, từ điển $dictionary") {
      val message =
        """message m {
          |  required int64 id;
          |  required fixed_len_byte_array(20) f (DECIMAL(20,4));
          |  optional binary b (DECIMAL(20,4));
          |  required binary m (DECIMAL(38,10));
          |}""".stripMargin
      val table = "f decimal(20,4), b decimal(20,4), m decimal(38,10)"
      withRawFile(message, table, dictionary, version) { (group, i) =>
        group.add("f", fixed(pick(unscaled(20), i), 20))
        group.add("m", minimal(pick(unscaled(38), i)))
        if (i % 7 != 0) {
          group.add("b", fixed(pick(unscaled(20), i), 20))
        }
      } {
        Seq("f", "b", "m").foreach { column =>
          checkFiles(s"select id, $column from v where id >= 0", native = 0, spark = 1)()
        }
      }
    }
  }

  // Giá trị chưa chia thang, gồm hai biên và các số đổi độ dài mã bù hai
  private def unscaled(precision: Int): Seq[BigInteger] = {
    val max = BigInteger.TEN.pow(precision).subtract(BigInteger.ONE)
    Seq(max, max.negate) ++ Seq(0L, 1L, -1L, 127L, 128L, -128L, -129L).map(BigInteger.valueOf)
  }

  private def minimal(value: BigInteger): Binary =
    Binary.fromConstantByteArray(value.toByteArray)

  private def fixed(value: BigInteger, length: Int): Binary = {
    val raw = value.toByteArray
    val sign: Byte = if (value.signum < 0) -1 else 0
    Binary.fromConstantByteArray(Array.fill(length - raw.length)(sign) ++ raw)
  }
}
