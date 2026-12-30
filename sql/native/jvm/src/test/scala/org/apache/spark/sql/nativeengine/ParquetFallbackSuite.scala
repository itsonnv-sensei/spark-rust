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
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.crypto.{DecryptionPropertiesFactory, FileDecryptionProperties}
import org.apache.parquet.crypto.FileEncryptionProperties
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType, Type, Types}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.{BINARY, FIXED_LEN_BYTE_ARRAY}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.{INT32, INT64}

import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{LongType, MetadataBuilder, StructField, StructType}
import org.apache.spark.util.Utils

/** Lớp con của ParquetFileFormat, giống cách Delta mở rộng. */
class SubclassParquetFileFormat extends ParquetFileFormat

private object ParquetTestKey {
  val footer: Array[Byte] = "0123456789012345".getBytes(UTF_8)
}

/** Cấp khoá giải mã cho Spark khi đọc file Parquet mã hoá. */
class FixedKeyDecryptionFactory extends DecryptionPropertiesFactory {
  override def getFileDecryptionProperties(
      conf: Configuration, path: Path): FileDecryptionProperties =
    FileDecryptionProperties.builder().withFooterKey(ParquetTestKey.footer).build()
}

/** File hay bảng engine không đọc được thì Spark đọc thay, kết quả và lỗi không đổi. */
class ParquetFallbackSuite extends ParquetTestBase {

  private var root: File = _

  private val micros = SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS"
  private val millis = SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MILLIS"
  // Engine không đọc lz4 kiểu Hadoop nên file ghi với cấu hình này do Spark đọc
  private val bySpark = SQLConf.PARQUET_COMPRESSION.key -> "lz4"
  private val int96 = SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96"

  private val baseColumns = Seq(
    "id",
    "if(id % 11 = 0, null, id % 10) as v",
    "concat('s', id) as s",
    "timestamp_micros(id * 1000) as ts",
    "date_add(date'2000-01-01', cast(id % 1000 as int)) as dt")

  override def beforeAll(): Unit = {
    super.beforeAll()
    root = Utils.createTempDir()
    write(dir("plain"), 0, 100, baseColumns, micros)
    spark.read.parquet(path("plain")).createOrReplaceTempView("plain")
  }

  override def afterAll(): Unit = {
    try {
      if (root != null) Utils.deleteRecursively(root)
    } finally {
      super.afterAll()
    }
  }

  private def dir(name: String): File = new File(root, name)

  private def path(name: String): String = dir(name).getCanonicalPath

  /** Ghi thêm đúng một file gồm các dòng có id trong khoảng cho trước. */
  private def write(
      target: File,
      from: Long,
      until: Long,
      columns: Seq[String],
      confs: (String, String)*): Unit = withSQLConf(confs: _*) {
    writeParquet(spark.range(from, until, 1, 1).selectExpr(columns: _*), target)
  }

  private def readAs(view: String, target: File, schema: String): Unit =
    spark.read.schema(schema).parquet(target.getCanonicalPath).createOrReplaceTempView(view)

  /** Ghi file bằng parquet-mr, cho những kiểu Spark không tự ghi được. */
  private def writeForeign(
      target: File,
      fields: Seq[Type],
      rows: Int,
      encryption: Option[FileEncryptionProperties] = None)(fill: (Group, Int) => Unit): Unit = {
    val schema = new MessageType("spark_schema", fields: _*)
    val file = new File(target, "part-00000.parquet")
    val builder = ExampleParquetWriter.builder(new Path(file.toURI))
      .withType(schema)
      .withConf(spark.sessionState.newHadoopConf())
    encryption.foreach(properties => builder.withEncryption(properties))
    val writer = builder.build()
    try {
      val factory = new SimpleGroupFactory(schema)
      (0 until rows).foreach { row =>
        val group = factory.newGroup()
        fill(group, row)
        writer.write(group)
      }
    } finally {
      writer.close()
    }
  }

  private val idField: Type = Types.required(INT64).named("k")

  // Các cặp kiểu engine chưa đổi được, Spark đọc cả file
  private val StillSpark = Set(
    "INT32 đọc thành DATE",
    "DATE đọc thành INT",
    "TIMESTAMP_NTZ đọc thành TIMESTAMP",
    "TIMESTAMP đọc thành TIMESTAMP_NTZ",
    "INT96 đọc thành TIMESTAMP_NTZ",
    "BYTE_ARRAY chú thích DECIMAL đọc thành BINARY",
    "FIXED_LEN_BYTE_ARRAY đọc thành BINARY")

  // Nhóm D: kiểu trong file khác kiểu bảng nhưng Spark vẫn đọc được.
  Seq(
    ("INT32 đọc thành BIGINT", "cast(id - 50 as int)", "bigint", micros),
    ("INT32 đọc thành DOUBLE", "cast(id - 50 as int)", "double", micros),
    ("INT8 đọc thành BIGINT", "cast(id - 50 as tinyint)", "bigint", micros),
    ("INT32 đọc thành DATE", "cast(id - 50 as int)", "date", micros),
    ("DATE đọc thành INT", "date_add(date'1969-12-01', cast(id as int))", "int", micros),
    ("DATE đọc thành TIMESTAMP_NTZ", "date_add(date'1969-12-01', cast(id as int))",
      "timestamp_ntz", micros),
    ("TIMESTAMP_NTZ đọc thành TIMESTAMP",
      "cast(timestamp_micros(id * 1000001) as timestamp_ntz)", "timestamp", micros),
    ("TIMESTAMP đọc thành TIMESTAMP_NTZ", "timestamp_micros(id * 1000001)",
      "timestamp_ntz", micros),
    ("INT96 đọc thành TIMESTAMP_NTZ", "timestamp_micros(id * 1000001)", "timestamp_ntz", int96),
    ("DECIMAL(9,2) đọc thành DECIMAL(18,2)", "cast(id - 50 as decimal(9,2))",
      "decimal(18,2)", micros),
    ("DECIMAL(9,2) đọc thành DECIMAL(10,3)", "cast(id - 50 as decimal(9,2))",
      "decimal(10,3)", micros)
  ).foreach { case (name, expr, readType, timestampType) =>
    test(s"kiểu trong file khác kiểu bảng: $name") {
      withTempPath { target =>
        write(target, 0, 100, Seq(s"if(id % 7 = 0, null, $expr) as v", "id as k"), timestampType)
        withTempView("tm") {
          readAs("tm", target, s"v $readType, k bigint")
          val spark = if (StillSpark.contains(name)) 1 else 0
          checkFiles("select v, k from tm where k >= 0", 1 - spark, spark)()
          // Cột lệch kiểu không được chọn thì Rust vẫn đọc file.
          checkReadByRust("select k from tm where k >= 10")
        }
      }
    }
  }

  test("FLOAT đọc thành DOUBLE giữ đúng từng bit") {
    withTempPath { target =>
      write(target, 0, 100, Seq(
        "cast(case id % 5 when 0 then 'NaN' when 1 then '-0.0' when 2 then '-Infinity' " +
          "when 3 then '0.1' else null end as float) as v",
        "id as k"))
      withTempView("tm") {
        readAs("tm", target, "v double, k bigint")
        checkNative("select v, k from tm where k >= 0")
      }
    }
  }

  // Nhóm D: Spark không đọc được thì engine báo đúng lỗi đó.
  Seq(
    ("INT32 đọc thành STRING", "cast(id as int)", "string"),
    ("INT64 đọc thành INT", "id", "int"),
    ("STRING đọc thành INT", "cast(id as string)", "int"),
    ("BOOLEAN đọc thành INT", "id % 2 = 0", "int"),
    ("DOUBLE đọc thành FLOAT", "cast(id as double)", "float")
  ).foreach { case (name, expr, readType) =>
    test(s"lỗi giống Spark: $name") {
      withTempPath { target =>
        write(target, 0, 20, Seq(s"$expr as v", "id as k"))
        withTempView("tm") {
          readAs("tm", target, s"v $readType, k bigint")
          Seq("true", "false").foreach { codegen =>
            checkNativeFails("select v, k from tm where k >= 0", "FAILED_READ_FILE",
              SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen)
          }
        }
      }
    }
  }

  // Số không dấu và kiểu nhị phân đặc biệt chỉ ghi được bằng parquet-mr.
  Seq[(String, Type, String, (Group, Int) => Unit)](
    ("UINT32 đọc thành BIGINT",
      Types.required(INT32).as(LogicalTypeAnnotation.intType(32, false)).named("v"),
      "bigint", (g: Group, i: Int) => g.add("v", i - 5)),
    ("UINT8 đọc thành SMALLINT",
      Types.required(INT32).as(LogicalTypeAnnotation.intType(8, false)).named("v"),
      "smallint", (g: Group, i: Int) => g.add("v", 250 - i)),
    ("UINT64 đọc thành DECIMAL(20,0)",
      Types.required(INT64).as(LogicalTypeAnnotation.intType(64, false)).named("v"),
      "decimal(20,0)", (g: Group, i: Int) => g.add("v", i - 5L)),
    ("BYTE_ARRAY chú thích DECIMAL đọc thành BINARY",
      Types.required(BINARY).as(LogicalTypeAnnotation.decimalType(2, 20)).named("v"),
      "binary",
      (g: Group, i: Int) => g.add("v", Binary.fromConstantByteArray(BigInt(i - 5).toByteArray))),
    ("FIXED_LEN_BYTE_ARRAY đọc thành BINARY",
      Types.required(FIXED_LEN_BYTE_ARRAY).length(4).named("v"),
      "binary",
      (g: Group, i: Int) =>
        g.add("v", Binary.fromConstantByteArray(Array[Byte](0, -1, i.toByte, 127))))
  ).foreach { case (name, field, readType, fill) =>
    test(s"kiểu trong file khác kiểu bảng: $name") {
      withTempDir { target =>
        writeForeign(target, Seq(field, idField), 10) { (group, row) =>
          fill(group, row)
          group.add("k", row.toLong)
        }
        withTempView("tm") {
          readAs("tm", target, s"v $readType, k bigint")
          val spark = if (StillSpark.contains(name)) 1 else 0
          checkFiles("select v, k from tm where k >= 0", 1 - spark, spark)()
          checkReadByRust("select k from tm where k >= 3")
        }
      }
    }
  }

  private val duplicated = Seq("id as a", "id + 100 as A", "id as k")

  private def writeDuplicated(target: File): Unit =
    write(target, 0, 20, duplicated, SQLConf.CASE_SENSITIVE.key -> "true")

  test("hai cột trùng tên khác hoa thường, không phân biệt hoa thường thì lỗi như Spark") {
    withTempPath { target =>
      writeDuplicated(target)
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        withTempView("dup") {
          readAs("dup", target, "a bigint, k bigint")
          checkNativeFails("select a, k from dup where k >= 0", "_LEGACY_ERROR_TEMP_2093")
          readAs("dup", target, "k bigint")
          checkNative("select k from dup where k >= 0")
        }
      }
    }
  }

  test("hai cột khác hoa thường, phân biệt hoa thường thì Rust đọc đúng từng cột") {
    withTempPath { target =>
      writeDuplicated(target)
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        withTempView("dup") {
          readAs("dup", target, "A bigint, a bigint, k bigint")
          checkReadByRust("select A, a, k from dup where k >= 0")
        }
      }
    }
  }

  test("cột TIMESTAMP_MILLIS do Rust đọc") {
    withTempPath { target =>
      write(target, 0, 100, baseColumns, millis)
      withTempView("ms") {
        spark.read.parquet(target.getCanonicalPath).createOrReplaceTempView("ms")
        checkReadByRust("select id, ts from ms where id >= 0")
        checkReadByRust("select id from ms where ts > timestamp_micros(5000)")
        checkReadByRust("select id, s from ms where id >= 0")
      }
    }
  }

  test("file quay về Spark: codec lz4 kiểu Hadoop") {
    withTempPath { target =>
      writeParquet(spark.range(0, 100, 1, 1).selectExpr(baseColumns: _*), target,
        Map("compression" -> "lz4"))
      withTempView("lz") {
        spark.read.parquet(target.getCanonicalPath).createOrReplaceTempView("lz")
        checkFiles("select id, s, v from lz where id >= 0", 0, 1)()
      }
    }
  }

  Seq(true, false).foreach { plaintextFooter =>
    test(s"file quay về Spark: file mã hoá, phần cuối không mã hoá=$plaintextFooter") {
      withTempDir { target =>
        val builder = FileEncryptionProperties.builder(ParquetTestKey.footer)
        if (plaintextFooter) builder.withPlaintextFooter()
        val value: Type = Types.required(INT32).named("v")
        writeForeign(target, Seq(value, idField), 20, Some(builder.build())) { (group, row) =>
          group.add("v", row * 3)
          group.add("k", row.toLong)
        }
        withSQLConf("parquet.crypto.factory.class" ->
            classOf[FixedKeyDecryptionFactory].getName) {
          withTempView("enc") {
            readAs("enc", target, "v int, k bigint")
            checkFiles("select v, k from enc where k >= 0", 0, 1)()
          }
        }
      }
    }
  }

  // Kiểu timestamp, chế độ ghi DATE và chế độ ghi INT96
  Seq(
    ("TIMESTAMP_MICROS", "LEGACY", "CORRECTED"),
    ("TIMESTAMP_MICROS", "CORRECTED", "LEGACY"),
    ("INT96", "LEGACY", "CORRECTED"),
    ("INT96", "CORRECTED", "LEGACY")
  ).foreach { case (timestampType, dateMode, int96Mode) =>
    test(s"lịch cũ: $timestampType, ghi DATE $dateMode, ghi INT96 $int96Mode") {
      withTempPath { target =>
        write(target, 0, 40,
          Seq("id",
            "if(id % 2 = 0, date'1000-01-01', date'2020-01-01') as dt",
            "if(id % 3 = 0, timestamp'1000-01-01 01:02:03', " +
              "timestamp'2020-01-01 00:00:00') as ts"),
          SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> timestampType,
          SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> dateMode,
          SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> int96Mode)
        withTempView("old") {
          spark.read.parquet(target.getCanonicalPath).createOrReplaceTempView("old")
          Seq("dt", "ts").foreach { column =>
            checkReadByRust(s"select id, $column from old where id >= 0")
            checkReadByRust(s"select id from old where $column < date'1500-01-01'")
          }
          checkReadByRust("select id from old where id > 5")
        }
      }
    }
  }

  private def writeForeignDates(target: File, firstDay: Int): Unit = {
    val date: Type = Types.required(INT32).as(LogicalTypeAnnotation.dateType()).named("dt")
    writeForeign(target, Seq(date, idField), 10) { (group, row) =>
      group.add("dt", firstDay + row)
      group.add("k", row.toLong)
    }
  }

  // File không do Spark ghi thì chế độ rebase lúc đọc quyết định.
  Seq("CORRECTED", "LEGACY", "EXCEPTION").foreach { mode =>
    test(s"DATE của file ngoài Spark với chế độ đọc $mode") {
      val conf = SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> mode
      withTempDir { target =>
        writeForeignDates(target, 18000)
        withTempView("fd") {
          readAs("fd", target, "dt date, k bigint")
          checkReadByRust("select dt, k from fd where k >= 0", conf)
          checkReadByRust("select k from fd where k >= 3", conf)
        }
      }
    }
  }

  test("DATE trước 1582 của file ngoài Spark ở chế độ EXCEPTION lỗi như Spark") {
    withTempDir { target =>
      writeForeignDates(target, -300000)
      withTempView("fd") {
        readAs("fd", target, "dt date, k bigint")
        checkNativeFails("select dt, k from fd where k >= 0",
          "INCONSISTENT_BEHAVIOR_CROSS_VERSION",
          SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> "EXCEPTION")
      }
    }
  }

  // Nhóm D: một thư mục lẫn file Rust và file Spark, tất cả nằm trong một partition.
  private val onePartition = SQLConf.FILES_MIN_PARTITION_NUM.key -> "1"

  private def withMixed(f: => Unit): Unit = withTempPath { target =>
    // Spark đọc file theo kích thước giảm dần nên hai loại file xen kẽ nhau.
    Seq(2000, 1600, 1200, 800, 400).zipWithIndex.foreach { case (rows, i) =>
      val from = i * 10000L
      write(target, from, from + rows, baseColumns, if (i % 2 == 0) micros else bySpark)
    }
    withTempView("mixed") {
      spark.read.parquet(target.getCanonicalPath).createOrReplaceTempView("mixed")
      f
    }
  }

  Seq(
    "mặc định" -> Seq.empty[(String, String)],
    "không sinh mã" -> Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"),
    "batch 7 dòng" -> Seq(SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"),
    "batch của Spark 3 dòng" -> Seq(SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> "3"),
    "Spark đọc từng dòng" -> Seq(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false")
  ).foreach { case (name, extra) =>
    test(s"thư mục lẫn file Rust và file Spark giữ đúng thứ tự dòng: $name") {
      withMixed {
        val confs = onePartition +: extra
        withSQLConf(confs: _*) {
          assert(spark.table("mixed").rdd.getNumPartitions == 1)
        }
        checkFiles("select id, v, s, ts, dt from mixed where id >= 0", 3, 2)(confs: _*)
        checkFiles("select id + v, s, ts from mixed where v > 3", 3, 2)(confs: _*)
        checkFiles("select id, s from mixed where id >= 0", 3, 2)(confs: _*)
      }
    }
  }

  test("thư mục lẫn file Rust và file Spark chia nhiều partition") {
    withMixed {
      checkFiles("select id, v, s, ts from mixed where id >= 0", 3, 2)(
        SQLConf.FILES_MAX_PARTITION_BYTES.key -> "128MB",
        SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "128MB")
    }
  }

  test("bảng phân vùng lẫn file Rust và file Spark giữ đúng giá trị phân vùng") {
    withTempPath { target =>
      write(new File(target, "part=1"), 0, 300, baseColumns, micros)
      write(new File(target, "part=2"), 1000, 1200, baseColumns, bySpark)
      write(
        new File(target, "part=__HIVE_DEFAULT_PARTITION__"), 2000, 2100, baseColumns, bySpark)
      withTempView("pm") {
        spark.read.parquet(target.getCanonicalPath).createOrReplaceTempView("pm")
        checkFiles("select part, id, ts, s from pm where id >= 0", 1, 2)(onePartition)
        checkFiles(
          "select ts, part + 1 from pm where part is null or part = 1", 1, 1)(onePartition)
      }
    }
  }

  // File lớn đọc trước, file chứa dòng lỗi đọc sau.
  Seq(
    ("Rust rồi Spark", micros, bySpark),
    ("Spark rồi Rust", bySpark, micros),
    ("Spark rồi Spark", bySpark, bySpark)
  ).foreach { case (name, first, second) =>
    test(s"lỗi ANSI ở file thứ hai đúng ngữ cảnh: $name") {
      withTempPath { target =>
        val columns = Seq("id", "id - 2100 as v", "timestamp_micros(id * 1000) as ts")
        write(target, 0, 2000, columns, first)
        write(target, 2000, 2200, columns, second)
        withTempView("err") {
          spark.read.parquet(target.getCanonicalPath).createOrReplaceTempView("err")
          val ansi = SQLConf.ANSI_ENABLED.key -> "true"
          Seq("true", "false").foreach { codegen =>
            checkNativeFails("select id, 100 div v, ts from err", "DIVIDE_BY_ZERO",
              ansi, onePartition, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen)
          }
          checkNative("select id, 100 div v, ts from err limit 2050", ansi, onePartition)
        }
      }
    }
  }

  test("lỗi kiểu ở file thứ hai: LIMIT dừng trước thì thành công, đọc hết thì lỗi") {
    withTempPath { target =>
      write(target, 0, 3000, Seq("id as k", "concat('s', id) as v"))
      write(target, 5000, 5010, Seq("id as k", "cast(id as int) as v"))
      withTempView("bad") {
        readAs("bad", target, "k bigint, v string")
        checkNative("select k, v from bad where k >= 0 limit 5", onePartition)
        withSQLConf(onePartition) {
          assert(spark.sql("select k, v from bad where k >= 0 limit 5").collect().length == 5)
        }
        checkNativeFails(
          "select k, v from bad where k >= 0", "FAILED_READ_FILE", onePartition)
      }
    }
  }

  // Nhóm E: cả bảng do Spark đọc, đoạn Rust phía trên vẫn chạy.
  private def checkFileScan(query: String, confs: (String, String)*): Unit = {
    val plan = checkPartlyNative(query, FallbackReason.FILE_SCAN, confs: _*)
    assert(parquetMetric(plan, "nativeFiles") == 0, plan.toString)
  }

  private val plainQuery = "select id + 1, s from plain where id > 3"

  test("bảng không có đặc điểm nào ở mục 10.1 thì Rust đọc") {
    checkReadByRust(plainQuery)
    checkReadByRust(plainQuery, "spark.sql.nativeEngine.parquet.enabled" -> "true")
  }

  Seq(
    "tắt parquet.enabled" -> ("spark.sql.nativeEngine.parquet.enabled" -> "false"),
    "ignoreCorruptFiles" -> (SQLConf.IGNORE_CORRUPT_FILES.key -> "true"),
    "int96TimestampConversion" -> (SQLConf.PARQUET_INT96_TIMESTAMP_CONVERSION.key -> "true"),
    "đọc file archive" -> (SQLConf.ARCHIVE_FORMAT_READER_ENABLED.key -> "true")
  ).foreach { case (name, conf) =>
    test(s"cả bảng quay về Spark: $name") {
      Seq("true", "false").foreach { aqe =>
        checkFileScan(plainQuery, conf, SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe)
      }
      checkFileScan(plainQuery, conf, SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false")
      checkFileScan(plainQuery, conf,
        SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7")
    }
  }

  Seq("ignoreCorruptFiles").foreach { option =>
    test(s"cả bảng quay về Spark: tuỳ chọn đọc $option, bảng khác vẫn đọc bằng Rust") {
      withTempView("opt") {
        spark.read.option(option, "true").parquet(path("plain")).createOrReplaceTempView("opt")
        checkFileScan("select id + 1, s from opt where id > 3")
        val plan = checkPartlyNative(
          "select id, s from opt where id > 3 union all select id, s from plain where id > 3",
          FallbackReason.FILE_SCAN)
        assert(parquetMetric(plan, "nativeFiles") == 1, plan.toString)
      }
    }
  }

  test("ignoreCorruptFiles với một file hỏng trong thư mục cho kết quả như Spark") {
    withTempPath { target =>
      write(target, 0, 50, baseColumns, micros)
      Files.write(new File(target, "part-bad.parquet").toPath,
        "đây không phải Parquet".getBytes(UTF_8))
      withTempView("corrupt") {
        readAs("corrupt", target, "id bigint, s string")
        checkFileScan("select id + 1, s from corrupt where id > 3",
          SQLConf.IGNORE_CORRUPT_FILES.key -> "true")
      }
    }
  }

  Seq("file_name", "file_path", "file_size", "file_modification_time").foreach { field =>
    test(s"Rust đọc file kèm cột _metadata.$field") {
      // View tạm không có cột _metadata nên phải đọc thẳng thư mục
      val table = s"parquet.`${path("plain")}`"
      checkNative(s"select id, _metadata.$field from $table where id > 3")
    }
  }

  test("Rust đọc file kèm cột _metadata.row_index") {
    val table = s"parquet.`${path("plain")}`"
    checkNative(s"select id, _metadata.row_index from $table where id > 3")
  }

  test("cột có giá trị mặc định thêm sau do Rust đọc") {
    withTable("dflt") {
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        spark.sql("create table dflt (id bigint) using parquet")
        spark.sql("insert into dflt values (1), (2), (3)")
        spark.sql("alter table dflt add column c int default 5")
        spark.sql("insert into dflt values (4, 7), (5, null)")
      }
      checkNative("select id + 1, c from dflt where id > 0")
    }
  }

  test("đọc theo field ID bằng Rust") {
    val meta = new MetadataBuilder().putLong("parquet.field.id", 1).build()
    withTempPath { target =>
      writeParquet(spark.range(0, 50, 1, 1).select(col("id").as("old_name", meta)), target)
      withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
        withTempView("fid") {
          val schema = StructType(Seq(StructField("id", LongType, nullable = true, meta)))
          spark.read.schema(schema).parquet(target.getCanonicalPath)
            .createOrReplaceTempView("fid")
          checkReadByRust("select id + 1 from fid where id > 3")
        }
      }
    }
  }

  test("chuẩn hoá CHAR khi đọc chạy bằng Rust") {
    withTable("chars") {
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        spark.sql("create table chars (id bigint, c char(5)) using parquet")
        spark.sql("insert into chars values (1, 'a'), (2, 'abcde'), (3, null)")
      }
      withSQLConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true") {
        checkReadByRust("select id + 1, c from chars where id > 0")
        checkReadByRust("select id + 1 from chars where id > 0")
      }
    }
  }

  test("cả bảng quay về Spark: lớp con của ParquetFileFormat") {
    withTempView("sub") {
      spark.read.format(classOf[SubclassParquetFileFormat].getName).load(path("plain"))
        .createOrReplaceTempView("sub")
      checkFileScan("select id + 1, s from sub where id > 3")
    }
  }

  test("cả bảng quay về Spark: bị ép chạy trong một task") {
    val single = SQLConf.SINGLE_TASK_EXECUTION_ENABLED.key -> "true"
    checkFileScan(plainQuery, single)
    // Hai file vượt giới hạn số file nên không bị ép, Rust vẫn đọc.
    withTempPath { target =>
      write(target, 0, 50, baseColumns, micros)
      write(target, 50, 100, baseColumns, micros)
      withTempView("two") {
        spark.read.parquet(target.getCanonicalPath).createOrReplaceTempView("two")
        checkReadByRust("select id + 1, s from two where id > 3", single)
      }
    }
  }

  test("Parquet đọc bằng Data Source V2 có mã OPERATOR") {
    withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
      withTempView("v2") {
        spark.read.parquet(path("plain")).createOrReplaceTempView("v2")
        val plan = checkPartlyNative(
          "select id + 1, s from v2 where id > 3", FallbackReason.OPERATOR)
        assert(parquetMetric(plan, "nativeFiles") == 0, plan.toString)
      }
    }
  }
}
