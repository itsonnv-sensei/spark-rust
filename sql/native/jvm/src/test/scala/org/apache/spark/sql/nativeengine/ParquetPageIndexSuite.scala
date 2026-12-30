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

import java.io.{File, RandomAccessFile}
import java.nio.{ByteBuffer, ByteOrder}
import java.time.LocalDate

import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path
import org.apache.parquet.bytes.BytesInput
import org.apache.parquet.column.{Encoding, ParquetProperties}
import org.apache.parquet.column.ParquetProperties.WriterVersion
import org.apache.parquet.column.statistics.Statistics
import org.apache.parquet.hadoop.{ParquetFileReader, ParquetFileWriter, ParquetOutputFormat}
import org.apache.parquet.hadoop.metadata.{ColumnChunkMetaData, CompressionCodecName}
import org.apache.parquet.hadoop.util.{HadoopInputFile, HadoopOutputFile}
import org.apache.parquet.schema.MessageTypeParser

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/** Bỏ qua từng trang Parquet bằng chỉ mục trang: kết quả giống Spark và số dòng đọc giảm. */
class ParquetPageIndexSuite extends ParquetTestBase {

  private var base: File = _

  private val total = 10000L
  private val groupRows = 2500L
  // Điều kiện hẹp chỉ được đọc vài trang, ít hơn nhiều so với một row group
  private val narrowRows = 600L

  private val pageOptions: Map[String, String] = Map(
    ParquetOutputFormat.PAGE_SIZE -> "1024",
    ParquetOutputFormat.PAGE_ROW_COUNT_LIMIT -> "100",
    "parquet.page.size.row.check.min" -> "10",
    "parquet.page.size.row.check.max" -> "10",
    ParquetOutputFormat.BLOCK_ROW_COUNT_LIMIT -> groupRows.toString,
    "compression" -> "snappy")

  private val variants: Seq[(String, Boolean, WriterVersion)] = Seq(
    ("dict_v1", true, WriterVersion.PARQUET_1_0),
    ("plain_v1", false, WriterVersion.PARQUET_1_0),
    ("dict_v2", true, WriterVersion.PARQUET_2_0),
    ("plain_v2", false, WriterVersion.PARQUET_2_0))

  private val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"
  private val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"
  private val noPushdown = SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false"

  private def data: DataFrame = {
    val digits = "lpad(cast(id as string), 5, '0')"
    spark.range(0, total, 1, 1).selectExpr(
      "id",
      "cast(id as int) as i",
      "cast(id as smallint) as sh",
      "cast(id div 50 - 100 as tinyint) as ti",
      "date_add(date'2000-01-01', cast(id as int)) as d",
      s"concat('k', $digits) as str",
      s"cast(concat('k', $digits) as binary) as bin",
      s"concat(repeat('x', 100), $digits) as wide",
      s"concat($digits, repeat('y', 100)) as longkey",
      s"""case when id < 5000 then concat('r', $digits)
         |  else cast(concat(X'FF', cast($digits as binary)) as string) end as raw""".stripMargin,
      "cast(id div 200 as int) as grp",
      "concat('g', lpad(cast(id div 200 as string), 3, '0')) as cat",
      s"cast(${total - 1} - id as int) as rev",
      // 7919 nguyên tố cùng nhau với số dòng nên đây là một hoán vị cố định
      s"cast(pmod(id * 7919, $total) as int) as rnd",
      // Cứ ba đoạn 500 dòng thì một đoạn toàn null, tạo ra các trang toàn null
      "case when (id div 500) % 3 != 1 then cast(id as int) end as runs",
      "case when id % 7 != 0 then cast(id as int) end as holes",
      "cast(id % 3 as tinyint) as c")
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    base = Utils.createTempDir()
    variants.foreach { case (name, dictionary, version) =>
      val options = pageOptions ++ Map(
        ParquetOutputFormat.ENABLE_DICTIONARY -> dictionary.toString,
        ParquetOutputFormat.WRITER_VERSION -> version.toString)
      writeParquet(data, dir(name), options)
      view(name)
    }
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.range(0, 6000, 1, 1).selectExpr("id", "cast(id % 3 as int) as p")
        .write.options(pageOptions).partitionBy("p").parquet(dir("fact").getCanonicalPath)
    }
    view("fact")
  }

  override def afterAll(): Unit = {
    try Utils.deleteRecursively(base) finally super.afterAll()
  }

  private def dir(name: String): File = new File(base, name)

  private def view(name: String): Unit =
    spark.read.parquet(dir(name).getCanonicalPath).createOrReplaceTempView(name)

  private def rowsRead(plan: SparkPlan): Long = parquetMetric(plan, "numInputRows")

  private def skipped(plan: SparkPlan): Long = parquetMetric(plan, "skippedRowGroups")

  private def parquetFiles(path: File): Seq[File] = {
    val children = Option(path.listFiles()).map(_.toSeq).getOrElse(Nil)
    children.filter(_.isDirectory).flatMap(parquetFiles) ++
      children.filter(f => f.isFile && f.getName.endsWith(".parquet"))
  }

  private def withReader[T](file: File)(f: ParquetFileReader => T): T = {
    val input = HadoopInputFile.fromPath(
      new Path(file.toURI), spark.sessionState.newHadoopConf())
    val reader = ParquetFileReader.open(input)
    try f(reader) finally reader.close()
  }

  /** Mọi đoạn cột của một cột, trên mọi file và row group. */
  private def chunksOf(path: File, column: String): Seq[ColumnChunkMetaData] = {
    val found = parquetFiles(path).flatMap { file =>
      withReader(file) { reader =>
        reader.getFooter.getBlocks.asScala.toList
          .flatMap(_.getColumns.asScala)
          .filter(_.getPath.toDotString == column)
      }
    }
    assert(found.nonEmpty, s"Không thấy cột $column trong $path")
    found
  }

  private def date(n: Long): String = s"date'${LocalDate.of(2000, 1, 1).plusDays(n)}'"

  private def key(n: Long): String = f"'k$n%05d'"

  private def binaryKey(n: Long): String =
    f"k$n%05d".getBytes("UTF-8").map(b => f"$b%02X").mkString("X'", "", "'")

  private def longKey(n: Long): String = f"'$n%05d" + "y" * 100 + "'"

  private def checkNarrow(query: String, confs: (String, String)*): Unit = {
    val plan = checkReadByRust(query, confs: _*)
    assert(rowsRead(plan) > 0 && rowsRead(plan) <= narrowRows,
      s"Không bỏ trang, đọc ${rowsRead(plan)} dòng: $query")
  }

  private def checkRows(query: String, expected: Long, confs: (String, String)*): Unit = {
    val plan = checkReadByRust(query, confs: _*)
    assert(rowsRead(plan) == expected,
      s"Đọc ${rowsRead(plan)} dòng thay vì $expected: $query")
  }

  test("dữ liệu thử có nhiều row group, nhiều trang và ranh giới trang lệch nhau") {
    variants.foreach { case (name, dictionary, _) =>
      val files = parquetFiles(dir(name))
      assert(files.size == 1, s"$name: $files")
      withReader(files.head) { reader =>
        val blocks = reader.getFooter.getBlocks.asScala.toList
        assert(blocks.map(_.getRowCount) == List.fill(4)(groupRows), name)
        blocks.foreach { block =>
          val pages = block.getColumns.asScala.map { chunk =>
            assert(reader.readColumnIndex(chunk) != null, s"$name ${chunk.getPath}")
            val index = reader.readOffsetIndex(chunk)
            assert(index.getPageCount > 1, s"$name ${chunk.getPath}")
            chunk.getPath.toDotString -> index.getPageCount
          }.toMap
          assert(pages("longkey") > pages("i"), s"$name: $pages")
        }
      }
      Seq("cat", "c").foreach { column =>
        assert(chunksOf(dir(name), column)
          .forall(_.getEncodings.asScala.exists(_.usesDictionary()) == dictionary),
          s"$name $column")
      }
    }
  }

  // Cột sắp tăng và cách viết hằng số ứng với dòng thứ n
  private val ascending: Seq[(String, Long => String)] = Seq(
    ("id", (n: Long) => n.toString),
    ("i", (n: Long) => n.toString),
    ("sh", (n: Long) => n.toString),
    ("d", date _),
    ("str", key _),
    ("bin", binaryKey _),
    ("longkey", longKey _))

  variants.foreach { case (name, _, _) =>
    test(s"$name: điều kiện hẹp trên cột sắp tăng chỉ đọc vài trang") {
      ascending.zipWithIndex.foreach { case ((column, literal), index) =>
        // Mỗi cột thử một phép khác nhau ở đầu, giữa và cuối file để suite chạy nhanh
        val predicates = Seq(
          s"$column = ${literal(Seq(0L, 4999L, 9999L)(index % 3))}",
          if (index % 2 == 0) {
            s"$column < ${literal(120)}"
          } else {
            s"$column > ${literal(9899)}"
          },
          if (index % 2 == 0) {
            s"$column in (${literal(3)}, ${literal(9990)})"
          } else {
            s"$column between ${literal(6200)} and ${literal(6320)}"
          })
        predicates.foreach { where =>
          checkNarrow(s"select id, $column, c from $name where $where")
        }
      }
    }

    test(s"$name: tinyint, cột sắp giảm và chuỗi có từ điển") {
      Seq("ti = -100", "ti = 5", "ti >= 98", "ti in (-99, 90)", "rev = 0", "rev < 100",
        "rev > 9900", "rev in (17, 9000)", "grp = 7", "cat = 'g049'", "cat < 'g001'",
        "raw < 'r00100'", "raw = 'r04999'").foreach { where =>
        checkNarrow(s"select id, ti, rev, cat, raw from $name where $where")
      }
    }

    test(s"$name: không dòng nào thoả") {
      Seq("id = -1", "id > 9999", "str < 'k'", "rev < 0", "id in (-1, 20000)").foreach { where =>
        checkRows(s"select id, str, wide from $name where $where", 0)
      }
    }

    test(s"$name: AND nhiều cột lấy giao các trang") {
      Seq("id > 4000 and rev > 5700", "id >= 100 and str < 'k00300' and bin > X'6B'",
        "d >= " + date(7000) + " and i < 7150 and id is not null").foreach { where =>
        checkNarrow(s"select id, wide, c from $name where $where")
      }
      // Row group đầu qua được min max nhưng giao các trang rỗng
      val plan = checkReadByRust(s"select id, wide from $name where id < 100 and rev <= 7599")
      assert(rowsRead(plan) == 0 && skipped(plan) == 4,
        s"đọc ${rowsRead(plan)} dòng, bỏ ${skipped(plan)} row group")
    }

    test(s"$name: điều kiện không đẩy xuống được thì đọc mọi dòng") {
      Seq("id != 5", "id % 100000 = 5", "id = 5 or c = 1", "c = 1 or str = 'k00007'",
        "rev is not null", "id >= 0").foreach { where =>
        checkRows(s"select id, str from $name where $where", total)
      }
    }

    test(s"$name: null, trang toàn null, dữ liệu xáo trộn và chuỗi bị cắt ngắn") {
      val notNull = checkReadByRust(s"select id, runs from $name where runs is not null")
      assert(rowsRead(notNull) >= 6500 && rowsRead(notNull) < total, rowsRead(notNull).toString)
      // Giá trị nằm trong đoạn null nên không trang nào chứa được
      val inNulls = checkReadByRust(s"select id, runs from $name where runs = 750")
      assert(rowsRead(inNulls) <= narrowRows, rowsRead(inNulls).toString)
      Seq("runs = 1200", "runs < 90", "holes = 701", "holes <= 60", "holes > 9950")
        .foreach(where => checkNarrow(s"select id, runs, holes from $name where $where"))

      val prefix = "x" * 100
      Seq("runs is null and id < 1100", "holes = 700", "holes is null", "rnd = 5",
        "rnd in (1, 5000, 9999)", "rnd < 100 and id > 5000", s"wide = '${prefix}00500'",
        s"wide > '$prefix'", "longkey > '09990'", "longkey < '00010'")
        .foreach { where =>
          checkReadByRust(s"select id, runs, holes, rnd from $name where $where")
        }
    }

    test(s"$name: chuỗi sai UTF-8 so theo byte không dấu") {
      val plan = checkReadByRust(s"select id, raw from $name where raw > 'z'")
      assert(rowsRead(plan) >= 5000 && rowsRead(plan) <= 5000 + narrowRows,
        rowsRead(plan).toString)
      checkNarrow(s"select id, raw from $name where raw > 'z' and id < 5100")
    }

    test(s"$name: chọn cột khác cột điều kiện, mọi cột và chỉ đếm dòng") {
      Seq(
        s"select wide from $name where id = 5000",
        s"select c, ti from $name where str = 'k02500'",
        s"select * from $name where id between 2450 and 2550",
        s"select 1 as one from $name where id < 100",
        s"select count(*) from $name where id > 9900").foreach(checkNarrow(_))
    }

    test(s"$name: tắt filterPushdown thì đọc mọi dòng") {
      Seq("id = 5", "str < 'k00100'", "runs is not null").foreach { where =>
        val plan = checkReadByRust(s"select id, str from $name where $where", noPushdown)
        assert(rowsRead(plan) == total && skipped(plan) == 0, where)
      }
    }
  }

  Seq("dict_v1", "plain_v2").foreach { name =>
    for ((label, confs) <- Seq(
        "batch 7 dòng" -> Seq(smallBatch),
        "batch 101 dòng" ->
          Seq(SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "101"),
        "tắt wholeStage codegen" -> Seq(noCodegen),
        "tắt wholeStage codegen, batch 7 dòng" -> Seq(noCodegen, smallBatch))) {
      test(s"$name: bỏ trang với $label") {
        Seq("id in (3, 2499, 2500, 9990)", "id > 4000 and rev > 5700", "runs = 1200",
          "cat = 'g012'").foreach { where =>
          checkNarrow(s"select id, str, wide, runs from $name where $where", confs: _*)
        }
        checkRows(s"select id, str from $name where id = -1", 0, confs: _*)
      }
    }

    test(s"$name: LIMIT trên các trang đã chọn") {
      Seq(
        s"select id, str from $name where id > 9000 limit 5",
        s"select id, wide from $name where id in (7, 9000) limit 2",
        s"select id from $name where rev < 100 limit 1").foreach { query =>
        checkReadByRust(query)
        checkReadByRust(query, smallBatch)
      }
    }
  }

  test("bảng phân vùng, chỉ chọn cột phân vùng và chỉ đếm dòng") {
    Seq("select p from fact where id < 50", "select p, id from fact where id = 4321",
      "select 1 as one from fact where p = 1 and id > 5900",
      "select p, p is not null as q from fact where id in (7, 5999)").foreach { query =>
      val plan = checkReadByRust(query)
      // Ba phân vùng, mỗi phân vùng chỉ cần vài trang
      assert(rowsRead(plan) <= narrowRows, s"đọc ${rowsRead(plan)} dòng: $query")
    }
    checkReadByRust("select p, p is not null as q from fact")
    checkReadByRust("select p from fact where id is not null", smallBatch)
  }

  test("cột điều kiện không có ColumnIndex thì chỉ điều kiện đó bị bỏ qua") {
    withTempPath { path =>
      val options = pageOptions + ("parquet.column.statistics.enabled#id" -> "false")
      writeParquet(data.where(s"id < $groupRows"), path, options)
      assert(chunksOf(path, "id").forall(_.getColumnIndexReference == null))
      assert(chunksOf(path, "i").forall(_.getColumnIndexReference != null))
      withTempView("t") {
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        checkRows("select id, i from t where id < 100", groupRows)
        checkNarrow("select id, i from t where id < 2000 and i < 100")
      }
    }
  }

  Seq("OffsetIndex", "ColumnIndex").foreach { kind =>
    test(s"$kind của cột điều kiện bị hỏng thì đọc cả row group và không lỗi") {
      withTempPath { path =>
        writeParquet(data.where(s"id < ${2 * groupRows}"), path, pageOptions)
        val files = parquetFiles(path)
        assert(files.size == 1)
        val ranges = chunksOf(path, "id").map { chunk =>
          val ref = if (kind == "OffsetIndex") {
            chunk.getOffsetIndexReference
          } else {
            chunk.getColumnIndexReference
          }
          (ref.getOffset, ref.getLength)
        }
        val raf = new RandomAccessFile(files.head, "rw")
        try ranges.foreach { case (offset, length) =>
          raf.seek(offset)
          raf.write(Array.fill(length)(0xFF.toByte))
        } finally raf.close()
        // Bỏ file checksum cũ, nếu không Hadoop báo lỗi trước khi engine thấy byte hỏng
        new File(files.head.getParentFile, s".${files.head.getName}.crc").delete()
        withTempView("t") {
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
          checkRows("select id, str from t where id = 10", groupRows)
          checkReadByRust("select id, str, wide from t where id > 2400 and id < 2600")
        }
      }
    }
  }

  // Spark luôn ghi chỉ mục trang nên phải ghi tay. Hàm writeDataPage không nhận số dòng thì
  // parquet-mr không ghi OffsetIndex cho đoạn cột đó.
  private def writeByHand(file: File, offsetIndex: String => Boolean): Unit = {
    val schema = MessageTypeParser.parseMessageType(
      "message spark_schema { required int64 k; required int64 v; }")
    val writer = new ParquetFileWriter(
      HadoopOutputFile.fromPath(new Path(file.toURI), spark.sessionState.newHadoopConf()),
      schema, ParquetFileWriter.Mode.CREATE, 128L * 1024 * 1024, 8,
      ParquetProperties.DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH,
      ParquetProperties.DEFAULT_STATISTICS_TRUNCATE_LENGTH,
      ParquetProperties.DEFAULT_PAGE_WRITE_CHECKSUM_ENABLED)
    writer.start()
    (0L until 3L).foreach { block =>
      val rows = block * 500 until (block + 1) * 500
      writer.startBlock(rows.size)
      schema.getColumns.asScala.foreach { column =>
        val name = column.getPath.head
        writer.startColumn(column, rows.size, CompressionCodecName.UNCOMPRESSED)
        rows.grouped(50).foreach { page =>
          val stats = Statistics.createStats(column.getPrimitiveType)
          val buffer = ByteBuffer.allocate(page.size * 8).order(ByteOrder.LITTLE_ENDIAN)
          page.foreach { value =>
            stats.updateStats(value)
            buffer.putLong(value)
          }
          val bytes = BytesInput.from(buffer.array(), 0, buffer.capacity())
          // Cột required không có byte mức lặp và mức định nghĩa
          if (offsetIndex(name)) {
            writer.writeDataPage(page.size, buffer.capacity(), bytes, stats, page.size.toLong,
              Encoding.BIT_PACKED, Encoding.BIT_PACKED, Encoding.PLAIN)
          } else {
            writer.writeDataPage(page.size, buffer.capacity(), bytes, stats,
              Encoding.BIT_PACKED, Encoding.BIT_PACKED, Encoding.PLAIN)
          }
        }
        writer.endColumn()
      }
      writer.endBlock()
    }
    writer.end(new java.util.HashMap[String, String]())
  }

  Seq(
    ("cả hai cột", Set("k", "v"), 500L),
    ("cột v", Set("v"), 500L),
    ("không cột nào", Set.empty[String], 50L)).foreach { case (label, missing, both) =>
    test(s"thiếu OffsetIndex ở $label") {
      withTempPath { path =>
        assert(path.mkdirs())
        writeByHand(new File(path, "part-0.parquet"), name => !missing.contains(name))
        Seq("k", "v").foreach { column =>
          assert(chunksOf(path, column)
            .forall(c => (c.getOffsetIndexReference == null) == missing.contains(column)))
        }
        withTempView("t") {
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
          checkRows("select k, v from t where k = 742", both)
          // Chỉ đọc cột k nên OffsetIndex của cột v không liên quan
          checkRows("select k from t where k = 742", if (missing.contains("k")) 500L else 50L)
          checkReadByRust("select k, v from t where k > 480 and k <= 1020")
        }
      }
    }
  }
}
