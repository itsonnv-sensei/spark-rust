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

import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.{ParquetFileReader, ParquetInputFormat}
import org.apache.parquet.hadoop.util.HadoopInputFile

import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/** Bỏ row group nhờ bloom filter khi đọc, và bloom filter do Rust ghi so với Spark. */
class ParquetBloomSuite extends ParquetTestBase {

  private var base: File = _

  private val noDictionary = "parquet.enable.dictionary" -> "false"
  private val bloomAll = "parquet.bloom.filter.enabled" -> "true"
  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"

  override def beforeAll(): Unit = {
    super.beforeAll()
    base = Utils.createTempDir()
    val path = new File(base, "bloom")
    // Một row group, giá trị cách nhau nên min max không loại được giá trị nằm giữa
    writeParquet(spark.range(0, 1000, 1, 1).selectExpr(
      "cast(id * 10 as int) as i",
      "id * 10000000000L as l",
      "cast((id % 50) * 2 as tinyint) as t",
      "concat('k', cast(id * 10 as string)) as s",
      "cast(concat('b', cast(id * 10 as string)) as binary) as bin",
      "date_add(date'2000-01-01', cast(id * 10 as int)) as d"),
      path, Map(bloomAll, noDictionary))
    spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("bloom")
  }

  override def afterAll(): Unit = {
    try Utils.deleteRecursively(base) finally super.afterAll()
  }

  private def skipped(plan: SparkPlan): Long = parquetMetric(plan, "skippedRowGroups")

  private def skippedFor(condition: String, confs: (String, String)*): Long =
    skipped(checkReadByRust(s"select * from bloom where $condition", (confs :+ noAqe): _*))

  test("giá trị không có trong bloom filter thì bỏ row group") {
    Seq(
      "i = 5",
      "l = 15",
      "t = 3",
      "s = 'k5'",
      "bin = X'6235'",
      "d = date'2000-01-06'",
      "i in (5, 15, 25)").foreach { condition =>
      assert(skippedFor(condition) > 0, condition)
    }
  }

  test("giá trị có trong file thì đọc như thường") {
    Seq("i = 10", "s = 'k10'", "t = 4", "l = 10000000000", "i in (5, 10)").foreach { condition =>
      assert(skippedFor(condition) == 0, condition)
    }
  }

  test("tắt parquet.filter.bloom.enabled thì không tra bloom filter") {
    assert(skippedFor("i = 5", ParquetInputFormat.BLOOM_FILTERING_ENABLED -> "false") == 0)
  }

  private def createSource(): Unit = createData("nguon",
    """select cast(id * 10 as int) as i
      |  , id * 10000000000L as l
      |  , concat('k', cast(id * 10 as string)) as s
      |  , cast(concat('b', cast(id * 10 as string)) as binary) as bin
      |  , date_add(date'2000-01-01', cast(id as int)) as d
      |  , timestamp'2020-01-01 00:00:00' + make_dt_interval(0, 0, 0, id) as ts
      |  , cast(id as double) / 3 as x
      |  , cast(id as decimal(7, 2)) as d1
      |  , cast(id * 123456789 as decimal(30, 5)) as d3
      |from range(0, 1000)""".stripMargin, partitions = 1)

  private def withReader[T](dir: File)(f: ParquetFileReader => T): T = {
    val files = dir.listFiles().filter(_.getName.endsWith(".parquet"))
    assert(files.length == 1, files.mkString(", "))
    val input = HadoopInputFile.fromPath(
      new Path(files.head.toURI), spark.sessionState.newHadoopConf())
    Utils.tryWithResource(ParquetFileReader.open(input))(f)
  }

  /** Cỡ bitset của từng cột, 0 là không có bloom filter. */
  private def bitsets(dir: File): Seq[(String, Int)] = withReader(dir) { reader =>
    reader.getFooter.getBlocks.asScala.toSeq.flatMap(_.getColumns.asScala.map { column =>
      val filter = reader.readBloomFilter(column)
      column.getPath.toDotString -> (if (filter == null) 0 else filter.getBitsetSize)
    })
  }

  private def createdBy(dir: File): String =
    withReader(dir)(_.getFooter.getFileMetaData.getCreatedBy)

  /** Ghi bảng nguon bằng Spark rồi bằng Rust, bloom filter hai bên phải cùng cỡ. */
  private def checkWritten(options: (String, String)*)(check: File => Unit): Unit =
    withTempPath { root =>
      val Seq(expected, actual) = Seq(false, true).map { engine =>
        val path = new File(root, engine.toString)
        withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
          // Có điều kiện lọc để Rust tính ra dữ liệu cần ghi
          val source = spark.sql("select * from nguon where i >= 0")
          source.write.options(options.toMap).parquet(path.getCanonicalPath)
        }
        path
      }
      assert(createdBy(actual).startsWith("parquet-rs"), "file không do Rust ghi")
      assert(bitsets(actual) == bitsets(expected))
      check(actual)
    }

  /** parquet-java tìm thấy dòng đã ghi, Rust bỏ được row group theo bloom filter của mình. */
  private def checkValues(path: File): Unit = {
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      val written = spark.read.parquet(path.getCanonicalPath)
      val rows = spark.table("nguon").collect()
      Seq(rows.head, rows(499), rows.last).foreach { row =>
        row.schema.fieldNames.foreach { name =>
          val value = row.getAs[Any](name)
          assert(written.where(col(name) === lit(value)).count() >= 1, s"$name = $value")
        }
      }
    }
    withTempView("ghi") {
      spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("ghi")
      checkReadByRust("select i from ghi where s = 'k4990' and d1 = 499", noAqe)
      // Vài giá trị vắng mặt để một lần dương tính giả không làm test sai
      val skips = Seq(75, 85, 95).map { value =>
        skipped(checkReadByRust(s"select i from ghi where i = $value", noAqe))
      }
      assert(skips.sum > 0)
    }
  }

  test("bloom filter theo cấu hình từng cột cùng cỡ với Spark và đọc lại được") {
    createSource()
    checkWritten(
      noDictionary,
      "parquet.bloom.filter.enabled#s" -> "true",
      "parquet.bloom.filter.expected.ndv#i" -> "1000",
      "parquet.bloom.filter.fpp#i" -> "0.05")(checkValues)
  }

  test("bloom filter bật cho mọi cột với trần max.bytes") {
    createSource()
    checkWritten(noDictionary, bloomAll, "parquet.bloom.filter.max.bytes" -> "4096")(checkValues)
  }

  test("bloom filter của cột mã hoá từ điển cùng cỡ với Spark") {
    createSource()
    checkWritten(bloomAll)(checkValues)
  }
}
