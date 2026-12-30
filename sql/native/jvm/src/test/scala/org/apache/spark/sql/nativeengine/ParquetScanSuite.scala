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
import java.time.LocalDate

import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.DynamicPruningExpression
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.exchange.Exchange
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/** Lược đồ, phân vùng, row group và cách chia file khi Rust đọc Parquet. */
class ParquetScanSuite extends ParquetTestBase {

  private var base: File = _

  private val smallBlocks = Map("parquet.block.size" -> "1024")

  // Mọi file gộp vào một partition
  private val onePartition = Seq(
    SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0",
    SQLConf.FILES_MIN_PARTITION_NUM.key -> "1")

  private val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"

  private val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"

  override def beforeAll(): Unit = {
    super.beforeAll()
    base = Utils.createTempDir()

    // Giá trị tăng dần trong một file nên các row group có khoảng min max rời nhau
    writeParquet(spark.range(0, 1000, 1, 1).selectExpr(
      "id",
      "cast(id as int) as i",
      "cast(id as smallint) as sh",
      "cast(id div 10 as tinyint) as ti",
      "date_add(date'2020-01-01', cast(id as int)) as d",
      "concat('k', lpad(cast(id as string), 5, '0')) as str",
      "cast(concat('k', lpad(cast(id as string), 5, '0')) as binary) as bin",
      "concat(repeat('x', 100), lpad(cast(id as string), 5, '0')) as wide",
      "case when id < 200 then '' else cast(id as string) end as e",
      "case when id >= 500 then cast(id as int) end as half",
      "case when id % 100 != 0 then cast(id as int) end as holes",
      "cast(null as int) as z",
      "case when id % 97 = 0 then double('NaN') else cast(id as double) end as dbl"),
      dir("rg"), smallBlocks)
    view("rg")

    // Chuỗi ASCII, chuỗi nhiều byte rồi chuỗi sai UTF-8, để lộ so sánh byte có dấu
    val digits = "lpad(cast(id as string), 5, '0')"
    writeParquet(spark.range(0, 900, 1, 1).selectExpr(
      "id",
      s"""case when id < 300 then concat('a', $digits)
         |     when id < 600 then concat('é', $digits)
         |     else cast(concat(X'FF', cast($digits as binary)) as string) end as s""".stripMargin,
      s"""concat(case when id < 225 then X'00' when id < 450 then X'7F'
         |            when id < 675 then X'80' else X'FF' end,
         |       cast($digits as binary)) as b""".stripMargin),
      dir("high"), smallBlocks)
    view("high")

    writeParquet(spark.range(0, 80, 1, 8).selectExpr("id", "cast(id % 7 as int) as v"),
      dir("many"))
    view("many")

    writePartitioned(spark.range(0, 400, 1, 1).selectExpr("id", "cast(id div 100 as int) as p"),
      dir("fact"), "p")
    view("fact")

    writeParquet(spark.range(0, 4, 1, 1).selectExpr(
      "cast(id as int) as k", "cast(if(id = 2, 1, 0) as int) as flag"), dir("dim"))
    view("dim")
  }

  override def afterAll(): Unit = {
    try Utils.deleteRecursively(base) finally super.afterAll()
  }

  private def dir(name: String): File = new File(base, name)

  private def view(name: String): Unit =
    spark.read.parquet(dir(name).getCanonicalPath).createOrReplaceTempView(name)

  private def writePartitioned(data: => DataFrame, path: File, columns: String*): Unit =
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      data.write.mode("append").partitionBy(columns: _*).parquet(path.getCanonicalPath)
    }

  private def skipped(plan: SparkPlan): Long = parquetMetric(plan, "skippedRowGroups")

  /** Số dòng của từng row group trong một thư mục. */
  private def rowGroups(name: String): Seq[Long] =
    dir(name).listFiles().toSeq.filter(_.getName.endsWith(".parquet")).flatMap { file =>
      val input = HadoopInputFile.fromPath(
        new Path(file.toURI), spark.sessionState.newHadoopConf())
      val reader = ParquetFileReader.open(input)
      try reader.getFooter.getBlocks.asScala.map(_.getRowCount).toList
      finally reader.close()
    }

  private def checkAll(queries: Seq[String], confs: (String, String)*): Unit =
    queries.foreach(query => checkReadByRust(query, confs: _*))

  // Nhóm B: lược đồ

  Seq("mergeSchema", "lược đồ người dùng").foreach { mode =>
    test(s"cột thiếu trong một số file, đọc bằng $mode") {
      withTempPath { path =>
        writeParquet(
          spark.range(0, 10, 1, 1).selectExpr("id", "cast(id as int) as a"), path)
        writeParquet(
          spark.range(10, 25, 1, 1).selectExpr("id", "cast(id as string) as b"), path)
        val reader = if (mode == "mergeSchema") {
          spark.read.option("mergeSchema", "true")
        } else {
          spark.read.schema("id bigint, a int, b string, missing double")
        }
        withTempView("t") {
          reader.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
          Seq(
            "select id, a + 1, b from t",
            "select b, a from t where a is null",
            "select id from t where a is not null",
            "select id, coalesce(b, 'x') from t where b = '12' or a = 3").foreach { query =>
            checkFiles(query, 2, 0)()
          }
        }
      }
    }
  }

  test("mọi cột cần đọc đều không có trong file, số dòng vẫn đúng") {
    withTempView("t") {
      spark.read.schema("zzz int, yyy string").parquet(dir("rg").getCanonicalPath)
        .createOrReplaceTempView("t")
      checkAll(Seq(
        "select zzz, yyy from t where zzz is null",
        "select 1 as one from t where yyy is null",
        "select zzz, 1 as one from t where zzz is not null",
        "select yyy, 1 as one from t where zzz = 5"))
    }
  }

  test("điều kiện trên cột thiếu không làm mất dòng khi file có nhiều row group") {
    withTempView("t") {
      spark.read.schema("id bigint, extra int").parquet(dir("rg").getCanonicalPath)
        .createOrReplaceTempView("t")
      checkAll(Seq(
        "select id, extra from t where extra is null",
        "select id from t where extra is null and id > 900",
        "select id from t where extra is not null",
        "select id from t where extra = 1 or id = 3",
        "select id, coalesce(extra, 7) from t where coalesce(extra, 7) = 7"))
    }
  }

  test("thứ tự cột trong bảng khác trong file và khác nhau giữa các file") {
    withTempPath { path =>
      writeParquet(spark.range(0, 10, 1, 1).selectExpr(
        "id as a", "cast(id * 2 as int) as b", "cast(id as string) as c"), path)
      writeParquet(spark.range(10, 30, 1, 1).selectExpr(
        "cast(id as string) as c", "id as a", "cast(id * 3 as int) as b"), path)
      withTempView("t") {
        spark.read.schema("c string, a bigint, b int").parquet(path.getCanonicalPath)
          .createOrReplaceTempView("t")
        Seq(
          "select a, b, c from t",
          "select c, b + 1, a from t where a > 4 and b < 60",
          "select b from t where c = '7' or c = '17'").foreach { query =>
          checkFiles(query, 2, 0)()
        }
      }
    }
  }

  test("cột kiểu lồng nhau được chọn hay không đều đọc bằng Rust") {
    withTempPath { path =>
      writeParquet(spark.range(0, 50, 1, 1).selectExpr(
        "named_struct('id', id * 1000, 'name', 'sai') as st",
        "array(id, id + 1) as arr",
        "id",
        "map(cast(id as string), id) as m",
        "array(named_struct('x', id, 'y', array(id))) as deep",
        "cast(id as string) as name"), path)
      withTempView("t") {
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        checkAll(Seq(
          "select id + 1, name from t",
          "select name from t where id > 40",
          "select id from t where name = '17'",
          "select 1 as one from t"))
        checkAll(Seq(
          "select id + 1, arr from t",
          "select st.name, id + 1 from t",
          "select deep, m['3'] from t where id > 2"))
      }
    }
  }

  Seq(false, true).foreach { caseSensitive =>
    test(s"tên cột khác hoa thường, caseSensitive=$caseSensitive") {
      val conf = SQLConf.CASE_SENSITIVE.key -> caseSensitive.toString
      withTempPath { path =>
        writeParquet(spark.range(0, 1000, 1, 1).selectExpr(
          "id as Id", "cast(id % 9 as int) as `TÊN Gọi`"), path, smallBlocks)
        withTempView("t") {
          spark.read.schema("id bigint, `tên gọi` int").parquet(path.getCanonicalPath)
            .createOrReplaceTempView("t")
          checkAll(Seq(
            "select id, `tên gọi` + 1 from t",
            "select id from t where id > 900",
            "select id from t where id is not null",
            "select id from t where id is null",
            "select `tên gọi` from t where `tên gọi` = 4"), conf)
        }
      }
    }
  }

  test("hai file khác hoa thường tên cột, mergeSchema không phân biệt hoa thường") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      withTempPath { path =>
        writeParquet(spark.range(0, 10, 1, 1).selectExpr("id", "id * 2 as val"), path)
        writeParquet(spark.range(10, 30, 1, 1).selectExpr("id as ID", "id * 3 as VAL"), path)
        withTempView("t") {
          spark.read.option("mergeSchema", "true").parquet(path.getCanonicalPath)
            .createOrReplaceTempView("t")
          checkFiles("select id, val + 1 from t where val >= 0", 2, 0)()
        }
      }
    }
  }

  test("hai cột chỉ khác hoa thường khi caseSensitive bật") {
    val conf = SQLConf.CASE_SENSITIVE.key -> "true"
    withSQLConf(conf) {
      withTempPath { path =>
        writeParquet(spark.range(0, 100, 1, 1).selectExpr("id as a", "id + 1000 as A"), path)
        withTempView("t") {
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
          checkAll(Seq(
            "select A, a from t",
            "select a + 1 from t where A > 1050",
            "select A from t where a = 3"), conf)
        }
      }
    }
  }

  test("tên cột có dấu chấm, dấu cách, tiếng Việt và ký tự đặc biệt") {
    withTempPath { path =>
      // Cột a.b tăng còn trường b của struct a giảm, đọc nhầm cột là lộ ngay
      writeParquet(spark.range(0, 1000, 1, 1).selectExpr(
        "named_struct('b', 1000 - id) as a",
        "id as `a.b`",
        "id + 1 as `c d`",
        "id + 2 as `tên khách`",
        "id + 3 as `số tiền (VND)`",
        "id + 4 as `x#y%z`",
        "id + 5 as ` đầu cuối `",
        "id + 6 as `a,b;c{d}=e`"), path, smallBlocks)
      withTempView("t") {
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        checkAll(Seq(
          "select `a.b`, `c d`, `tên khách`, `số tiền (VND)` from t where `a.b` < 100",
          "select `x#y%z`, ` đầu cuối `, `a,b;c{d}=e` from t where `c d` > 900",
          "select `a.b` + 1 from t where `tên khách` = 502",
          "select ` đầu cuối ` from t where `x#y%z` <= 10",
          "select `c d` from t where `a,b;c{d}=e` >= 990",
          "select `a.b` from t where `số tiền (VND)` in (3, 700)"))
      }
    }
  }

  // Tên cột phân vùng, kiểu, giá trị SQL của từng phân vùng
  private val partitionCases: Seq[(String, Seq[String], Seq[String])] = Seq(
    ("int",
      Seq("-2147483648", "0", "1", "2147483647", "cast(null as int)"),
      Seq("p = 1", "p > 0", "p is null", "p is not null", "p in (0, 1)", "v > p")),
    ("string",
      Seq("'a b'", "'x=y'", "'a/b'", "'50%'", "'%20'", "'#1:2'", "'é tiếng Việt 漢 😀'",
        "\"q'[x]*?\"", "'thường'", "cast(null as string)"),
      Seq("p = 'a b'", "p = '50%'", "p = '%20'", "p > 'a'", "p is null", "p is not null",
        "p = 'é tiếng Việt 漢 😀'", "p = 'a/b' or v = 3")),
    ("date",
      Seq("date'0001-01-01'", "date'1582-10-10'", "date'1969-12-31'", "date'2024-02-29'",
        "date'9999-12-31'", "cast(null as date)"),
      Seq("p = date'2024-02-29'", "p < date'1970-01-01'", "p is null", "p is not null",
        "cast(p as string) = '1582-10-10' or v = 0")))

  partitionCases.foreach { case (kind, values, predicates) =>
    test(s"bảng phân vùng theo $kind, có phân vùng null") {
      withTempPath { path =>
        val cases = values.zipWithIndex
          .map { case (value, i) => s"when $i then $value" }.mkString(" ")
        writePartitioned(spark.range(0, 100, 1, 1).selectExpr(
          "id",
          "cast(id % 11 as int) as v",
          s"case cast(id % ${values.size} as int) $cases end as p"), path, "p")
        withTempView("t") {
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
          checkAll(Seq(
            "select p, id, v + 1 from t",
            "select id, p is null, p from t where v >= 0",
            // Chỉ cần cột phân vùng nên không đọc cột nào trong file
            "select p, p is not null as q from t",
            "select 1 as one from t") ++
            predicates.map(where => s"select id + 1, p from t where $where") ++
            predicates.map(where => s"select p, 1 as one from t where $where"))
          checkAll(Seq("select p, id from t", "select p is null as q from t"), smallBatch)
          checkAll(Seq("select p, id, v + 1 from t"), onePartition :+ smallBatch: _*)
        }
      }
    }
  }

  test("phân vùng nhiều cột, chỉ chọn cột phân vùng và không cần cột nào") {
    withTempPath { path =>
      writePartitioned(spark.range(0, 120, 1, 1).selectExpr(
        "id",
        "cast(id % 3 as int) as a",
        "if(id % 2 = 0, 'chẵn', 'lẻ') as b",
        "date_add(date'2020-01-01', cast(id % 4 as int)) as c"), path, "a", "b", "c")
      withTempView("t") {
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        checkAll(Seq(
          "select c, a, id, b from t",
          "select b, a + 1 from t",
          "select 1 as one from t where a = 1",
          "select 1 as one from t where a = 1 and b = 'lẻ' and c > date'2020-01-01'",
          "select 1 as one from t where a = 1 and id > 50",
          "select c, 1 as one from t where b = 'chẵn'"))
        // Cắt hết phân vùng thì không còn file nào
        checkFiles("select id + 1 from t where a = 99", 0, 0)()
        // Phép đếm và gom nhóm chạy trên kết quả của đoạn Rust
        checkAll(Seq(
          "select count(*) from t where a = 2 and id >= 0",
          "select b, count(*), sum(a + 1) from t where c >= date'2020-01-02' and id >= 0 " +
            "group by b"))
      }
    }
  }

  Seq("có dấu cách", "tiếng Việt đường dẫn", "a#b", "a%20b", "100%", "a+b & c", "x=y",
    "(1) 'q' @!,;$^~").zipWithIndex.foreach { case (name, i) =>
    test(s"đường dẫn file có ký tự đặc biệt số $i: $name") {
      val path = new File(dir(s"paths-$i"), name)
      writeParquet(
        spark.range(0, 30, 1, 2).selectExpr("id", "cast(id as string) as s"), path)
      withTempView("t") {
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        checkFiles("select id + 1, s from t where id >= 0", 2, 0)()
      }
    }
  }

  // Nhóm C: row group và chia file

  test("dữ liệu thử có nhiều row group") {
    Seq("rg", "high").foreach { name =>
      val groups = rowGroups(name)
      assert(groups.size >= 5, s"$name chỉ có row group: $groups")
    }
    checkAll(Seq(
      "select * from rg where id >= 0",
      "select id + 1, str, half, holes, dbl from rg",
      "select * from high where id >= 0"))
  }

  private def date(n: Long): String = s"date'${LocalDate.of(2020, 1, 1).plusDays(n)}'"

  private def key(n: Long): String = if (n < 0) "'j'" else f"'k$n%05d'"

  private def binaryKey(n: Long): String =
    key(n).stripPrefix("'").stripSuffix("'").getBytes("UTF-8")
      .map(b => f"$b%02X").mkString("X'", "", "'")

  // Cột và cách viết hằng số ứng với dòng thứ n
  private val orderedColumns: Seq[(String, Long => String)] = Seq(
    ("id", (n: Long) => n.toString),
    ("i", (n: Long) => n.toString),
    ("sh", (n: Long) => n.toString),
    ("d", date _),
    ("str", key _),
    ("bin", binaryKey _))

  orderedColumns.foreach { case (column, literal) =>
    test(s"bỏ row group theo cột $column, hằng số nằm đúng biên min max") {
      val groups = rowGroups("rg")
      // Dòng đầu của row group thứ hai và dòng đầu của row group cuối
      val second = groups.head
      val last = 1000 - groups.last
      def c(op: String, n: Long): String = s"$column $op ${literal(n)}"

      val skipping = Seq(
        c("=", 0), c("=", second - 1), c("=", second), c("=", 999),
        c("<", 1), c("<", second), c("<=", 0), c("<=", second - 1), c("<=", second),
        c(">", 998), c(">", last - 1), c(">=", 999), c(">=", last),
        c("=", -1), c("<", 0), c(">", 999), c(">=", 1000),
        s"$column in (${literal(3)}, ${literal(950)})",
        s"${literal(second)} = $column",
        s"$column >= ${literal(second)} and $column < ${literal(second + 3)}")
      skipping.foreach { where =>
        val plan = checkReadByRust(s"select id, $column from rg where $where")
        assert(skipped(plan) > 0, s"Không bỏ row group nào: $where")
      }

      val others = Seq(
        c(">=", 0), c("<=", 999), c(">", second - 1), c("<", last), c(">", second),
        s"$column in (${(0 until 12).map(k => literal(k * 90L)).mkString(", ")})",
        s"$column in (${literal(5)}, null)",
        s"${c("=", 3)} or ${c("=", 900)}",
        s"not (${c("<", second)})",
        s"${c("!=", second)}")
      checkAll(others.map(where => s"select id, $column from rg where $where"))
    }
  }

  test("bỏ row group theo cột tinyint có nhiều row group trùng khoảng") {
    Seq("ti = 0", "ti = 50", "ti = 99", "ti < 5", "ti <= 0", "ti > 95", "ti >= 99",
      "ti in (3, 90)").foreach { where =>
      val plan = checkReadByRust(s"select id, ti from rg where $where")
      assert(skipped(plan) > 0, s"Không bỏ row group nào: $where")
    }
    checkAll(Seq("select id from rg where ti = -128", "select id from rg where ti <= 127"))
  }

  test("bỏ row group theo số null: IS NOT NULL, cột toàn null và cột null một phần") {
    Seq("half is not null", "half = 700", "half < 600", "z is not null", "z = 0", "z > 0",
      "z in (1, 2)").foreach { where =>
      val plan = checkReadByRust(s"select id, half, z from rg where $where")
      assert(skipped(plan) > 0, s"Không bỏ row group nào: $where")
    }
    checkAll(Seq(
      "z is null",
      "half is null",
      "half is null and id > 400",
      "holes is not null",
      "holes is null",
      "holes = 100",
      "holes = 101",
      "coalesce(half, 0) = 0",
      "half <=> null",
      "z <=> null").map(where => s"select id, half, holes, z from rg where $where"))
  }

  test("chuỗi rỗng và chuỗi có phần đầu chung dài hơn 64 byte") {
    val prefix = "x" * 100
    checkAll(Seq(
      "e = ''",
      "e > ''",
      "e <= ''",
      "e >= ''",
      "e < ''",
      s"wide = '${prefix}00500'",
      s"wide < '${prefix}00100'",
      s"wide >= '${prefix}00900'",
      s"wide > '$prefix'",
      s"wide <= '$prefix'").map(where => s"select id, e from rg where $where"))
  }

  test("cột số thực có NaN không bị bỏ nhầm row group") {
    checkAll(Seq(
      "dbl = double('NaN')",
      "dbl > 990",
      "dbl >= double('NaN')",
      "dbl < 5",
      "dbl = 500",
      "dbl in (double('NaN'), 1.0)").map(where => s"select id, dbl from rg where $where"))
  }

  // Hằng chuỗi phải hợp lệ UTF-8 vì bộ lọc đẩy xuống của Spark đổi hằng sang String
  Seq("s > 'z'", "s < 'b'", "s >= 'é'", "s <= 'é00300'", "s = 'é00450'",
    "s in ('a00003', 'é00450')", "b > X'7F'", "b >= X'80'", "b < X'7F'", "b <= X'7F'",
    "b = X'FF3030373030'", "b >= X'FF'").foreach { where =>
    test(s"so sánh byte không dấu khi bỏ row group: $where") {
      val plan = checkReadByRust(s"select id, s, b from high where $where")
      assert(skipped(plan) > 0, s"Không bỏ row group nào: $where")
    }
  }

  test("tắt filterPushdown thì không bỏ row group nào") {
    Seq("id = 5", "str < 'k00100'", "d > date'2022-09-01'", "half is not null",
      "z is not null", "i in (3, 950)").foreach { where =>
      val plan = checkReadByRust(s"select id from rg where $where",
        SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false")
      assert(skipped(plan) == 0, s"Vẫn bỏ row group khi tắt filterPushdown: $where")
    }
  }

  Seq(512, 1500, 4096, 10000).foreach { bytes =>
    test(s"một file chia nhiều partition với maxPartitionBytes=$bytes không mất hay lặp dòng") {
      val confs = Seq(SQLConf.FILES_MAX_PARTITION_BYTES.key -> bytes.toString)
      withSQLConf(confs: _*) {
        assert(spark.sql("select id + 1 from rg").rdd.getNumPartitions > 1)
      }
      Seq(
        "select id + 0, str, half from rg",
        "select id + 1 from rg where id >= 0",
        "select id, str from rg where id > 450 and id < 650",
        "select id from rg where half is not null").foreach { query =>
        val plan = checkReadByRust(query, confs: _*)
        assert(parquetMetric(plan, "nativeFiles") > 1, s"File không bị chia: $query")
      }
      checkReadByRust("select count(*), count(distinct id), sum(i + 0) from rg where id >= 0",
        confs: _*)
    }
  }

  test("nhiều file gộp vào một partition giữ đúng thứ tự dòng") {
    withSQLConf(onePartition: _*) {
      assert(spark.sql("select id + 1 from many").rdd.getNumPartitions == 1)
    }
    Seq(
      "select v, id from many",
      "select id + v from many where v > 2").foreach { query =>
      checkFiles(query, 8, 0)(onePartition: _*)
      checkFiles(query, 8, 0)(onePartition :+ smallBatch: _*)
    }
    val plan = checkReadByRust("select id from many where id >= 70", onePartition: _*)
    assert(skipped(plan) > 0, "Không bỏ file nào ngoài khoảng")
  }

  test("file không có dòng nào, đứng một mình và lẫn với file có dữ liệu") {
    withTempPath { path =>
      writeParquet(spark.range(0, 0, 1, 1).selectExpr("id", "cast(id as string) as s"), path)
      withTempView("t") {
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        checkFiles("select id + 1, s from t", 1, 0)()
        checkFiles("select id from t where id > 0", 1, 0)()
      }
      writeParquet(spark.range(0, 10, 1, 1).selectExpr("id", "cast(id as string) as s"), path)
      withTempView("t") {
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        checkFiles("select id + 1, s from t", 2, 0)()
        checkFiles("select id from t where id > 5", 2, 0)(onePartition: _*)
      }
    }
  }

  test("LIMIT dừng sớm") {
    Seq(
      "select id + 1 from rg limit 1",
      "select id, str from rg where id >= 150 limit 5",
      "select id from rg where id > 995 limit 100",
      "select id + v from many limit 13",
      "select id from many where v = 3 limit 4").foreach { query =>
      checkReadByRust(query)
      checkReadByRust(query, smallBatch)
      checkReadByRust(query, onePartition: _*)
    }
  }

  test("batch nhỏ khi đọc nhiều row group và khi bỏ row group") {
    Seq("1", "7", "99", "101").foreach { rows =>
      checkAll(Seq(
        "select id + 0, str, half, holes from rg",
        "select id from rg where id > 250 and id < 420",
        "select id, s from high where s >= 'é'"),
        SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> rows)
    }
  }

  test("đọc file khi tắt wholeStage codegen") {
    checkAll(Seq(
      "select * from rg where id > 250 and half is null",
      "select id + 1, str from rg where str in ('k00001', 'k00999')",
      "select id, s, b from high where b > X'7F'",
      "select p, id from fact where p = 2 and id > 210",
      "select 1 as one from fact where p = 1"), noCodegen)
    checkFiles("select id, v from many where v > 2", 8, 0)(onePartition :+ noCodegen: _*)
  }

  Seq("true", "false").foreach { adaptive =>
    test(s"subquery trên cột phân vùng quyết định file được đọc, AQE=$adaptive") {
      val plan = checkReadByRust(
        "select id + 1, p from fact " +
          "where id >= 0 and p = (select max(k) from dim where flag = 1)",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive)
      // Đọc cả bốn phân vùng và bảng dim thì được năm file
      assert(parquetMetric(plan, "nativeFiles") < 5, "Không cắt được phân vùng")
    }
  }

  test("dynamic partition pruning với hai bảng") {
    val confs = Seq(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false")
    val query = "select f.id + 1, f.p, d.flag from fact f join dim d on f.p = d.k " +
      "where f.id >= 0 and d.flag = 1"
    withSQLConf(confs :+ (NativeEngineConf.ENABLED.key -> "false"): _*) {
      val df = spark.sql(query)
      df.collect()
      val scans = collectWithSubqueries(df.queryExecution.executedPlan) {
        case scan: FileSourceScanExec => scan
      }
      assert(scans.exists(_.partitionFilters.exists(_.isInstanceOf[DynamicPruningExpression])),
        s"Kế hoạch không có DPP:\n${df.queryExecution.executedPlan}")
    }
    val plan = checkReadByRust(query, confs: _*)
    assert(parquetMetric(plan, "nativeFiles") < 5, "DPP không cắt được phân vùng")
    checkReadByRust(query, confs :+ smallBatch: _*)
    // Mặc định bật AQE và chỉ cắt phân vùng khi dùng lại được bảng broadcast
    val adaptive = checkReadByRust(query)
    assert(parquetMetric(adaptive, "nativeFiles") < 5, "AQE không cắt được phân vùng")
  }

  test("subquery trong điều kiện trên cột dữ liệu chạy bằng Rust") {
    checkReadByRust(
      "select id + 1 from fact where id > (select max(k) - 5 from dim where flag >= 0)")
  }

  test("IN subquery thành semi join, hai bên vẫn đọc bằng Rust") {
    checkReadByRust("select id + 1 from fact where id >= 0 and id in (select k from dim)")
  }

  // Nhóm G: đoạn Rust chỉ đọc file, toán tử phía trên thấy trọn partition

  private def scanOnly(plan: SparkPlan): Seq[NativeExec] =
    nativePlans(plan).collect { case native: NativeExec if native.operators.isEmpty => native }

  test("bảng không có phép tính nào phía trên vẫn đọc bằng Rust") {
    Seq("select * from rg", "select id, v from many", "select * from fact", "select s, b from high",
      "select z from rg").foreach { query =>
      Seq(Nil, Seq(noCodegen), onePartition, onePartition :+ smallBatch).foreach { confs =>
        assert(scanOnly(checkReadByRust(query, confs: _*)).size == 1, query)
      }
    }
  }

  test("toán tử cần trọn partition nhận batch từ đoạn chỉ đọc file") {
    Seq(
      "select * from many order by v desc, id",
      "select id, row_number() over (partition by v order by id) as r from many",
      "select v, count(*), min(id) from many group by v",
      "select count(*) from many",
      "select first(id), last(v), max(str) from many full join rg using (id)",
      "select str, max(e) from rg group by str",
      "select id, monotonically_increasing_id() as m from many").foreach { query =>
      Seq(Nil, onePartition, onePartition :+ smallBatch).foreach { confs =>
        val plan = checkReadByRust(query, confs: _*)
        assert(scanOnly(plan).nonEmpty, s"$query\n$plan")
      }
    }
  }

  test("toán tử Spark đọc batch của đoạn chỉ đọc file") {
    Seq(
      "select id, v from many union all select id, i from rg",
      "select * from many distribute by v",
      "select /*+ broadcast(dim) */ * from fact cross join dim",
      "select v, sort_array(collect_list(id)) from many group by v").foreach { query =>
      val (_, plan) = compare(query, Nil)
      assert(scanOnly(plan).nonEmpty, s"$query\n$plan")
      assert(parquetMetric(plan, "sparkFiles") == 0, plan)
    }
  }

  test("tổng số thực trên nhiều file của một partition giống Spark từng bit") {
    withTempPath { path =>
      // Độ lớn chênh nhau nhiều nên đổi thứ tự cộng là lệch bit cuối
      writeParquet(spark.range(0, 4000, 1, 7).selectExpr(
        "id", "id % 3 as g",
        "cast(id * 0.1 as double) * pow(10, id % 11 - 5) as d",
        "cast(1.0D / (id + 1) as float) as f"), path)
      withTempView("t") {
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        val calls = "sum(d), avg(d), sum(f), stddev(d), var_pop(f), skewness(d), corr(d, f), " +
          "covar_samp(d, f), regr_slope(d, d)"
        Seq(s"select $calls from t", s"select g, $calls from t group by g",
          s"select $calls from t where id > 100",
          s"select g, sum(d + f) from t where id % 5 != 0 group by g").foreach { query =>
          checkFiles(query, 7, 0)(onePartition: _*)
          checkFiles(query, 7, 0)(onePartition :+ smallBatch: _*)
        }
      }
    }
  }

  test("input_file_name phía trên thì Spark đọc file") {
    Seq("select input_file_name() as f, * from many",
      "select input_file_name() as f, id from (select id from many where v > 2)").foreach { query =>
      checkFallback(query, FallbackReason.NON_DETERMINISTIC)
    }
  }

  test("bảng chia bucket giữ cách chia và thứ tự, phép nối không cần shuffle") {
    withTable("b1", "b2") {
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        Seq("b1" -> 3, "b2" -> 5).foreach { case (name, step) =>
          spark.range(0, 500, step, 1).selectExpr("id", s"id * $step as x")
            .write.bucketBy(4, "id").sortBy("id").format("parquet").saveAsTable(name)
        }
      }
      val confs = Seq(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.LEGACY_BUCKETED_TABLE_SCAN_OUTPUT_ORDERING.key -> "true")
      Seq("select * from b1 join b2 using (id)",
        "select id, count(*), sum(x) from b1 group by id").foreach { query =>
        val plan = checkReadByRust(query, confs: _*)
        assert(collect(plan) { case e: Exchange => e }.isEmpty, plan)
      }
    }
  }
}
