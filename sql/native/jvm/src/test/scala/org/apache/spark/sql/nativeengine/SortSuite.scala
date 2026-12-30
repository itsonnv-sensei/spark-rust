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

import scala.concurrent.duration._

import org.apache.spark.{SparkConf, SparkEnv}
import org.apache.spark.sql.execution.{GlobalLimitExec, LocalLimitExec, SortExec, SparkPlan}
import org.apache.spark.sql.execution.TakeOrderedAndProjectExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/** Hàm kiểm tra dùng chung của test sắp xếp và test gộp bước cuối. */
trait SortAggregateChecks extends NativeEngineTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.nativeEngine.shuffle.enabled", "true")

  /** Kế hoạch cuối không còn toán tử Spark nào thuộc các lớp đã nêu. */
  protected def assertReplaced(plan: SparkPlan, banned: Class[_ <: SparkPlan]*): Unit = {
    val left = collectWithSubqueries(plan) { case p if banned.exists(_.isInstance(p)) => p }
    assert(left.isEmpty, s"Còn toán tử Spark ${left.map(_.nodeName)}. Kế hoạch:\n$plan")
    assert(nativePlans(plan).nonEmpty, s"Không có toán tử Rust. Kế hoạch:\n$plan")
  }
}

/** Test chạy với bộ nhớ off-heap nhỏ để buộc đổ file tạm. */
trait SpillTestBase extends SortAggregateChecks {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.memory.offHeap.enabled", "true")
    .set("spark.memory.offHeap.size", "32m")
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "1")

  /** Sau câu truy vấn không còn file tạm và không còn bộ nhớ thực thi bị giữ. */
  protected def checkNoLeftover(): Unit = {
    eventually(timeout(10.seconds), interval(50.milliseconds)) {
      val files = SparkEnv.get.blockManager.diskBlockManager.getAllFiles()
        .filter(_.getName.startsWith("temp_local"))
      assert(files.isEmpty, s"Còn file tạm: $files")
      assert(SparkEnv.get.memoryManager.executionMemoryUsed == 0, "bộ nhớ chưa trả hết")
    }
  }
}

/** ORDER BY, SORT BY, LIMIT và OFFSET chạy bằng Rust. */
class SortSuite extends ParquetTestBase with SortAggregateChecks {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")

  private var base: File = _

  private val sources = Seq("r" -> "luồng dòng", "p" -> "Parquet")

  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  private val legacy = SQLConf.ANSI_ENABLED.key -> "false"
  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"
  // Ép ORDER BY kèm LIMIT thành Sort rồi Limit thay vì TakeOrderedAndProject
  private val noTopK = "spark.sql.execution.topKSortFallbackThreshold" -> "0"
  // Gộp partition theo số byte nên hai bên có thể gộp khác nhau, đổi thứ tự của SORT BY
  private val noCoalesce = "spark.sql.adaptive.coalescePartitions.enabled" -> "false"

  private def batch(rows: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> rows.toString

  private def nullEvery(n: Int, value: String): String = s"if(id % $n = 0, null, $value)"

  private val columns: Seq[(String, String)] = Seq(
    "b" -> nullEvery(7, "id % 3 = 0"),
    "i8" -> nullEvery(13, "cast(id % 256 - 128 as tinyint)"),
    "i16" -> nullEvery(14, "cast((id % 50 - 25) * 1000 as smallint)"),
    "i32" -> ("case when id % 15 = 0 then null when id = 1 then -2147483648 " +
      "when id = 2 then 2147483647 else cast(id % 40 - 20 as int) end"),
    "i64" -> ("case when id % 16 = 0 then null when id = 1 then -9223372036854775808L " +
      "when id = 2 then 9223372036854775807L else (id % 30 - 15) * 100000000000 end"),
    "f" -> nullEvery(17, "cast(cast(id % 100 - 50 as double) * 0.5D as float)"),
    "d" -> nullEvery(18, "cast(id % 90 - 45 as double) * 0.25D"),
    "dec7" -> nullEvery(19, "cast((id % 200 - 100) * 1.25 as decimal(7,2))"),
    "dec18" -> nullEvery(21, "cast((id % 60 - 30) * 1234567890.12 as decimal(18,2))"),
    "dec38" -> nullEvery(22,
      "cast(concat(cast(id % 45 - 22 as string), '123456789012345678901234567.5') " +
        "as decimal(38,4))"),
    "dt" -> nullEvery(23, "date_add(date'1969-12-31', cast(id % 37 - 18 as int) * 400)"),
    "ts" -> nullEvery(24, "timestamp_micros((id % 31 - 15) * 86400000001)"),
    "ntz" -> nullEvery(25, "cast(timestamp_micros((id % 33 - 16) * 3600000007) " +
      "as timestamp_ntz)"),
    "s" -> ("case when id % 17 = 0 then null when id % 19 = 0 then '' " +
      "when id % 23 = 0 then cast(X'ff00c3' as string) " +
      "when id % 29 = 0 then 'a' when id % 31 = 0 then cast(X'6100' as string) " +
      "when id % 37 = 0 then 'Đà Nẵng' when id % 41 = 0 then repeat('a', 40) " +
      "else concat('khoá ', cast(id % 29 as string)) end"),
    "bin" -> ("case when id % 26 = 0 then null when id % 19 = 0 then X'' " +
      "when id % 7 = 0 then X'ff' else cast(concat('b', cast(id % 21 as string)) as binary) end"))

  override def beforeAll(): Unit = {
    super.beforeAll()
    base = Utils.createTempDir()

    val selected = columns.map { case (name, expr) => s"$expr as $name" }.mkString(", ")
    val select = s"select id, cast(id % 5 as int) as g, $selected"
    register("t", s"$select from range(0, 600, 1, 3)", 3)
    register("one", s"$select from range(0, 600, 1, 1)", 1)
    register("e", s"$select from range(0, 0, 1, 1)", 1)

    val specials = Seq("NaN", "-0.0", "0.0", "Infinity", "-Infinity", "1", "-1", null,
      "NaN", "0.0", "-0.0", null)
    val rows = specials.zipWithIndex.map { case (v, i) =>
      val text = if (v == null) "null" else s"'$v'"
      s"($i, cast($text as double), cast($text as float))"
    }
    register("fl", s"select * from values ${rows.mkString(", ")} as v(id, d, f)", 2)

    // Dòng 3 gây chia cho 0
    register("errs", "select * from values (1, 1, 5), (2, 1, 1), (3, 1, 0), (4, 1, 2) " +
      "as v(id, g, v)", 1)
    register("big", "select id, hash(id) as h from range(0, 5000, 1, 2)", 2)
  }

  override def afterAll(): Unit = {
    try Utils.deleteRecursively(base) finally super.afterAll()
  }

  /** Đăng ký cùng một dữ liệu thành hai view: name_r là luồng dòng, name_p là Parquet. */
  private def register(name: String, query: String, partitions: Int): Unit = {
    val (rows, schema) = withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      val df = spark.sql(query)
      (df.queryExecution.toRdd.map(_.copy()).collect().toSeq, df.schema)
    }
    def frame = spark.internalCreateDataFrame(
      spark.sparkContext.parallelize(rows, partitions), schema)
    frame.createOrReplaceTempView(s"${name}_r")
    val path = new File(base, name)
    writeParquet(frame, path)
    spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView(s"${name}_p")
  }

  private def checkSort(query: String, confs: (String, String)*): SparkPlan = {
    val plan = checkNative(query, confs: _*)
    assertReplaced(plan, classOf[SortExec])
    plan
  }

  /** Còn TakeOrderedAndProject thì bên dưới nó phải có toán tử Rust. */
  private def checkTopK(query: String, confs: (String, String)*): Unit = {
    val plan = checkNative(query, confs: _*)
    val takes = collectWithSubqueries(plan) { case t: TakeOrderedAndProjectExec => t }
    assert(takes.forall(t => nativePlans(t.child).nonEmpty),
      s"Top K chưa chạy bằng Rust: $query\n$plan")
  }

  /** Câu có LIMIT nằm dưới phép gộp, nên Spark dùng LocalLimit và GlobalLimit. */
  private def checkLimit(query: String, confs: (String, String)*): Unit = {
    val plan = checkNative(query, confs: _*)
    assertReplaced(plan, classOf[SortExec], classOf[LocalLimitExec], classOf[GlobalLimitExec])
  }

  private def checkSparkSort(query: String, confs: (String, String)*): Unit = {
    val (_, plan) = compare(query, confs)
    assert(collectWithSubqueries(plan) { case s: SortExec => s }.nonEmpty,
      s"Sort đáng lẽ do Spark chạy: $query\n$plan")
  }

  // ORDER BY theo kiểu

  private val orderings = Seq("asc", "desc", "asc nulls last", "desc nulls first")

  columns.map(_._1).foreach { column =>
    test(s"ORDER BY cột $column, mọi chiều và vị trí null") {
      // id đứng sau để dòng bằng khoá có thứ tự xác định
      orderings.foreach { order =>
        checkSort(s"select $column, id from t_r order by $column $order, id")
      }
      checkSort(s"select * from t_p order by $column desc, id desc")
      checkSort(s"select $column from t_p order by $column", batch(7))
    }
  }

  test("ORDER BY nhiều khoá, chiều trộn") {
    sources.foreach { case (src, _) =>
      Seq("g asc, s desc nulls first, id",
        "s asc nulls last, dec38 desc, id desc",
        "b, i8 desc, i16, i32 desc, i64, id",
        "dt desc, ts, ntz desc nulls last, bin, id",
        "dec7, dec18 desc, f, d desc, id").foreach { keys =>
        checkSort(s"select * from t_$src order by $keys")
      }
    }
  }

  test("ORDER BY số thực với NaN, -0.0, vô cực và null") {
    sources.foreach { case (src, _) =>
      orderings.foreach { order =>
        checkSort(s"select id, d, f from fl_$src order by d $order, id")
        checkSort(s"select id, d, f from fl_$src order by f $order, id", batch(1))
      }
    }
  }

  test("ORDER BY khoá là biểu thức") {
    sources.foreach { case (src, _) =>
      Seq("i32 % 7", "-i16", "coalesce(d, 0.0D)", "cast(dec18 as string)",
        "case when b then s else 'khác' end", "concat(s, cast(g as string))",
        "length(s)", "i64 > 0").foreach { key =>
        Seq(ansi, legacy).foreach { mode =>
          checkSort(s"select id, s, i32 from t_$src order by $key desc, id", mode)
        }
      }
    }
  }

  test("ORDER BY với AQE tắt, tắt whole stage, batch nhỏ và một partition") {
    Seq(Seq(noAqe), Seq(noCodegen), Seq(noCodegen, noAqe), Seq(batch(1)), Seq(batch(7)))
      .foreach { confs =>
        checkSort("select * from t_r order by s, d desc, id", confs: _*)
        checkSort("select * from one_p order by g, id desc", confs: _*)
        checkSort("select h, id from big_r order by h, id", confs: _*)
      }
  }

  test("ORDER BY bảng rỗng và partition rỗng") {
    sources.foreach { case (src, _) =>
      // AQE thấy bảng rỗng thì bỏ luôn toán tử sắp xếp
      checkSort(s"select * from e_$src order by s, id", noAqe)
      compare(s"select * from e_$src order by s, id", Nil)
      checkSort(s"select * from t_$src where id < 0 order by s, id", noAqe)
      checkSort(s"select * from t_$src where id < 3 order by s, id", noAqe)
    }
  }

  // SORT BY

  test("SORT BY chỉ xếp trong từng partition") {
    sources.foreach { case (src, _) =>
      checkSort(s"select * from one_$src sort by s desc, id")
      checkSort(s"select id, d from t_$src sort by d, id", noAqe)
      checkSort(s"select * from e_$src sort by id")
    }
  }

  test("DISTRIBUTE BY rồi SORT BY, có partition rỗng") {
    Seq(Seq(noAqe), Seq(noCoalesce), Seq(noCoalesce, batch(7))).foreach { confs =>
      checkSort("select g, s, id from t_r distribute by g sort by s, id", confs: _*)
      checkSort("select g, id from t_r distribute by 1 sort by id desc", confs: _*)
      checkSort("select s, id from t_r cluster by s", confs :+ noCodegen: _*)
    }
  }

  // Radix sort của Spark đổi chỗ dòng khi gặp null nên không giữ thứ tự vào
  columns.map(_._1).foreach { column =>
    test(s"thứ tự dòng trùng khoá khi sắp theo một cột $column có null") {
      sources.foreach { case (src, _) =>
        orderings.foreach { ordering =>
          checkSort(s"select $column, id from one_$src sort by $column $ordering")
        }
        checkSort(s"select $column, id from one_$src sort by $column", batch(7))
        checkSort(s"select $column, id from one_$src sort by $column",
          "spark.sql.sort.enableRadixSort" -> "false")
      }
    }
  }

  test("dòng bằng khoá giữ thứ tự vào trong một partition") {
    // Spark không cam kết điều này, nhưng sắp trong bộ nhớ hiện tại là sắp ổn định
    sources.foreach { case (src, _) =>
      checkSort(s"select g, b, id from one_$src sort by g, b")
      checkSort(s"select g, b, id from one_$src sort by g desc, b desc", batch(7))
    }
  }

  // Lỗi trong khoá

  test("khoá đầu có thể lỗi") {
    sources.foreach { case (src, _) =>
      Seq(Seq(ansi), Seq(ansi, batch(1)), Seq(ansi, noCodegen), Seq(ansi, noAqe)).foreach {
        confs =>
          checkNativeFails(s"select * from errs_$src sort by 100 div v, id",
            "DIVIDE_BY_ZERO", confs: _*)
      }
      checkSort(s"select * from errs_$src sort by 100 div v, id", legacy)
    }
  }

  test("khoá sau chỉ lỗi khi Spark thật sự phải so tới nó") {
    sources.foreach { case (src, _) =>
      // Khoá đầu khác nhau hết nên Spark không bao giờ tính khoá sau
      compare(s"select * from errs_$src sort by id, 100 div v", Seq(ansi))
      // Khoá đầu bằng nhau hết nên Spark phải tính khoá sau
      val (outcome, _) = compare(s"select * from errs_$src sort by g, 100 div v", Seq(ansi))
      assert(outcome.isInstanceOf[Failure], outcome)
      checkSort(s"select * from errs_$src sort by g, 100 div v, id", legacy)
    }
  }

  // ORDER BY kèm LIMIT

  test("ORDER BY kèm LIMIT dùng top K") {
    sources.foreach { case (src, _) =>
      Seq(1, 7, 100, 10000).foreach { n =>
        checkTopK(s"select id, s, d from t_$src order by s desc, id limit $n")
      }
      checkTopK(s"select id from t_$src order by i64 desc, id limit 25", batch(7))
      checkTopK(s"select id + 1, i32 from t_$src order by i32, id limit 25", noAqe)
      // Dòng trùng khoá có thể khác nhau ở cột khác thì Spark tự chọn
      compare(s"select id from t_$src order by d, i64 desc, id limit 25", Seq(batch(7)))
      compare(s"select id + 1, upper(s) from t_$src order by dec38, id limit 25", Nil)
      checkTopK(s"select id, s from t_$src order by s nulls last, id limit 20 offset 13")
      compare(s"select id from t_$src order by id limit 0", Nil)
    }
    // Khoá trùng nhiều nên chỉ so khoá
    checkTopK("select g from t_r order by g desc limit 150")
  }

  test("Sort rồi LocalLimit và GlobalLimit chạy bằng Rust") {
    sources.foreach { case (src, _) =>
      Seq("limit 1", "limit 100", "limit 10000", "limit 50 offset 20", "offset 590",
        "limit 5 offset 1000").foreach { clause =>
        val query = "select count(*), sum(id), min(id), max(id), sum(hash(s, id)) from " +
          s"(select id, s from t_$src order by s, id $clause)"
        checkLimit(query, noTopK)
        checkLimit(query, noTopK, noAqe)
        checkLimit(query, noTopK, batch(7))
      }
    }
  }

  test("thứ tự dòng sau Sort và Limit được giữ nguyên") {
    checkSort("select id, s from t_r order by s, id limit 40", noTopK)
    checkSort("select id, s from t_r order by s, id limit 40 offset 15", noTopK)
  }

  // LIMIT và OFFSET không sắp xếp

  test("LIMIT và OFFSET trên một partition") {
    sources.foreach { case (src, _) =>
      Seq("limit 0", "limit 1", "limit 7", "limit 100", "limit 1000", "limit 30 offset 8",
        "offset 595", "offset 1000").foreach { clause =>
        val query = "select count(*), sum(id), min(id), max(id) from " +
          s"(select id from one_$src $clause)"
        compare(query, Nil)
        compare(query, Seq(batch(7)))
        compare(query, Seq(noCodegen, noAqe))
      }
      checkLimit(s"select count(*), sum(id) from (select id from one_$src limit 100)")
    }
  }

  test("LIMIT trên nhiều partition chỉ so số dòng") {
    sources.foreach { case (src, _) =>
      Seq(1, 199, 599, 601).foreach { n =>
        checkLimit(s"select count(*) from (select id from t_$src limit $n)", noAqe)
        checkLimit(s"select count(*) from (select id from t_$src limit $n)")
      }
      compare(s"select count(*) from (select id from e_$src limit 5)", Nil)
    }
  }

  test("LIMIT dừng trước dòng lỗi") {
    sources.foreach { case (src, _) =>
      Seq(Seq(ansi), Seq(ansi, batch(1)), Seq(ansi, noCodegen)).foreach { confs =>
        compare(s"select count(*), sum(q) from (select 100 div v as q from errs_$src limit 2)",
          confs)
        checkNativeFails(
          s"select count(*), sum(q) from (select 100 div v as q from errs_$src limit 3)",
          "DIVIDE_BY_ZERO", confs: _*)
      }
    }
  }

  // Phần phải để Spark sắp

  test("khoá có collation ICU do Spark sắp, LCASE thì chạy bằng Rust") {
    checkSparkSort("select id, s from t_r order by s collate UNICODE_CI, id")
    checkNative("select id, s from t_r order by s collate UTF8_LCASE, id")
  }

  test("khoá ARRAY và STRUCT chạy bằng Rust") {
    checkNative("select id, g from t_r order by array(g), id")
    checkNative("select id, g from t_r order by struct(g, s), id")
  }
}

/** Sắp xếp dữ liệu lớn hơn bộ nhớ, phải đổ file tạm. */
class SortSpillSuite extends SpillTestBase {

  private val source = "(select id, (id * 7919) % 1000 as k, " +
    "concat('dòng số ', cast(id % 100003 as string)) as s from range(0, 1500000, 1, 1))"

  /** Băm theo đúng thứ tự dòng trong từng partition, để không kéo mọi dòng về driver. */
  private def digest(query: String, engine: Boolean): (Seq[(Long, Long)], SparkPlan) =
    withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
      val df = spark.sql(query)
      val parts = df.queryExecution.toRdd.mapPartitions { rows =>
        var count = 0L
        var hash = 0L
        rows.foreach { row =>
          count += 1
          hash = hash * 31 + row.getLong(0)
          hash = hash * 31 + row.getLong(1)
          hash = hash * 31 + row.getUTF8String(2).hashCode
        }
        Iterator((count, hash))
      }.collect().toSeq
      (parts, df.queryExecution.executedPlan)
    }

  private def checkDigest(query: String): Unit = {
    val (expected, _) = digest(query, engine = false)
    val (actual, plan) = digest(query, engine = true)
    assert(actual == expected, s"Engine khác Spark: $query\n$plan")
    assertReplaced(plan, classOf[SortExec])
    checkNoLeftover()
  }

  test("ORDER BY đổ đĩa") {
    checkDigest(s"select id, k, s from $source order by k desc, s, id")
  }

  test("SORT BY đổ đĩa") {
    checkDigest(s"select id, k, s from $source sort by k, s, id")
  }

  test("top K lớn hơn bộ nhớ") {
    val query = "select count(*), sum(id), sum(hash(id, s)) from " +
      s"(select id, s from $source order by s, id limit 1200000)"
    val plan = checkNative(query, "spark.sql.execution.topKSortFallbackThreshold" -> "0")
    assertReplaced(plan, classOf[SortExec], classOf[LocalLimitExec], classOf[GlobalLimitExec])
    checkNoLeftover()
  }

  test("lỗi giữa chừng sau khi đã đổ đĩa vẫn dọn hết file") {
    val query = s"select id, k, s from $source sort by k, 100 div (id - 1400000)"
    checkNativeFails(query, "DIVIDE_BY_ZERO", SQLConf.ANSI_ENABLED.key -> "true")
    checkNoLeftover()
  }
}
