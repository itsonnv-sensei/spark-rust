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

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.optimizer.DecimalAggregates
import org.apache.spark.sql.execution.{ExpandExec, SparkPlan}
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/** Mọi bước của GROUP BY, gồm bước gộp cuối sau shuffle, chạy bằng Rust. */
class FinalAggregateSuite extends ParquetTestBase with SortAggregateChecks {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")
    .set(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key, "false")

  private var base: File = _

  private val sources = Seq("r" -> "luồng dòng", "p" -> "Parquet")

  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  private val legacy = SQLConf.ANSI_ENABLED.key -> "false"
  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"
  private val keepDecimal =
    SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> DecimalAggregates.ruleName

  private def batch(rows: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> rows.toString

  private def nullEvery(n: Int, value: String): String = s"if(id % $n = 0, null, $value)"

  // Số thực là bội của 0.25 nên tổng chính xác, không phụ thuộc thứ tự trộn
  private val columns: Seq[(String, String)] = Seq(
    "b" -> nullEvery(7, "id % 3 = 0"),
    "i8" -> nullEvery(13, "cast(id % 256 - 128 as tinyint)"),
    "i16" -> nullEvery(14, "cast((id % 50 - 25) * 1000 as smallint)"),
    "i32" -> nullEvery(15, "cast((id % 40 - 20) * 100000000 as int)"),
    "i64" -> nullEvery(16, "(id % 30 - 15) * 100000000000"),
    "f" -> nullEvery(17, "cast(cast(id % 100 - 50 as double) * 0.5D as float)"),
    "d" -> nullEvery(18, "cast(id % 90 - 45 as double) * 0.25D"),
    "dec7" -> nullEvery(19, "cast((id % 200 - 100) * 1.25 as decimal(7,2))"),
    "dec18" -> nullEvery(21, "cast((id % 60 - 30) * 1234567890.12 as decimal(18,2))"),
    "dec38" -> nullEvery(22,
      "cast(concat(cast(id % 45 - 22 as string), '123456789012345678901234567.5') " +
        "as decimal(38,4))"),
    "dt" -> nullEvery(23, "date_add(date'1970-01-01', cast(id % 37 - 18 as int))"),
    "ts" -> nullEvery(24, "timestamp_micros((id % 31 - 15) * 86400000001)"),
    "ntz" -> nullEvery(25, "cast(timestamp_micros((id % 33 - 16) * 3600000007) " +
      "as timestamp_ntz)"),
    "s" -> ("case when id % 17 = 0 then null when id % 19 = 0 then '' " +
      "when id % 23 = 0 then cast(X'ff00c3' as string) " +
      "else concat('khoá ', cast(id % 29 as string)) end"),
    "bin" -> ("case when id % 26 = 0 then null when id % 19 = 0 then X'' " +
      "else cast(concat('b', cast(id % 21 as string)) as binary) end"),
    // Nhóm g = 4 chỉ toàn null
    "an" -> "if(id % 5 = 4, null, cast(id as int))")

  private val numericColumns =
    Seq("i8", "i16", "i32", "i64", "f", "d", "dec7", "dec18", "dec38", "an")

  private val orderedOnlyColumns = Seq("b", "dt", "ts", "ntz")

  private val Max64 = "9223372036854775807L"
  private val MaxDec = s"cast('${"9" * 38}' as decimal(38,0))"

  private val narrowCalls =
    "count(*), count(i32), sum(i32), sum(d), sum(dec18), avg(i64), avg(dec7), min(dt), max(ts)"

  override def beforeAll(): Unit = {
    super.beforeAll()
    base = Utils.createTempDir()

    val selected = columns.map { case (name, expr) => s"$expr as $name" }.mkString(", ")
    // Nhóm g = 0 chiếm phần lớn số dòng
    val g = nullEvery(11, "cast(if(id % 3 = 0, id % 5, 0) as int)")
    val select = s"select id, $g as g, $selected"
    register("t", s"$select from range(0, 600, 1, 3)", 3)
    register("one", s"$select from range(0, 600, 1, 1)", 1)
    register("e", s"$select from range(0, 0, 1, 1)", 1)
    // Chỉ partition giữa có giá trị, nên FIRST và LAST bỏ null không phụ thuộc thứ tự trộn
    register("mid", "select cast(id % 2 as int) as g, " +
      "if(id >= 10 and id < 20, cast(id % 2 + 7 as int), null) as x from range(0, 30, 1, 3)", 3)
    register("fl", "select * from values " + Seq(
      "(0, 'NaN')", "(0, '1')", "(1, 'Infinity')", "(1, '-Infinity')", "(2, '-0.0')",
      "(2, '-0.0')", "(3, '0.0')", "(3, '-0.0')", "(4, null)", "(4, null)", "(5, 'Infinity')",
      "(5, '1')", "(6, '-0.0')", "(6, null)", "(7, 'NaN')", "(7, 'NaN')").mkString(", ") +
      " as v(g, text)", 3)
    register("of_long", s"select * from values (1, $Max64), (2, 5L), (1, 1L), (2, 6L) " +
      "as v(g, x)", 2)
    register("of_dec", s"select * from values (1, $MaxDec), (2, cast(7 as decimal(38,0))), " +
      s"(1, $MaxDec), (2, cast(8 as decimal(38,0))) as v(g, x)", 2)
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

  /** Spark có HashAggregate, còn kế hoạch của engine không còn toán tử đó. */
  private def checkFinal(query: String, confs: (String, String)*): SparkPlan = {
    withSQLConf(confs :+ (NativeEngineConf.ENABLED.key -> "false"): _*) {
      val df = spark.sql(query)
      df.collect()
      val aggregates = collectWithSubqueries(df.queryExecution.executedPlan) {
        case a: HashAggregateExec => a
      }
      assert(aggregates.nonEmpty, s"Spark không dùng HashAggregate: $query")
    }
    val plan = checkNative(query, confs: _*)
    assertReplaced(plan, classOf[HashAggregateExec])
    plan
  }

  private def checkFinalFails(query: String, condition: String, confs: (String, String)*): Unit = {
    val (outcome, plan) = compare(query, confs)
    outcome match {
      case f: Failure => assert(f.condition.startsWith(condition), s"$query\n$f\n$plan")
      case _ => fail(s"Câu truy vấn đáng lẽ phải lỗi: $query\n$plan")
    }
    assertReplaced(plan, classOf[HashAggregateExec])
  }

  private def calls(column: String): String = {
    val sums = if (numericColumns.contains(column)) s"sum($column), avg($column), " else ""
    s"count($column), ${sums}min($column), max($column)"
  }

  // Hàm gộp theo kiểu

  (numericColumns ++ orderedOnlyColumns).foreach { column =>
    test(s"count, sum, avg, min, max trên cột $column") {
      sources.foreach { case (src, _) =>
        Seq(ansi, legacy).foreach { mode =>
          checkFinal(s"select g, ${calls(column)} from t_$src group by g", mode, keepDecimal)
          val total = s"select ${calls(column)} from t_$src"
          if (column == "dec38") {
            // Mã sinh giữ tổng trong biến nên engine được phép để Spark gộp
            compare(total, Seq(mode, keepDecimal))
            checkFinal(total, mode, keepDecimal, noCodegen)
          } else {
            checkFinal(total, mode, keepDecimal)
          }
        }
      }
    }
  }

  test("các hàm thống kê trộn từ nhiều partition") {
    val moments = Seq("stddev_pop", "stddev_samp", "var_pop", "var_samp", "skewness", "kurtosis")
      .map(f => s"$f(cast(i8 as double))").mkString(", ")
    val pairs = Seq("covar_pop", "covar_samp", "corr")
      .map(f => s"$f(cast(i8 as double), d)").mkString(", ")
    Seq(Seq(ansi), Seq(legacy), Seq("spark.sql.legacy.statisticalAggregate" -> "true"),
      Seq(noCodegen), Seq(batch(7))).foreach { confs =>
      // Luồng dòng để trạng thái một phần giống hệt Spark
      checkFinal(s"select g, $moments from t_r group by g", confs: _*)
      checkFinal(s"select g, $pairs from t_r group by g", confs: _*)
      checkFinal(s"select $moments, $pairs from t_r", confs: _*)
      // Nhóm một dòng và nhóm không có dòng nào
      checkFinal(s"select id, $moments, $pairs from t_r where id < 30 group by id", confs: _*)
      checkFinal(s"select $moments, $pairs from e_r", confs: _*)
    }
  }

  test("first, last, max_by, min_by và phép bit") {
    sources.foreach { case (src, _) =>
      val query = "first(i32), first(i32, true), last(dec18), last(dec18, true), any_value(dt), " +
        "max_by(i64, id), min_by(i64, id), bit_and(i16), bit_or(i16), bit_xor(i64)"
      checkFinal(s"select g, $query from one_$src group by g")
      checkFinal(s"select $query from one_$src")
      checkFinal(s"select g, first(x, true), last(x, true), max(x), count(x) " +
        s"from mid_$src group by g")
      checkFinal(s"select first(x, true), last(x, true) from mid_$src where g = 1")
    }
  }

  test("count mọi kiểu, count nhiều cột và count(*)") {
    sources.foreach { case (src, _) =>
      val each = columns.map(c => s"count(${c._1})").mkString(", ")
      checkFinal(s"select g, $each, count(*), count(i8, s, d) from t_$src group by g")
      checkFinal(s"select $each, count(*), count(1), count(null) from t_$src")
    }
  }

  // Khoá

  test("khoá mọi kiểu, một cột và nhiều cột") {
    sources.foreach { case (src, _) =>
      (columns.map(_._1).filterNot(_ == "an") ++
        Seq("s, b, dec18", "bin, s", "dt, ts, ntz, i64", "g, f, d, i8, i32, dec38"))
        .foreach { keys =>
          checkFinal(s"select $keys, count(*), sum(i64), min(id) from t_$src group by $keys",
            keepDecimal)
        }
      checkFinal(s"select distinct g, b, s from t_$src")
      checkFinal(s"select id % 250, count(*) from t_$src group by id % 250", batch(7))
    }
  }

  test("NaN, -0.0, vô cực trong khoá và trong giá trị") {
    sources.foreach { case (src, _) =>
      val values = "(select g, cast(text as double) as d, cast(text as float) as f " +
        s"from fl_$src)"
      Seq(Seq(ansi), Seq(legacy), Seq(batch(1)), Seq(noCodegen)).foreach { confs =>
        checkFinal("select g, sum(d), avg(d), min(d), max(d), sum(f), min(f), max(f) " +
          s"from $values group by g", confs: _*)
        checkFinal(s"select d, count(*), sum(g) from $values group by d", confs: _*)
        checkFinal(s"select f, g, count(*) from $values group by f, g", confs: _*)
      }
    }
  }

  // DISTINCT, rollup

  test("một và nhiều DISTINCT, trộn với hàm thường") {
    sources.foreach { case (src, _) =>
      Seq(
        s"select g, count(distinct i32) from t_$src group by g",
        s"select count(distinct s) from t_$src",
        s"select g, count(distinct i32), sum(i32), count(*), max(d) from t_$src group by g",
        s"select g, sum(distinct i64), avg(distinct dec7), count(*) from t_$src group by g",
        s"select g, count(distinct s), count(distinct bin), avg(i8), min(dt) from t_$src " +
          "group by g",
        s"select count(distinct i8), count(distinct i16, s), sum(i64), count(*) from t_$src",
        s"select s, count(distinct d), count(distinct f) from t_$src group by s",
        s"select g, count(distinct i8) filter (where i8 > 0), sum(i32) filter (where b) " +
          s"from t_$src group by g",
        s"select count(distinct i32), sum(distinct i64) from e_$src"
      ).foreach { query =>
        Seq(Seq(ansi), Seq(legacy), Seq(noAqe), Seq(batch(7))).foreach { confs =>
          val plan = checkFinal(query, confs :+ keepDecimal: _*)
          assertReplaced(plan, classOf[ExpandExec])
        }
      }
    }
  }

  test("ROLLUP, CUBE, GROUPING SETS") {
    sources.foreach { case (src, _) =>
      Seq("rollup(g, b)", "cube(g, b)", "grouping sets ((g), (b), ())").foreach { grouping =>
        checkFinal(s"select g, b, grouping_id(), count(*), sum(i64), min(dt) from t_$src " +
          s"group by $grouping")
      }
    }
  }

  // HAVING và biểu thức trên kết quả

  test("HAVING và biểu thức trên kết quả gộp") {
    sources.foreach { case (src, _) =>
      Seq(ansi, legacy).foreach { mode =>
        Seq(
          s"select g, count(*) from t_$src group by g having count(*) > 50",
          s"select s, sum(i32) as total from t_$src group by s having sum(i32) > 0",
          s"select g, avg(d) from t_$src group by g having g is not null and avg(d) < 0",
          s"select sum(i32) from t_$src having count(*) > 100000",
          s"select g, sum(i64) * 2 + count(*), avg(i32) / 3, cast(avg(dec18) as string) " +
            s"from t_$src group by g",
          s"select g, round(avg(d), 2), coalesce(max(an), -1), " +
            s"case when count(*) > 100 then 'lớn' else 'nhỏ' end from t_$src group by g",
          s"select concat('nhóm ', cast(g as string)), cast(max(i16) as int) - min(i16) " +
            s"from t_$src group by g",
          s"select g + 1, sum(i16 * 2L) from t_$src group by g + 1"
        ).foreach(query => checkFinal(query, mode, keepDecimal))
      }
    }
  }

  test("biểu thức trên kết quả gộp lỗi theo ANSI") {
    sources.foreach { case (src, _) =>
      val query = s"select g, 100 div (max(id) - max(id)) from t_$src group by g"
      Seq(Seq(ansi), Seq(ansi, noAqe), Seq(ansi, noCodegen), Seq(ansi, batch(1)))
        .foreach(confs => checkFinalFails(query, "DIVIDE_BY_ZERO", confs: _*))
      checkFinal(query, legacy)
      // Spark chỉ tính phép chia ở nhóm đã qua HAVING, trừ khi tắt sinh mã
      val guarded = s"select g, 100 div sum(g), count(*) from t_$src group by g having sum(g) > 0"
      Seq(Seq(ansi), Seq(ansi, noAqe), Seq(ansi, batch(1))).foreach(checkFinal(guarded, _: _*))
      checkFinalFails(guarded, "DIVIDE_BY_ZERO", ansi, noCodegen)
      checkFinalFails(s"select g, 100 div sum(g) as q from t_$src group by g having q > 0",
        "DIVIDE_BY_ZERO", ansi)
    }
  }

  // Tràn chỉ xảy ra khi trộn hai partition

  test("tràn SUM BIGINT và DECIMAL ở bước cuối") {
    Seq("of_long", "of_dec").foreach { table =>
      val query = s"select g, sum(x) from ${table}_r group by g"
      Seq(Seq(ansi), Seq(ansi, noAqe), Seq(ansi, noCodegen), Seq(ansi, batch(1)))
        .foreach(confs => checkFinalFails(query, "ARITHMETIC_OVERFLOW", confs: _*))
      checkFinal(query, legacy)
      checkFinal(s"select g, avg(x), count(x) from ${table}_r group by g", legacy)
      compare(s"select g, sum(x), avg(x) from ${table}_p group by g", Seq(legacy))
      // Tắt sinh mã để Spark và engine cùng ghi tổng vào vùng đệm
      checkFinal(s"select sum(x), count(x) from ${table}_r", legacy, noCodegen)
      compare(s"select sum(x) from ${table}_r", Seq(ansi))
    }
  }

  // Đầu vào rỗng, cấu hình và bước Partial của Spark

  test("có và không có GROUP BY khi đầu vào rỗng hoặc chỉ một partition còn dòng") {
    sources.foreach { case (src, _) =>
      Seq(s"from e_$src", s"from t_$src where id < 0", s"from t_$src where id < 5").foreach {
        from =>
          Seq(Seq(ansi), Seq(legacy), Seq(noAqe)).foreach { confs =>
            compare(s"select $narrowCalls $from", confs :+ keepDecimal)
            compare(s"select g, $narrowCalls $from group by g", confs :+ keepDecimal)
          }
          checkFinal(s"select count(*), count(i32), sum(i32), min(dt) $from", noAqe)
          compare(s"select count(*) $from group by 'a'", Seq(noAqe))
      }
    }
  }

  Seq(
    "AQE bật" -> Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true"),
    "AQE tắt" -> Seq(noAqe),
    "tắt whole stage" -> Seq(noCodegen),
    "tắt whole stage và AQE" -> Seq(noCodegen, noAqe),
    "batch 1 dòng" -> Seq(batch(1)),
    "batch 7 dòng" -> Seq(batch(7)),
    "một partition shuffle" -> Seq(SQLConf.SHUFFLE_PARTITIONS.key -> "1"),
    "200 partition shuffle" -> Seq(SQLConf.SHUFFLE_PARTITIONS.key -> "200", noAqe),
    "gộp Partial với Final" ->
      Seq(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true")
  ).foreach { case (name, confs) =>
    test(s"các dạng gộp tiêu biểu, $name") {
      sources.foreach { case (src, _) =>
        val all = confs :+ keepDecimal
        checkFinal(s"select g, $narrowCalls from t_$src group by g", all: _*)
        checkFinal(s"select $narrowCalls from t_$src", all: _*)
        checkFinal(s"select s, bin, count(*), sum(f) from t_$src group by s, bin", all: _*)
        checkFinal(s"select i32 from t_$src group by i32", all: _*)
      }
    }
  }

  test("bước Partial của Spark và bước cuối đọc đúng vùng đệm") {
    // sin không chạy bằng Rust nên bước Partial do Spark tính
    Seq(ansi, legacy).foreach { mode =>
      compare("select g, sum(sin(i8 / 100.0D)), avg(sin(i8 / 100.0D)), count(sin(d)), " +
        "max(sin(d)), stddev(sin(i8 / 100.0D)) from t_r group by g", Seq(mode))
      compare("select sum(cast(sin(i8 / 100.0D) as decimal(30,4))), " +
        "avg(cast(sin(i8 / 100.0D) as decimal(12,4))) from t_r", Seq(mode))
    }
  }

  test("hàm không dùng HashAggregate vẫn đúng khi nằm cạnh toán tử Rust") {
    compare("select g, min(s), max(bin), count(*) from t_r group by g", Seq(ansi))
    compare("select g, sort_array(collect_list(i32)) from t_r group by g", Seq(ansi))
  }

  test("kết quả gộp được gộp tiếp") {
    sources.foreach { case (src, _) =>
      checkFinal("select c, count(*), sum(total) from (select s, count(*) as c, " +
        s"sum(i64) as total from t_$src group by s) group by c")
      checkFinal("select max(a), min(a), count(*) from (select g, b, avg(d) as a " +
        s"from t_$src group by g, b)")
    }
  }
}

/** Bước gộp cuối có nhiều nhóm hơn bộ nhớ, phải đổ file tạm. */
class FinalAggregateSpillSuite extends SpillTestBase {

  private val rows = "range(0, 2000000, 1, 1)"

  private def checkSpill(query: String, confs: (String, String)*): Unit = {
    val plan = checkNative(query, confs: _*)
    assertReplaced(plan, classOf[HashAggregateExec])
    checkNoLeftover()
  }

  test("một triệu nhóm khoá số nguyên") {
    checkSpill("select count(*), sum(c), sum(h), min(lo), max(hi) from (select k, " +
      "count(*) as c, sum(id) as h, min(id) as lo, max(id) as hi from " +
      s"(select id, id % 1000000 as k from $rows) group by k)")
  }

  test("nhóm khoá chuỗi, mỗi nhóm ra đúng một lần") {
    checkSpill("select count(*), count(distinct k), sum(c), sum(h) from (select k, " +
      "count(*) as c, sum(id) as h from (select id, " +
      s"concat('khoá ', cast(id % 700000 as string)) as k from $rows) group by k)")
  }

  test("count distinct nhiều giá trị") {
    checkSpill("select count(distinct id % 900000), count(*), sum(id) " +
      s"from (select id from $rows)")
  }

  test("lỗi ở biểu thức kết quả sau khi đổ đĩa vẫn dọn hết file") {
    val query = "select k, 100 div (max(id) - max(id)) from " +
      s"(select id, id % 1000000 as k from $rows) group by k"
    checkNativeFails(query, "DIVIDE_BY_ZERO", SQLConf.ANSI_ENABLED.key -> "true")
    checkNoLeftover()
  }
}
