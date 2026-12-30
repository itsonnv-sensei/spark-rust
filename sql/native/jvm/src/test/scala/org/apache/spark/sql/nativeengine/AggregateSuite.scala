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
import org.apache.spark.sql.catalyst.expressions.aggregate.Partial
import org.apache.spark.sql.catalyst.optimizer.DecimalAggregates
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/** Bước gộp một phần của GROUP BY chạy bằng Rust, trên cả Parquet và luồng dòng. */
class AggregateSuite extends ParquetTestBase {

  // Không cho gộp Partial với Final thành Complete, vì khi đó không còn bước Partial để thử
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")
    .set(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key, "false")

  private var base: File = _

  private val sources = Seq("r" -> "luồng dòng", "p" -> "Parquet")

  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  private val legacy = SQLConf.ANSI_ENABLED.key -> "false"
  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"

  // Giữ SUM và AVG trên DECIMAL nhỏ, nếu không bộ tối ưu đổi đối số thành UnscaledValue
  private val keepDecimal =
    SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> DecimalAggregates.ruleName

  private def batch(rows: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> rows.toString

  // Dữ liệu

  private def nullEvery(n: Int, value: String): String = s"if(id % $n = 0, null, $value)"

  // Số thực là bội của 0.25 nên tổng chính xác, không phụ thuộc thứ tự trộn giữa các partition
  private val mainColumns: Seq[(String, String)] = Seq(
    "id" -> "id",
    "g" -> nullEvery(11, "cast(id % 5 as int)"),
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
    "dt" -> nullEvery(23, "date_add(date'2020-01-01', cast(id % 37 - 18 as int))"),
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

  private val allColumns = mainColumns.map(_._1)

  private val numericColumns =
    Seq("i8", "i16", "i32", "i64", "f", "d", "dec7", "dec18", "dec38", "an")

  private val orderedOnlyColumns = Seq("b", "dt", "ts", "ntz")

  private val keyColumns =
    Seq("b", "i8", "i16", "i32", "i64", "dec7", "dec18", "dec38", "dt", "ts", "ntz", "s", "bin")

  private val Max64 = "9223372036854775807L"
  private val Min64 = "-9223372036854775808L"
  private val MaxDec = s"cast('${"9" * 38}' as decimal(38,0))"
  private val NegDec = s"cast('-${"9" * 38}' as decimal(38,0))"

  // Tên bảng, các dòng (g, x, y) theo đúng thứ tự đọc
  private val longOverflows: Seq[(String, Seq[(String, String, String)])] = Seq(
    "of_up" -> Seq(("1", Max64, "0L"), ("1", "1L", "0L"), ("1", "-1L", "0L")),
    "of_down" -> Seq(("1", Min64, "0L"), ("1", "-1L", "0L")),
    "of_groups" -> Seq(("1", Max64, "0L"), ("2", Min64, "0L"), ("3", "5L", "0L"),
      ("2", "-1L", "0L"), ("1", "1L", "0L")),
    // y tràn ở dòng sớm hơn x nên vị trí lỗi phải trỏ vào sum(y)
    "of_second" -> Seq(("1", Max64, Max64), ("1", "0L", "1L"), ("1", "1L", "0L")),
    // Null đứng giữa không làm tràn
    "of_none" -> Seq(("1", Max64, Min64), ("1", "null", "null"), ("1", "0L", "0L"),
      ("2", "null", "null")))

  private val decimalOverflows: Seq[(String, Seq[String])] = Seq(
    "dec_two" -> Seq(MaxDec, MaxDec),
    "dec_back" -> Seq(MaxDec, MaxDec, NegDec),
    "dec_after" -> Seq(MaxDec, "cast(1 as decimal(38,0))", "cast(-1 as decimal(38,0))",
      "cast(null as decimal(38,0))"),
    "dec_fit" -> Seq(MaxDec, NegDec, MaxDec))

  private val Big = "4294967296L"

  // Dòng (k, v, x): k lỗi khi đổi sang INT, v = 0 gây chia cho 0, x làm tràn tổng
  private val errorCases: Seq[(String, String, Seq[(String, String, String)])] = Seq(
    ("tràn trước chia cho 0", "ARITHMETIC_OVERFLOW",
      Seq(("1L", "1L", Max64), ("1L", "1L", "1L"), ("1L", "0L", "0L"))),
    ("chia cho 0 trước tràn", "DIVIDE_BY_ZERO",
      Seq(("1L", "1L", Max64), ("1L", "0L", "0L"), ("1L", "1L", "1L"))),
    ("tràn trước lỗi khoá", "ARITHMETIC_OVERFLOW",
      Seq(("1L", "1L", Max64), ("1L", "1L", "1L"), (Big, "1L", "0L"))),
    ("lỗi khoá trước tràn", "CAST_OVERFLOW",
      Seq(("1L", "1L", Max64), (Big, "1L", "0L"), ("1L", "1L", "1L"))),
    ("khoá và đối số cùng lỗi một dòng", "CAST_OVERFLOW",
      Seq(("1L", "1L", "0L"), (Big, "0L", "0L"))),
    ("lỗi đối số trước lỗi khoá ở dòng sau", "DIVIDE_BY_ZERO",
      Seq(("1L", "1L", "0L"), ("1L", "0L", "0L"), (Big, "1L", "0L"))))

  // Các nhóm số thực đặc biệt, viết theo đúng thứ tự cộng
  private val specialFloats: Seq[Seq[String]] = Seq(
    Seq("NaN", "1", "-1"),
    Seq("1", "NaN"),
    Seq("Infinity", "1"),
    Seq("-Infinity", "-1"),
    Seq("Infinity", "-Infinity"),
    Seq("-0.0"),
    Seq("-0.0", "-0.0"),
    Seq("0.0", "-0.0"),
    Seq("-0.0", "0.0"),
    Seq(null, null),
    Seq(null, "-0.0", null),
    Seq("1E16", "1", "-1E16"),
    Seq("1", "1E16", "-1E16"),
    Seq("3E38", "3E38", "-3E38"),
    Seq("0.1", "0.2", "0.3", "0.4"),
    Seq("Infinity", "NaN", "-Infinity"))

  override def beforeAll(): Unit = {
    super.beforeAll()
    base = Utils.createTempDir()

    val selected = mainColumns.map { case (name, expr) => s"$expr as $name" }.mkString(", ")
    register("t", s"select $selected from range(0, 600, 1, 3)", 3)
    register("e", s"select $selected from range(0, 0, 1, 1)", 1)

    // Cặp chuỗi ghép lại giống nhau, chuỗi rỗng và null phải ra các nhóm khác nhau
    register("pairs", values("a, c", Seq("'a', 'bc'", "'ab', 'c'", "'', 'abc'", "'abc', ''",
      "null, 'abc'", "'abc', null", "null, null", "'', ''", "'', null", "null, ''",
      "'a', 'bc'", "null, null")), 2)

    longOverflows.foreach { case (name, rows) =>
      register(name, values("g, x, y",
        rows.map { case (g, x, y) => s"$g, cast($x as bigint), cast($y as bigint)" }), 1)
    }
    register("of_merge", values("g, x", Seq(s"1, $Max64", "1, 1L")), 2)

    decimalOverflows.foreach { case (name, rows) =>
      register(name, values("g, x", rows.map(x => s"1, $x") :+
        "2, cast(7 as decimal(38,0))"), 1)
    }
    register("dec_merge", values("g, x", Seq(s"1, $MaxDec", s"1, $MaxDec")), 2)

    errorCases.zipWithIndex.foreach { case ((_, _, rows), i) =>
      register(s"err$i", values("k, v, x",
        rows.map { case (k, v, x) => s"$k, $v, cast($x as bigint)" }), 1)
    }

    val floats = specialFloats.zipWithIndex.flatMap { case (cells, g) =>
      cells.map { cell =>
        val text = if (cell == null) "null" else s"'$cell'"
        s"$g, cast($text as double), cast($text as float)"
      }
    }
    register("fl", values("g, d, f", floats), 1)

    register("ord", "select id, cast(id % 7 as int) as g, " +
      "cast(id as double) * 0.1D + 1.0E10D / (id + 1) as d, " +
      "cast(cast(id as double) * 0.3D + 1000000.0D / (id + 3) as float) as f " +
      "from range(0, 5000, 1, 1)", 1)

    writeParquet(spark.range(0, 800, 1, 8).selectExpr("id", "cast(id % 7 as int) as v"),
      new File(base, "many"))
    view("many")

    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.range(0, 100, 1, 1).selectExpr("id", "cast(id % 4 as int) as p")
        .write.partitionBy("p").parquet(new File(base, "part").getCanonicalPath)
    }
    view("part")
  }

  override def afterAll(): Unit = {
    try Utils.deleteRecursively(base) finally super.afterAll()
  }

  private def values(names: String, rows: Seq[String]): String =
    s"select * from values ${rows.mkString("(", "), (", ")")} as v($names)"

  private def view(name: String): Unit =
    spark.read.parquet(new File(base, name).getCanonicalPath).createOrReplaceTempView(name)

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

  // Kiểm tra kế hoạch

  private def sparkPartials(plan: SparkPlan): Seq[SparkPlan] =
    collectWithSubqueries(plan) {
      case a: HashAggregateExec if a.requiredChildDistributionExpressions.isEmpty &&
        a.aggregateExpressions.forall(_.mode == Partial) => a
    }

  /** Spark có bước Partial, còn kế hoạch của engine đã thay nó bằng toán tử Rust. */
  private def assertPartialNative(
      query: String, plan: SparkPlan, confs: Seq[(String, String)]): Unit = {
    val expected = withSQLConf(confs :+ (NativeEngineConf.ENABLED.key -> "false"): _*) {
      sparkPartials(spark.sql(query).queryExecution.executedPlan)
    }
    assert(expected.nonEmpty, s"Spark không có bước Partial: $query")
    assert(nativePlans(plan).nonEmpty && sparkPartials(plan).isEmpty,
      s"Bước Partial không chạy bằng Rust: $query\n$plan")
  }

  private def checkAgg(query: String, confs: (String, String)*): SparkPlan = {
    val plan = checkNative(query, confs: _*)
    assertPartialNative(query, plan, confs)
    plan
  }

  /** Với view Parquet đọc thẳng, mọi file còn phải do Rust đọc. */
  private def checkOn(source: String, query: String, confs: (String, String)*): Unit = {
    val plan = checkAgg(query, confs: _*)
    if (source == "p") {
      assert(parquetMetric(plan, "nativeFiles") > 0 && parquetMetric(plan, "sparkFiles") == 0,
        s"Rust không đọc hết file: $query\n$plan")
    }
  }

  /**
   * Như [[checkOn]] cho tổng DECIMAL dài không GROUP BY, riêng bước cuối của avg do Spark làm.
   */
  private def checkWideSum(source: String, query: String, confs: (String, String)*): Unit =
    if (query.contains("avg(")) {
      assertPartialNative(
        query, checkPartlyNative(query, FallbackReason.EXPRESSION, confs: _*), confs)
    } else {
      checkOn(source, query, confs: _*)
    }

  private def assertNoSparkAggregate(plan: SparkPlan): Unit = {
    val left = collectWithSubqueries(plan) { case a: HashAggregateExec => a }
    assert(left.isEmpty, s"Còn bước gộp chạy bằng Spark:\n$plan")
  }

  private def checkAggFails(query: String, condition: String, confs: (String, String)*): Unit = {
    checkNativeFails(query, condition, confs: _*)
    // Lấy kế hoạch sau khi chạy, vì AQE chỉ hoàn thiện kế hoạch trong lúc chạy
    val plan = withSQLConf(confs: _*) {
      val df = spark.sql(query)
      intercept[Exception](df.collect())
      df.queryExecution.executedPlan
    }
    assertPartialNative(query, plan, confs)
  }

  private def calls(column: String): String = {
    val sums = if (numericColumns.contains(column)) s"sum($column), avg($column), " else ""
    s"count($column), ${sums}min($column), max($column)"
  }

  // Hàm gộp theo kiểu

  sources.foreach { case (src, label) =>
    (numericColumns ++ orderedOnlyColumns).foreach { column =>
      test(s"count, sum, avg, min, max trên cột $column, $label") {
        Seq(ansi, legacy).foreach { mode =>
          checkOn(src, s"select g, ${calls(column)} from t_$src group by g", mode, keepDecimal)
          val total = s"select ${calls(column)} from t_$src"
          if (column == "dec38") {
            checkWideSum(src, total, mode, keepDecimal)
          } else {
            checkOn(src, total, mode, keepDecimal)
          }
        }
      }
    }

    test(s"count mọi kiểu, count nhiều cột, count(*) và count(1), $label") {
      val each = allColumns.map(c => s"count($c)").mkString(", ")
      checkOn(src, s"select $each from t_$src")
      checkOn(src, s"select g, $each from t_$src group by g")
      checkOn(src, s"select g, count(*), count(1), count(null), count(id) from t_$src group by g")
      checkOn(src, s"select g, count(i8, s, d), count(id, s), count(dec38, bin, b, dt) " +
        s"from t_$src group by g")
      checkOn(src, s"select count(*) from t_$src")
      checkOn(src, s"select count(i32, i64), count(an, an) from t_$src")
    }

    keyColumns.foreach { key =>
      test(s"khoá một cột $key, $label") {
        checkOn(src, s"select $key, count(*), count($key), sum(i32), min(id), max(d) " +
          s"from t_$src group by $key", keepDecimal)
        checkOn(src, s"select $key from t_$src group by $key")
      }
    }

    test(s"khoá nhiều cột mọi kiểu, $label") {
      Seq("g, b", "s, b, dec18", "bin, s", "dt, ts, ntz, i64", "i8, i16, i32, dec38",
        keyColumns.mkString(", ")).foreach { keys =>
        checkOn(src, s"select $keys, count(*), sum(i64), avg(dec18) from t_$src group by $keys")
      }
      checkOn(src, s"select distinct g, b, s from t_$src")
    }

    test(s"chuỗi rỗng, null và chuỗi ghép giống nhau thành nhóm riêng, $label") {
      checkOn(src, s"select a, c, count(*), count(a), count(c) from pairs_$src group by a, c")
      checkOn(src, s"select a, count(*), count(a, c) from pairs_$src group by a")
      checkOn(src, s"select c, a from pairs_$src group by c, a")
    }

    test(s"một nhóm, cột trùng và khoá trùng, $label") {
      checkOn(src, s"select one, count(*), sum(i32) from " +
        s"(select 1 as one, i32 from t_$src) group by one")
      checkOn(src, s"select g, g as g2, sum(i32), sum(i32), avg(i32), min(i32), max(i32), " +
        s"count(i32) from t_$src group by g, g")
      checkOn(src, s"select sum(i64) as a, sum(i64) as b, sum(i64 + 0) from t_$src")
    }

    test(s"khoá là biểu thức và đối số là biểu thức, $label") {
      Seq("i32 % 3", "i64 + 1", "cast(i32 as string)", "i32 > 0",
        "case when b then s else 'khác' end", "coalesce(s, 'rỗng')", "cast(dt as string)",
        "dec18 + 1", "coalesce(g, -1)").foreach { key =>
        checkAgg(s"select $key as k, count(*), sum(i16 * 2 + 1) from t_$src group by $key")
      }
      checkAgg(s"select g, sum(if(b, i32, null)), max(coalesce(d, 0.0D)), " +
        s"avg(case when i8 > 0 then i8 end), min(-i64) from t_$src group by g")
      checkAgg(s"select g, sum(i32) from t_$src where i64 > 0 group by g")
    }

    test(s"khoá là hằng, $label") {
      checkAgg(s"select 'a' as k, count(*), sum(i32) from t_$src group by 'a'")
      checkAgg(s"select g, 'x' as k, count(*) from t_$src group by 'x', g")
      checkAgg(s"select count(*), max(id) from t_$src group by 1 + 1")
    }

    test(s"HAVING, $label") {
      checkAgg(s"select g, count(*) from t_$src group by g having count(*) > 100")
      checkAgg(s"select s, sum(i32) as total from t_$src group by s having sum(i32) > 0")
      checkAgg(s"select g, avg(d) from t_$src group by g having g is not null and avg(d) < 0")
      checkAgg(s"select sum(i32) from t_$src having count(*) > 100000")
    }

    test(s"ROLLUP, CUBE, GROUPING SETS chạy trên Expand, $label") {
      Seq("rollup(g, b)", "cube(g, s)", "grouping sets ((g), (b), ())").foreach { grouping =>
        val columns = if (grouping.startsWith("cube")) "g, s" else "g, b"
        checkAgg(s"select $columns, count(*), sum(i64), min(dt) from t_$src group by $grouping")
      }
    }

    test(s"DISTINCT chạy trọn bằng Rust, $label") {
      Seq(
        s"select g, count(distinct i32) from t_$src group by g",
        s"select count(distinct s) from t_$src",
        s"select g, sum(distinct i64), count(*), max(d) from t_$src group by g",
        s"select g, count(distinct s), count(distinct bin), avg(i8) from t_$src group by g"
      ).foreach(query => assertNoSparkAggregate(checkNative(query)))
    }
  }

  test("SUM và AVG trên DECIMAL nhỏ được Spark đổi sang cộng số nguyên") {
    Seq("t_p", "t_r").foreach { table =>
      checkAgg(s"select g, sum(dec7), avg(dec7) from $table group by g")
      checkAgg(s"select sum(dec7), avg(dec7) from $table")
    }
  }

  // Số lượng nhóm, đầu vào rỗng, nhiều file

  test("200 nghìn nhóm khoá số nguyên trên Parquet") {
    withTempPath { path =>
      writeParquet(spark.range(0, 400000, 1, 2).selectExpr("id", "id % 200000 as k"), path)
      withTempView("big") {
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("big")
        checkAgg("select k, count(*), sum(id), min(id), max(id), avg(id) from big group by k")
      }
    }
  }

  test("200 nghìn nhóm khoá chuỗi trên luồng dòng") {
    withTempView("big") {
      // range là toán tử của Spark nên engine nhận dòng từ JVM
      spark.range(0, 200000, 1, 2).createOrReplaceTempView("big")
      checkAgg("select cast(id as string) as k, count(*), sum(id) from big " +
        "group by cast(id as string)")
    }
  }

  test("trạng thái vượt 128 MiB được trả ra giữa chừng mà kết quả không đổi") {
    withTempPath { path =>
      writeParquet(spark.range(0, 320000, 1, 1).toDF(), path)
      withTempView("wide") {
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("wide")
        // Khoá dài 1000 byte, 160 nghìn nhóm, mỗi nhóm gặp lại sau 160 nghìn dòng
        checkAgg("select count(*), sum(c), sum(h), min(c), max(c) from (" +
          "select k, count(*) as c, sum(id) as h from (" +
          "select id, concat(repeat('k', 1000), cast(id % 160000 as string)) as k from wide) " +
          "group by k)")
      }
    }
  }

  private val narrowCalls =
    "count(*), count(i32), sum(i32), sum(d), sum(dec18), avg(i64), min(dt), max(ts), min(b)"
  private val everyCall = s"$narrowCalls, avg(dec38)"

  Seq(
    "bảng Parquet không có dòng" -> "from e_p",
    "luồng dòng không có dòng" -> "from e_r",
    "Parquet bị lọc hết" -> "from t_p where id < 0",
    "luồng dòng bị lọc hết" -> "from t_r where id < 0",
    "cắt hết phân vùng" -> ("from (select id as i32, cast(id as double) as d, " +
      "cast(id as decimal(18,2)) as dec18, id as i64, cast(id as decimal(38,4)) as dec38, " +
      "date'2020-01-01' as dt, timestamp'2020-01-01 00:00:00' as ts, id > 0 as b, p as g " +
      "from part where p = 99)")
  ).foreach { case (name, from) =>
    test(s"có và không có GROUP BY khi $name") {
      Seq(ansi, legacy).foreach { mode =>
        checkAgg(s"select $narrowCalls $from", mode, noAqe)
        val source = if (name.startsWith("luồng dòng")) "r" else "p"
        checkWideSum(source, s"select $everyCall $from", mode, noAqe)
        checkAgg(s"select g, $everyCall $from group by g", mode, noAqe)
      }
      checkAgg(s"select count(*) $from group by 'a'", noAqe)
    }
  }

  test("không GROUP BY khi chỉ một phần partition còn dòng") {
    checkAgg("select count(*), sum(i32), min(s is null) from t_r where id < 5")
    checkAgg("select count(*), sum(id), max(id) from t_p where id = 599")
  }

  test("nhiều file, mỗi file một bộ nhóm") {
    val onePartition = Seq(
      SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0",
      SQLConf.FILES_MIN_PARTITION_NUM.key -> "1")
    Seq(
      "select v, count(*), sum(id), min(id), max(id), avg(id) from many group by v",
      "select count(*), sum(id), min(id), max(id) from many",
      "select v from many group by v").foreach { query =>
      checkOn("p", query)
      checkOn("p", query, onePartition: _*)
      checkOn("p", query, onePartition :+ batch(7): _*)
    }
    checkAgg("select p, count(*), sum(id) from part group by p")
    checkAgg("select count(*), sum(p), max(p) from part")
  }

  test("bước Partial nằm ngay dưới Final không qua Exchange") {
    checkAgg("select g, count(*), sum(i32) from " +
      "(select /*+ REPARTITION(3, g) */ g, i32 from t_p) group by g")
    checkAgg("select count(*), sum(i32) from (select /*+ REPARTITION(1) */ i32 from t_p)")
  }

  // Tràn SUM

  sources.foreach { case (src, label) =>
    Seq("of_up", "of_down", "of_groups", "of_second").foreach { table =>
      test(s"tràn SUM BIGINT, $table, $label") {
        val grouped = s"select g, sum(x), sum(y) from ${table}_$src group by g"
        val global = s"select sum(x), sum(y) from ${table}_$src"
        Seq(grouped, global).foreach { query =>
          // Cộng cả ba nhóm của of_groups thì các giá trị biên triệt tiêu nhau nên không tràn
          if (table == "of_groups" && query == global) {
            checkOn(src, query, ansi)
          } else {
            Seq(Seq(ansi), Seq(ansi, batch(1)), Seq(ansi, noCodegen)).foreach { confs =>
              checkAggFails(query, "ARITHMETIC_OVERFLOW", confs: _*)
            }
          }
          checkOn(src, query, legacy)
          checkOn(src, query, legacy, batch(1))
        }
      }
    }

    test(s"null giữa các giá trị biên không làm tràn SUM, $label") {
      checkOn(src, s"select g, sum(x), sum(y), avg(x) from of_none_$src group by g", ansi)
      checkOn(src, s"select sum(x), sum(y), min(x), max(y) from of_none_$src", ansi)
    }

    test(s"AVG số nguyên lớn không tràn vì cộng bằng DOUBLE, $label") {
      checkOn(src, s"select g, avg(x) from of_groups_$src group by g", ansi)
      checkOn(src, s"select avg(x), count(x) from of_up_$src", ansi)
    }

    test(s"try_sum và try_avg, $label") {
      Seq("up", "none").foreach { data =>
        checkNative(s"select g, try_sum(x), try_avg(x) from of_${data}_$src group by g")
        checkNative(s"select try_sum(x), try_avg(x) from of_${data}_$src")
      }
    }
  }

  test("tổng chỉ tràn khi Final trộn hai partition") {
    Seq("r", "p").foreach { src =>
      checkAggFails(s"select g, sum(x) from of_merge_$src group by g",
        "ARITHMETIC_OVERFLOW", ansi)
      checkAgg(s"select g, sum(x) from of_merge_$src group by g", legacy)
    }
  }

  // Tràn DECIMAL(38)

  sources.foreach { case (src, label) =>
    decimalOverflows.map(_._1).foreach { table =>
      test(s"SUM và AVG DECIMAL(38) theo nhóm, $table, $label") {
        Seq("sum(x), count(x)", "avg(x)").foreach { list =>
          val query = s"select g, $list from ${table}_$src group by g"
          checkOn(src, query, legacy)
          checkOn(src, query, legacy, batch(1))
          checkOn(src, query, legacy, noCodegen)
        }
        // dec_fit không tràn, các bảng còn lại phải lỗi ở chế độ ANSI
        val query = s"select g, sum(x) from ${table}_$src group by g"
        if (table == "dec_fit") {
          checkOn(src, query, ansi)
        } else {
          checkAggFails(query, "ARITHMETIC_OVERFLOW", ansi)
        }
      }

      // Không GROUP BY thì mã sinh ra giữ tổng trong biến, có thể khác vùng đệm
      test(s"SUM và AVG DECIMAL(38) không GROUP BY, $table, $label") {
        val queries = Seq(s"select sum(x) from ${table}_$src where g = 1",
          s"select avg(x) from ${table}_$src where g = 1",
          s"select sum(x), count(x) from ${table}_$src")
        queries.foreach { query =>
          checkWideSum(src, query, legacy)
          checkWideSum(src, query, legacy, batch(1))
          // Tắt sinh mã thì Spark cũng ghi tổng vào vùng đệm nên engine gộp được
          checkOn(src, query, legacy, noCodegen)
        }
        if (table == "dec_two") {
          checkAggFails(s"select sum(x) from ${table}_$src", "ARITHMETIC_OVERFLOW", ansi)
        }
      }
    }
  }

  test("tổng DECIMAL(38) vượt mức ở một file nhưng không vượt ở cả partition") {
    withTempDir { dir =>
      // File đầu cộng riêng thì tràn, file sau kéo tổng về lại trong giới hạn
      Seq(Seq(MaxDec, MaxDec), Seq(NegDec, NegDec, "cast(5 as decimal(38,0))")).foreach { rows =>
        val values = rows.map(v => s"($v)").mkString(", ")
        withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
          spark.sql(s"select x from values $values as t(x)").coalesce(1)
            .write.mode("append").parquet(dir.getCanonicalPath)
        }
      }
      val confs = Seq(SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0",
        SQLConf.FILES_MIN_PARTITION_NUM.key -> "1")
      withSQLConf(confs: _*) {
        val table = s"parquet.`${dir.getCanonicalPath}`"
        assert(spark.sql(s"select x from $table").rdd.getNumPartitions == 1)
        withEachAnsiMode {
          Seq("sum(x)", "avg(x)", "sum(x), count(x)").foreach { list =>
            val query = s"select $list from $table where x is not null"
            if (list == "avg(x)") {
              checkPartlyNative(query, FallbackReason.EXPRESSION)
            } else {
              checkReadByRust(query)
            }
          }
        }
      }
    }
  }

  test("DECIMAL(38) chỉ tràn khi Final trộn hai partition") {
    Seq("r", "p").foreach { src =>
      checkAgg(s"select g, sum(x), avg(x) from dec_merge_$src group by g", legacy)
      checkAggFails(s"select g, sum(x) from dec_merge_$src group by g",
        "ARITHMETIC_OVERFLOW", ansi)
    }
  }

  // Số thực

  private val floatCalls = Seq("d", "f")
    .map(c => s"count($c), sum($c), avg($c), min($c), max($c)").mkString(", ")

  sources.foreach { case (src, label) =>
    test(s"NaN, vô cực, -0.0 và null theo nhóm, $label") {
      Seq(Seq(ansi), Seq(legacy), Seq(batch(1)), Seq(noCodegen)).foreach { confs =>
        checkOn(src, s"select g, $floatCalls from fl_$src group by g", confs: _*)
      }
    }

    test(s"NaN, vô cực, -0.0 không GROUP BY, $label") {
      specialFloats.indices.foreach { g =>
        checkOn(src, s"select $floatCalls from fl_$src where g = $g")
      }
      checkOn(src, s"select $floatCalls from fl_$src")
    }

    test(s"tổng số thực cộng tuần tự đúng thứ tự dòng, $label") {
      Seq(Seq(ansi), Seq(batch(7)), Seq(noCodegen)).foreach { confs =>
        checkOn(src, s"select g, $floatCalls from ord_$src group by g", confs: _*)
        checkOn(src, s"select $floatCalls from ord_$src", confs: _*)
      }
    }
  }

  Seq("d", "f").foreach { column =>
    test(s"khoá số thực $column gộp mọi NaN và gộp -0.0 với 0.0") {
      sources.foreach { case (src, _) =>
        checkOn(src, s"select $column, count(*), sum(i64) from t_$src group by $column")
        checkOn(src, s"select $column, g, count(*) from fl_$src group by $column, g")
        checkOn(src, s"select $column, count(*) from fl_$src group by $column", batch(1))
      }
    }
  }

  // Thứ tự lỗi giữa khoá, đối số và phép cộng tràn

  errorCases.zipWithIndex.foreach { case ((name, condition, _), i) =>
    sources.foreach { case (src, label) =>
      test(s"thứ tự lỗi ANSI: $name, $label") {
        val query = "select cast(k as int) as kk, sum(x), sum(100 div v) " +
          s"from err${i}_$src group by cast(k as int)"
        Seq(Seq(ansi), Seq(ansi, batch(1)), Seq(ansi, batch(2)), Seq(ansi, noCodegen),
          Seq(ansi, noAqe)).foreach { confs =>
          checkAggFails(query, condition, confs: _*)
        }
      }
    }
  }

  sources.foreach { case (src, label) =>
    test(s"lỗi trong đối số của hàm thứ hai, $label") {
      val query = s"select g, count(*), max(100 div y) from of_up_$src group by g"
      checkAggFails(query, "DIVIDE_BY_ZERO", ansi)
      checkOn(src, query, legacy)
    }

    test(s"lỗi trong khoá khi không có tràn, $label") {
      val query = s"select 100 div y as k, count(*) from of_up_$src group by 100 div y"
      checkAggFails(query, "DIVIDE_BY_ZERO", ansi)
      checkAgg(query, legacy)
    }
  }

  // Cấu hình thực thi

  Seq(
    "AQE bật" -> Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true"),
    "AQE tắt" -> Seq(noAqe),
    "tắt whole stage" -> Seq(noCodegen),
    "tắt whole stage và AQE" -> Seq(noCodegen, noAqe),
    "batch 1 dòng" -> Seq(batch(1)),
    "batch 7 dòng" -> Seq(batch(7))
  ).foreach { case (name, confs) =>
    sources.foreach { case (src, label) =>
      test(s"các dạng gộp tiêu biểu, $name, $label") {
        checkOn(src, s"select g, $everyCall from t_$src group by g", confs: _*)
        checkOn(src, s"select $narrowCalls from t_$src", confs: _*)
        // Tắt sinh mã thì Spark cũng ghi tổng vào vùng đệm nên engine gộp được
        if (confs.contains(noCodegen)) {
          checkOn(src, s"select $everyCall from t_$src", confs: _*)
        } else {
          checkWideSum(src, s"select $everyCall from t_$src", confs: _*)
        }
        checkOn(src, s"select s, bin, count(*), sum(f) from t_$src group by s, bin", confs: _*)
        checkOn(src, s"select i32 from t_$src group by i32", confs: _*)
      }
    }
  }

  // Phần phải quay về Spark

  Seq(
    "FILTER với đối số có thể lỗi được Spark tính trước" ->
      ("select g, avg(100 div i32) filter (where i32 > 0) from t_p group by g" ->
        FallbackReason.EXPRESSION)
  ).foreach { case (name, (query, reason)) =>
    test(s"quay về Spark: $name") {
      checkFallback(query, reason, ansi)
    }
  }

  // Bước sắp xếp dưới hàm này vẫn chạy bằng Rust
  test("quay về Spark: bitmap_construct_agg") {
    checkPartlyNative("select g, bitmap_construct_agg(id) from t_p group by g",
      FallbackReason.EXPRESSION, ansi)
  }

  test("bỏ bước Partial nên chỉ còn mode Complete") {
    sources.foreach { case (src, _) =>
      assertNoSparkAggregate(checkNative(s"select g, count(*), sum(i32) from t_$src group by g",
        SQLConf.BYPASS_PARTIAL_AGGREGATION.key -> "true"))
    }
  }

  test("min và max trên chuỗi, regr_slope") {
    Seq("covar_pop(d, d)", "var_pop(d)", "regr_sxx(d, d)", "regr_slope(d, d)",
        "regr_intercept(d, d)").foreach { call =>
      // Không dùng bảng Parquet nhiều file, vì gộp riêng từng file làm lệch bit cuối
      withClue(s"$call: ")(checkNative(s"select g, $call from t_r group by g", ansi))
    }
    checkNative("select g, min(s) from t_p group by g", ansi)
    checkNative("select max(bin) from t_p", ansi)
  }
}
