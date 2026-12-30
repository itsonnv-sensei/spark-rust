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
import java.lang.{Double => JDouble, Float => JFloat}

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.expressions.aggregate.Partial
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/** Các hàm gộp đợt hai và mệnh đề FILTER ở bước gộp một phần. */
class AggregateMoreSuite extends ParquetTestBase {

  // Giữ riêng bước Partial để còn thử được
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")
    .set(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key, "false")

  private var base: File = _

  private val sources = Seq("r" -> "luồng dòng", "p" -> "Parquet")

  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  private val legacy = SQLConf.ANSI_ENABLED.key -> "false"
  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"
  private val legacyStats = "spark.sql.legacy.statisticalAggregate" -> "true"

  private def batch(rows: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> rows.toString

  // Dữ liệu

  private def nullEvery(n: Int, value: String): String = s"if(id % $n = 0, null, $value)"

  private val mainColumns: Seq[(String, String)] = Seq(
    "id" -> "id",
    "g" -> nullEvery(11, "cast(id % 5 as int)"),
    "k" -> nullEvery(31, "concat('n', cast(id % 6 as string))"),
    "b" -> nullEvery(7, "id % 3 = 0"),
    "i8" -> nullEvery(13, "cast(id % 256 - 128 as tinyint)"),
    "i16" -> nullEvery(14, "cast((id % 50 - 25) * 1000 as smallint)"),
    "i32" -> nullEvery(15, "cast((id % 40 - 20) * 100000007 as int)"),
    "i64" -> nullEvery(16, "(id % 30 - 15) * 100000000003"),
    "f" -> nullEvery(17, "cast(cast(id % 101 - 50 as double) * 0.3D as float)"),
    "d" -> nullEvery(18, "cast(id % 97 - 45 as double) * 0.1D + 1000000.0D / (id + 3)"),
    "dec7" -> nullEvery(19, "cast((id % 200 - 100) * 1.25 as decimal(7,2))"),
    "dec18" -> nullEvery(21, "cast((id % 60 - 30) * 1234567890.12 as decimal(18,2))"),
    "dec38" -> nullEvery(22,
      "cast(concat(cast(id % 45 - 22 as string), '123456789012345678901234567.5') " +
        "as decimal(38,4))"),
    "dt" -> nullEvery(23, "date_add(date'2020-01-01', cast(id % 37 - 18 as int))"),
    "ts" -> nullEvery(24, "timestamp_micros((id % 31 - 15) * 86400000001)"),
    "ntz" -> nullEvery(25, "cast(timestamp_micros((id % 33 - 16) * 3600000007) " +
      "as timestamp_ntz)"),
    "s" -> nullEvery(17, "concat('khoá ', cast(id % 29 as string))"),
    "bin" -> nullEvery(26, "cast(concat('b', cast(id % 21 as string)) as binary)"),
    "ns" -> nullEvery(27, "cast((id % 23 - 11) * 1.5D as string)"),
    // Thứ tự có nhiều giá trị trùng, và thứ tự không trùng
    "tie" -> nullEvery(5, "cast(id % 4 as int)"),
    "u" -> nullEvery(29, "id * 7919 % 601"),
    "x" -> nullEvery(8, "cast(id * 7 % 53 as double) * 0.3D"),
    "y" -> nullEvery(9, "cast(id % 37 as double) * 0.7D + cast(id as double) * 0.01D"),
    // Nhóm g = 4 chỉ toàn null
    "an" -> "if(id % 5 = 4, null, cast(id as int))")

  private val numericColumns =
    Seq("i8", "i16", "i32", "i64", "f", "d", "dec7", "dec18", "dec38", "an")

  private val otherColumns = Seq("b", "dt", "ts", "ntz")

  private val fixedColumns = numericColumns ++ otherColumns

  private val integralColumns = Seq("i8", "i16", "i32", "i64", "an")

  // Mỗi nhóm là danh sách cặp (x, y) theo đúng thứ tự đọc
  private val specialPairs: Seq[Seq[(String, String)]] = Seq(
    Seq("1" -> "2"),
    Seq((null, null), (null, null)),
    Seq(("1", null), (null, "2"), ("3", "4")),
    Seq("5" -> "1", "5" -> "2", "5" -> "3"),
    Seq("1" -> "0.1", "2" -> "0.1", "3" -> "0.1"),
    Seq("NaN" -> "1", "1" -> "2"),
    Seq("1" -> "2", "NaN" -> "NaN", "3" -> "1"),
    Seq("Infinity" -> "1", "1" -> "2"),
    Seq("Infinity" -> "-Infinity", "-Infinity" -> "Infinity"),
    Seq("-0.0" -> "-0.0"),
    Seq("-0.0" -> "0.0", "0.0" -> "-0.0"),
    Seq("0.0" -> "-0.0", "-0.0" -> "0.0"),
    Seq("1E308" -> "1E308", "-1E308" -> "-1E308"),
    Seq("1000000000.1" -> "1", "1000000000.2" -> "2", "1000000000.3" -> "4"),
    Seq("1E16" -> "1", "1" -> "1E16", "-1E16" -> "-1E16"),
    Seq(("-0.0", null), (null, "-0.0"), ("0.0", "0.0")),
    Seq((null, null), ("7", "8"), (null, null)))

  // Chỉ một dòng b = 0 (x null) và một dòng d = 0, nên không dòng nào mang hai lỗi
  private val errorRows = Seq(
    "1, 10, 2, 5, 1, cast(1 as double)",
    "1, 20, 0, 6, 2, cast(null as double)",
    "2, 30, 5, 7, 0, cast(2 as double)",
    "2, 40, 4, 8, 4, cast(3 as double)",
    "3, 50, cast(null as int), cast(null as int), 5, cast(4 as double)",
    "3, 60, 3, 9, 3, cast(5 as double)")

  override def beforeAll(): Unit = {
    super.beforeAll()
    base = Utils.createTempDir()

    val selected = mainColumns.map { case (name, expr) => s"$expr as $name" }.mkString(", ")
    // Một partition và một file, vì first, last và số thực phụ thuộc thứ tự
    register("t", s"select $selected from range(0, 600, 1, 1)", 1)
    register("z", s"select $selected from range(0, 0, 1, 1)", 1)
    // Nhiều partition, chỉ dùng cho hàm không phụ thuộc thứ tự
    register("m", s"select $selected from range(0, 600, 1, 4)", 4)

    val pairs = specialPairs.zipWithIndex.flatMap { case (rows, g) =>
      rows.map { case (x, y) => (g, x, y) }
    }.zipWithIndex.map { case ((g, x, y), id) =>
      def text(v: String): String = if (v == null) "null" else s"'$v'"
      s"$g, $id, cast(${text(x)} as double), cast(${text(y)} as double), " +
        s"cast(${text(x)} as float)"
    }
    register("sp", values("g, id, x, y, f", pairs), 1)
    register("e", values("g, a, b, c, d, x", errorRows), 1)
  }

  override def afterAll(): Unit = {
    try Utils.deleteRecursively(base) finally super.afterAll()
  }

  private def values(names: String, rows: Seq[String]): String =
    s"select * from values ${rows.mkString("(", "), (", ")")} as v($names)"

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

  // Cách kiểm tra

  private def sparkPartials(plan: SparkPlan): Seq[SparkPlan] =
    collectWithSubqueries(plan) {
      case a: BaseAggregateExec if a.requiredChildDistributionExpressions.isEmpty &&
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

  /**
   * Với view Parquet đọc thẳng, mọi file còn phải do Rust đọc.
   */
  private def checkOn(source: String, query: String, confs: (String, String)*): Unit = {
    val plan = checkAgg(query, confs: _*)
    if (source == "p") {
      assert(parquetMetric(plan, "nativeFiles") > 0 && parquetMetric(plan, "sparkFiles") == 0,
        s"Rust không đọc hết file: $query\n$plan")
    }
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

  /** Bước Partial phải do Spark chạy với đúng lý do, bước gộp cuối thì Rust vẫn được nhận. */
  private def checkSparkPartial(query: String, confs: (String, String)*): Unit = {
    val (_, plan) = compare(query, confs)
    assert(sparkPartials(plan).nonEmpty, s"Bước Partial không do Spark chạy: $query\n$plan")
    assert(fallbacks(plan).exists(_.reason == FallbackReason.EXPRESSION),
      s"Sai lý do: ${fallbacks(plan)}\nCâu truy vấn: $query\n$plan")
  }

  private def bits(value: Any): Any = value match {
    case d: Double => "double:" + JDouble.doubleToLongBits(d)
    case f: Float => "float:" + JFloat.floatToIntBits(f)
    case bytes: Array[Byte] => bytes.toSeq
    case other => other
  }

  /** Chỉ so kết quả, dùng khi Spark gộp bằng SortAggregate nên không đòi Rust chạy bước gộp. */
  private def checkSame(query: String, confs: (String, String)*): Unit = withSQLConf(confs: _*) {
    def run(engine: Boolean): Outcome =
      withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
        outcomeOf(spark.sql(query).collect().toSeq
          .map(_.toSeq.map(bits)).sortBy(_.toString))
      }
    val expected = run(engine = false)
    val actual = run(engine = true)
    assert(actual == expected, s"Engine khác Spark: $query\nSpark: $expected\nEngine: $actual")
  }

  private def each(columns: Seq[String])(calls: String => Seq[String]): String =
    columns.flatMap(calls).mkString(", ")

  private def filtered(calls: Seq[String], condition: String): String =
    calls.map(c => s"$c filter (where $condition)").mkString(", ")

  private def moments(c: String): Seq[String] =
    Seq("stddev", "stddev_pop", "variance", "var_pop", "skewness", "kurtosis", "stddev_samp")
      .map(fn => s"$fn($c)")

  private def pairCalls(x: String, y: String): Seq[String] =
    Seq(s"covar_pop($x, $y)", s"covar_samp($x, $y)", s"corr($x, $y)")

  private def regrCalls(y: String, x: String): Seq[String] =
    Seq("regr_count", "regr_avgx", "regr_avgy", "regr_sxx", "regr_syy", "regr_sxy", "regr_r2",
      "regr_slope", "regr_intercept")
      .map(fn => s"$fn($y, $x)")

  // FIRST, LAST

  private def firstLast(c: String): Seq[String] =
    Seq(s"first($c)", s"last($c)", s"first($c) ignore nulls", s"last($c, true)")

  sources.foreach { case (src, label) =>
    test(s"first, last, any_value trên kiểu độ dài cố định, $label") {
      Seq(numericColumns, otherColumns).foreach { columns =>
        val calls = each(columns)(firstLast)
        Seq(Seq(ansi), Seq(legacy, batch(7)), Seq(ansi, noCodegen)).foreach { confs =>
          checkOn(src, s"select g, $calls from t_$src group by g", confs: _*)
          checkOn(src, s"select $calls from t_$src", confs: _*)
        }
      }
      checkOn(src, "select k, any_value(i32), any_value(d, true), first_value(dt), " +
        s"last_value(dec38) ignore nulls from t_$src group by k")
      checkOn(src, s"select g, first(an), last(an), first(an, true), last(an, true) " +
        s"from t_$src group by g", batch(1))
      // Mỗi nhóm đúng một dòng
      checkOn(src, s"select id, first(i32), last(d), first(dec38, true), last(ts, true) " +
        s"from t_$src group by id")
    }

    test(s"first, last trên STRING và BINARY, $label") {
      val calls = each(Seq("s", "bin"))(firstLast)
      Seq(Nil, Seq(batch(7)), Seq(noCodegen)).foreach { confs =>
        checkSame(s"select g, $calls from t_$src group by g", confs: _*)
        checkOn(src, s"select g, $calls from t_$src group by g", confs: _*)
        checkOn(src, s"select $calls from t_$src", confs: _*)
        checkOn(src,
          s"select g, any_value(s), first(i32), sum(d) from t_$src group by g", confs: _*)
      }
    }

    // MIN, MAX, BIT

    test(s"min, max trên STRING và BINARY, $label") {
      val calls = "min(s), max(s), min(bin), max(bin)"
      Seq(Nil, Seq(batch(7)), Seq(noCodegen)).foreach { confs =>
        checkOn(src, s"select g, $calls from t_$src group by g", confs: _*)
        checkOn(src, s"select $calls, count(*), stddev(d) from t_$src", confs: _*)
        checkOn(src, s"select g, ${filtered(Seq("min(s)", "max(bin)"), "b")} " +
          s"from t_$src group by g", confs: _*)
        checkOn(src, s"select s, min(bin), sum(i32), avg(d) from t_$src group by s", confs: _*)
      }
    }

    test(s"max_by, min_by trên STRING và BINARY, $label") {
      Seq("group by g", "").foreach { group =>
        checkOn(src, "select max_by(s, u), min_by(bin, u), max_by(id, s), min_by(s, bin) " +
          s"from t_$src $group")
      }
    }

    test(s"tổng DECIMAL đi cùng hàm trên chuỗi, $label") {
      Seq(ansi, legacy).foreach { mode =>
        Seq(Nil, Seq(noCodegen)).foreach { confs =>
          val query = "select max(s), sum(dec38), avg(dec18), sum(cast(dec18 as " +
            s"decimal(38, 0))) from t_$src"
          checkOn(src, s"$query group by g", (confs :+ mode): _*)
          checkOn(src, query, (confs :+ mode): _*)
        }
      }
    }

    test(s"approx_count_distinct: thanh ghi do Rust tính, ước lượng do Spark, $label") {
      each(Seq("i32", "s", "d", "dec38", "bin", "ts"))(c => Seq(
        s"approx_count_distinct($c)", s"approx_count_distinct($c, 0.2)")).split(", (?=approx)")
        .grouped(4).foreach { calls =>
          checkSame(s"select g, ${calls.mkString(", ")} from t_$src group by g")
          checkSame(s"select ${calls.mkString(", ")} from t_$src")
        }
    }

    test(s"bit_and, bit_or, bit_xor trên số nguyên, $label") {
      val calls = each(integralColumns)(c => Seq(s"bit_and($c)", s"bit_or($c)", s"bit_xor($c)"))
      Seq(Seq(ansi), Seq(legacy, batch(7)), Seq(legacy, noCodegen)).foreach { confs =>
        checkOn(src, s"select g, $calls from t_$src group by g", confs: _*)
        checkOn(src, s"select $calls from t_$src", confs: _*)
      }
      checkOn(src, s"select id, $calls from t_$src group by id")
    }

    // Phương sai, độ lệch chuẩn, độ lệch, độ nhọn

    test(s"stddev, variance, skewness, kurtosis trên mọi kiểu số, $label") {
      numericColumns.grouped(3).foreach { columns =>
        val calls = each(columns)(moments)
        checkOn(src, s"select g, $calls from t_$src group by g", ansi)
        checkOn(src, s"select $calls from t_$src", legacy)
      }
      val calls = each(Seq("d", "i64", "dec38"))(moments)
      Seq(Seq(batch(1)), Seq(batch(7), noCodegen), Seq(noAqe)).foreach { confs =>
        checkOn(src, s"select g, $calls from t_$src group by g", confs: _*)
      }
      // Đối số là CAST từ chuỗi, xuất hiện nhiều lần nhưng không có FILTER
      checkOn(src, s"select g, ${each(Seq("cast(ns as double)"))(moments)} " +
        s"from t_$src group by g", ansi)
    }

    test(s"thống kê trên nhóm một dòng, cả hai cách xử lý chia cho 0, $label") {
      val calls = (moments("d") ++ pairCalls("x", "y") ++ regrCalls("y", "x")).mkString(", ")
      checkOn(src, s"select id, $calls from t_$src group by id")
      checkOn(src, s"select id, $calls from t_$src group by id", legacyStats)
    }

    // COVAR, CORR, REGR

    test(s"covar, corr, regr trên nhiều kiểu số, $label") {
      Seq("x" -> "y", "i8" -> "i64", "i32" -> "dec18", "dec38" -> "f", "d" -> "d",
        "an" -> "x").grouped(3).foreach { pairs =>
        val calls = pairs.flatMap { case (x, y) => pairCalls(x, y) }.mkString(", ")
        checkOn(src, s"select g, $calls from t_$src group by g", ansi)
        checkOn(src, s"select $calls from t_$src", legacy)
      }
      val calls = (regrCalls("y", "x") ++ regrCalls("dec7", "i16")).mkString(", ")
      Seq(Seq(ansi), Seq(legacy, batch(7)), Seq(ansi, noCodegen)).foreach { confs =>
        checkOn(src, s"select g, $calls from t_$src group by g", confs: _*)
        checkOn(src, s"select $calls from t_$src", confs: _*)
      }
    }

    test(s"NaN, vô cực, -0.0, null trên thống kê hai biến, $label") {
      val calls = (pairCalls("x", "y") ++ pairCalls("y", "x") ++ regrCalls("y", "x")).mkString(", ")
      Seq(Seq(ansi), Seq(legacy, legacyStats), Seq(batch(1)), Seq(noCodegen)).foreach { confs =>
        checkOn(src, s"select g, $calls from sp_$src group by g", confs: _*)
      }
      specialPairs.indices.foreach { g =>
        checkOn(src, s"select ${pairCalls("x", "y").mkString(", ")} from sp_$src where g = $g")
      }
    }

    test(s"NaN, vô cực, -0.0, null trên độ lệch và first, last, max_by, $label") {
      val stats = each(Seq("x", "f"))(moments)
      Seq(Seq(ansi), Seq(legacy, legacyStats), Seq(batch(1))).foreach { confs =>
        checkOn(src, s"select g, $stats from sp_$src group by g", confs: _*)
      }
      checkOn(src, s"select $stats from sp_$src")
      val picks = (firstLast("x") ++ firstLast("f") ++ Seq("max_by(id, x)", "min_by(id, x)",
        "max_by(id, f)", "min_by(id, f)", "max_by(x, y)", "min_by(f, y)")).mkString(", ")
      checkOn(src, s"select g, $picks from sp_$src group by g")
      checkOn(src, s"select g, $picks from sp_$src group by g", batch(1))
      checkOn(src, s"select $picks from sp_$src")
    }

    // MAX_BY, MIN_BY

    test(s"max_by, min_by với giá trị mọi kiểu, thứ tự trùng và null, $label") {
      Seq("u", "tie").foreach { order =>
        Seq(numericColumns, otherColumns).foreach { columns =>
          val calls = each(columns)(c => Seq(s"max_by($c, $order)", s"min_by($c, $order)"))
          checkOn(src, s"select g, $calls from t_$src group by g", ansi)
          checkOn(src, s"select $calls from t_$src", legacy, batch(7))
        }
      }
    }

    test(s"max_by, min_by với thứ tự mọi kiểu, $label") {
      val calls = each(fixedColumns)(o => Seq(s"max_by(id, $o)", s"min_by(id, $o)"))
      Seq(Seq(ansi), Seq(legacy, batch(1)), Seq(ansi, noCodegen)).foreach { confs =>
        checkOn(src, s"select g, $calls from t_$src group by g", confs: _*)
        checkOn(src, s"select $calls from t_$src", confs: _*)
      }
      // Nhóm g = 4 có an toàn null
      checkOn(src, s"select g, max_by(id, an), min_by(an, an) from t_$src group by g")
    }

    test(s"max_by, min_by có STRING hoặc BINARY do Spark gộp, $label") {
      val calls = "max_by(s, u), min_by(bin, u), max_by(id, s), min_by(id, bin), max_by(s, bin)"
      checkSame(s"select g, $calls from t_$src group by g")
      checkSame(s"select $calls from t_$src")
    }

    // Nhiều hàm cùng câu, đầu vào rỗng, nhiều partition

    test(s"hàm cũ và mới trong cùng câu, khoá chuỗi và nhiều khoá, $label") {
      val calls = "count(*), sum(i32), avg(dec18), min(dt), max(d), first(i64), last(f, true), " +
        "bit_xor(i64), stddev(d), kurtosis(i32), covar_samp(x, y), corr(x, y), " +
        "max_by(dec38, u), min_by(ts, u), regr_sxy(y, x)"
      Seq("g", "k", "g, b", "s, dt").foreach { keys =>
        checkOn(src, s"select $keys, $calls from t_$src group by $keys")
      }
      checkOn(src, s"select $calls from t_$src", noAqe)
      checkOn(src, s"select g, $calls from t_$src group by g", noCodegen, batch(7))
    }

    test(s"đầu vào rỗng, $label") {
      val calls = "count(*), first(i32), last(d, true), bit_and(i64), stddev(d), skewness(d), " +
        "covar_pop(x, y), corr(x, y), max_by(i32, u), min_by(d, ts), regr_r2(y, x)"
      Seq(s"from z_$src", s"from t_$src where id < 0").foreach { from =>
        checkAgg(s"select $calls $from", noAqe)
        checkAgg(s"select g, $calls $from group by g", noAqe)
        checkAgg(s"select ${filtered(Seq("sum(i32)", "first(d)", "var_pop(d)"), "b")} $from")
      }
    }

    test(s"hàm không phụ thuộc thứ tự trên nhiều partition, $label") {
      val calls = "bit_and(i64), bit_or(i32), bit_xor(i16), max_by(d, id), min_by(dec38, id)"
      checkAgg(s"select g, $calls from m_$src group by g")
      checkAgg(s"select $calls from m_$src")
      checkAgg(s"select g, ${filtered(Seq("count(*)", "sum(i32)", "max_by(dt, id)"), "b")} " +
        s"from m_$src group by g")
    }

    // FILTER

    Seq("b", "i32 > 0", "false", "true", "s > 'khoá 2'", "d > 0.0D and b is not null",
      "i64 is null", "g = 1").foreach { condition =>
      test(s"FILTER (where $condition) trên hàm cũ và mới, $label") {
        val old = filtered(Seq("count(*)", "count(i32)", "count(i32, s)", "sum(i8)", "sum(i64)",
          "sum(d)", "sum(dec18)", "avg(i32)", "avg(d)", "min(f)", "max(d)", "min(dt)", "max(ts)",
          "min(b)"), condition)
        val wide = filtered(Seq("sum(dec38)", "avg(dec38)"), condition)
        val more = filtered(Seq("first(i32)", "last(d)", "first(dec38, true)", "last(ts, true)",
          "bit_and(i64)", "bit_or(i16)", "bit_xor(i32)", "stddev(d)", "var_pop(i32)",
          "skewness(d)", "kurtosis(dec18)", "covar_pop(x, y)", "covar_samp(x, y)",
          "corr(x, y)", "max_by(d, u)", "min_by(dt, tie)", "regr_sxy(y, x)",
          "regr_r2(y, x)"), condition)
        Seq(old, more).foreach { calls =>
          checkOn(src, s"select g, $calls, $wide from t_$src group by g", ansi)
          checkOn(src, s"select $calls from t_$src", legacy)
        }
        // Điều kiện luôn sai thì Spark thay hàm bằng null, không còn tổng nào để gộp
        if (condition != "false") {
          // Bước cuối của avg DECIMAL dài do Spark tính
          val query = s"select count(*), $wide from t_$src"
          assertPartialNative(query,
            checkPartlyNative(query, FallbackReason.EXPRESSION, legacy), Seq(legacy))
        } else {
          checkOn(src, s"select count(*), $wide from t_$src", legacy)
        }
      }
    }

    test(s"mỗi hàm một FILTER khác nhau, batch nhỏ và tắt whole stage, $label") {
      val calls = "count(*) filter (where b), count(*), sum(i32) filter (where i32 < 0), " +
        "sum(i32), avg(d) filter (where g = 2), stddev(d) filter (where not b), " +
        "first(i64) filter (where i64 > 0), last(i64) filter (where i64 < 0), " +
        "max_by(id, d) filter (where tie = 1), corr(x, y) filter (where id % 2 = 0)"
      Seq(Seq(batch(1)), Seq(batch(7)), Seq(noCodegen), Seq(noCodegen, noAqe)).foreach { confs =>
        checkOn(src, s"select g, $calls from t_$src group by g", confs: _*)
        checkOn(src, s"select $calls from t_$src", confs: _*)
      }
    }

    // Lỗi với FILTER và đối số

    test(s"đối số lỗi ở dòng bị FILTER loại không được báo, $label") {
      Seq("sum(a div b)", "count(a div b)", "min(a div b)", "max(a div b)", "last(a div b)",
        "sum(a / b)").foreach { call =>
        val query = s"select g, $call filter (where b <> 0) from e_$src group by g"
        checkOn(src, query, ansi)
        checkOn(src, query, ansi, batch(1))
        checkOn(src, query, ansi, noCodegen)
      }
      checkOn(src, "select sum(a div b) filter (where b <> 0), " +
        s"max(c div d) filter (where d <> 0) from e_$src", ansi)
      checkOn(src, s"select sum(a div b) filter (where false), count(*) from e_$src", ansi)
    }

    test(s"FILTER tự báo lỗi, $label") {
      Seq("sum(a)", "count(*)", "min(c)", "avg(a)").foreach { call =>
        val query = s"select g, $call filter (where a div b > 1) from e_$src group by g"
        checkAggFails(query, "DIVIDE_BY_ZERO", ansi)
        checkAggFails(query, "DIVIDE_BY_ZERO", ansi, batch(1))
        checkOn(src, query, legacy)
      }
      checkAggFails(s"select sum(a) filter (where a / d > 1) from e_$src",
        "DIVIDE_BY_ZERO", ansi, noCodegen)
    }

    test(s"thứ tự lỗi giữa khoá, FILTER và đối số, $label") {
      // Hai lỗi nằm ở hai dòng khác nhau
      Seq(
        s"select 100 div d, sum(a) filter (where a div b > 1) from e_$src group by 100 div d",
        s"select 100 div b, sum(a) filter (where a div d > 1) from e_$src group by 100 div b",
        s"select sum(a div b) filter (where a div d >= 0 or d = 0) from e_$src",
        s"select g, sum(a div b) filter (where a > 0) from e_$src group by g"
      ).foreach { query =>
        checkAggFails(query, "DIVIDE_BY_ZERO", ansi)
        checkAggFails(query, "DIVIDE_BY_ZERO", ansi, batch(2))
        checkOn(src, query, legacy)
      }
    }

    test(s"đối số có thể lỗi không có FILTER vẫn chạy Rust, $label") {
      Seq(
        s"select g, avg(a / b), avg(c / d), sum(a) from e_$src group by g",
        s"select stddev(a / b), sum(c) from e_$src",
        s"select g, last(a div b) from e_$src group by g",
        s"select g, max_by(a, a div b) from e_$src group by g",
        s"select g, corr(a / b, x) from e_$src group by g",
        // x không null nên y được tính ở mọi dòng
        s"select g, covar_pop(coalesce(x, 0.0D), a div b) from e_$src group by g"
      ).foreach { query =>
        checkAggFails(query, "DIVIDE_BY_ZERO", ansi)
        checkOn(src, query, legacy)
      }
      checkOn(src, "select g, avg(a / c), stddev(c / a), corr(a / c, x), sum(a) " +
        s"from e_$src group by g", ansi)
    }
  }

  // Phần phải quay về Spark, chỉ thử trên Parquet để không có Project cắt cột chạy bằng Rust

  Seq(
    "first(a div b)",
    "first(a div b, true)",
    "max_by(a div b, a)",
    "min_by(a div b, a)",
    "covar_pop(x, a div b)",
    "covar_samp(x, a div b)",
    "corr(x, a / b)"
  ).foreach { call =>
    test(s"quay về Spark khi đối số có thể lỗi ở chế độ ANSI: $call") {
      checkSparkPartial(s"select g, $call from e_p group by g", ansi)
      checkSparkPartial(s"select $call from e_p", ansi)
      checkOn("p", s"select g, $call from e_p group by g", legacy)
    }
  }

  Seq(
    "avg(a / b)",
    "stddev_samp(a / b)",
    "var_pop(a / b)",
    "skewness(a / b)",
    "kurtosis(a / b)",
    "corr(a / b, c)",
    "corr(c, a / b)",
    "covar_pop(a / b, c)",
    "covar_samp(c, a / b)",
    "first(a div b)",
    "last(a div b, true)"
  ).foreach { call =>
    test(s"quay về Spark khi có FILTER và đối số lỗi được lặp lại: $call") {
      val query = s"select g, $call filter (where b <> 0) from e_p group by g"
      checkSparkPartial(query, ansi)
      checkOn("p", query, legacy)
    }
  }

  test("bit_xor có FILTER và đối số có thể lỗi vẫn chạy bằng Rust") {
    Seq(ansi, legacy).foreach { mode =>
      checkOn("p", "select g, bit_xor(a div b) filter (where b <> 0) from e_p group by g", mode)
    }
  }

  test("regr_slope và regr_intercept") {
    Seq("p", "r").foreach { src =>
      Seq(ansi, legacy).foreach { mode =>
        val calls = "regr_slope(y, x), regr_intercept(y, x), regr_r2(y, x)"
        checkOn(src, s"select g, $calls from t_$src group by g", mode)
        checkOn(src, s"select $calls from t_$src", mode, batch(7))
        checkOn(src, s"select $calls from sp_$src", mode)
      }
    }
  }
}
