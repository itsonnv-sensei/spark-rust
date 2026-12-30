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

import org.apache.spark.{SparkArithmeticException, SparkConf}
import org.apache.spark.sql.catalyst.optimizer.DecimalAggregates
import org.apache.spark.sql.execution.{ExpandExec, SparkPlan}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/** ExpandExec chạy bằng Rust: ROLLUP, CUBE, GROUPING SETS, nhiều count distinct, UNPIVOT. */
class ExpandSuite extends ParquetTestBase {

  // Giữ đủ bước Partial của cả hai tầng gộp khi có DISTINCT
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")
    .set(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key, "false")

  private var base: File = _

  private val sources = Seq("r" -> "luồng dòng", "p" -> "Parquet")

  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  private val legacy = SQLConf.ANSI_ENABLED.key -> "false"
  private val aqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true"
  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"

  // Nếu không, SUM trên DECIMAL nhỏ bị đổi thành UnscaledValue và quay về Spark
  private val keepDecimal =
    SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> DecimalAggregates.ruleName

  private def batch(rows: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> rows.toString

  // Dữ liệu

  private def nullEvery(n: Int, value: String): String = s"if(id % $n = 0, null, $value)"

  // Số thực là bội của 0.25 nên tổng chính xác, không phụ thuộc thứ tự trộn
  private val mainColumns: Seq[(String, String)] = Seq(
    "id" -> "id",
    "g" -> nullEvery(11, "cast(id % 5 as int)"),
    "b" -> nullEvery(7, "id % 3 = 0"),
    "i8" -> nullEvery(13, "cast(id % 9 - 4 as tinyint)"),
    "i16" -> nullEvery(14, "cast((id % 8 - 4) * 1000 as smallint)"),
    "i32" -> nullEvery(15, "cast((id % 10 - 5) * 100000000 as int)"),
    "i64" -> nullEvery(16, "(id % 12 - 6) * 100000000000"),
    "f" -> nullEvery(17, "cast(cast(id % 10 - 5 as double) * 0.5D as float)"),
    "d" -> nullEvery(18, "cast(id % 9 - 4 as double) * 0.25D"),
    "dec7" -> nullEvery(19, "cast((id % 20 - 10) * 1.25 as decimal(7,2))"),
    "dec18" -> nullEvery(21, "cast((id % 6 - 3) * 1234567890.12 as decimal(18,2))"),
    "dec38" -> nullEvery(22,
      "cast(concat(cast(id % 7 - 3 as string), '123456789012345678901234567.5') " +
        "as decimal(38,4))"),
    "dt" -> nullEvery(23, "date_add(date'2020-01-01', cast(id % 7 - 3 as int))"),
    "ts" -> nullEvery(24, "timestamp_micros((id % 5 - 2) * 86400000001)"),
    "ntz" -> nullEvery(25,
      "cast(timestamp_micros((id % 6 - 3) * 3600000007) as timestamp_ntz)"),
    "s" -> ("case when id % 17 = 0 then null when id % 19 = 0 then '' " +
      "when id % 23 = 0 then cast(X'ff00c3' as string) " +
      "else concat('khoá ', cast(id % 6 as string)) end"),
    "bin" -> ("case when id % 26 = 0 then null when id % 19 = 0 then X'' " +
      "else cast(concat('b', cast(id % 4 as string)) as binary) end"))

  private val allColumns = mainColumns.map(_._1)

  private val keyColumns =
    Seq("b", "i8", "i16", "i32", "i64", "dec7", "dec18", "dec38", "dt", "ts", "ntz", "s", "bin")

  private val Big = "4294967296L"

  // Các dòng (k, v): k lớn gây tràn khi đổi sang INT, v bằng 0 gây chia cho 0
  private val errorTables: Seq[(String, Seq[(String, String)])] = Seq(
    "key_first" -> Seq("1L" -> "1L", "2L" -> "2L", Big -> "1L", "3L" -> "0L"),
    "div_first" -> Seq("1L" -> "1L", "2L" -> "0L", Big -> "1L", "3L" -> "1L"),
    "same_row" -> Seq("1L" -> "1L", Big -> "0L", "3L" -> "1L"),
    "last_row" -> Seq("1L" -> "1L", "2L" -> "2L", "3L" -> "3L", "4L" -> "0L"))

  override def beforeAll(): Unit = {
    super.beforeAll()
    base = Utils.createTempDir()

    val selected = mainColumns.map { case (name, expr) => s"$expr as $name" }.mkString(", ")
    register("t", s"select $selected from range(0, 600, 1, 3)", 3)
    register("tiny", s"select $selected from range(0, 48, 1, 2)", 2)
    register("e", s"select $selected from range(0, 0, 1, 1)", 1)

    // Tổng các số này phụ thuộc thứ tự cộng nên chỉ để trong một partition
    register("ord", "select id, cast(id % 7 as int) as g, cast(id % 3 as int) as h, " +
      "cast(id as double) * 0.1D + 1.0E10D / (id + 1) as d, " +
      "cast(cast(id as double) * 0.3D + 1000000.0D / (id + 3) as float) as f " +
      "from range(0, 2000, 1, 1)", 1)

    errorTables.foreach { case (name, rows) =>
      register(name, "select * from values " +
        rows.zipWithIndex.map { case ((k, v), i) => s"(${i}L, $k, $v)" }.mkString(", ") +
        " as t(id, k, v)", 1)
    }

    // Cột zero bằng 0 đúng ở dòng id = 5
    register("lim", "select id, id + 1 as a, id - 5 as zero, id * 2 + 1 as c " +
      "from range(0, 10, 1, 1)", 1)

    writeParquet(spark.range(0, 800, 1, 8).selectExpr("id", "cast(id % 7 as int) as v",
      "cast(id % 3 as int) as w"), new File(base, "many"))
    spark.read.parquet(new File(base, "many").getCanonicalPath).createOrReplaceTempView("many")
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

  // Kiểm tra kế hoạch

  private def expands(plan: SparkPlan): Seq[SparkPlan] =
    collectWithSubqueries(plan) { case e: ExpandExec => e }

  /** Spark có ExpandExec, còn kế hoạch của engine đã thay hết bằng toán tử Rust. */
  private def assertExpandNative(
      query: String, plan: SparkPlan, confs: Seq[(String, String)]): Unit = {
    val expected = withSQLConf(confs :+ (NativeEngineConf.ENABLED.key -> "false"): _*) {
      expands(spark.sql(query).queryExecution.executedPlan)
    }
    assert(expected.nonEmpty, s"Spark không dùng Expand: $query")
    assert(expands(plan).isEmpty, s"Expand không chạy bằng Rust: $query\n$plan")
  }

  private def checkExpand(query: String, confs: (String, String)*): SparkPlan = {
    val plan = checkNative(query, confs: _*)
    assertExpandNative(query, plan, confs)
    plan
  }

  /** Với view Parquet, mọi file còn phải do Rust đọc. */
  private def checkOn(source: String, query: String, confs: (String, String)*): Unit = {
    val plan = checkExpand(query, confs: _*)
    if (source == "p") {
      assert(parquetMetric(plan, "nativeFiles") > 0 && parquetMetric(plan, "sparkFiles") == 0,
        s"Rust không đọc hết file: $query\n$plan")
    }
  }

  private def checkExpandFails(
      query: String, condition: String, confs: (String, String)*): Unit = {
    checkNativeFails(query, condition, confs: _*)
    // Lấy kế hoạch sau khi chạy, vì AQE chỉ hoàn thiện kế hoạch trong lúc chạy
    val plan = withSQLConf(confs: _*) {
      val df = spark.sql(query)
      intercept[Exception](df.collect())
      df.queryExecution.executedPlan
    }
    assertExpandNative(query, plan, confs)
  }

  // ROLLUP, CUBE, GROUPING SETS

  sources.foreach { case (src, label) =>
    keyColumns.foreach { key =>
      test(s"ROLLUP và CUBE với khoá $key, $label") {
        Seq("rollup", "cube").foreach { kind =>
          checkOn(src, s"select $key, g, grouping($key), grouping(g), grouping_id(), " +
            s"count(*), count($key), sum(i32), max(id) from t_$src " +
            s"group by $kind($key, g)", keepDecimal)
        }
      }
    }

    test(s"mọi kiểu cột đi qua Expand làm đối số của hàm gộp, $label") {
      val counts = allColumns.map(c => s"count($c)").mkString(", ")
      val extremes = Seq("b", "i8", "i16", "i32", "i64", "f", "d", "dec7", "dec18", "dec38",
        "dt", "ts", "ntz").map(c => s"min($c), max($c)").mkString(", ")
      val sums = Seq("i8", "i16", "i32", "i64", "f", "d", "dec7", "dec18", "dec38")
        .map(c => s"sum($c), avg($c)").mkString(", ")
      Seq(ansi, legacy).foreach { mode =>
        checkOn(src, s"select g, $counts from t_$src group by rollup(g)", mode)
        checkOn(src, s"select g, $extremes from t_$src group by rollup(g)", mode)
        checkOn(src, s"select g, $sums from t_$src group by rollup(g)", mode, keepDecimal)
      }
    }

    Seq(
      "bộ rỗng" -> "((g, s), (g), ())",
      "bộ trùng" -> "((g), (g), (s, g), (g, s))",
      "chỉ bộ rỗng lặp lại" -> "((), ())",
      "khoá rời nhau" -> "((g), (s), (b))"
    ).foreach { case (name, sets) =>
      test(s"GROUPING SETS có $name, $label") {
        Seq(Seq(ansi), Seq(legacy), Seq(noCodegen), Seq(batch(7))).foreach { confs =>
          checkOn(src, s"select g, s, b, count(*), sum(i64), min(dt) from t_$src " +
            s"group by g, s, b grouping sets $sets", confs: _*)
        }
      }
    }

    test(s"grouping và grouping_id với đối số, $label") {
      checkOn(src, s"select g, s, b, grouping(g) + grouping(s), grouping_id(g, s, b), count(*) " +
        s"from t_$src group by cube(g, s, b)")
      checkOn(src, s"select g, s, grouping_id(), count(*) from t_$src " +
        "group by grouping sets ((s, g), (s), ())")
    }

    test(s"khoá là biểu thức, khoá lặp và đối số trùng khoá, $label") {
      checkOn(src, s"select i32 % 3 as k, coalesce(s, 'rỗng') as c, count(*), sum(i16 * 2) " +
        s"from t_$src group by rollup(i32 % 3, coalesce(s, 'rỗng'))")
      checkOn(src, s"select g, sum(g), count(g), count(distinct g) from t_$src " +
        "group by g grouping sets ((g), ())")
      checkOn(src, s"select g, count(*) from t_$src group by rollup(g, g)")
      checkOn(src, s"select if(b, s, 'khác') as k, dt, count(*) from t_$src " +
        "group by cube(if(b, s, 'khác'), dt)")
    }

    test(s"ROLLUP trên bộ lọc, có HAVING theo khoá và theo tổng, $label") {
      checkOn(src, s"select g, s, count(*) from t_$src where i64 > 0 group by rollup(g, s)")
      checkOn(src, s"select g, s, count(*) from t_$src group by rollup(g, s) " +
        "having s is null")
      checkOn(src, s"select g, s, count(*) from t_$src group by rollup(g, s) " +
        "having count(*) > 20")
    }

    test(s"CUBE bốn cột với batch nhỏ, tắt whole stage, AQE bật tắt, $label") {
      Seq(Seq(batch(1)), Seq(batch(7)), Seq(noCodegen), Seq(noCodegen, noAqe), Seq(aqe),
        Seq(noAqe)).foreach { confs =>
        checkOn(src, s"select g, b, s, dt, grouping_id(), count(*), sum(i32), sum(d) " +
          s"from t_$src group by cube(g, b, s, dt)", confs: _*)
      }
    }

    // Tắt whole stage vì mã Spark sinh cho ngần này danh sách vượt giới hạn của JVM
    test(s"CUBE tám cột có 256 danh sách, $label") {
      val keys = "g, b, i8, i32, dec18, ts, s, bin"
      Seq(Seq(noCodegen), Seq(noCodegen, batch(3))).foreach { confs =>
        checkOn(src, s"select $keys, grouping_id(), count(*), sum(i64) from tiny_$src " +
          s"group by cube($keys)", confs: _*)
      }
    }

    // min chuỗi không chạy bằng Rust nên Expand đứng đầu đoạn và phải giữ thứ tự dòng
    test(s"Expand không nằm dưới HashAggregate của engine, $label") {
      Seq(Seq(ansi), Seq(batch(1)), Seq(batch(7)), Seq(noCodegen)).foreach { confs =>
        checkOn(src, s"select g, b, min(s), max(bin), count(*) from t_$src " +
          "group by cube(g, b)", confs: _*)
      }
    }

    Seq("f", "d").foreach { key =>
      test(s"ROLLUP với khoá số thực $key, $label") {
        Seq(Seq(ansi), Seq(batch(7))).foreach { confs =>
          checkOn(src, s"select $key, g, grouping_id(), count(*) from t_$src " +
            s"group by rollup($key, g)", confs: _*)
        }
      }
    }

    test(s"CUBE nhiều danh sách khi Expand phải giữ thứ tự, $label") {
      val keys = "d, g, b, i8, dt, s, bin, ntz"
      checkOn(src, s"select $keys, min(s), count(*) from tiny_$src group by cube($keys)",
        noCodegen, batch(5))
    }

    test(s"tổng số thực theo ROLLUP cộng đúng thứ tự dòng, $label") {
      Seq(Seq(ansi), Seq(batch(7)), Seq(noCodegen)).foreach { confs =>
        checkOn(src, s"select g, h, sum(d), sum(f), avg(d), avg(f) from ord_$src " +
          "group by rollup(g, h)", confs: _*)
        checkOn(src, s"select g, h, sum(d), sum(f) from ord_$src group by cube(g, h)",
          confs: _*)
      }
    }
  }

  Seq(
    "bảng Parquet không có dòng" -> "from e_p",
    "luồng dòng không có dòng" -> "from e_r",
    "Parquet bị lọc hết" -> "from t_p where id < 0",
    "luồng dòng bị lọc hết" -> "from t_r where id < 0"
  ).foreach { case (name, from) =>
    test(s"Expand khi $name") {
      Seq(ansi, legacy).foreach { mode =>
        checkExpand(s"select g, s, count(*), sum(i32) $from group by rollup(g, s)",
          mode, noAqe)
        checkExpand(s"select g, count(*) $from group by g grouping sets ((), (g))",
          mode, noAqe)
        checkExpand(s"select count(distinct s), count(distinct i32), sum(i64) $from",
          mode, noAqe)
        checkExpand(
          s"select * from (select id, i32, i64 $from) " +
            "unpivot include nulls (val for col in (i32, i64))", mode, noAqe)
      }
    }
  }

  test("nhiều file Parquet") {
    val onePartition = Seq(
      SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0",
      SQLConf.FILES_MIN_PARTITION_NUM.key -> "1")
    Seq(Nil, onePartition, onePartition :+ batch(7)).foreach { confs =>
      checkOn("p", "select v, w, count(*), sum(id) from many group by cube(v, w)", confs: _*)
      checkOn("p", "select * from many unpivot (val for col in (v, w))", confs: _*)
    }
  }

  // Nhiều count(distinct)

  sources.foreach { case (src, label) =>
    // Mỗi cặp là hai nhóm distinct khác nhau nên Spark phải dùng Expand
    Seq("b" -> "i8", "i16" -> "i32", "i64" -> "f", "d" -> "dec7", "dec18" -> "dec38",
      "dt" -> "ts", "ntz" -> "s", "bin" -> "g").foreach { case (x, y) =>
      test(s"count distinct trên $x và $y kèm sum thường, $label") {
        Seq(ansi, legacy).foreach { mode =>
          checkExpand(s"select g, count(distinct $x), count(distinct $y), count(*), " +
            s"sum(i64), max(d) from t_$src group by g", mode)
        }
        checkExpand(s"select count(distinct $x), count(distinct $y), sum(i32) from t_$src")
      }
    }

    test(s"count distinct có FILTER, biểu thức và nhiều cột, $label") {
      Seq(Seq(ansi), Seq(legacy), Seq(batch(1)), Seq(noCodegen), Seq(noAqe)).foreach { confs =>
        checkExpand(s"select g, count(distinct s) filter (where i32 > 0), sum(i64) " +
          s"from t_$src group by g", confs: _*)
        checkExpand(s"select count(distinct i32 % 3), count(distinct coalesce(s, 'x')), " +
          s"count(distinct i8, i16), count(*) from t_$src", confs: _*)
      }
    }

    test(s"count distinct trên ROLLUP nên có hai Expand chồng nhau, $label") {
      Seq(Seq(ansi), Seq(batch(7)), Seq(noCodegen)).foreach { confs =>
        checkExpand(s"select g, b, count(distinct i32), count(distinct s), count(*), " +
          s"sum(i64) from t_$src group by rollup(g, b)", confs: _*)
      }
    }
  }

  // UNPIVOT

  // Tên nhóm, các biểu thức giá trị, bí danh lần lượt là a, b, c, d
  private val unpivotValues: Seq[(String, Seq[String])] = Seq(
    "BOOLEAN" -> Seq("b", "not b"),
    "số nguyên khác độ rộng" -> Seq("i8", "i16", "i32", "i64"),
    "số thực" -> Seq("f", "d"),
    "số nguyên và số thực" -> Seq("i64", "d"),
    "DECIMAL khác precision" -> Seq("dec7", "dec18", "dec38"),
    "DATE" -> Seq("dt", "if(id % 2 = 0, dt, null)"),
    "TIMESTAMP" -> Seq("ts", "if(id % 2 = 0, ts, null)"),
    "TIMESTAMP_NTZ" -> Seq("ntz", "if(id % 2 = 0, ntz, null)"),
    "STRING" -> Seq("s", "coalesce(s, 'rỗng')", "if(b, s, null)"),
    "BINARY" -> Seq("bin", "if(b, bin, null)"))

  private val nullModes = Seq("include nulls", "exclude nulls")

  sources.foreach { case (src, label) =>
    unpivotValues.foreach { case (name, exprs) =>
      test(s"UNPIVOT kiểu $name giữ đúng thứ tự dòng, $label") {
        val names = Seq("a", "b", "c", "d").take(exprs.size)
        val columns = exprs.zip(names).map { case (e, n) => s"$e as $n" }.mkString(", ")
        nullModes.foreach { nulls =>
          val query = s"select * from (select id, $columns from t_$src) " +
            s"unpivot $nulls (val for col in (${names.mkString(", ")}))"
          checkOn(src, query)
          checkOn(src, query, batch(7))
          checkExpand(s"$query limit 11")
        }
      }
    }

    test(s"UNPIVOT nhiều cột giá trị và tên cột, $label") {
      nullModes.foreach { nulls =>
        val query = s"select * from (select id, i8, i32, i16, i64 from t_$src) " +
          s"unpivot $nulls ((x, y) for col in ((i8, i32) as `cặp một`, (i16, i64)))"
        Seq(Seq(ansi), Seq(legacy), Seq(batch(1)), Seq(noCodegen)).foreach { confs =>
          checkOn(src, query, confs: _*)
          checkExpand(s"$query limit 5", confs: _*)
        }
      }
      // Hai vị trí khác kiểu chỉ thử với include nulls để không phải ép kiểu trong bộ lọc
      checkOn(src, s"select * from (select id, i32, s, i64, bin, dt, ts from t_$src) " +
        "unpivot include nulls ((n, o, t) for col in " +
        "((i32, s, dt) as first_set, (i64, s, dt) as `bộ hai`))")
    }

    test(s"UNPIVOT bí danh, không có cột id và gộp phía trên, $label") {
      checkOn(src, s"select * from (select i32, i64 from t_$src) " +
        "unpivot (val for col in (i32 as `cột một`, i64 as hai))")
      checkOn(src, s"select * from t_$src unpivot include nulls (val for col in (i16, i8))")
      checkOn(src, s"select col, count(*), count(val), sum(val), min(id) from " +
        s"(select id, i8, i32, i64 from t_$src) unpivot include nulls " +
        "(val for col in (i8, i32, i64)) group by col")
      checkOn(src, s"select * from (select id, i32, i64 from t_$src) " +
        "unpivot (val for col in (i32, i64)) where val > 0 and col = 'i64'")
    }

    test(s"UNPIVOT LIMIT và OFFSET quanh ranh giới dòng và batch, $label") {
      val query = s"select * from (select id, i32, i64, id * 2 as c from t_$src) " +
        "unpivot include nulls (val for col in (i32, i64, c))"
      Seq(1, 2, 3, 4, 599, 601).foreach { n =>
        checkExpand(s"$query limit $n")
        checkExpand(s"$query limit $n", batch(1))
      }
      checkExpand(s"$query limit 10 offset 7", batch(7))
      checkExpand(s"$query limit 10 offset 7", noCodegen)
    }

    // Dòng id = 5 lỗi, mỗi dòng vào cho ba dòng ra nên 15 dòng đầu không lỗi
    test(s"UNPIVOT lỗi ở biểu thức phía dưới Expand với LIMIT, $label") {
      val query = "select * from (select id, a, 100 div zero as q, c " +
        s"from lim_$src) unpivot include nulls (val for col in (a, q, c))"
      Seq(Seq(ansi), Seq(ansi, batch(1)), Seq(ansi, batch(2)), Seq(ansi, noCodegen))
        .foreach { confs =>
          Seq(1, 14, 15).foreach(n => checkExpand(s"$query limit $n", confs: _*))
          checkExpandFails(s"$query limit 16", "DIVIDE_BY_ZERO", confs: _*)
          checkExpandFails(query, "DIVIDE_BY_ZERO", confs: _*)
        }
      checkOn(src, query, legacy)
    }

    // Giá trị 0 của cột zero là dòng ra thứ 17, sau cột a của cùng dòng vào
    test(s"UNPIVOT lỗi ở biểu thức phía trên Expand với LIMIT, $label") {
      val query = "select id, col, 100 div val as q from (select id, a, zero, c " +
        s"from lim_$src) unpivot include nulls (val for col in (a, zero, c))"
      Seq(Seq(ansi), Seq(ansi, batch(1)), Seq(ansi, noCodegen)).foreach { confs =>
        Seq(1, 15).foreach(n => checkExpand(s"$query limit $n", confs: _*))
        checkExpandFails(s"$query limit 17", "DIVIDE_BY_ZERO", confs: _*)
        checkExpandFails(query, "DIVIDE_BY_ZERO", confs: _*)
      }
      checkOn(src, query, legacy)

      // LIMIT cắt giữa các dòng ra của một dòng vào: engine giống Spark khi tắt whole stage
      checkExpand(s"$query limit 16", ansi, noCodegen)
      // Khi bật whole stage, Spark tính hết các dòng ra đó rồi mới dừng nên báo lỗi
      withSQLConf(ansi) {
        val cut = s"$query limit 16"
        assert(spark.sql(cut).collect().length == 16)
        withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
          intercept[SparkArithmeticException](spark.sql(cut).collect())
        }
      }
    }
  }

  // Lỗi ở chế độ ANSI

  private val errorConfs = Seq(Seq(ansi), Seq(ansi, batch(1)), Seq(ansi, batch(2)),
    Seq(ansi, noCodegen), Seq(ansi, noAqe))

  // Chuỗi điều kiện rỗng nghĩa là chỉ cần engine báo đúng lỗi Spark báo
  Seq(
    "key_first" -> "CAST_OVERFLOW",
    "div_first" -> "DIVIDE_BY_ZERO",
    "same_row" -> "",
    "last_row" -> "DIVIDE_BY_ZERO"
  ).foreach { case (table, condition) =>
    sources.foreach { case (src, label) =>
      test(s"ROLLUP và CUBE có khoá lỗi, $table, $label") {
        Seq("rollup", "cube").foreach { kind =>
          val query = "select cast(k as int) as a, 100 div v as q, count(*) " +
            s"from ${table}_$src group by $kind(cast(k as int), 100 div v)"
          errorConfs.foreach(confs => checkExpandFails(query, condition, confs: _*))
          checkExpand(query, legacy)
        }
      }

      // Các biểu thức của count distinct được tính ngay trong Expand
      test(s"count distinct có biểu thức lỗi trong Expand, $table, $label") {
        val query = "select count(distinct cast(k as int)), count(distinct 100 div v) " +
          s"from ${table}_$src"
        errorConfs.foreach(confs => checkExpandFails(query, condition, confs: _*))
        checkExpand(query, legacy)
      }

      // min chuỗi làm Partial quay về Spark nên Expand phải giữ thứ tự
      test(s"lỗi trong Expand khi phải giữ thứ tự, $table, $label") {
        val query = "select count(distinct cast(k as int)), count(distinct 100.0D / v), " +
          s"min(cast(id as string)) from ${table}_$src"
        errorConfs.foreach(confs => checkExpandFails(query, condition, confs: _*))
        checkExpand(query, legacy)
      }
    }
  }

  sources.foreach { case (src, label) =>
    test(s"FILTER của count distinct lỗi trong Expand, $label") {
      val query = "select count(distinct id) filter (where 100 div v > 0), " +
        s"count(distinct k) from last_row_$src"
      errorConfs.foreach(confs => checkExpandFails(query, "DIVIDE_BY_ZERO", confs: _*))
      checkExpand(query, legacy)
    }
  }
}
