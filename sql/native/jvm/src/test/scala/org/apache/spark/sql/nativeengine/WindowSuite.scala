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

import org.apache.spark.sql.execution.{SortExec, SparkPlan}
import org.apache.spark.sql.execution.window.{WindowExec, WindowGroupLimitExec}

/**
 * Window function chạy bằng Rust.
 *
 * Hàm phụ thuộc vị trí dòng luôn có id làm khoá phụ. Phần được phép trả về Spark chỉ so kết
 * quả bằng compare.
 */
class WindowSuite extends ShuffleStageTestBase {

  override def beforeAll(): Unit = {
    super.beforeAll()
    // Nhóm g = 1 chiếm một phần ba số dòng
    parquetView("w", "select id, " +
      "cast(if(id % 101 = 0, null, if(id % 3 = 0, 1, id % 40)) as int) as g, " +
      "cast(if(id % 17 = 0, null, id % 25) as int) as o, " +
      "cast(if(id % 11 = 0, null, id % 200 - 100) as int) as v, " +
      "case when id % 19 = 0 then null when id % 23 = 0 then cast('NaN' as double) " +
      "when id % 29 = 0 then -0.0D when id % 31 = 0 then 0.0D else (id % 13) * 0.1D end as f, " +
      "case when id % 7 = 0 then null else (id % 97) * 1.0E15 + 0.1D end as d, " +
      "case when id % 53 = 0 then null when id % 47 = 0 then '' " +
      "when id % 43 = 0 then cast(X'ff00c3' as string) " +
      "else concat('tên ', cast(id % 37 as string)) end as s, " +
      "cast((id % 500 - 250) * 1234567.8901 as decimal(38,4)) as dec, " +
      "cast((id % 100 - 50) * 0.25 as decimal(7,2)) as dec7, " +
      "date_add(date'1970-01-01', cast(id % 60 - 30 as int)) as dt, " +
      "timestamp_micros((id % 80 - 40) * 3600000001L) as ts " +
      "from range(0, 3000, 1, 3)")
    parquetView("huge", "select id, cast(id % 2 as int) as g, " +
      "if(id < 10, 9223372036854775807L, id) as big, " +
      "cast(if(id < 20, repeat('9', 38), '1') as decimal(38,0)) as dec from range(0, 40, 1, 2)")
  }

  private val gone: Seq[Class[_]] =
    Seq(classOf[WindowExec], classOf[WindowGroupLimitExec], classOf[SortExec])

  private def check(query: String, confs: (String, String)*): SparkPlan =
    checkStage(query, gone, confs: _*)

  private def checkAll(query: String): Unit =
    variants.foreach(confs => check(query, confs: _*))

  private def compareAll(query: String): Unit = variants.foreach(compare(query, _))

  private def select(functions: Seq[String], window: String): String =
    functions.zipWithIndex.map { case (f, i) => s"$f over w as c$i" }
      .mkString("select id, ", ", ", s" from w window w as ($window)")

  // Cửa sổ có thứ tự toàn phần
  private val ordered = Seq(
    "partition by g order by o, id",
    "partition by g order by o desc nulls last, id desc",
    "partition by s, dt order by ts nulls last, id",
    "order by o, id")

  // Cửa sổ có nhiều dòng ngang hạng
  private val peers = Seq(
    "partition by g order by o",
    "partition by g order by f desc",
    "partition by f order by s",
    "partition by g order by dec7, dt",
    "partition by dec order by ts",
    "order by g")

  // Với dòng ngang hạng, -0.0 hay 0.0 đứng trước là tuỳ thứ tự nên cộng 0 để quy về một
  private val aggregates = Seq("count(*)", "count(v)", "count(s)", "sum(v)", "sum(id)",
    "sum(dec7)", "avg(v)", "avg(id)", "avg(dec7)", "min(v)", "max(v)",
    "min(f + 0.0D)", "max(f + 0.0D)", "min(dt)", "max(ts)", "min(dec)", "max(id)")

  /** Tổng DECIMAL 38 chữ số do Spark tính ở chế độ ANSI, vì engine không báo được tràn. */
  private def checkAggregates(window: String, extra: String*): Unit = {
    checkAll(select(aggregates ++ extra, window))
    val wide = select(Seq("sum(dec)", "avg(dec)"), window)
    variants.foreach { confs =>
      if (confs.contains(ansi)) compare(wide, confs) else check(wide, confs: _*)
    }
  }

  peers.foreach { window =>
    test(s"row_number, rank, dense_rank: $window") {
      checkAll(select(Seq("rank()", "dense_rank()"), window))
      checkAll(select(Seq("row_number()"), s"$window, id"))
    }

    test(s"hàm gộp trên frame mặc định có dòng ngang hạng: $window") {
      checkAggregates(window)
    }
  }

  test("hàm gộp trên cả nhóm") {
    Seq("partition by g", "partition by f", "partition by s", "partition by dt, o", "")
      .foreach { window =>
        checkAggregates(window)
      }
    checkAggregates(
      "partition by g order by id rows between unbounded preceding and unbounded following")
  }

  Seq(
    "rows between unbounded preceding and current row",
    "range between unbounded preceding and current row"
  ).foreach { frame =>
    test(s"hàm gộp và first, last trên frame $frame") {
      ordered.foreach { window =>
        checkAggregates(s"$window $frame", "min(f)", "max(f)", "first_value(v)", "last_value(s)",
          "first_value(f)", "last_value(dec)")
      }
    }
  }

  test("tổng và trung bình số thực cộng đúng thứ tự") {
    Seq(
      "partition by g order by o, id",
      "partition by g order by id rows between unbounded preceding and unbounded following",
      "order by id rows between unbounded preceding and current row"
    ).foreach { window =>
      checkAll(select(Seq("sum(d)", "avg(d)", "sum(f)", "avg(f)"), window))
    }
  }

  test("lag và lead") {
    val functions = Seq("lag(v)", "lead(v)", "lag(s, 3)", "lead(s, 2, 'hết')", "lag(v, 0)",
      "lag(v, -2)", "lead(v, -1)", "lag(v, 1, -1)", "lag(v, 1, o)", "lead(dec, 5000)",
      "lag(f, 1, 0.0D)", "lead(dt)", "lag(ts, 7)")
    ordered.foreach(window => checkAll(select(functions, window)))
  }

  test("nhiều cửa sổ khác nhau trong một câu") {
    checkAll("select id, row_number() over (partition by g order by o, id), " +
      "sum(v) over (partition by o order by id), count(*) over (partition by g), " +
      "rank() over (order by s), lag(id) over (partition by g order by o, id) from w")
  }

  test("window sau GROUP BY và biểu thức trên kết quả") {
    checkAll("select g, o, sum(v), rank() over (partition by g order by sum(v) desc), " +
      "sum(sum(v)) over (partition by g), count(*) * 100 / sum(count(*)) over () " +
      "from w group by g, o")
    checkAll("select id, v - lag(v) over (partition by g order by o, id), " +
      "coalesce(sum(v + 1) over (partition by upper(s) order by id), 0) * 2 from w")
  }

  test("window trên đầu vào rỗng và nhóm một dòng") {
    compareAll("select id, sum(v) over (partition by g order by o) from w where id < 0")
    checkAll("select id, row_number() over (partition by id order by o), " +
      "sum(v) over (partition by id), lead(v) over (partition by id order by o) from w")
  }

  test("frame trượt") {
    Seq(
      "rows between 2 preceding and 1 following",
      "rows between 1 following and 3 following",
      "rows between 5 preceding and 2 preceding",
      "rows between current row and unbounded following",
      "rows between unbounded preceding and 1 preceding",
      "rows between 0 preceding and 0 following"
    ).foreach { frame =>
      compareAll(select(Seq("count(v)", "sum(v)", "avg(d)", "sum(d)", "min(f)", "max(s)",
        "first_value(v)", "last_value(v)"), s"partition by g order by o, id $frame"))
    }
    compareAll(select(Seq("count(*)", "sum(v)", "max(id)"),
      "partition by g order by o range between 3 preceding and current row"))
    compareAll(select(Seq("count(*)", "sum(v)"),
      "partition by g order by o desc range between 1 following and 4 following"))
  }

  test("ntile, percent_rank, cume_dist, nth_value") {
    Seq("partition by g order by o", "partition by f order by v desc", "order by o")
      .foreach { window =>
        compareAll(select(Seq("percent_rank()", "cume_dist()"), window))
      }
    ordered.foreach { window =>
      compareAll(select(Seq("ntile(1)", "ntile(3)", "ntile(5000)", "nth_value(v, 2)",
        "nth_value(s, 3, true)"), window))
    }
  }

  test("IGNORE NULLS, hàm trên chuỗi, FILTER và try_sum") {
    compareAll(select(Seq("first_value(v, true)", "last_value(s, true)", "lag(v) ignore nulls",
      "lead(s, 2) ignore nulls"), "partition by g order by o, id"))
    compareAll(select(Seq("min(s)", "max(s)", "try_sum(v)", "count(v) filter (where v > 0)",
      "stddev(v)"), "partition by g order by o"))
  }

  test("tràn số trong SUM và AVG") {
    Seq("partition by g order by id", "partition by g").foreach { window =>
      val long = s"select id, sum(big) over ($window) from huge"
      checkNativeFails(long, "ARITHMETIC_OVERFLOW", ansi)
      check(long, legacy)
      check(s"select id, avg(big) over ($window) from huge", ansi)
      val decimal = s"select id, sum(dec) over ($window) from huge"
      check(decimal, legacy)
      compare(decimal, Seq(ansi))
      compare(s"select id, avg(dec) over ($window) from huge", Seq(ansi))
    }
  }

  test("lỗi trong đối số và khoá của window") {
    Seq(
      "select id, sum(100 div v) over (partition by g order by id) from w",
      "select id, rank() over (partition by g order by 100 div v) from w",
      "select id, count(*) over (partition by 100 div v) from w",
      "select id, 100 div (row_number() over (partition by g order by id) - 5) from w"
    ).foreach { query =>
      checkNativeFails(query, "DIVIDE_BY_ZERO", ansi)
      checkNativeFails(query, "DIVIDE_BY_ZERO", ansi, noAqe, smallBatch)
      check(query, legacy)
    }
  }

  // Bộ lọc theo hạng làm Spark thêm WindowGroupLimit ở cả hai phía shuffle
  private val topK = Seq(
    "row_number()" -> "= 1",
    "row_number()" -> "<= 3",
    "rank()" -> "<= 2",
    "dense_rank()" -> "< 3")

  topK.foreach { case (function, filter) =>
    test(s"lọc theo $function $filter") {
      val tie = if (function == "row_number()") ", id" else ""
      Seq("partition by g order by o", "partition by f order by v desc nulls first",
        "partition by s, dt order by d").foreach { window =>
        val query = s"select id, r from (select id, $function over ($window$tie) as r from w) " +
          s"where r $filter"
        val planned = sparkPlanOf(query)
        assert(operators(planned, classOf[WindowGroupLimitExec]).nonEmpty, planned)
        checkAll(query)
      }
      compareAll(s"select id from (select id, $function over (order by o$tie) as r from w) " +
        s"where r $filter")
    }
  }

  test("QUALIFY") {
    checkAll("select id, g from w qualify row_number() over (partition by g order by o, id) = 1")
    checkAll("select id from w where v > 0 qualify rank() over (partition by g order by o) <= 2")
    checkAll("select id, v from w qualify sum(v) over (partition by g) > 0")
  }

  test("LIMIT phía trên window") {
    variants.foreach { confs =>
      compare("select count(*) from (select id, row_number() over (partition by g order by id) " +
        "from w limit 7)", confs)
    }
  }
}
