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
import org.apache.spark.sql.execution.window.WindowExec

/** Khung trượt, khung tới cuối nhóm, khung RANGE có độ lệch và LAG, LEAD bỏ qua null. */
class WindowFrameSuite extends ShuffleStageTestBase {

  override def beforeAll(): Unit = {
    super.beforeAll()
    parquetView("wf", "select id, " +
      "cast(if(id % 101 = 0, null, if(id % 3 = 0, 1, id % 20)) as int) as g, " +
      "cast(if(id % 17 = 0, null, id % 25) as int) as o, " +
      "cast(if(id % 11 = 0, null, id % 200 - 100) as int) as v, " +
      "case when id % 19 = 0 then null when id % 23 = 0 then cast('NaN' as double) " +
      "when id % 29 = 0 then -0.0D when id % 31 = 0 then 0.0D else (id % 13) * 0.1D end as f, " +
      "case when id % 7 = 0 then null else (id % 97) * 1.0E15 + 0.1D end as d, " +
      "case when id % 53 = 0 then null else concat('tên ', cast(id % 37 as string)) end as s, " +
      "cast((id % 500 - 250) * 1234567.8901 as decimal(38,4)) as dec, " +
      "cast(if(id % 13 = 0, null, (id % 100 - 50) * 0.25) as decimal(7,2)) as dec7, " +
      "if(id % 41 = 0, null, date_add(date'2024-01-01', cast(id % 200 - 100 as int))) as dt, " +
      "if(id % 43 = 0, null, timestamp_seconds(1710000000L + (id % 120 - 60) * 86400 " +
      "+ (id % 7) * 3600)) as ts " +
      "from range(0, 2000, 1, 3)")
    parquetView("wfo", "select id, cast(id % 2 as int) as g, " +
      "if(id < 10, 9223372036854775807L, id) as big from range(0, 40, 1, 2)")
  }

  private val gone: Seq[Class[_]] = Seq(classOf[WindowExec], classOf[SortExec])

  private def check(query: String, confs: (String, String)*): SparkPlan =
    checkStage(query, gone, confs: _*)

  private def checkAll(query: String): Unit =
    variants.foreach(confs => check(query, confs: _*))

  private def select(functions: Seq[String], window: String): String =
    functions.zipWithIndex.map { case (f, i) => s"$f over w as c$i" }
      .mkString("select id, ", ", ", s" from wf window w as ($window)")

  // Hàm không phụ thuộc thứ tự giữa các dòng ngang hạng
  private val unordered = Seq("count(*)", "count(v)", "count(s)", "sum(v)", "sum(id)",
    "sum(dec7)", "avg(v)", "avg(dec7)", "min(v)", "max(v)", "min(s)", "max(dt)",
    "min(f + 0.0D)", "max(f + 0.0D)")

  private val rowFrames = Seq(
    "rows between 2 preceding and 1 following",
    "rows between 1 following and 3 following",
    "rows between 5 preceding and 2 preceding",
    "rows between current row and unbounded following",
    "rows between 3 following and unbounded following",
    "rows between 4 preceding and unbounded following",
    "rows between unbounded preceding and 1 preceding",
    "rows between unbounded preceding and 3 following",
    "rows between 0 preceding and 0 following",
    "rows between current row and 5000 following",
    "rows between current row and 2147483647 following")

  rowFrames.foreach { frame =>
    test(s"hàm gộp và hàm chọn giá trị trên frame $frame") {
      val functions = Seq("count(v)", "count(*)", "sum(v)", "avg(v)", "sum(d)", "avg(d)",
        "sum(f)", "sum(dec7)", "avg(dec7)", "min(f + 0.0D)", "max(f + 0.0D)", "min(s)", "max(dec)",
        "first_value(v)", "last_value(s)", "first_value(v, true)", "last_value(f, true)",
        "nth_value(v, 2)", "nth_value(s, 3, true)")
      checkAll(select(functions, s"partition by g order by o, id $frame"))
    }
  }

  Seq(
    "order by o" -> "range between 3 preceding and 2 following",
    "order by o" -> "range between current row and 4 following",
    "order by o" -> "range between unbounded preceding and 1 preceding",
    "order by o" -> "range between 1 following and unbounded following",
    "order by o" -> "range between current row and unbounded following",
    "order by o desc" -> "range between 1 following and 4 following",
    "order by o asc nulls last" -> "range between 2 preceding and current row",
    "order by o desc nulls first" -> "range between unbounded preceding and 2 following",
    "order by cast(o as bigint)" -> "range between 2 preceding and 2 following",
    "order by cast(o as tinyint)" -> "range between 2 preceding and 2 following",
    "order by dec7" -> "range between 1.50 preceding and 2.25 following",
    "order by dec7 desc" -> "range between 0.75 preceding and current row",
    "order by f" -> "range between 0.25 preceding and 0.5 following",
    "order by f desc" -> "range between current row and 0.3 following",
    "order by cast(f as float)" -> "range between 0.25 preceding and 0.25 following",
    "order by dt" -> "range between 2 preceding and 3 following",
    "order by dt desc" -> "range between interval '5' day preceding and current row",
    "order by dt" -> "range between interval '1' month preceding and interval '1' month following",
    "order by dt desc" -> "range between current row and interval '1' year following"
  ).foreach { case (order, frame) =>
    test(s"hàm gộp trên $order $frame") {
      checkAll(select(unordered, s"partition by g $order $frame"))
    }
  }

  Seq("UTC", "America/Los_Angeles", "Australia/Lord_Howe").foreach { zone =>
    test(s"RANGE trên TIMESTAMP với múi giờ $zone") {
      val timeZone = "spark.sql.session.timeZone" -> zone
      Seq(
        "order by ts range between interval '3' hour preceding and interval '24' hour following",
        "order by ts desc range between interval '2' day preceding and current row",
        "order by ts range between interval '1' month preceding and current row",
        "order by cast(ts as timestamp_ntz) " +
          "range between interval '24' hour preceding and interval '2' hour following"
      ).foreach { window =>
        check(select(Seq("count(*)", "sum(v)", "max(id)"), s"partition by g $window"), timeZone)
      }
    }
  }

  test("RANGE với nhiều khoá thứ tự") {
    checkAll(select(Seq("count(*)", "sum(v)"),
      "partition by g order by o, dt range between current row and unbounded following"))
  }

  test("lag và lead bỏ qua null") {
    val functions = Seq("lag(v) ignore nulls", "lead(v) ignore nulls", "lag(s, 3) ignore nulls",
      "lead(s, 2, 'hết') ignore nulls", "lag(v, 0) ignore nulls", "lag(v, -2) ignore nulls",
      "lead(v, 5000) ignore nulls", "lag(v, 1, o) ignore nulls", "lead(dec7, 2) ignore nulls",
      "lag(f, 4, 0.0D) ignore nulls")
    checkAll(select(functions, "partition by g order by o, id"))
    checkAll(select(functions, "order by o desc, id"))
  }

  test("tràn số trong khung trượt") {
    val sum = "select id, sum(big) over (partition by g order by id " +
      "rows between 1 preceding and 1 following) from wfo"
    checkNativeFails(sum, "ARITHMETIC_OVERFLOW", ansi)
    check(sum, legacy)
    val suffix = "select id, sum(big) over (partition by g order by id " +
      "rows between current row and unbounded following) from wfo"
    checkNativeFails(suffix, "ARITHMETIC_OVERFLOW", ansi)
    check(suffix, legacy)
  }

  test("tràn số khi cộng độ lệch của RANGE") {
    val query = "select id, count(*) over (partition by g order by big " +
      "range between current row and 5 following) from wfo"
    checkNativeFails(query, "ARITHMETIC_OVERFLOW", ansi)
    check(query, legacy)
  }

  test("trường hợp để Spark làm") {
    Seq(
      select(Seq("sum(v)"), "partition by g order by o, id " +
        "rows between 2 preceding and current row") ->
        Seq("spark.sql.window.segmentTree.enabled" -> "true"),
      select(Seq("count(*)"), "partition by g order by ts " +
        "range between interval 1 month 1 hour preceding and current row") ->
        Seq("spark.sql.legacy.interval.enabled" -> "true")
    ).foreach { case (query, confs) =>
      val (_, plan) = compare(query, confs)
      assert(fallbacks(plan).exists(_.reason == FallbackReason.EXPRESSION), plan)
    }
  }
}
