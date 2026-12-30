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

/** collect, try_sum, try_avg, phép bit, bool, count_if và FILTER trong window. */
class WindowMoreSuite extends NativeEngineTestBase {

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    createData("t",
      """select id, id % 4 as g, id % 10 as o
        |  , if(id % 7 = 0, null, cast(id % 9 as int)) as i
        |  , if(id % 6 = 0, null, cast(id % 8 as string)) as s
        |  , case id % 9 when 0 then null when 1 then double('NaN') when 2 then -0.0d
        |      when 3 then 0.0d else id % 5 / 2.0d end as x
        |  , if(id % 5 = 0, null, id % 3 = 0) as b
        |  , cast(id / 10.0 as decimal(12, 2)) as m
        |  , make_ym_interval(0, cast(id as int)) as ym
        |  , if(id % 7 = 0, null, make_dt_interval(cast(id % 30 as int))) as dt
        |from range(200)""".stripMargin)
  }

  private val frames = Seq(
    "order by id",
    "order by o",
    "order by id rows between unbounded preceding and unbounded following",
    "order by id rows between unbounded preceding and 2 preceding")

  private val sliding = Seq(
    "order by id rows between 3 preceding and 1 following",
    "order by id rows between current row and unbounded following",
    "order by o range between 2 preceding and current row")

  private val noSegmentTree = "spark.sql.window.segmentTree.enabled" -> "false"

  private def check(functions: String): Unit = {
    frames.foreach { frame =>
      checkNative(s"select id, $functions from t window w as (partition by g $frame)")
    }
    sliding.foreach { frame =>
      checkNative(
        s"select id, $functions from t window w as (partition by g $frame)", noSegmentTree)
    }
  }

  test("collect_list và collect_set") {
    check("collect_list(i) over w, collect_list(s) over w, collect_set(i) over w, " +
      "collect_set(s) over w, collect_set(x) over w, collect_set(b) over w")
  }

  test("collect_list, collect_set trên khung trượt khi bật cây phân đoạn") {
    sliding.foreach { frame =>
      checkNative("select id, collect_list(i) over w, collect_set(s) over w from t " +
        s"window w as (partition by g $frame)")
    }
  }

  test("try_sum, try_avg") {
    check("try_sum(i) over w, try_sum(m) over w, try_sum(x) over w, try_sum(ym) over w, " +
      "try_sum(dt) over w, try_avg(i) over w, try_avg(m) over w, try_avg(ym) over w, " +
      "try_avg(dt) over w")
  }

  test("try_sum tràn trả null") {
    createData("over",
      """select id, if(id = 0, 9223372036854775807, 1) as v
        |  , make_ym_interval(0, cast(if(id = 0, 2147483647, 1) as int)) as ym
        |from range(3)""".stripMargin, 1)
    checkNative(
      "select id, try_sum(v) over (order by id), try_sum(ym) over (order by id) from over")
  }

  test("phép bit, bool và count_if") {
    check("bit_and(i) over w, bit_or(i) over w, bit_xor(i) over w, bool_and(b) over w, " +
      "bool_or(b) over w, count_if(b) over w")
  }

  test("hàm gộp có FILTER") {
    check("count(*) filter (where i > 3) over w, count(s) filter (where b) over w, " +
      "sum(i) filter (where i > 3) over w, avg(m) filter (where b) over w, " +
      "min(s) filter (where i > 3) over w, max(x) filter (where b) over w, " +
      "max_by(s, i) filter (where b) over w, corr(x, id) filter (where b) over w, " +
      "stddev(x) filter (where i > 3) over w, sum(ym) filter (where b) over w")
    check("first_value(i, true) filter (where b) over w, " +
      "last_value(s, true) filter (where i > 3) over w, " +
      "collect_list(i) filter (where b) over w, try_sum(i) filter (where b) over w")
  }

  test("FILTER với hàm giữ null và collect trên STRUCT để Spark chạy") {
    checkPartlyNative(
      "select first_value(i) filter (where b) over (partition by g order by id) from t",
      FallbackReason.EXPRESSION)
    checkPartlyNative(
      "select collect_list(struct(i, s)) over (partition by g order by id) from t",
      FallbackReason.EXPRESSION)
  }
}
