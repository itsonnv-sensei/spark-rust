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

/** Hàm gộp trong window: số thực phải khớp từng bit nên so trực tiếp với Spark. */
class WindowAggregateSuite extends NativeEngineTestBase {

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    createData("t",
      """select id, id % 4 as g, id % 10 as o,
        |  case id % 9 when 0 then null when 1 then double('NaN') when 2 then -0.0d
        |    else id / 7.0d end as x,
        |  if(id % 5 = 0, null, id * 1.1d + 1e9) as y,
        |  if(id % 6 = 0, null, cast(id % 8 as string)) as s,
        |  make_ym_interval(0, cast(id as int)) as ym,
        |  if(id % 7 = 0, null, make_dt_interval(cast(id % 30 as int))) as dt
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

  test("phương sai, độ lệch chuẩn, skewness, kurtosis") {
    check(
      "stddev(x) over w, stddev_pop(y) over w, variance(y) over w, var_pop(x) over w, " +
        "skewness(y) over w, kurtosis(y) over w")
  }

  test("covar và corr") {
    check("covar_pop(x, y) over w, covar_samp(y, x) over w, corr(y, id) over w")
  }

  test("max_by, min_by") {
    check("max_by(s, o) over w, min_by(id, s) over w, max_by(struct(id, s), x) over w")
  }

  test("sum và avg trên INTERVAL") {
    check("sum(ym) over w, avg(ym) over w, sum(dt) over w, avg(dt) over w")
  }

  test("sum INTERVAL tràn báo lỗi ở đúng một dòng") {
    createData("over",
      """select id, make_ym_interval(0, cast(if(id = 0, 2147483647, 1) as int)) as v
        |from range(2)""".stripMargin, 1)
    checkNativeFails(
      "select sum(v) over (order by id rows between unbounded preceding and current row) " +
        "from over",
      "INTERVAL_ARITHMETIC_OVERFLOW")
  }
}
