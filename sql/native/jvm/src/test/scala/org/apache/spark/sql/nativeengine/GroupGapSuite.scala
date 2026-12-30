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

import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.serde.NativeTopKExec

/** Các trường hợp mới mở của PIVOT, hàm hồi quy và top K. */
class GroupGapSuite extends NativeEngineTestBase {

  private val oneStage = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("pivotdata",
      """select cast(id % 4 as int) as region,
        |  case id % 3 when 0 then 'a' when 1 then 'b' end as course,
        |  cast(2012 + id % 2 as int) as year,
        |  case when id % 11 = 0 then double('NaN') when id % 5 = 0 then -0.0d
        |    else cast(id % 3 as double) end as rate,
        |  id as amount
        |from range(120)""".stripMargin)
    // Chỉ dòng 72 có chuỗi không đổi được sang số, dòng này có d là null
    createData("regrdata",
      """select id, cast(id % 3 as int) as g,
        |  case when id = 72 then 'x' else cast(id % 13 as string) end as s,
        |  case when id % 9 = 0 then null else cast(id % 5 as double) end as d
        |from range(150)""".stripMargin)
    createData("topkdata", "select cast(id % 5 as int) as k, id as v from range(100)")
  }

  private def pivot(columns: String, pivoted: String): String =
    s"select * from (select region, $columns, amount from pivotdata) " +
      s"pivot (sum(amount) for $pivoted)"

  test("PIVOT theo cột STRUCT, ARRAY, BINARY và số thực") {
    Seq(
      pivot("course, year", "(course, year) in (('a', 2012), ('b', 2013))"),
      pivot("array(year % 2, region % 2) as k", "k in (array(0, 0), array(1, 1))"),
      pivot("cast(course as binary) as k", "k in (x'61', x'62')"),
      pivot("rate", "rate in (0.0d, 1.0d, 2.0d)")
    ).foreach(query => checkNative(query))
  }

  test("PIVOT có giá trị NaN thì để Spark tra bảng") {
    checkPartlyNative(
      pivot("rate", "rate in (double('NaN'), 1.0d)"), FallbackReason.EXPRESSION)
  }

  private val regressions =
    Seq("regr_slope(cast(s as double), coalesce(d, 0.0d))", "regr_intercept(d, cast(s as double))")

  test("hàm hồi quy có một đối số có thể lỗi vẫn chạy bằng Rust") {
    checkNative(
      s"select g, ${regressions.mkString(", ")} from regrdata where id <> 72 group by g", ansi)
  }

  test("hàm hồi quy có vế sau có thể lỗi, vế trước có thể null thì để Spark") {
    checkPartlyNative(
      "select g, regr_slope(cast(s as double), d) from regrdata where id > 0 group by g",
      FallbackReason.EXPRESSION, ansi)
    checkPartlyNative(
      "select regr_slope(cast(s as double), d) from regrdata where id = 72",
      FallbackReason.EXPRESSION, ansi, oneStage)
  }

  test("đối số lỗi thì báo đúng lỗi của Spark, kể cả khi đối số kia null") {
    regressions.foreach { call =>
      checkNativeFails(
        s"select $call from regrdata where id = 72", "CAST_INVALID_INPUT", ansi, oneStage)
    }
  }

  private def usesTopK(plan: SparkPlan): Boolean =
    collectWithSubqueries(plan) { case native: NativeExec => native.operators }
      .flatten.exists(_.isInstanceOf[NativeTopKExec])

  test("top K chọn sẵn được khi mọi cột được giữ lại đều là khoá sắp xếp") {
    val kept = checkNative(
      "select k from topkdata where v >= 0 order by k, v > 50 limit 7", oneStage)
    assert(usesTopK(kept), kept)
    val carried = checkNative(
      "select k, v from topkdata where v >= 0 order by k, v + 1 limit 7", oneStage)
    assert(!usesTopK(carried), carried)
  }
}
