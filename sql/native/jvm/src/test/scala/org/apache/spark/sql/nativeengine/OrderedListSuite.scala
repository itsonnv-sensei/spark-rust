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

/** `WITHIN GROUP (ORDER BY cột khác)` phải cho đúng thứ tự phần tử của Spark. */
class OrderedListSuite extends NativeEngineTestBase {

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    createData("t",
      """select id, id % 5 as g,
        |  if(id % 7 = 0, null, concat('s', cast(id % 11 as string))) as s,
        |  if(id % 6 = 0, null, id % 4) as a,
        |  case id % 8 when 0 then double('NaN') when 1 then -0.0d when 2 then 0.0d
        |    when 3 then null else cast(id % 3 as double) end as d,
        |  cast(id % 5 - 2 as decimal(20, 3)) as m
        |from range(200)""".stripMargin)
  }

  private val orders = Seq(
    "a, id",
    "a desc, id desc",
    "a asc nulls last, d desc nulls first, id",
    "a desc nulls first, m, id",
    "d, id",
    "s desc, id")

  test("listagg sắp theo cột khác, nhiều khoá") {
    orders.foreach { order =>
      checkNative(s"select g, listagg(s, ',') within group (order by $order) from t group by g")
      checkNative(s"select string_agg(s) within group (order by $order) from t")
    }
  }

  test("collect_list sắp theo cột khác") {
    orders.foreach { order =>
      checkNative(s"select g, collect_list(s) within group (order by $order) from t group by g")
      checkNative(
        s"select g, collect_list(named_struct('x', d, 'y', s)) within group (order by $order) " +
          "from t group by g")
    }
  }

  test("khoá trùng giữ thứ tự gom như Spark") {
    createData("one", "select id, id % 3 as a, cast(id as string) as s from range(50)", 1)
    checkNative("select listagg(s, '|') within group (order by a) from one")
  }

  test("không có dòng và toàn null") {
    checkNative("select listagg(s) within group (order by a) from t where id < 0")
    checkNative("select collect_list(s) within group (order by a) from t where id % 7 = 0")
  }

  test("đi cùng hàm gộp khác") {
    checkNative(
      "select g, count(*), sum(a), listagg(s, ';') within group (order by id desc) " +
        "from t group by g")
  }

  test("khoá lồng nhau để Spark chạy") {
    checkPartlyNative(
      "select listagg(s) within group (order by struct(a, id)) from t",
      FallbackReason.EXPRESSION)
  }
}
