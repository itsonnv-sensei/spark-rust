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

/** Hàm chọn giá trị trên ARRAY, MAP, STRUCT, cùng try_sum và try_avg. */
class NestedAggregateSuite extends NativeEngineTestBase {

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    // Một partition để first, last tất định
    createData("t",
      """select id, id % 5 as g,
        |  if(id % 7 = 0, null, array(id, null, id % 3)) as arr,
        |  if(id % 6 = 0, null, map('k', id % 4)) as mp,
        |  if(id % 9 = 0, null, named_struct('x', id % 4, 'y', cast(id % 3 as string))) as st,
        |  if(id % 11 = 0, null, array(id % 4, id % 3)) as o,
        |  if(id % 13 = 0, null, id % 6) as k
        |from range(300)""".stripMargin, 1)
  }

  test("first, last, any_value trên kiểu lồng nhau") {
    Seq("arr", "mp", "st").foreach { c =>
      checkNative(
        s"select g, first($c), last($c), any_value($c), first($c, true), last($c, true) " +
          "from t group by g")
      checkNative(s"select first($c), last($c) from t where id < 0")
    }
  }

  test("max_by, min_by với giá trị và thứ tự lồng nhau") {
    Seq("arr", "mp", "st", "id").foreach { value =>
      Seq("k", "o", "st").foreach { ordering =>
        checkNative(
          s"select g, max_by($value, $ordering), min_by($value, $ordering) from t group by g")
      }
    }
  }

  test("window chọn dòng trên kiểu lồng nhau") {
    Seq("arr", "mp", "st").foreach { c =>
      checkNative(
        s"select id, lag($c) over w, lead($c, 2) over w, first_value($c) over w, " +
          s"last_value($c, true) over w, nth_value($c, 3) over w " +
          "from t window w as (partition by g order by id)")
    }
  }

  test("try_sum số nguyên tràn trả null") {
    createData("big",
      """select id % 3 as g, case when id = 4 then 9223372036854775807
        |  when id = 7 then 1 else id end as v from range(20)""".stripMargin)
    withEachAnsiMode {
      checkNative("select g, try_sum(v) from big group by g")
      checkNative("select try_sum(v) from big")
      checkNative("select try_sum(cast(v as int)), try_sum(v) from big where g < 0")
    }
  }

  test("try_sum, try_avg trên INTERVAL") {
    createData("iv",
      """select id % 3 as g,
        |  make_ym_interval(0, cast(if(id in (1, 4), 2147483647, id) as int)) as ym,
        |  make_dt_interval(cast(id as int)) as dt
        |from range(20)""".stripMargin)
    checkNative("select g, try_sum(ym), try_sum(dt), try_avg(ym), try_avg(dt) from iv group by g")
  }

  test("try_sum, try_avg số thực và DECIMAL") {
    checkNative(
      "select g, try_sum(cast(k as double)), try_sum(cast(k as decimal(30, 2))), " +
        "try_avg(k), try_avg(cast(k as decimal(10, 2))) from t group by g")
  }

  test("mode không yêu cầu tất định") {
    checkNative("select mode(k) from t")
  }
}
