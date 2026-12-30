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

/** median và percentile trên INTERVAL và TIME: nội suy bằng DOUBLE rồi cắt về số nguyên. */
class IntervalPercentileSuite extends NativeEngineTestBase {

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    createData("t",
      """select id % 5 as k
        |  , if(id % 11 = 0, null, make_ym_interval(0, cast(id % 97 - 40 as int))) as ym
        |  , make_dt_interval(0, 0, 0, (id % 31 - 15) * 1.000001) as dt
        |  , make_time(cast(id % 24 as int), cast(id % 60 as int), (id % 59) * 1.000001) as tm
        |from range(2000)""".stripMargin)
  }

  test("median, percentile, percentile_cont, percentile_disc") {
    Seq("ym", "dt", "tm").foreach { column =>
      checkNative(s"select k, median($column) from t group by k")
      checkNative(s"select percentile($column, 0.33), " +
        s"percentile($column, array(0.0, 0.25, 0.5, 0.999, 1.0)) from t")
      checkNative(s"select k, percentile_cont(0.3) within group (order by $column), " +
        s"percentile_disc(0.7) within group (order by $column desc) from t group by k")
    }
  }

  test("không có giá trị") {
    checkNative("select median(ym), percentile(ym, array(0.5)) from t where ym is null")
  }
}
