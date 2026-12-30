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

/** Câu PIVOT đi qua PivotFirst. */
class PivotSuite extends NativeEngineTestBase {

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    createData("sales",
      """select id % 7 as k
        |  , if(id % 10 = 0, null, concat('p', id % 4)) as p
        |  , cast(id % 3 as int) as n
        |  , if(id % 9 = 0, null, cast(id as int)) as v
        |  , cast(id / 10.0 as decimal(12, 1)) as m
        |from range(500)""".stripMargin)
  }

  test("pivot theo chuỗi và số nguyên với nhiều hàm gộp") {
    checkNative("select * from (select k, p, v from sales) " +
      "pivot (sum(v) for p in ('p0', 'p1', 'p3', 'khong_co'))")
    checkNative("select * from (select k, n, v, m from sales) " +
      "pivot (sum(v) as s, max(m) as x, count(v) as c for n in (0, 1, 2))")
    checkNative("select * from (select p, v from sales) pivot (avg(v) for p in ('p0', 'p2'))")
  }

  test("giá trị pivot null hoặc trùng nhau") {
    checkNative("select * from (select k, p, v from sales) " +
      "pivot (min(v) for p in (null, 'p1', 'p1' as lap))")
  }
}
