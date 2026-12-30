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

/** mode không yêu cầu tất định: hoà thì giá trị chọn theo thứ tự bảng băm của Spark. */
class ModeSuite extends NativeEngineTestBase {

  private val columns =
    Seq("i", "b", "h", "l", "d", "f", "s", "flag", "day", "ts", "ym", "dt", "t")

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    // Mọi giá trị hoà nhau nên kết quả chỉ phụ thuộc thứ tự ô, một phân vùng để gộp xác định
    createData("ties",
      """select cast(id - 100 as int) as i
        |  , cast(id % 100 as tinyint) as b
        |  , cast(id * 7 as smallint) as h
        |  , id * 1000000007 as l
        |  , if(id % 50 = 0, double('NaN'), id / 7.0d) as d
        |  , cast(id / 3.0 as float) as f
        |  , concat('giá trị ', cast(id as string)) as s
        |  , id % 2 = 0 as flag
        |  , date_add(date'2020-01-01', cast(id as int)) as day
        |  , timestamp_seconds(id * 3600) as ts
        |  , make_ym_interval(0, cast(id as int)) as ym
        |  , make_dt_interval(cast(id as int)) as dt
        |  , make_time(cast(id % 24 as int), cast(id % 60 as int), 0) as t
        |from range(200)""".stripMargin, 1)
  }

  test("mọi giá trị hoà nhau, nhiều lần nới bảng") {
    columns.foreach { column =>
      checkNative(s"select mode($column) from ties")
      checkNative(s"select mode($column, false) from ties")
    }
  }

  // Câu ví dụ trong ExpressionDescription của Mode
  test("ví dụ của Spark và đầu vào rỗng, null") {
    checkNative("select mode(col) from values (0), (10), (10) as tab(col)")
    checkNative("select mode(col, false) from values (-10), (0), (10) as tab(col)")
    checkNative("select mode(col) from values (0), (10), (10), (null), (null), (null) as tab(col)")
    checkNative("select mode(i) from ties where i > 1000")
  }

  test("FILTER và số âm không") {
    checkNative("select mode(i) filter (where i > 0), count(*) from ties")
    checkNative("select mode(col) from values (-0.0d), (0.0d), (1.0d) as tab(col)")
  }

  test("GROUP BY và BINARY để Spark chạy") {
    createData("bytes", "select cast(cast(id % 3 as string) as binary) as v from range(9)", 1)
    checkPartlyNative("select flag, mode(i) from ties group by flag", FallbackReason.EXPRESSION)
    checkFallback("select mode(v) from bytes", FallbackReason.EXPRESSION)
  }
}
