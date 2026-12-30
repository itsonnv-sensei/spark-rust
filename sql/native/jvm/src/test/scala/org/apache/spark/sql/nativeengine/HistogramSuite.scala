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

/** histogram_numeric không GROUP BY. */
class HistogramSuite extends NativeEngineTestBase {

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    // Một phân vùng để thứ tự gộp xác định, số nguyên liền nhau tạo nhiều cặp cách đều
    createData("t",
      """select if(id % 11 = 0, null, cast(id % 97 as int)) as i
        |  , cast(id % 250 - 125 as tinyint) as b
        |  , id * 1000003 as l
        |  , if(id % 13 = 0, -0.0d, id / 7.0d) as d
        |  , cast(id % 31 as float) as f
        |  , cast(id / 100.0 as decimal(12, 2)) as m
        |  , date_add(date'2020-01-01', cast(id % 400 as int)) as day
        |  , timestamp_seconds(id * 3600) as ts
        |  , make_ym_interval(0, cast(id % 40 as int)) as ym
        |  , make_dt_interval(cast(id % 9 as int)) as dt
        |from range(3000)""".stripMargin, 1)
  }

  private val legacy = "spark.sql.legacy.histogramNumericPropagateInputType"

  test("mọi kiểu đầu vào, hoà khoảng cách chọn theo số ngẫu nhiên của Java") {
    Seq("i", "b", "l", "d", "f", "day", "ts", "ym", "dt").foreach { column =>
      Seq(2, 5, 64).foreach { bins =>
        checkNative(s"select histogram_numeric($column, $bins) from t")
      }
    }
  }

  // Câu ví dụ trong ExpressionDescription của HistogramNumeric
  test("ví dụ của Spark, không có giá trị và FILTER") {
    checkNative("select histogram_numeric(col, 5) from values (0), (1), (2), (10) as tab(col)")
    checkNative("select histogram_numeric(i, 5) from t where i > 1000")
    checkNative("select histogram_numeric(i, 3) filter (where i > 10), count(*) from t")
  }

  test("x là DOUBLE khi không giữ kiểu đầu vào") {
    checkNative("select histogram_numeric(m, 5), histogram_numeric(l, 5) from t",
      legacy -> "false")
  }

  test("GROUP BY để Spark chạy") {
    checkPartlyNative("select b, histogram_numeric(i, 3) from t group by b",
      FallbackReason.EXPRESSION)
  }
}
