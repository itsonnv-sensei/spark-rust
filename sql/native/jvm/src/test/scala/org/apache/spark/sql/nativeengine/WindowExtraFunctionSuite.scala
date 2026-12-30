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

import org.apache.spark.SparkConf
import org.apache.spark.sql.internal.SQLConf

/** counter_diff và các hàm interpolate phải giống Spark. */
class WindowExtraFunctionSuite extends NativeEngineTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set(SQLConf.INTERPOLATE_FUNCTIONS_ENABLED.key, "true")

  // Chỉ dòng id = 50 âm ở cột bad, và có thời điểm bắt đầu lùi ở cột back
  private def createCounters(): Unit = createData("counters",
    """select cast(id % 3 as int) as g,
      |  timestamp_micros(id * 1000000) as t,
      |  if(id % 11 = 0, null, id % 17 * 10) as c,
      |  if(id % 19 = 0, cast('NaN' as double), cast(id % 7 as double) / 3) as d,
      |  cast(id % 13 as float) as f,
      |  cast(id % 23 as decimal(25, 3)) as m,
      |  cast(id % 5 as tinyint) as y,
      |  if(id % 29 = 0, null, timestamp_micros(id div 20 * 1000000)) as s,
      |  if(id = 50, -1, id % 17) as bad,
      |  if(id = 50, timestamp_micros(0), timestamp_micros(id * 1000000)) as back
      |from range(200)""".stripMargin)

  private def over(order: String = "t"): String = s"over (partition by g order by $order)"

  test("counter_diff một và hai đối số") {
    createCounters()
    Seq("c", "d", "f", "m", "y").foreach { column =>
      checkNative(s"select g, t, counter_diff($column) ${over()} from counters")
      checkNative(s"select g, t, counter_diff($column, s) ${over()} from counters")
    }
  }

  test("counter_diff báo lỗi giá trị âm và thời điểm bắt đầu giảm") {
    createCounters()
    withEachAnsiMode {
      checkNativeFails(s"select counter_diff(bad) ${over()} from counters",
        "COUNTER_DIFF_NEGATIVE_COUNTER_VALUE")
      checkNativeFails(s"select counter_diff(c, back) ${over()} from counters",
        "COUNTER_DIFF_START_TIME_DECREASED")
    }
  }

  private def createSeries(): Unit = createData("series",
    """select id, cast(id % 3 as int) as g,
      |  if(id % 31 = 0, null, date_add(date'2020-01-01', cast(id * 2 + id % 2 as int))) as day,
      |  timestamp_micros(id * id * 1000) as t,
      |  if(id % 5 in (1, 2), null, cast(id * 7 % 23 - 11 as int)) as i,
      |  if(id % 4 in (1, 2), null,
      |    if(id % 8 = 0, -9223372036854775807, 9223372036854775807)) as l,
      |  if(id % 3 = 1, null, cast(id % 9 as decimal(30, 4)) / 7) as m,
      |  case when id % 4 = 1 then null when id % 28 = 0 then cast('NaN' as double)
      |    when id % 20 = 0 then cast('Infinity' as double) else id / 7 end as d,
      |  if(id % 3 = 2, null, cast(id / 3 as float)) as f,
      |  if(id % 4 = 3, null, concat('v', id)) as s,
      |  if(id % 6 < 3, null, array(id, null)) as a
      |from range(120)""".stripMargin)

  test("interpolate_ffill, bfill và linear theo ngày và thời điểm") {
    createSeries()
    Seq("day", "day desc", "t", "t desc nulls first").foreach { order =>
      Seq("i", "l", "m", "d", "f").foreach { column =>
        checkNative(s"select id, interpolate_ffill($column) ${over(order)}, " +
          s"interpolate_bfill($column) ${over(order)}, " +
          s"interpolate_linear($column) ${over(order)} from series")
      }
      checkNative(s"select id, interpolate_ffill(s) ${over(order)}, " +
        s"interpolate_bfill(a) ${over(order)} from series")
    }
  }

  test("interpolate qua nhiều batch nhỏ") {
    createSeries()
    checkNative(s"select id, interpolate_linear(i) ${over("t")}, " +
      s"interpolate_bfill(s) ${over("t")} from series",
      "spark.sql.execution.arrow.maxRecordsPerBatch" -> "7")
  }
}
