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

import org.apache.spark.sql.internal.SQLConf

/** GROUP BY theo cửa sổ thời gian. */
class TimeWindowSuite extends NativeEngineTestBase {

  private val Zones = Seq("America/New_York", "Asia/Ho_Chi_Minh")

  // Có thời điểm trước 1970, trước 1900, sau năm 9999, quanh lúc đổi giờ và null
  private def createTimes(): Unit = createData("times",
    """select id, cast(id % 7 as int) as v,
      |  case
      |    when id % 11 = 0 then null
      |    when id % 13 = 0 then timestamp_seconds(-3000000000 - id * 61)
      |    when id % 17 = 0 then timestamp_seconds(253402300800 + id * 61)
      |    else timestamp_seconds(1615700000 + id * 97)
      |  end as ts
      |from range(300)""".stripMargin)

  private def eachZone(f: (String, String) => Unit): Unit =
    Zones.foreach(zone => f(SQLConf.SESSION_LOCAL_TIMEZONE.key, zone))

  test("cửa sổ cố định và cửa sổ trượt") {
    createTimes()
    eachZone { (key, zone) =>
      Seq(
        "window(ts, '10 minutes')",
        "window(ts, '10 minutes', '5 minutes')",
        "window(ts, '1 day', '1 day', '7 hours')",
        "window(cast(ts as timestamp_ntz), '1 hour', '30 minutes', '-5 minutes')"
      ).foreach { window =>
        checkNative(s"select $window as w, count(*), sum(v) from times group by 1", key -> zone)
      }
    }
  }

  test("cửa sổ trượt giữ thứ tự dòng trong nhóm") {
    // Một partition nên first, last và tổng số thực chỉ phụ thuộc thứ tự Expand trả dòng
    createData("ordered",
      """select id, timestamp_seconds(1615700000 + (id * 7919) % 3000) as ts,
        |  id * 0.1 + 1e10 / (id + 1) as d
        |from range(0, 400, 1, 1)""".stripMargin, 1)
    Seq("window(ts, '10 minutes', '5 minutes')", "window(ts, '15 minutes', '4 minutes')")
      .foreach { window =>
        checkNative(s"select $window as w, first(id), last(id), sum(d), avg(d), " +
          "collect_list(id) from ordered group by 1")
      }
  }

  test("window_time lấy mốc cuối của cửa sổ") {
    createTimes()
    eachZone { (key, zone) =>
      checkNative(
        """select window_time(w), c from (
          |  select window(ts, '1 hour') as w, count(*) as c from times group by 1)""".stripMargin,
        key -> zone)
    }
  }
}
