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

/** Bản try của phép tính ngày giờ, make_timestamp và các phép đổi TIME. */
class TryDateTimeSuite extends NativeEngineTestBase {

  private val Zones = Seq("America/New_York", "Asia/Ho_Chi_Minh")

  private def zoneConf(zone: String): (String, String) = SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone

  private def createValues(): Unit = createData("vals",
    """select id,
      |  case id % 5 when 0 then -2147483647 - 1 when 1 then 2147483647
      |    when 2 then null else cast(id - 20 as int) end as i,
      |  case id % 5 when 0 then -9223372036854775807 - 1 when 1 then 9223372036854775807
      |    else id - 20 end as l,
      |  case when id % 7 = 0 then null
      |    when id % 3 = 0 then date_add(date '0001-03-01', cast(id * 31 as int))
      |    when id % 3 = 1 then date_add(date '9999-12-01', cast(id * 31 as int))
      |    else date_add(date '2021-01-31', cast(id as int)) end as d,
      |  timestamp_seconds(1615700000 + id * 3600) as ts,
      |  make_ym_interval(cast(id - 20 as int), 7) as ym,
      |  make_dt_interval(cast(id - 20 as int), 5, 30, 1.5) as dt,
      |  make_time(cast(id % 24 as int), cast(id % 60 as int), 12.345678) as t
      |from range(60)""".stripMargin)

  test("try_negative và try_abs trả null ở giá trị nhỏ nhất") {
    createValues()
    checkNative(
      """select try_abs(i), try_abs(l), try_negative(i), try_negative(l),
        |  try_abs(ym), try_negative(dt), try_abs(cast(i % 100 as tinyint)),
        |  try_negative(cast(i % 100 as smallint)) from vals""".stripMargin)
  }

  test("try_add và try_subtract trên DATE, TIMESTAMP, TIME") {
    createValues()
    Zones.foreach { zone =>
      checkNative(
        """select try_add(d, i), try_subtract(d, i), try_add(d, ym), try_add(ts, ym),
          |  try_add(ts, dt), try_subtract(ts, dt), try_add(ts, interval '106751991' day),
          |  try_add(cast(ts as timestamp_ntz), dt), try_add(t, interval '5' hour),
          |  try_subtract(t, interval '90' minute) from vals""".stripMargin,
        zoneConf(zone))
    }
  }

  test("try_multiply và try_divide trên INTERVAL") {
    createValues()
    checkNative(
      """select try_multiply(ym, i), try_multiply(dt, l), try_multiply(dt, cast(i as double)),
        |  try_multiply(ym, cast(1.5 as decimal(4, 2))), try_divide(ym, i % 3),
        |  try_divide(dt, l), try_divide(dt, cast(i % 3 as double)) from vals""".stripMargin)
  }

  test("make_timestamp từ các trường và từ DATE với TIME") {
    createValues()
    createData("parts",
      """select id,
        |  case id % 6 when 0 then 1 when 1 then 1899 when 2 then 10000 when 3 then -5
        |    else 2021 end as y,
        |  cast(id % 14 as int) as mo, cast(id % 33 as int) as dd, cast(id % 25 as int) as h,
        |  cast(id % 61 as int) as mi,
        |  cast(case when id % 9 = 0 then 60 else id % 62 end as decimal(16, 6)) as s
        |from range(400)""".stripMargin)
    Zones.foreach { zone =>
      val legacy = SQLConf.ANSI_ENABLED.key -> "false"
      checkNative(
        """select make_timestamp(y, mo, dd, h, mi, s), make_timestamp_ntz(y, mo, dd, h, mi, s)
          |from parts""".stripMargin,
        zoneConf(zone), legacy)
      checkNative(
        """select try_make_timestamp(y, mo, dd, h, mi, s),
          |  try_make_timestamp_ntz(y, mo, dd, h, mi, s) from parts""".stripMargin,
        zoneConf(zone))
      checkNative(
        """select make_timestamp(d, t), make_timestamp_ltz(d, t), make_timestamp_ntz(d, t),
          |  try_make_timestamp_ntz(d, t) from vals""".stripMargin,
        zoneConf(zone))
    }
  }

  test("make_timestamp báo lỗi ở chế độ ANSI") {
    createData("bad",
      """select id, cast(if(id = 3, 13, 1) as int) as mo,
        |  cast(0 as decimal(16, 6)) as s from range(10)""".stripMargin)
    checkNativeFails(
      "select make_timestamp(2021, mo, 1, 0, 0, s) from bad where id = 3",
      "DATETIME_FIELD_OUT_OF_BOUNDS",
      SQLConf.ANSI_ENABLED.key -> "true")
  }

  test("đổi số sang TIME và TIME sang số") {
    createValues()
    createData("numbers",
      """select id, id * 1439 as whole, cast(id * 1439.25 as double) as f,
        |  cast(id * 1439.125 as decimal(14, 6)) as dec from range(60)""".stripMargin)
    checkNative(
      """select time_from_seconds(whole), time_from_seconds(f), time_from_seconds(dec),
        |  time_from_millis(whole * 1000), time_from_micros(whole * 1000000),
        |  time_from_seconds(cast(f as float)) from numbers""".stripMargin)
    checkNative("select time_to_seconds(t), time_to_millis(t), time_to_micros(t) from vals")
  }

  test("số ngoài một ngày không đổi được sang TIME") {
    createData("late", "select id, if(id = 4, 86400, id) as whole from range(10)")
    // Điều kiện lỗi lấy từ Spark, khung test đã so hai bên
    checkNativeFails("select time_from_seconds(whole) from late where id = 4", "")
  }
}
