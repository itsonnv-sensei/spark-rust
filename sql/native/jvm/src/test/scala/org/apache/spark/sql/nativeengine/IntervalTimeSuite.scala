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

import org.apache.spark.SparkException

/** INTERVAL ANSI và TIME phải giống Spark từng bit và từng lỗi. */
class IntervalTimeSuite extends NativeEngineTestBase {

  private val zones = Seq("UTC", "America/Los_Angeles", "Asia/Ho_Chi_Minh")

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    createData("iv",
      """select id
        |  , make_ym_interval(y, m) as ym
        |  , make_dt_interval(d, h, mi, s) as dt
        |  , n, f, dec, day, ts, cast(ts as timestamp_ntz) as ntz
        |from values
        |  (1, 1, 2, 1, 2, 3, 4.500000, 3, 1.5d, 2.50bd, date'2024-01-31'
        |    , timestamp'2024-03-10 01:30:00')
        |  , (2, -1, -11, -1, -23, -59, -59.999999, -7, -2.5d, -0.75bd, date'1969-12-31'
        |    , timestamp'1969-12-31 23:59:59.999999')
        |  , (3, 0, 0, 0, 0, 0, 0.000000, 1, 0.5d, 0.01bd, date'2024-02-29'
        |    , timestamp'2024-11-03 01:30:00')
        |  , (4, 100, 5, 1000, 12, 0, 1.000001, 13, 3.3d, 7.77bd, date'0001-01-01'
        |    , timestamp'0001-01-01 00:00:00')
        |  , (5, null, null, null, null, null, null, null, null, null, null, null)
        |  as t(id, y, m, d, h, mi, s, n, f, dec, day, ts)""".stripMargin)
  }

  test("cột INTERVAL đi qua Project, Filter, sắp xếp và so sánh") {
    checkNative("select id, ym, dt from iv where id > 0")
    checkNative("select id from iv where ym > interval '0' month and dt <= interval '1' day")
    checkNative("select id, ym = ym, dt <=> null, coalesce(ym, interval '1' month) from iv")
    checkNative("select greatest(dt, interval '1' hour), least(ym, interval '1' year) from iv")
    checkNative(
      """select greatest(ts, timestamp'2000-01-01 00:00:00'), least(ntz, ntz + dt)
        |  , greatest(n > 1, f > 1, id > 4), least(cast(n as string), 'b')
        |  , greatest(cast(cast(id as string) as binary), X'33ff') from iv""".stripMargin)
    checkNative("select ym, dt from iv order by ym, dt, id")
    checkNative("select hash(ym, dt), xxhash64(ym, dt) from iv")
  }

  test("cộng, trừ, đổi dấu INTERVAL ở cả hai chế độ ANSI") {
    withEachAnsiMode {
      checkNative("select ym + ym, ym - interval '1' year, -ym, abs(ym) from iv")
      checkNative("select dt + dt, dt - interval '1' second, -dt, abs(dt) from iv")
      checkNativeFails(
        "select ym + interval '178956970' year from iv where id = 4",
        "INTERVAL_ARITHMETIC_OVERFLOW")
    }
  }

  test("nhân và chia INTERVAL với số, làm tròn HALF_UP và báo lỗi") {
    checkNative("select ym * n, ym * f, ym * dec, dt * n, dt * f, dt * dec from iv")
    checkNative("select ym / n, ym / f, dt / n, dt / f from iv")
    checkNativeFails("select ym / (n - n) from iv", "INTERVAL_DIVIDED_BY_ZERO")
    // Spark ném thẳng lỗi của Java, không có mã lỗi
    Seq("true", "false").foreach { enabled =>
      withSQLConf(NativeEngineConf.ENABLED.key -> enabled) {
        val error = intercept[SparkException] {
          spark.sql("select dt * 9223372036854775807 from iv").collect()
        }
        assert(error.getCause.isInstanceOf[ArithmeticException])
        assert(error.getCause.getMessage == "long overflow")
      }
    }
    checkFallback("select id, dt / dec from iv", FallbackReason.EXPRESSION)
  }

  test("DATE và TIMESTAMP cộng trừ INTERVAL theo múi giờ") {
    zones.foreach { zone =>
      val conf = "spark.sql.session.timeZone" -> zone
      checkNative("select day + ym, day - ym, day + dt from iv", conf)
      checkNative("select ts + dt, ts - dt, ts + ym, ts - ym from iv", conf)
      checkNative("select ntz + dt, ntz + ym from iv", conf)
      checkNative("select ts - timestamp'2000-01-01 00:00:00', ntz - ntz from iv", conf)
    }
    checkNative("select day - date'2000-01-01' from iv")
  }

  test("tạo INTERVAL, trích trường và đổi sang chuỗi") {
    checkNative("select make_ym_interval(n, id), make_dt_interval(n, id, n, dec) from iv")
    checkNative("select extract(year from ym), extract(month from ym) from iv")
    checkNative(
      """select extract(day from dt), extract(hour from dt), extract(minute from dt)
        |  , extract(second from dt) from iv""".stripMargin)
    checkNative("select cast(ym as string), cast(dt as string) from iv")
    checkNative("select cast(day - date'2000-01-01' as string), cast(ts - ts as string) from iv")
    checkNative("select cast(interval '-5' hour as string), cast(dt - dt as string) from iv")
  }

  test("SUM, AVG, MIN, MAX và GROUP BY trên INTERVAL") {
    checkNative("select sum(ym), sum(dt), avg(ym), avg(dt), min(ym), max(dt) from iv")
    checkNative("select n > 0, sum(ym), avg(dt), count(dt) from iv group by 1")
    checkNative("select ym, count(*) from iv group by ym")
  }

  test("biểu thức chưa được phép nhận INTERVAL thì để Spark") {
    checkFallback("select to_json(struct(ym, dt)) from iv", FallbackReason.EXPRESSION)
  }

  test("các hàm trên TIME") {
    createData("tm",
      """select id, make_time(h, m, s) as t, h, m, s from values
        |  (1, 0, 0, 0.000000), (2, 12, 30, 45.123456), (3, 23, 59, 59.999999)
        |  , (4, null, 1, 1.000000) as v(id, h, m, s)""".stripMargin)
    checkNative("select t, make_time(h, m, s) from tm")
    checkNative("select hour(t), minute(t), second(t), extract(second from t) from tm")
    checkNative("select t - time'12:00:00', t > time'12:00:00', cast(t as string) from tm")
    checkNative("select time_diff('hour', t, time'12:00:00'), time_trunc('minute', t) from tm")
    checkNative("select t + interval '1' microsecond from tm where id < 3")
    checkNative("select greatest(t, time'12:00:00'), least(time'12:30:45', t) from tm")
    checkNative("select min(t), max(t), count(t) from tm")
    checkNativeFails("select t + interval '12' hour from tm", "DATETIME_OVERFLOW")
    checkNativeFails("select make_time(h, m + 60, s) from tm where id = 2", "DATETIME_FIELD_OUT_OF_BOUNDS")
  }
}
