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

/** CAST và hàm ngày giờ trên TIMESTAMP nano giây, so với Spark. */
class TimestampNanosSuite extends NativeEngineTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.sql.timestampNanosTypes.enabled", "true")

  private val zones = Seq("UTC", "Asia/Ho_Chi_Minh", "America/Los_Angeles")

  private def withZones(f: String => Unit): Unit = zones.foreach { zone =>
    withClue(s"múi giờ $zone: ") {
      withSQLConf("spark.sql.session.timeZone" -> zone)(f(zone))
    }
  }

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    // Giờ rơi vào khoảng đổi giờ của Los Angeles và các mốc trước 1970
    val text = "concat(element_at(array('2021-03-14 02:30:00', '2021-11-07 01:30:00', " +
      "'1969-12-31 23:59:59', '2024-02-29 12:34:56', '1500-01-01 00:00:00'), " +
      "cast(id % 5 as int) + 1), '.', lpad(cast(id * 7919 % 1000000000 as string), 9, '0'))"
    createData("t",
      s"select cast(id as int) as id, if(id % 11 = 0, null, $text) as s, " +
        s"if(id % 6 = 0, null, cast($text as timestamp_ntz(9))) as n, " +
        s"if(id % 7 = 0, null, cast($text as timestamp_ltz(9))) as l, " +
        s"cast($text as timestamp_ntz(7)) as n7, " +
        s"if(id % 8 = 0, null, cast($text as timestamp)) as ts, " +
        s"cast($text as timestamp_ntz) as tn, " +
        s"cast($text as date) as d, " +
        "make_dt_interval(cast(id % 5 - 2 as int), 1, 2, 3.000004) as dt, " +
        "make_ym_interval(0, cast(id % 27 - 13 as int)) as ym " +
        "from range(0, 200)")
  }

  test("CAST sang chuỗi theo múi giờ phiên") {
    withZones { _ =>
      checkNative("select id, cast(n as string), cast(l as string), cast(n7 as string) from t")
      checkNative("select id, cast(cast(n as timestamp_ntz(7)) as string), " +
        "cast(cast(l as timestamp_ltz(8)) as string) from t")
    }
  }

  test("CAST từ chuỗi ở mọi precision") {
    withZones { _ =>
      withEachAnsiMode {
        Seq(7, 8, 9).foreach { p =>
          checkNative(s"select id, cast(s as timestamp_ntz($p)), " +
            s"cast(s as timestamp_ltz($p)) from t")
        }
      }
    }
  }

  test("CAST chuỗi sai: TRY và LEGACY trả null, ANSI báo lỗi") {
    createData("bad",
      "select id, case id when 17 then '2021-02-30 00:00:00.1' " +
        "else '2021-02-28 00:00:00.123456789 Asia/Ho_Chi_Minh' end as s from range(0, 50)")
    createData("mixed",
      "select * from values ('x'), ('2020'), ('12:00:00.123456789'), " +
        "(' 2020-01-02T03:04:05.1234567891Z '), ('2020-01-02 03:04:05.+07:00') as v(s)")
    Seq("timestamp_ntz(9)", "timestamp_ltz(9)").foreach { to =>
      checkNative(s"select id, try_cast(s as $to) from bad")
      checkNative(s"select id, cast(s as $to) from bad", "spark.sql.ansi.enabled" -> "false")
      checkNative(s"select s, try_cast(s as $to) from mixed")
      checkNativeFails(s"select id, cast(s as $to) from bad", "CAST_INVALID_INPUT",
        "spark.sql.ansi.enabled" -> "true")
    }
  }

  test("CAST giữa nano giây, micro giây và DATE") {
    withZones { _ =>
      withEachAnsiMode {
        checkNative("select id, cast(n as timestamp_ltz(9)), cast(l as timestamp_ntz(9)), " +
          "cast(n as timestamp_ntz(7)), cast(l as timestamp_ltz(8)) from t")
        checkNative("select id, cast(n as timestamp), cast(n as timestamp_ntz), " +
          "cast(l as timestamp), cast(l as timestamp_ntz), cast(n as date), " +
          "cast(l as date) from t")
        checkNative("select id, cast(ts as timestamp_ntz(9)), cast(ts as timestamp_ltz(9)), " +
          "cast(tn as timestamp_ntz(8)), cast(tn as timestamp_ltz(7)), " +
          "cast(d as timestamp_ntz(9)), cast(d as timestamp_ltz(9)) from t")
      }
    }
  }

  test("CAST sang TIME") {
    withZones { _ =>
      checkNative("select id, cast(n as time(6)), cast(l as time(0)) from t")
    }
  }

  test("trường giờ phút giây và số đơn vị từ epoch") {
    withZones { _ =>
      checkNative("select id, hour(l), minute(n), second(l), extract(second from l), " +
        "extract(second from n), year(l), month(n) from t")
      checkNative("select id, unix_seconds(l), unix_millis(n), unix_micros(l), " +
        "unix_nanos(n), unix_nanos(l) from t")
    }
  }

  test("timestamp_nanos từ số nguyên") {
    checkNative("select id, timestamp_nanos(cast(id as bigint) * 1234567891 - 50000000000), " +
      "timestamp_nanos(id) from t")
    checkFallback("select id, timestamp_nanos(cast(id as decimal(20, 0))) from t",
      FallbackReason.EXPRESSION)
  }

  test("date_trunc, cộng trừ khoảng và đổi múi giờ hằng") {
    withZones { _ =>
      Seq("YEAR", "MONTH", "WEEK", "DAY", "HOUR", "SECOND", "MICROSECOND", "sai").foreach { f =>
        checkNative(s"select id, date_trunc('$f', n), date_trunc('$f', l) from t")
      }
      checkNative("select id, n + dt, n - dt, l + dt, n + ym, l - ym from t")
      checkNative("select id, l + interval '1' day, n + interval '1-2' year to month from t")
      checkNative("select id, from_utc_timestamp(n, 'America/Los_Angeles'), " +
        "to_utc_timestamp(l, 'America/Los_Angeles'), to_utc_timestamp(n, '+07:30') from t")
    }
  }

  test("lọc theo kết quả CAST") {
    checkNative("select id from t where cast(n as date) > date '2000-01-01' " +
      "and cast(l as string) like '2%'")
  }
}
