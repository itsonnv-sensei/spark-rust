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

import org.apache.spark.util.Utils

/** Định dạng và đọc thời gian theo mẫu hằng, timestamp_seconds và make_timestamp có múi giờ. */
class DatePatternSuite extends NativeEngineTestBase {

  private val zones = Seq("UTC", "America/New_York", "Asia/Ho_Chi_Minh")

  private def zoneConf(zone: String) = "spark.sql.session.timeZone" -> zone

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("times",
      """select id, ts, s, cast(ts as time) as t from (select id,
        |  timestamp_micros(v) as ts, cast(timestamp_micros(v) as string) as s from (
        |  select id, case id % 5 when 0 then id * 86461000123 when 1 then -id * 9999999999999
        |    when 2 then -2500000000000000 - id when 3 then 253402300800000000 + id
        |    else null end as v from range(200)))""".stripMargin)
  }

  /** Lỗi của Java không có mã lỗi của Spark nên chỉ so thông điệp ở hai chế độ. */
  private def checkJavaError(query: String, message: String): Unit =
    Seq("true", "false").foreach { engine =>
      withSQLConf(NativeEngineConf.ENABLED.key -> engine) {
        val error = intercept[Exception](sql(query).collect())
        assert(Utils.exceptionString(error).contains(message))
      }
    }

  test("date_format với các trường chữ và số") {
    val patterns = Seq("y-M-d H:m:s", "yy MM dd", "yyyy|yyyyy", "MMM MMMM E EEEE",
      "a h hh K KK k kk", "D DDD", "S SSS SSSSSSSSS", "yyyy''''MM 'ngày' dd")
    zones.foreach { zone =>
      patterns.foreach { pattern =>
        val quoted = pattern.replace("'", "\\'")
        checkNative(s"select id, date_format(ts, '$quoted') from times", zoneConf(zone))
      }
    }
  }

  test("date_format và to_char trên TIME") {
    checkNative("select id, date_format(t, 'HH:mm:ss.SSSSSSSSS a') from times")
    checkNative("select id, to_char(t, 'h.m.s') from times")
  }

  test("mẫu ngoài phạm vi để Spark") {
    Seq("yyyy G", "HH:mm z").foreach { pattern =>
      checkFallback(s"select date_format(ts, '$pattern') from times", FallbackReason.EXPRESSION)
    }
  }

  test("đọc theo mẫu có phần lẻ giây và chữ trong nháy") {
    val cases = "select id, concat('2020-03-08T02:30:', lpad(id % 61, 2, '0'), '.', id) as s " +
      "from range(100)"
    createData("texts", cases)
    zones.foreach { zone =>
      checkNative("select s, try_to_timestamp(s, \"yyyy-MM-dd'T'HH:mm:ss.SSS\") from texts",
        zoneConf(zone))
    }
    checkNativeFails(
      "select to_timestamp(s, \"yyyy-MM-dd'T'HH:mm:ss.S\") from texts where id = 60",
      "CANNOT_PARSE_TIMESTAMP", "spark.sql.ansi.enabled" -> "true")
  }

  test("timestamp_seconds trên số lẻ") {
    createData("secs",
      """select id, cast(id - 50 as double) * 1234.5678901 as d,
        |  cast(id - 50 as float) / 7 as f, cast((id - 50) * 1.25 as decimal(20, 6)) as m,
        |  cast(id * 0.0000001 as decimal(20, 7)) as fine from range(100)
        |union all select 100, double('NaN'), float('Infinity'), null, null
        |union all select 101, 1e300, float('-Infinity'), 99999999999999, null""".stripMargin)
    checkNative("select id, timestamp_seconds(d), timestamp_seconds(f), " +
      "timestamp_seconds(cast(m as decimal(10, 3))) from secs where id < 101")
    checkNative("select timestamp_seconds(d), timestamp_seconds(f) from secs where id = 101")
    checkNativeFails("select timestamp_seconds(m) from secs where id = 101", "")
    checkJavaError("select timestamp_seconds(fine) from secs where id = 1", "Rounding necessary")
  }

  test("cộng khoảng lịch hằng, qua giờ mùa hè và tràn số") {
    createData("moments",
      """select id, timestamp_micros(1700000000000000 + id * 86399999999) as ts,
        |  cast(timestamp_micros(1700000000000000 + id * 86399999999) as timestamp_ntz) as n
        |from range(400) union all select 1000, null, null
        |union all select 1001, timestamp_micros(9223372036854775807), null""".stripMargin)
    Seq("make_interval(0, 1, 0, 2, 3, 4, 5.5)", "make_interval(-1, 0, 0, -30)",
        "make_interval(0, 0, 0, 1)").foreach { step =>
      Seq("UTC", "America/New_York").foreach { zone =>
        checkNative(s"select id, ts + $step, n - $step, try_add(ts, $step) from moments " +
          "where id < 1001", "spark.sql.session.timeZone" -> zone)
      }
    }
    checkNative("select try_add(ts, make_interval(0, 1)) from moments")
    checkJavaError("select ts + make_interval(0, 1) from moments", "long overflow")
  }

  test("make_timestamp với múi giờ hằng") {
    createData("parts",
      """select id, int(2014 + id % 3) as y, int(1 + id % 12) as mo, int(1 + id % 28) as d,
        |  int(id % 24) as h, int(id % 60) as mi,
        |  cast(id % 60 + 0.887 as decimal(16, 6)) as s from range(200)""".stripMargin)
    Seq("CET", "America/New_York", "+07:00").foreach { zone =>
      checkNative(s"select id, make_timestamp(y, mo, d, h, mi, s, '$zone') from parts")
    }
    Seq("true", "false").foreach { ansi =>
      checkNative("select try_make_timestamp(y, mo + 1, d, h, mi, s, 'CET') from parts",
        "spark.sql.ansi.enabled" -> ansi)
    }
    checkNativeFails("select make_timestamp(y, 13, d, h, mi, s, 'CET') from parts where id = 1",
      "DATETIME_FIELD_OUT_OF_BOUNDS", "spark.sql.ansi.enabled" -> "true")
  }
}
