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

/** INTERVAL lịch phải giống Spark ở mọi chế độ lỗi. */
class CalendarIntervalSuite extends NativeEngineTestBase {

  private val zone = "spark.sql.session.timeZone" -> "America/Los_Angeles"
  private val ansiOn = "spark.sql.ansi.enabled" -> "true"
  private val ansiOff = "spark.sql.ansi.enabled" -> "false"
  private val legacyInterval = "spark.sql.legacy.interval.enabled" -> "true"

  // Chọn lần lượt các giá trị theo id
  private def pick(values: Seq[String], step: Int = 1): String =
    s"element_at(array(${values.mkString(", ")}), " +
      s"cast((id div $step) % ${values.size} as int) + 1)"

  private def createIntervals(): Unit = {
    val small = Seq("0", "1", "-1", "13", "-100", "cast(null as int)")
    val parts = Seq("0", "2", "-3", "25", "-40", "61", "7")
    val seconds = Seq("0", "1.000001", "-1.5", "59.999999", "-61.000001", "3600")
      .map(v => s"cast($v as decimal(18,6))")
    val safe = Seq("1.5D", "-2.5D", "3D", "0.1D", "-7D", "1D")
    val wild = Seq("0D", "-0.0D", "1.5D", "1e300D", "double('NaN')", "double('Infinity')",
      "double('-Infinity')", "1e-300D", "cast(null as double)")
    createData("parts",
      s"""select id
         |  , ${pick(small)} as y
         |  , ${pick(parts)} as mo
         |  , ${pick(parts, 2)} as w
         |  , ${pick(parts, 3)} as d
         |  , ${pick(parts, 5)} as h
         |  , ${pick(parts, 7)} as mi
         |  , ${pick(seconds)} as s
         |  , ${pick(safe)} as z
         |  , ${pick(wild)} as x
         |from range(300)""".stripMargin)
    createData("t",
      """select id, z, x
        |  , make_interval(y, mo, w, d, h, mi, s) as i
        |  , make_interval(mo, d, h, w, mi, y, s) as j
        |  , timestamp_micros(id * 7777777777 - 900000000000) as ts
        |  , cast(timestamp_micros(id * 3600000001) as timestamp_ntz) as ntz
        |  , date_from_unix_date(cast(id * 37 - 500 as int)) as dt
        |from parts""".stripMargin)
  }

  private def createExtremes(): Unit = {
    val ints = Seq("2147483647", "-2147483648", "178956970", "-178956971", "0", "1")
    createData("e",
      s"""select id
         |  , ${pick(ints)} as a
         |  , ${pick(ints, 6)} as b
         |from range(36)""".stripMargin)
  }

  test("make_interval và try_make_interval") {
    createIntervals()
    createExtremes()
    withEachAnsiMode {
      checkNative("select id, make_interval(y, mo, w, d, h, mi, s) from parts")
      checkNative("select id, try_make_interval(y, mo, w, d, h, mi, s) from parts")
      checkNative("select id, try_make_interval(a, b, 0, 0, 0, 0, 0) from e")
      checkNative("select id, try_make_interval(0, 0, a, b, a, b, 0) from e")
    }
    checkNative("select id, make_interval(a, b, a, b, a, b, 0) from e", ansiOff)
    checkNativeFails("select make_interval(if(id = 7, 2147483647, y), mo) from parts", "",
      ansiOn)
  }

  test("cộng, trừ và đổi dấu INTERVAL lịch") {
    createIntervals()
    withEachAnsiMode {
      checkNative("select id, i + j, i - j, -i from t")
      checkNative("select id, try_add(i, j), try_subtract(i, j) from t")
    }
    val big = "if(id = 5, make_interval(0, 2147483647), i)"
    checkNative(s"select id, $big + make_interval(0, 1) from t", ansiOff)
    checkNative(s"select id, try_add($big, make_interval(0, 1)) from t", ansiOn)
    checkNativeFails(s"select $big + make_interval(0, 1) from t", "", ansiOn)
    checkNativeFails(
      "select -if(id = 5, make_interval(0, -2147483647) - make_interval(0, 1), i) from t",
      "", ansiOn)
  }

  test("nhân và chia INTERVAL lịch với số thực") {
    createIntervals()
    withEachAnsiMode {
      checkNative("select id, i * z, i / z from t")
    }
    checkNative("select id, i * x, i / x from t", ansiOff)
    checkNative("select id, try_multiply(i, x), try_divide(i, x) from t", ansiOn)
    checkNativeFails("select i / if(id = 9, 0D, z) from t", "", ansiOn)
    checkNativeFails(
      "select if(id = 9, make_interval(0, 100), i) * if(id = 9, 1e300D, z) from t", "", ansiOn)
  }

  test("đổi INTERVAL lịch sang chuỗi và tách thành phần") {
    createIntervals()
    withEachAnsiMode {
      checkNative("select id, cast(i as string), cast(j as string) from t")
      checkNative(
        """select id
          |  , extract(year from i), extract(month from i), extract(day from i)
          |  , extract(hour from i), extract(minute from i), extract(second from i)
          |from t""".stripMargin)
    }
  }

  test("đổi chuỗi sang INTERVAL lịch") {
    val texts = Seq("'1 year 2 months'", "'interval 3 days'", "'-1.5 seconds'",
      "'1 day -2 hours 3 minutes'", "' 5 weeks '", "'+1 millisecond 2 microseconds'",
      "'INTERVAL 1 YEAR'", "'1 yearr'", "'abc'", "''", "'1'", "'1.5 days'", "'interval'",
      "'+ 2 mons'", "'178956971 years'", "'2147483648 days'", "'.5 second'", "'1 ngày'",
      "cast(null as string)")
    createData("s", s"select id, ${pick(texts)} as v from range(100)")
    withEachAnsiMode {
      checkNative("select id, cast(v as interval) from s")
      checkNative("select id, try_cast(v as interval) from s")
    }
  }

  test("đổi chuỗi sang INTERVAL ANSI") {
    val months = Seq("'1-2'", "'-3-11'", "'+0-0'", "' 10-1 '", "\"INTERVAL '1-2' YEAR TO MONTH\"",
      "cast(null as string)")
    val times = Seq("'1 02:03:04'", "'-2 23:59:59.999999'", "'0 00:00:00.5'",
      "\"INTERVAL '1 02:03:04' DAY TO SECOND\"", "cast(null as string)")
    createData("s", s"select id, ${pick(months)} as ym, ${pick(times)} as dt from range(60)")
    withEachAnsiMode {
      checkNative("select id, cast(ym as interval year to month) from s")
      checkNative("select id, cast(dt as interval day to second) from s")
      checkNative("select id, try_cast(concat(ym, 'x') as interval year to month) from s")
      checkNative("select id, try_cast(concat(dt, 'x') as interval day to second) from s")
    }
    checkNativeFails("select cast(if(id = 3, 'abc', ym) as interval year to month) from s",
      "INVALID_INTERVAL_FORMAT")
  }

  test("cộng TIMESTAMP, TIMESTAMP_NTZ và DATE với INTERVAL lịch dạng cột") {
    createIntervals()
    withEachAnsiMode {
      checkNative("select id, ts + i, ts - i, ntz + i, ntz - j from t", zone)
      checkNative("select id, dt + make_interval(0, month(dt), 0, day(dt)) from t", zone)
    }
    checkNative("select id, dt + i, dt - j from t", zone, ansiOff)
    checkNativeFails(
      "select dt + make_interval(0, 0, 0, 0, if(id = 4, 1, 0)) from t", "", zone, ansiOn)
  }

  test("trừ ngày giờ ra INTERVAL lịch ở chế độ cũ") {
    createIntervals()
    withEachAnsiMode {
      checkNative("select id, ts - timestamp'2001-02-03 04:05:06.000007' from t",
        zone, legacyInterval)
      checkNative("select id, ntz - timestamp_ntz'1999-12-31 23:59:59' from t",
        zone, legacyInterval)
      checkNative("select id, dt - date'2000-02-29', date'1969-03-31' - dt from t",
        zone, legacyInterval)
    }
  }

  test("băm một INTERVAL lịch") {
    createIntervals()
    checkNative("select id, hash(i), xxhash64(i) from t")
    // Nhiều đối số thì Spark tự băm
    compare("select id, hash(i, id), xxhash64(id, i) from t", Nil)
  }
}
