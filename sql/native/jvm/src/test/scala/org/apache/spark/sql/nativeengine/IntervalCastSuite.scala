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

/** Đổi INTERVAL với số nguyên, DECIMAL và phép div giữa hai INTERVAL. */
class IntervalCastSuite extends NativeEngineTestBase {

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("numbers",
      """select id, int(id - 50) as i, (id - 50) * 1000000007 as l,
        |  cast((id - 50) * 1.25 as decimal(10, 2)) as m from range(100)
        |union all select 100, 2147483647, 9223372036854775807, 99999999.99""".stripMargin)
    createData("spans",
      """select id, cast(int(id - 50) as interval month) as ym,
        |  cast(int(id % 7 - 3) as interval month) as ym2,
        |  cast((id - 50) * 100003 as interval second) as dt,
        |  cast(id % 5 - 2 as interval second) as dt2 from range(100)""".stripMargin)
  }

  test("số sang INTERVAL") {
    withEachAnsiMode {
      Seq("year", "month", "day", "hour", "minute", "second").foreach { unit =>
        checkNative(s"select id, cast(i as interval $unit), cast(m as interval $unit) " +
          "from numbers where id < 100")
      }
    }
    checkNativeFails("select cast(i as interval year) from numbers where id = 100",
      "CAST_OVERFLOW")
    checkNativeFails("select cast(l as interval second) from numbers where id = 100",
      "CAST_OVERFLOW")
  }

  test("INTERVAL sang số") {
    checkNative("select id, cast(ym as int), cast(ym as bigint), cast(ym as smallint), " +
      "cast(ym as decimal(10, 2)) from spans")
    checkNative("select id, cast(dt as bigint), cast(dt as int), cast(dt as decimal(18, 3)) " +
      "from spans")
    checkNativeFails("select cast(dt as tinyint) from spans where id = 99", "CAST_OVERFLOW")
    checkNativeFails("select cast(dt as decimal(3, 1)) from spans where id = 99", "")
  }

  test("div giữa hai INTERVAL") {
    checkNative("select id, ym div ym2, dt div dt2 from spans",
      "spark.sql.ansi.enabled" -> "false")
    checkNative("select id, ym div ym2 from spans where id % 7 != 3",
      "spark.sql.ansi.enabled" -> "true")
    checkNativeFails("select dt div dt2 from spans where id = 2", "",
      "spark.sql.ansi.enabled" -> "true")
  }
}
