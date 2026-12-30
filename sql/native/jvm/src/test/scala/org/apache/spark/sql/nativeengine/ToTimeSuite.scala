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

/** to_time, try_to_time, CAST chuỗi sang TIME và TIME sang số. */
class ToTimeSuite extends NativeEngineTestBase {

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("words",
      """select * from values (0, '00:12:00'), (1, ' 1:2:3.5 '), (2, '12:30 am'),
        |  (3, '1:00:00PM'), (4, 'T12'), (5, '23:59:59.123456789'), (6, '24:00'), (7, '12'),
        |  (8, ' T12'), (9, '13:00 PM'), (10, '12:30:45Z'), (11, ''), (12, '12.10.05'),
        |  (13, '12:30:45.'), (14, null), (15, '2020-01-01 10:00:00') as t(id, s)""".stripMargin)
  }

  test("to_time không có định dạng") {
    checkNative("select id, try_to_time(s) from words")
    checkNative("select id, to_time(s) from words where id < 6")
    checkNativeFails("select to_time(s) from words where id = 6", "")
  }

  test("to_time với định dạng hằng") {
    checkNative("select id, try_to_time(s, 'HH.mm.ss') from words")
    checkNative("select id, try_to_time(s, 'HH:mm:ss.SSSSSSSSS') from words")
    checkNative("select to_time(s, 'HH.mm.ss') from words where id = 12")
    checkNativeFails("select to_time(s, 'HH.mm.ss') from words where id = 0", "")
  }

  test("CAST chuỗi sang TIME") {
    Seq(0, 3, 6, 9).foreach { precision =>
      checkNative(s"select id, try_cast(s as time($precision)) from words")
      checkNative(s"select id, cast(s as time($precision)) from words",
        "spark.sql.ansi.enabled" -> "false")
    }
    checkNativeFails("select cast(s as time) from words where id = 11", "CAST_INVALID_INPUT",
      "spark.sql.ansi.enabled" -> "true")
  }

  test("TIME sang số") {
    createData("clocks", "select id, make_time(int(id % 24), int(id % 60), id % 60 + 0.5) " +
      "as t from range(100)")
    withEachAnsiMode {
      checkNative("select id, cast(t as int), cast(t as bigint) from clocks")
      checkNative("select id, cast(t as decimal(14, 9)), cast(t as decimal(8, 2)) from clocks")
    }
    checkNative("select cast(t as smallint), cast(t as tinyint) from clocks",
      "spark.sql.ansi.enabled" -> "false")
    checkNativeFails("select cast(t as tinyint) from clocks where id = 1", "CAST_OVERFLOW",
      "spark.sql.ansi.enabled" -> "true")
  }
}
