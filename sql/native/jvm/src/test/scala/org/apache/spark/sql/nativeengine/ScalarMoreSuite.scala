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

/** instr theo lần khớp, trim_array và IN với danh sách không hằng. */
class ScalarMoreSuite extends NativeEngineTestBase {

  private def createArrays(): Unit = createData("arrays",
    "select * from values (0, array(1, 2, 3), 0), (1, array(1, null, 3), 2), " +
      "(2, cast(array() as array<int>), 0), (3, null, 1), (4, array(1), null), " +
      "(5, array(4, 5), 2), (6, array(1), 2), (7, array(1), -1) as t(id, a, n)")

  test("instr với vị trí bắt đầu và lần khớp") {
    createData("pairs",
      "select s, p, cast(start as int) as start, cast(n as int) as n from " +
        "values ('abcabc'), ('aaaa'), (''), ('éaéaé'), ('😀a😀'), (null) as a(s) " +
        "cross join values ('a'), ('aa'), ('é'), (''), ('😀'), ('abcabcabc'), (null) as b(p) " +
        "cross join range(-7, 8) as c(start) cross join range(1, 4) as d(n)")
    checkNative("select s, p, start, n, instr(s, p, start, n) from pairs")
    checkNative("select instr(s, p, start) from pairs")
  }

  test("instr với lần khớp không dương thì báo lỗi như Spark") {
    createData("bad", "select * from values (0, 'abc', 0), (1, 'abc', -1) as t(id, s, n)")
    withEachAnsiMode {
      // Mã lỗi đã được so với Spark trong checkNativeFails
      checkNativeFails("select instr(s, 'a', 1, n) from bad where id = 0", "")
      checkNativeFails("select instr(s, 'a', 1, n) from bad where id = 1", "")
    }
  }

  test("trim_array") {
    createArrays()
    checkNative("select id, trim_array(a, n) from arrays where id < 6")
    checkNative("select id, trim_array(array('a', 'b', 'c'), n) from arrays where id < 3")
  }

  test("trim_array bỏ quá số phần tử thì báo lỗi như Spark") {
    createArrays()
    withEachAnsiMode {
      checkNativeFails("select trim_array(a, n) from arrays where id = 6", "")
      checkNativeFails("select trim_array(a, n) from arrays where id = 7", "")
    }
  }

  test("IN với danh sách không hằng theo logic ba giá trị") {
    createData("values_in",
      "select * from values (1, 1, 2), (1, 2, 3), (1, null, 1), (1, null, 2), " +
        "(null, 1, 2), (null, null, null), (3, 4, 3) as t(x, y, z)")
    checkNative("select x, y, z, x in (y, z), x in (y, 3), x not in (y, z, null) from values_in")
    checkNative("select array(x, 1) in (array(y, 1), array(z, x)), " +
      "named_struct('a', x, 'b', y) in " +
      "(named_struct('a', z, 'b', y), named_struct('a', 1, 'b', 2)) from values_in")
    checkNative("select * from values_in where x in (y, z)")
  }

  test("IN không tính danh sách khi giá trị null và dừng ở phần tử khớp") {
    createData("lazy", "select * from values (0, null, 0), (1, 1, 0) as t(id, x, d)")
    withSQLConf("spark.sql.ansi.enabled" -> "true") {
      checkNative("select x in (1 div d, 2) from lazy where id = 0")
      checkNative("select x in (x, 1 div d) from lazy where id = 1")
      checkNativeFails("select x in (1 div d, x) from lazy where id = 1", "DIVIDE_BY_ZERO")
    }
  }
}
