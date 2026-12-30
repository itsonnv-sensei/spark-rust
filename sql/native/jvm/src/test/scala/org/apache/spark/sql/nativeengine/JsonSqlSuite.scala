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

/** json_typeof và json_array. */
class JsonSqlSuite extends NativeEngineTestBase {

  private val documents = Seq("{}", "{\"a\":[1,2]}", "[1,[2]]", " [] ", "\"a\"", "'a'", "1",
    "-0", "1.5e3", "01", "1x", "1 ", "true", "truex", "true,", "false", "null", "nul", "",
    "   ", "123 true", "{} x", "[1,", "{\"a\"}", "NaN", "\"a\"b", "[1] ]", "{\"a\":1}{",
    "\"\\u0041\"", "\"ab")

  test("json_typeof") {
    val values = documents
      .map(d => s"('${d.replace("\\", "\\\\").replace("'", "\\'")}')")
      .mkString(", ")
    createData("docs",
      s"select * from values $values, (cast(null as string)), " +
        "(cast(X'22ff22' as string)), (concat('[', repeat('[', 1100))) as t(j)")
    checkNative("select j, json_typeof(j) from docs")
  }

  test("json_array với giá trị vô hướng và null") {
    createData("items",
      "select * from values " +
        "(1Y, 2S, 3, 4L, true, 'x\"\\\\\\n\\t\u0001é😀'), " +
        "(null, -2S, null, -9223372036854775808L, false, null), " +
        "(null, null, null, null, null, null), " +
        "(3Y, 4S, 5, 6L, true, cast(X'ff61' as string)) " +
        "as t(a, b, c, d, e, s)")
    checkNative("select json_array(a, b, c, d, e, s), json_array(s), " +
      "json_array(a, b, c, d, e, s null on null) from items")
    checkNative("select json_array(c, null, s), json_array(c, null null on null) from items")
  }

  test("json_array kiểu chưa hỗ trợ thì để Spark chạy") {
    createData("reals", "select * from values (1.5D), (null) as t(x)")
    checkFallback("select json_array(x) from reals", FallbackReason.EXPRESSION)
  }
}
