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

/** variant_get, try_variant_get và CAST từ, sang VARIANT phải giống Spark. */
class VariantGetSuite extends NativeEngineTestBase {

  private val zone = "spark.sql.session.timeZone" -> "Asia/Ho_Chi_Minh"

  private def jsonView(name: String, rows: String*): Unit = {
    val values = rows.zipWithIndex.map { case (json, id) => s"($id, '$json')" }.mkString(", ")
    createData(name, s"select id, parse_json(s) as v from values $values as t(id, s)")
  }

  private def documents(): Unit = jsonView("documents",
    """{"a":1,"b":"x","c":1.50,"d":true,"e":[1,2,3],"f":{"g":null}}""",
    """{"a":null,"b":2.5E3,"c":100.00,"d":"false","e":[],"f":[1,"y"]}""",
    """{"a":"12","b":{"x":1},"c":"3.14","d":0,"e":[1,null,"z"],"f":"s"}""",
    """{"a":3000000000,"c":12345678901234567890.5,"e":"no"}""",
    "null",
    "[]",
    "7")

  test("variant_get ra kiểu vô hướng") {
    documents()
    withEachAnsiMode {
      checkNative("""select id, try_variant_get(v, '$.a', 'int'),
        try_variant_get(v, '$.a', 'bigint'), try_variant_get(v, '$.a', 'string'),
        try_variant_get(v, '$.b', 'string'), try_variant_get(v, '$.b', 'double'),
        try_variant_get(v, '$.c', 'decimal(10,2)'), try_variant_get(v, '$.c', 'string'),
        try_variant_get(v, '$.d', 'boolean'), try_variant_get(v, '$.e[1]', 'tinyint'),
        try_variant_get(v, '$["a"]', 'float'), variant_get(v, '$.zzz', 'int')
        from documents""", zone)
    }
  }

  test("variant_get ra VARIANT, ARRAY, STRUCT và MAP") {
    documents()
    checkNative("""select id, variant_get(v, '$'), variant_get(v, '$.f'),
      try_variant_get(v, '$.e', 'array<int>'), try_variant_get(v, '$.e', 'array<variant>'),
      try_variant_get(v, '$', 'struct<a int, b string, zzz int>'),
      try_variant_get(v, '$', 'map<string, string>'),
      try_variant_get(v, '$.f', 'struct<g variant>')
      from documents""", zone)
  }

  test("đường dẫn có ký tự đại diện") {
    jsonView("nested", """{"a":[{"b":1},{"c":2},{"b":3}]}""", """{"a":[]}""", """{"a":1}""")
    checkNative("""select id, try_variant_get(v, '$.a[*].b', 'array<int>'),
      variant_get(v, '$.a[*]') from nested""")
  }

  test("chuỗi và số giây đổi ra ngày giờ") {
    jsonView("times",
      """{"t":"2020-01-02 03:04:05.123456","d":"2020-01-02","n":1700000000}""",
      """{"t":"2020-06-30T23:59:59+02:00","d":"0001-01-01","n":-1.5}""",
      """{"t":"sai","d":"2020-13-40","n":"x"}""")
    checkNative("""select id, try_variant_get(v, '$.t', 'timestamp'),
      try_variant_get(v, '$.t', 'timestamp_ntz'), try_variant_get(v, '$.d', 'date'),
      try_variant_get(v, '$.n', 'timestamp') from times""", zone)
  }

  test("CAST từ VARIANT") {
    documents()
    withEachAnsiMode {
      checkNative("""select id, cast(v as string), try_cast(v as int),
        try_cast(v as struct<a bigint, d boolean>), try_cast(v as array<string>)
        from documents""", zone)
    }
  }

  test("CAST kiểu vô hướng sang VARIANT") {
    createData("scalars", """select id, b, cast(y as tinyint) as y, cast(h as smallint) as h, i,
      cast(l as bigint) as l, cast(f as float) as f, cast(d as double) as d,
      cast(m as decimal(10,2)) as m, cast(w as decimal(38,10)) as w, s, cast(s as binary) as x,
      cast(a as date) as a, cast(t as timestamp) as t, cast(t as timestamp_ntz) as n
      from values
      (0, true, 1, 300, 70000, 5000000000, '1.5', 'NaN', '1.50', '12345678901234567.5',
        'abc', '2020-01-02', '2020-01-02 03:04:05.5'),
      (1, false, -128, -1, -1, -1, '-0.0', '-Infinity', '-0.01', '0', '', '0001-01-01',
        '1960-01-01 00:00:00'),
      (2, null, null, null, null, null, null, null, null, null, null, null, null)
      as r(id, b, y, h, i, l, f, d, m, w, s, a, t)""")
    checkNative("""select id, cast(b as variant), cast(y as variant), cast(h as variant),
      cast(i as variant), cast(l as variant), cast(f as variant), cast(d as variant),
      cast(m as variant), cast(w as variant), cast(s as variant), cast(x as variant),
      cast(a as variant), cast(t as variant), cast(n as variant) from scalars""", zone)
  }

  test("không đổi được thì báo lỗi như Spark") {
    jsonView("bad", """{"a":1}""", """{"a":"x"}""")
    val queries = Seq(
      """select variant_get(v, '$.a', 'int') from bad where id = 1""",
      """select cast(v as struct<a int>) from bad where id = 1""")
    withEachAnsiMode {
      queries.foreach(checkNativeFails(_, "INVALID_VARIANT_CAST"))
    }
  }

  test("đường dẫn không phải hằng thì để Spark") {
    createData("keys", """select parse_json('{"a":1}') as v, 'a' as k""")
    checkFallback("""select try_variant_get(v, concat('$.', k), 'int') from keys""",
      FallbackReason.EXPRESSION)
  }

  test("CAST ARRAY sang VARIANT") {
    createData("arrays", "select array(1, 2) as a")
    checkNative("select cast(a as variant) from arrays")
  }
}
