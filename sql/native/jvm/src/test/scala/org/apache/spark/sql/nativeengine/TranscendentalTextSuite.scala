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

class TranscendentalTextSuite extends NativeEngineTestBase {

  // Giá trị đặc biệt và giá trị trải trên nhiều khoảng rút gọn đối số
  private val Specials = Seq("0.0", "-0.0", "1.0", "-1.0", "0.5", "-0.5", "2.0", "-2.0",
    "0.975", "-0.2929", "0.41422", "22.0", "-22.0", "709.782712893384", "710.475860073943",
    "-745.2", "1e-300", "4.9e-324", "1e300", "-1e300", "1.7976931348623157e308",
    "268435456.0", "'NaN'", "'Infinity'", "'-Infinity'", "null")

  override def beforeAll(): Unit = {
    super.beforeAll()
    val values = Specials.map(v => s"(cast($v as double))").mkString(", ")
    createData("doubles",
      s"""select col1 as x from values $values
         |union all
         |select (rand(1) - 0.5) * 4 from range(2000)
         |union all
         |select (rand(2) - 0.5) * 1500 from range(2000)
         |union all
         |select pow(2.0, cast(rand(3) * 2000 - 1000 as int)) * (rand(4) - 0.5) from range(2000)
         |""".stripMargin)
    createData("pairs",
      s"""select a.col1 as x, b.col1 as y
         |from values $values as a, values $values as b
         |union all
         |select (rand(5) - 0.5) * 100, (rand(6) - 0.5) * 100 from range(2000)
         |""".stripMargin)
    createData("texts",
      """select * from values
        |  ('a1b22c333', 7, 1234567L, true), ('', -7, -1L, false), ('không có số', 0, 0L, null),
        |  ('😀9😀', -2147483648, -9223372036854775808L, true), (null, null, null, null)
        |  as t(s, i, l, b)""".stripMargin)
  }

  test("hàm toán một đối số giống Spark từng bit") {
    // asin, acos, atan, sinh, cosh chỉ chạy bằng Rust khi JVM không có intrinsic
    checkNative(
      """select x, exp(x), expm1(x), log1p(x), asinh(x), acosh(x), atanh(x)
        |from doubles""".stripMargin)
    checkNative("select x, asin(x), acos(x), atan(x), sinh(x), cosh(x) from doubles")
  }

  test("hàm toán hai đối số giống Spark từng bit") {
    checkNative("select x, y, pow(x, y), atan2(x, y), hypot(x, y), log(x, y) from pairs")
    checkNative("select x, log(x), pow(x, 2.0), pow(x, 0.5), pow(2.0, x) from doubles")
  }

  test("sin, cos, tan, cbrt vẫn do Spark chạy") {
    Seq("sin", "cos", "tan", "cbrt").foreach { name =>
      checkFallback(s"select $name(x) from doubles", FallbackReason.EXPRESSION)
    }
  }

  test("regexp_instr và regexp_extract_all") {
    checkNative(
      """select regexp_instr(s, '[0-9]+'), regexp_instr(s, 'x*'), regexp_instr(s, '$'),
        |  regexp_extract_all(s, '[0-9]+', 0), regexp_extract_all(s, '([a-z])([0-9]+)', 2),
        |  regexp_extract_all(s, '([0-9])(x)?', 2)
        |from texts""".stripMargin)
    // Số thứ tự nhóm sai thì Spark báo lỗi khi có lần khớp
    checkFallback("select regexp_extract_all(s, '[0-9]', 3) from texts", FallbackReason.EXPRESSION)
  }

  test("format_string với các chỉ định được nhận") {
    checkNative(
      """select format_string('[%s|%10s|%-10s]', s, s, s),
        |  format_string('%d %,d %+d %012d %,012d', i, l, i, l, l),
        |  format_string('%x %X %o %08x %-6o|', i, l, i, i, i),
        |  format_string('%b %b %b %s 100%%', b, i, s, b),
        |  printf('%s-%d', s, i)
        |from texts""".stripMargin)
    checkNative(
      """select format_string('%x %o %,d', cast(i as tinyint), cast(i as smallint),
        |  cast(l as int))
        |from texts""".stripMargin, "spark.sql.ansi.enabled" -> "false")
  }

  test("format_string ngoài danh sách vẫn do Spark chạy") {
    // %c dùng số hợp lệ vì Java ném lỗi ngoài hệ thống lỗi của Spark khi mã sai
    Seq("'%.2f', cast(i as double)", "'%c', 65 + length(s)", "'%5.1s', s", "'%1$s', s",
      "'%s', cast(i as double)").foreach { args =>
      checkFallback(s"select format_string($args) from texts", FallbackReason.EXPRESSION)
    }
  }
}
