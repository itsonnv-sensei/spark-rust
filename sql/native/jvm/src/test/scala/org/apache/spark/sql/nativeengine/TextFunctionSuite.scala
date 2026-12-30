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

import org.apache.spark.sql.internal.SQLConf

/** JSON, URL, bảng mã, UTF-8 và các hàm chuỗi khác của TextSerde phải giống Spark. */
class TextFunctionSuite extends NativeEngineTestBase {

  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  private val legacy = SQLConf.ANSI_ENABLED.key -> "false"
  private val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "3"

  private val documents = Seq(
    """{"a":"b"}""", """{"a":[{"b":"😀"}]}""", """{"a":"😀 é ∑"}""", """[{"a":"😀"}]""",
    """{'a':1.50,'b':-0,'c':1e400}""", """{"a":1e-7,"b":123456789.0,"c":4.9e-324,"d":1e23}""",
    """{"a":[],"a":[1]}""", """{"a":null,"a":2}""", "[]", "{}", "\"x\"", "12", "12a", "true",
    "truex", "null", "", " ", """{"a":""", """{"a":1""", """{"a" 1}""", """{"a":1,}""",
    """{"a":{"b":{"c":[1,2,{"d":"e"}]}}}""", """{"a":[1,[2,[3,[4]]]]}""",
    """{"a":[{"b":1},{"b":[2,3]},{"c":4},{"b":null}]}""", """[[1,2],[3,4],5]""",
    """{"a":"x\"y\\z\/w\b\f\n\r\té😀"}""", "{\"a\":\"\\u00\"}",
    "{\"a\":\"tab\there\"}", """{"a":"\x"}""", """{"a b":1,"a.b":2,"":3}""",
    """{"a":123456789012345678901234567890,"b":1.0000000000000000000000001}""",
    """{"a":01}""", """{"a":+1}""", """{"a":.5}""", """{"a":5.}""", """{"a":-}""",
    """{"a":NaN}""", """{"a":Infinity}""", """{"a":true,"b":false}""", """{"a":1} x""",
    """{"a":1} {"a":2}""", """{a:1}""", """{"a":'single'}""", """/* c */ {"a":1}""",
    """{"a":[1.0,1.10,-0.0,1E5,1e+5,100000000000000000000.0]}""", """[1,2,3]""",
    """[{"a":1,"b":{"x":[1,2]}},{"a":[3]},{"b":7}]""")

  private val paths = Seq("$", "$.a", "$.a[*]", "$[*].a", "$[*][*]", "$.a[0]", "$.a[1]", "$[0]",
    "$[1]", "$.*", "$.a.*", "$['a']", "$['a b']", "$['a.b']", "$.a.b", "$.a.b.c", "$.a[*].b",
    "$.a[0].b", "$.a[1][1]", "$[*].b.x", "$[*].b.x[*]", "$.a[*][*]", "$.b", "$.c", "$.d", "$.",
    "a", "", "$[", "$[a]", "$[-1]", "$..a", "$[0][0]", "$[*]", "$.a[99999999999]")

  override def beforeAll(): Unit = {
    super.beforeAll()
    import testImplicits._
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      val extra = Seq(null: String, "\ufeff{\"a\":1}")
      (documents ++ extra).toDF("j").repartition(1).createOrReplaceTempView("json")
      spark.sql("select j from json union all select cast(X'7B2261223A22FF227D' as string)")
        .createOrReplaceTempView("json_bad")
      Seq("", "a b", "a+b&c=d/é?😀", "%20", "%zz", "%4", "a%2Bb+c", "%E2%82%AC", "%ff%fe", "~*-_.",
        "it's \\ quoted\n", "79927398713", "79927398714", "0", " 0", "12a", "١٢٣", "😀😀", null)
        .toDF("s").repartition(1).createOrReplaceTempView("text")
      spark.sql("select * from values (X''), (X'FF'), (X'C3A9'), (X'C3'), (X'F09F9880'), " +
        "(X'EDA080'), (X'E282AC41'), (X'F0808080'), (X'C080'), (X'41C3A942FF43'), " +
        "(X'80'), (cast(null as binary)), (X'0102030405060708') as t(b)")
        .createOrReplaceTempView("bytes")
      spark.sql("select id, cast(id - 6 as int) as i, " +
        "case id % 6 when 0 then 0L when 1 then -1L when 2 then 255L " +
        "when 3 then -9223372036854775808L when 4 then 9223372036854775807L " +
        "else id * 1000003 end as l, cast(id * 1234567.891 - 5000000 as decimal(20, 5)) as d, " +
        "concat('s', cast(id as string)) as s, " +
        "element_at(array('ff', '-10', 'zz', '', '18446744073709551616', ' 7', '1.5', '-0', " +
        "'9223372036854775808'), cast(id % 9 + 1 as int)) as n from range(0, 40, 1, 1)")
        .write.format("parquet").saveAsTable("numbers")
    }
  }

  override def afterAll(): Unit = {
    try spark.sql("drop table if exists numbers") finally super.afterAll()
  }

  test("get_json_object với mọi cặp tài liệu và đường dẫn") {
    paths.grouped(9).foreach { group =>
      val calls = group.map(p => s"get_json_object(j, \"$p\")").mkString(", ")
      checkNative(s"select j, $calls from json")
    }
  }

  test("get_json_object trên byte sai UTF-8, batch nhỏ và trong bộ lọc") {
    checkNative("select get_json_object(j, '$.a'), get_json_object(j, '$') from json_bad")
    checkNative("select j from json where get_json_object(j, '$.a') = '1'", smallBatch)
    checkPartlyNative("select get_json_object(j, concat('$.', j)) from json",
      FallbackReason.EXPRESSION)
  }

  test("mã hoá và giải mã URL") {
    Seq(ansi, legacy).foreach { mode =>
      checkNative("select url_encode(s), try_url_decode(s) from text", mode)
      checkNative("select url_decode(s) from text where s not like '%\\%%'", mode)
      checkNativeFails("select url_decode(s) from text where s = '%zz'", "CANNOT_DECODE_URL", mode)
    }
  }

  test("kiểm tra và sửa UTF-8") {
    Seq(ansi, legacy).foreach { mode =>
      checkNative("select is_valid_utf8(cast(b as string)), make_valid_utf8(cast(b as string)), " +
        "try_validate_utf8(cast(b as string)) from bytes", mode)
      checkNativeFails(
        "select validate_utf8(cast(b as string)) from bytes where b = x'f0808080'",
        "INVALID_UTF8_STRING", mode)
    }
  }

  test("quote, luhn_check, base32, bin") {
    checkNative("select quote(s), luhn_check(s) from text")
    checkNative("select to_base32(b) from bytes")
    checkNative("select bin(l), bin(i) from numbers")
  }

  test("encode và decode theo bảng mã") {
    val charsets = Seq("utf-8", "US-ASCII", "iso-8859-1")
    checkNative(s"select ${charsets.map(c => s"decode(b, '$c')").mkString(", ")} " +
      "from bytes where is_valid_utf8(cast(b as string)) or b is null", legacy)
    charsets.foreach { c =>
      Seq(ansi, legacy).foreach { mode =>
        checkNative(s"select encode(s, '$c') from text where s rlike '^[ -~]*$$'", mode)
        compare(s"select encode(s, '$c') from text", Seq(mode))
        compare(s"select decode(b, '$c') from bytes", Seq(mode))
      }
    }
  }

  test("elt, conv, format_number") {
    Seq(ansi, legacy).foreach { mode =>
      checkNative("select elt(cast(id % 2 + 1 as int), s, n) from numbers", mode)
      compare("select elt(i, s, n) from numbers", Seq(mode))
      compare("select conv(n, 16, 10), conv(n, 36, -10), conv(n, 10, 2) from numbers", Seq(mode))
      checkNative("select conv(s, 36, 16), conv(cast(l as string), 10, 16) from numbers " +
        "where l > 0 and l < 1000000", mode)
      checkNative("select format_number(l, 0), format_number(l, 3), format_number(d, 2), " +
        "format_number(d, 0), format_number(d, 7), format_number(i, 1) from numbers", mode)
    }
    // Đối số không được chọn thì không được gây lỗi
    checkNative("select elt(if(i = 0, 1, 2), s, cast(100 div i as string)) from numbers", ansi)
  }
}
