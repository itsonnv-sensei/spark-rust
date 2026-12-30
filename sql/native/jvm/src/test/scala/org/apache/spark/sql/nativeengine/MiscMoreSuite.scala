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

/** Các hàm lẻ phải cho đúng kết quả và lỗi của Spark. */
class MiscMoreSuite extends NativeEngineTestBase {

  private def createUrls(): Unit = createData("urls",
    """select * from values
      |  (1, 'http://spark.apache.org/path?query=1', 'query')
      |  , (2, 'https://user@spark.apache.org:8080/a/b;c?k=1&k=2&x_y=%20#frag', 'k')
      |  , (3, 'http://10.0.0.1', 'none')
      |  , (4, 'ftp://host.example.com./f?=&a', 'a')
      |  , (5, 'http://a_b.com/?q=1', 'q')
      |  , (6, 'http://[::1]:80/x', 'x')
      |  , (7, 'mailto:someone', 'x')
      |  , (8, '/relative?x=1', 'x')
      |  , (9, 'http://a.com/?a.b=1&axb=2', 'a.b')
      |  , (10, null, 'k')
      |as t(id, url, k)""".stripMargin)

  test("parse_url và try_parse_url") {
    createUrls()
    val parts = Seq("HOST", "PATH", "QUERY", "REF", "PROTOCOL", "FILE", "AUTHORITY",
      "USERINFO", "host")
    val columns = parts.map(p => s"parse_url(url, '$p')").mkString(", ")
    withEachAnsiMode {
      checkNative(s"select id, $columns from urls")
      checkNative("select id, parse_url(url, 'QUERY', k), parse_url(url, 'HOST', k) from urls")
    }
    createData("broken",
      "select * from values (1, 'inva lid://a.com'), (2, 'http://a.com/') as t(id, url)")
    checkNative("select id, try_parse_url(url, 'HOST') from broken")
    checkNativeFails("select parse_url(url, 'HOST') from broken where id = 1",
      "INVALID_URL", "spark.sql.ansi.enabled" -> "true")
  }

  test("time_bucket trên TIMESTAMP và TIMESTAMP_NTZ") {
    // Các mốc nằm quanh lần đổi giờ của Los Angeles và ngày bị bỏ của Apia
    createData("times",
      """select id, ts, cast(ts as timestamp_ntz) as ntz from (
        |  select id, timestamp_seconds(base + id * 1799) as ts
        |  from (select explode(sequence(0, 199)) as id)
        |  cross join (select explode(array(1710050000, 1730600000, 1325200000, -3000000000))
        |    as base)
        |)""".stripMargin)
    val buckets = Seq("interval '15' minute", "interval '7' hour", "interval '1' day",
      "interval '2 3' day to hour", "interval '1' month", "interval '1-1' year to month")
    Seq("UTC", "America/Los_Angeles", "Pacific/Apia").foreach { zone =>
      val conf = "spark.sql.session.timeZone" -> zone
      buckets.foreach { bucket =>
        checkNative(s"select time_bucket($bucket, ts), time_bucket($bucket, ntz) from times",
          conf)
      }
      checkNative(
        "select time_bucket(interval '1' day, ts, timestamp '2024-03-09 02:30:00') from times",
        conf)
    }
  }

  test("from_base32 và farm_fingerprint") {
    // Độ dài từ 0 tới 300 đi qua mọi nhánh của FarmHash
    createData("texts",
      """select id, substring(repeat('Spark SQL 0123456789 ', 20), 1 + id % 7, id) as s
        |from (select explode(sequence(0, 300)) as id)""".stripMargin)
    checkNative("select id, farm_fingerprint(cast(s as binary)) from texts")
    checkNative("select id, from_base32(to_base32(cast(s as binary))) from texts")
  }

  test("hmac") {
    createData("messages",
      """select id, cast(repeat('k', 1 + id) as binary) as k
        |  , cast(repeat('message', id % 30) as binary) as m
        |from (select explode(sequence(0, 150)) as id)""".stripMargin)
    Seq("SHA-1", "SHA-224", "sha256", "SHA-384", "SHA512", "MD5").foreach { algorithm =>
      checkNative(s"select id, hmac(k, m, '$algorithm') from messages")
    }
  }

  test("aes mã hoá và giải mã") {
    createData("plain",
      """select id, cast(repeat('a', id) as binary) as data
        |  , cast(substring(repeat('0123456789abcdef', 2), 1, 16 + 8 * (id % 3)) as binary) as k
        |from (select explode(sequence(0, 70)) as id)""".stripMargin)
    val modes = Seq(
      ("'ECB', 'PKCS'", "''", "''"),
      ("'CBC', 'DEFAULT'", "unhex('000102030405060708090a0b0c0d0e0f')", "''"),
      ("'GCM', 'NONE'", "unhex('000102030405060708090a0b')", "'aad'"))
    modes.foreach { case (mode, iv, aad) =>
      val encrypted = s"aes_encrypt(data, k, $mode, $iv, $aad)"
      checkNative(s"select id, $encrypted from plain")
      createData("secret", s"select id, $encrypted as data, k from plain")
      checkNative(s"select id, aes_decrypt(data, k, $mode, $aad) from secret")
      checkNative(s"select id, try_aes_decrypt(data, k, $mode, $aad) from secret")
    }
    createData("broken",
      """select * from values
        |  (1, cast(repeat('x', 40) as binary), cast('0123456789abcdef' as binary))
        |  , (2, cast('short' as binary), cast('0123456789abcdef' as binary))
        |  , (3, cast(repeat('x', 40) as binary), cast('bad key' as binary))
        |as t(id, data, k)""".stripMargin)
    checkNative("select id, try_aes_decrypt(data, k) from broken")
    checkNativeFails("select aes_decrypt(data, k) from broken where id = 2",
      "INVALID_PARAMETER_VALUE")
  }

  test("format_number theo mẫu") {
    createData("numbers",
      """select n, cast(n / 1000 as decimal(20, 4)) as d from values
        |  (0L), (1L), (5L), (125L), (135L), (-1L), (-1500L), (999999L), (1234567891L)
        |  , (9223372036854775807L), (-9223372036854775808L)
        |as t(n)""".stripMargin)
    Seq("#,###.##", "0.00", "###", "#.##", ".00", "#,##,####.0#", "000000", "#,##0").foreach { p =>
      checkNative(s"select format_number(n, '$p'), format_number(d, '$p') from numbers")
    }
    checkFallback("select format_number(cast(n as double), '0.00') from numbers",
      FallbackReason.EXPRESSION)
  }

  test("make_timestamp từ DATE và TIME ở múi giờ khác phiên") {
    createData("clocks",
      """select id, date_add(date '2024-03-08', id) as d
        |  , make_time(id % 24, 30, 1.5) as t
        |from (select explode(sequence(0, 300)) as id)""".stripMargin)
    Seq("CET", "America/Los_Angeles", "+05:45").foreach { zone =>
      checkNative(s"select id, make_timestamp(d, t, '$zone') from clocks",
        "spark.sql.session.timeZone" -> "UTC")
    }
  }
}
