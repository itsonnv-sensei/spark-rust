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

import scala.util.Random

import org.apache.spark.sql.internal.SQLConf

/** Các hàm JSON phải giống Spark, kể cả với chuỗi hỏng. */
class JsonFunctionSuite extends NativeEngineTestBase {

  // Chuỗi JSON đúng và hỏng, viết dạng hằng raw của SQL
  private val documents: Seq[String] = Seq(
    """r'{"a":1,"b":2.5,"c":true}'""",
    """r'{"a":"1","b":"NaN","c":"true"}'""",
    """r'{"a":1.0,"b":3,"c":null}'""",
    """r'{"a":2147483648,"b":-0,"c":0}'""",
    """r'{"a":{"x":[1,2]},"b":[],"c":false}'""",
    """r'{"a":1,"a":"x","b":1e400}'""",
    """r'{"a":1,"a":null}'""",
    """r'{"a":1,"b":+Infinity,"c":true}'""",
    """r'{"a":1,"b":-INF,"d":NaN}'""",
    """r'{"A":1,"B":2}'""",
    """r'{"a":1,"b":'""",
    """r'{"a":1,}'""",
    """r'{"a":01,"b":2}'""",
    """r'{"a":1} junk'""",
    """r'{"a":"\q","b":2}'""",
    """r'{"d":"\q","b":2}'""",
    """r"{'a':7,'b':'8'}" """,
    """concat('{"a":"', char(9), '","b":2}')""",
    """concat('{"a":"', char(9), ',"b":2}')""",
    """r'{"e":{"x" 1},"a":1}'""",
    """r'{}'""",
    """r'[1,2,3]'""",
    """r'[1,"a"]'""",
    """r'[1,null,255,-128]'""",
    """r'[256]'""",
    """r'[1.50,-0.0,1e5,NaN]'""",
    """r'["12.345","1,234.5"," 1",""]'""",
    "r'[\"x\",{\"b\":[1.50,-0]},true,\"\\u0041\\ud800\"]'",
    """r'[1,2'""",
    """r'[]'""",
    """r'[{"a":1},{"a":2}]'""",
    """r'{"k":1,"k":2,"m":null}'""",
    """r'null'""",
    """r'12'""",
    """r'"text"'""",
    """''""",
    """'   '""",
    """cast(X'7b2261223a22ff227d' as string)""",
    """cast(null as string)""")

  private def createDocuments(): Unit = {
    val rows = documents.zipWithIndex.map { case (json, i) => s"select $i as id, $json as j" }
    createData("docs", rows.mkString(" union all "))
  }

  private def javaShortestDigits: Boolean = Runtime.version().feature() >= 19

  test("json_array_length và json_object_keys") {
    createDocuments()
    checkNative("select id, json_array_length(j), json_object_keys(j) from docs")
  }

  test("json_tuple") {
    createDocuments()
    checkNative("select id, json_tuple(j, 'a', 'b', 'x', 'a') from docs")
    checkNative("select id, t.* from docs lateral view outer json_tuple(j, 'k', 'd', cast(null as string)) t")
    createData("names",
      "select * from values ('a'), ('b'), (cast(null as string)), ('zz') as v(name)")
    checkNative("select id, name, json_tuple(j, name, 'b') from docs, names")
  }

  test("from_json thành STRUCT") {
    createDocuments()
    val schemas = Seq("a int, b double, c boolean", "a bigint, b decimal(10, 2)",
      "a tinyint, b smallint", "A int, b double")
    schemas.foreach { schema =>
      checkNative(s"select id, from_json(j, '$schema') from docs")
    }
  }

  test("from_json thành ARRAY và MAP") {
    createDocuments()
    val schemas = Seq("array<int>", "array<tinyint>", "array<bigint>", "array<double>",
      "array<decimal(6, 1)>", "array<boolean>", "map<string, int>", "map<string, double>")
    schemas.foreach { schema =>
      checkNative(s"select id, from_json(j, '$schema') from docs")
    }
  }

  test("from_json giữ nguyên văn JSON cho phần tử STRING") {
    assume(javaShortestDigits)
    createDocuments()
    checkNative("select id, from_json(j, 'array<string>') from docs")
    checkNative("select id, from_json(j, 'map<string, string>') from docs")
  }

  test("from_json chưa hỗ trợ thì chạy bằng Spark") {
    createDocuments()
    val reason = FallbackReason.EXPRESSION
    checkFallback(
      "select from_json(j, 'a int', map('allowComments', 'true')) from docs", reason)
    checkFallback("select from_json(j, 'a binary') from docs", reason)
    checkFallback("select from_json(j, 'a int', map('locale', 'de-DE')) from docs", reason)
  }

  private def createValues(): Unit = createData("vals",
    """select * from values
      |  (1, true, 1Y, 2S, 3, 4L, 12.30BD, 'a"\\/\n\té', X'00ff10', date'2024-02-29',
      |    timestamp'2024-03-10 01:59:59.999999', timestamp_ntz'0001-01-01 00:00:00'),
      |  (2, false, -128Y, -32768S, -2147483648, -9223372036854775808L, -0.01BD, '', X'',
      |    date'0001-01-01', timestamp'1900-01-01 00:00:00.5', timestamp_ntz'9999-12-31 23:59:59'),
      |  (3, null, null, null, null, null, null, null, null, null, null, null),
      |  (4, true, 0Y, 0S, 0, 0L, 0.00BD, '😀', X'61', date'+10000-01-01',
      |    timestamp'-0001-01-01 00:00:00', timestamp_ntz'1969-12-31 23:59:59.000001')
      |  as v(id, bo, by, sh, i, l, d, s, bin, dt, ts, ntz)""".stripMargin)

  /** Một giá trị JSON đúng, lồng nhau tối đa `depth` tầng. */
  private def randomValue(random: Random, depth: Int): String = {
    val scalars = Seq("1", "-0", "0", "12", "300", "-129", "2147483648", "1.50", "-0.0", "1e5",
      "1E-3", "1e400", "123456789012345678901234567890", "true", "false", "null", "\"\"",
      "\"7\"", "\"1,234.5\"", "\"NaN\"", "\"-INF\"", "\"tệp 😀\"", "\"\\n\\u0041\\/\"",
      "\"\\ud83d\\ude00\"", "NaN", "Infinity", "-INF", "'x'")
    def pick(items: Seq[String]): String = items(random.nextInt(items.size))
    def space: String = pick(Seq("", "", "", " ", "\n"))
    def many(item: => String): String =
      Seq.fill(random.nextInt(4))(space + item + space).mkString(",")
    random.nextInt(if (depth == 0) 3 else 6) match {
      case 0 | 1 | 2 => pick(scalars)
      case 3 => s"[${many(randomValue(random, depth - 1))}]"
      case _ =>
        val names = Seq("\"a\"", "\"b\"", "\"c\"", "\"k\"", "\"A\"", "'a'", "\"\\u0061\"", "\"\"")
        s"{${many(pick(names) + space + ":" + space + randomValue(random, depth - 1))}}"
    }
  }

  /** Xoá, chèn, thay hoặc cắt cụt vài ký tự để chuỗi có thể hỏng. */
  private def damaged(random: Random, json: String): String =
    (0 until random.nextInt(3)).foldLeft(json) { (text, _) =>
      val noise = "{}[],:\"'\\ \t\n\u00010123456789.eE+-tfnulNaIbx/é"
      val at = random.nextInt(text.length + 1)
      val unit = noise(random.nextInt(noise.length)).toString
      random.nextInt(4) match {
        case 0 => text.take(at) + unit + text.drop(at)
        case 1 => text.take(at) + unit + text.drop(at + 1)
        case 2 => text.take(at) + text.drop(at + 1)
        case _ => text.take(at)
      }
    }

  test("chuỗi JSON ngẫu nhiên, đúng và hỏng") {
    assume(javaShortestDigits)
    val random = new Random(20240229)
    val rows = (0 until 5000).map(i => (i, damaged(random, randomValue(random, 3))))
    spark.createDataFrame(rows).toDF("id", "j").createOrReplaceTempView("fuzz")
    checkNative("select id, j, json_array_length(j), json_object_keys(j) from fuzz")
    checkNative("select id, j, json_tuple(j, 'a', 'b', 'k', '') from fuzz")
    Seq("$.a", "$", "$[0]", "$[*].a", "$.a[*]", "$.k.b").foreach { path =>
      checkNative(s"select id, j, get_json_object(j, '$path') from fuzz")
    }
    Seq("a int, b double, c boolean", "a decimal(10, 2), k bigint", "array<int>",
      "array<double>", "array<decimal(6, 1)>", "array<string>", "map<string, bigint>",
      "map<string, double>", "map<string, string>").foreach { schema =>
      checkNative(s"select id, j, from_json(j, '$schema') from fuzz")
    }
  }

  test("to_json của STRUCT, ARRAY và MAP") {
    createValues()
    Seq("true", "false").foreach { ignore =>
      val confs = "spark.sql.jsonGenerator.ignoreNullFields" -> ignore
      checkNative("select id, to_json(struct(bo, by, sh, i, l, d, s, bin, dt)) from vals", confs)
      checkNative("select id, to_json(array(s, null, s)) from vals", confs)
      checkNative("select id, to_json(map('k', i, s, null)) from vals where s <> 'k'", confs)
      checkNative("select id, to_json(named_struct('x\"y', array(struct(i, s)))) from vals",
        confs)
      checkNative("select id, to_json(map(dt, d)), to_json(map(bin, ts)) from vals " +
        "where dt is not null", confs)
    }
  }

  test("to_json của TIMESTAMP theo múi giờ của phiên") {
    createValues()
    Seq("UTC", "Asia/Ho_Chi_Minh", "America/St_Johns", "America/Los_Angeles").foreach { zone =>
      checkNative("select id, to_json(struct(ts, ntz)) from vals",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone)
    }
  }

  test("to_json của số thực") {
    assume(javaShortestDigits)
    createData("reals",
      """select cast(v as float) as f, cast(v as double) as d from values
        |  ('0'), ('-0.0'), ('1'), ('0.001'), ('1e-4'), ('1e7'), ('1048576.25'), ('1e-45'),
        |  ('4.9e-324'), ('3.4028235e38'), ('NaN'), ('Infinity'), ('-Infinity') as t(v)
        |""".stripMargin)
    checkNative("select to_json(struct(f, d)), to_json(array(f)), to_json(array(d)) from reals")
    checkNative("select to_json(map(f, 1)), to_json(map(d, 1)) from reals")
  }

  test("to_json có option thì chạy bằng Spark") {
    createValues()
    checkFallback("select to_json(struct(ts), map('pretty', 'true')) from vals",
      FallbackReason.EXPRESSION)
  }
}
