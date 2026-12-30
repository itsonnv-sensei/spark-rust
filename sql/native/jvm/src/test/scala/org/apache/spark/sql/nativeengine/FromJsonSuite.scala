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

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import org.apache.spark.sql.internal.SQLConf

/** `from_json` với kiểu lồng nhau phải giống Spark, kể cả kết quả một phần. */
class FromJsonSuite extends NativeEngineTestBase {

  private val nested = "s string, d date, t timestamp, n timestamp_ntz, f float, " +
    "o struct<a: int, b: array<int>>, m map<string, int>, l array<struct<x: string>>"

  private val documents: Seq[String] = Seq(
    """r'{"s":"x","d":"2024-02-29","t":"2024-01-01T10:00:00Z","f":1.5,"m":{"k":1}}'""",
    """r'{"s":{"x":1.50,"y":[true,null]},"f":"NaN","o":{"a":1,"b":[1,2]}}'""",
    """r'{"s":12,"t":"2024-01-01 10:00:00","n":"2024-03-10 02:30:00","f":-0.0}'""",
    """r'{"o":{"a":"x","b":[1]},"l":[{"x":"a"},null,{"x":2}]}'""",
    """r'{"o":{"a":1,"b":["x"]},"s":"after"}'""",
    """r'{"m":{"k":"x","j":2},"s":"after"}'""",
    """r'{"d":"2024-1-1","t":"bad","f":"abc"}'""",
    """r'{"d":"","t":"","f":1e39}'""",
    """r'{"s":"a","s":"b","o":null}'""",
    """r'{"s":"a"} {"s":"b"}'""",
    """r'{"s":"a"} junk'""",
    """r'[{"s":"a"},{"s":"b"}]'""",
    """r'{"s":"a","o":{'""",
    """r'{"o":{"a":1,"b":[1,}}'""",
    // Chuỗi thường để Scala không tự đổi dấu thoát unicode
    "r'{\"s\":\"\\ud800\",\"f\":2}'",
    """r"{'s':'single'}" """,
    """r'{s:"unquoted"}'""",
    """r'{"f":01}'""",
    """r'null'""",
    """r'12'""",
    """''""",
    """'   '""",
    """'abc'""",
    """cast(null as string)""")

  private def createDocuments(): Unit = {
    val rows = documents.zipWithIndex.map { case (json, i) => s"select $i as id, $json as j" }
    createData("docs", rows.mkString(" union all "))
  }

  test("STRUCT lồng nhau với STRING, ngày giờ, số thực, ARRAY và MAP") {
    createDocuments()
    Seq("UTC", "Asia/Ho_Chi_Minh", "America/Los_Angeles").foreach { zone =>
      checkNative(s"select id, from_json(j, '$nested') from docs",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone)
    }
  }

  test("từng dòng riêng để dòng khó không che dòng thường") {
    createDocuments()
    documents.indices.foreach { id =>
      checkNative(s"select id, from_json(j, '$nested') from docs where id = $id")
    }
  }

  test("gốc là ARRAY hoặc MAP của STRUCT") {
    createDocuments()
    Seq("array<struct<s: string, f: float>>", "map<string, string>",
      "map<string, struct<a: int>>").foreach { schema =>
      checkNative(s"select id, from_json(j, '$schema') from docs")
    }
  }

  test("cột bản ghi hỏng ở chế độ PERMISSIVE") {
    createDocuments()
    val schema = "s string, _corrupt_record string, o struct<a: int, b: array<int>>"
    checkNative(s"select id, from_json(j, '$schema') from docs")
    checkNative("select id, from_json(j, 'bad string, f float', " +
      "map('columnNameOfCorruptRecord', 'bad')) from docs")
  }

  test("tắt kết quả một phần") {
    createDocuments()
    checkNative(s"select id, from_json(j, '$nested') from docs",
      SQLConf.JSON_ENABLE_PARTIAL_RESULTS.key -> "false")
  }

  test("tuỳ chọn đọc") {
    createDocuments()
    Seq("'allowSingleQuotes', 'false'", "'allowUnquotedFieldNames', 'true'",
      "'allowNumericLeadingZeros', 'true'", "'allowNonNumericNumbers', 'false'",
      "'primitivesAsString', 'true'").foreach { option =>
      checkNative(s"select id, from_json(j, 's string, f float', map($option)) from docs")
    }
  }

  test("dateFormat, timestampFormat và timeZone") {
    createData("formats",
      """select * from values
        |  (1, '{"d":"29/02/2024","t":"2024-03-10 02:30:00","n":"2024-01-01 00:00:00"}'),
        |  (2, '{"d":"31/02/2024","t":"x","n":"2024-01-01"}'),
        |  (3, '{"d":"","t":null}'),
        |  (4, '{"d":20240101,"t":1700000000}')
        |  as v(id, j)""".stripMargin)
    val options = "map('dateFormat', 'dd/MM/yyyy', 'timestampFormat', 'yyyy-MM-dd HH:mm:ss', " +
      "'timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss', 'timeZone', 'America/Los_Angeles')"
    val query = s"from_json(j, 'd date, t timestamp, n timestamp_ntz', $options)"
    checkNative(s"select id, $query from formats")
    (1 to 4).foreach(id => checkNative(s"select id, $query from formats where id = $id"))
  }

  test("đọc file JSON với dateFormat và timestampFormat") {
    val good = Seq(
      """{"d":"29/02/2024","t":"2024-03-10 02:30:00","n":"2024-01-01 00:00:00"}""",
      """{"d":"01/01/1970","t":"2024-11-03 01:30:00","n":null}""")
    val bad = """{"d":"31/02/2024","t":"x","n":"2024-01-01"}"""
    Seq((good, true), (good :+ bad, false)).foreach { case (lines, byEngine) =>
      withTempPath { dir =>
        assert(dir.mkdirs())
        Files.write(new File(dir, "part.json").toPath, lines.mkString("\n").getBytes(UTF_8))
        Seq("UTC", "America/Los_Angeles").foreach { zone =>
          withTempView("t") {
            spark.read.schema("d date, t timestamp, n timestamp_ntz")
              .option("dateFormat", "dd/MM/yyyy")
              .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
              .option("timestampNTZFormat", "yyyy-MM-dd HH:mm:ss")
              .option("timeZone", zone)
              .json(dir.getCanonicalPath)
              .createOrReplaceTempView("t")
            val plan = checkNative("select d, t, n, date_add(d, 1) from t")
            // Dòng không khớp mẫu thì engine nhờ Spark đọc phần còn lại
            val bySpark = nativePlans(plan).collect {
              case e: NativeExec if e.readsParquet => e.metrics("sparkFiles").value
            }.sum
            assert((bySpark == 0) == byEngine)
          }
        }
      }
    }
  }

  test("FAILFAST báo lỗi ở đúng dòng") {
    createData("rows",
      """select * from values (1, '{"a":1}'), (2, '{"a":"x"}'), (3, '{"a":') as v(id, j)""")
    val call = "from_json(j, 'a int, s string', map('mode', 'FAILFAST'))"
    checkNative(s"select id, $call from rows where id = 1")
    Seq(2 -> "CANNOT_PARSE_JSON_FIELD", 3 -> "MALFORMED_RECORD_IN_PARSING").foreach { case (id, error) =>
      checkNativeFails(s"select $call from rows where id = $id", error,
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")
    }
  }

  test("phần chưa hỗ trợ thì chạy bằng Spark") {
    createDocuments()
    val reason = FallbackReason.EXPRESSION
    checkFallback("select from_json(j, 'a binary, s string') from docs", reason)
    checkFallback("select from_json(j, 's string', map('allowComments', 'true')) from docs", reason)
    checkFallback("select from_json(j, 's string', map('locale', 'de-DE')) from docs", reason)
    checkFallback(
      "select from_json(j, 'd date', map('dateFormat', 'yyyy-MM-dd HH')) from docs", reason)
  }
}
