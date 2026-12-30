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

/** `from_csv` phải giống Spark, kể cả chuỗi rỗng và bản ghi hỏng. */
class FromCsvSuite extends NativeEngineTestBase {

  private val lines: Seq[String] = Seq(
    """r'1,a,2.5,2024-01-01'""",
    """r'2,"b,c",NaN,2024-02-29'""",
    """r'3,,,'""",
    """r'x,d,y,2024-01-01'""",
    """r'4'""",
    """r'5,e,1,2024-01-01,extra'""",
    """r'6,f,1,bad'""",
    """r' 7 , g ,  0.5 ,2024-01-01'""",
    """r'8,"unterminated,1,2024-01-01'""",
    """''""",
    """'   '""",
    """concat('9,h', char(10), ',1,2024-01-01')""",
    """cast(null as string)""")

  private val schema = "a int, b string, c double, d date"

  private def createLines(): Unit = {
    val rows = lines.zipWithIndex.map { case (line, i) => s"select $i as id, $line as s" }
    createData("lines", rows.mkString(" union all "))
  }

  test("from_csv ở chế độ PERMISSIVE") {
    createLines()
    checkNative(s"select id, from_csv(s, '$schema') from lines")
    lines.indices.foreach { id =>
      checkNative(s"select id, from_csv(s, '$schema') from lines where id = $id")
    }
  }

  test("cột bản ghi hỏng") {
    createLines()
    checkNative(s"select id, from_csv(s, '$schema, _corrupt_record string') from lines")
    checkNative(s"select id, from_csv(s, 'bad string, $schema', " +
      "map('columnNameOfCorruptRecord', 'bad')) from lines")
  }

  test("tuỳ chọn phân cách, giá trị null và định dạng ngày giờ") {
    createData("piped",
      """select * from values
        |  (1, '1|29/02/2024|2024-03-10 02:30:00|NULL'),
        |  (2, '2|31/02/2024|x|y'),
        |  (3, null)
        |  as v(id, s)""".stripMargin)
    val options = "map('sep', '|', 'nullValue', 'NULL', 'dateFormat', 'dd/MM/yyyy', " +
      "'timestampFormat', 'yyyy-MM-dd HH:mm:ss', 'timeZone', 'America/Los_Angeles')"
    val call = s"from_csv(s, 'a int, d date, t timestamp, s string', $options)"
    (1 to 3).foreach(id => checkNative(s"select id, $call from piped where id = $id"))
  }

  test("đọc file CSV với dateFormat và timestampFormat") {
    val rows = Seq(
      "29/02/2024|2024-03-10 02:30:00|2024-01-01 00:00:00",
      "01/01/1970|2024-11-03 01:30:00|")
    withTempPath { dir =>
      assert(dir.mkdirs())
      Files.write(new File(dir, "part.csv").toPath, rows.mkString("\n").getBytes(UTF_8))
      Seq("UTC", "America/Los_Angeles").foreach { zone =>
        withTempView("t") {
          spark.read.schema("d date, t timestamp, n timestamp_ntz")
            .option("sep", "|")
            .option("dateFormat", "dd/MM/yyyy")
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .option("timestampNTZFormat", "yyyy-MM-dd HH:mm:ss")
            .option("timeZone", zone)
            .csv(dir.getCanonicalPath)
            .createOrReplaceTempView("t")
          val plan = checkNative("select d, t, n, date_add(d, 1) from t")
          val scans = nativePlans(plan).collect { case e: NativeExec if e.readsParquet => e }
          assert(scans.map(_.metrics("nativeFiles").value).sum > 0)
          assert(scans.map(_.metrics("sparkFiles").value).sum == 0)
        }
      }
    }
  }

  test("FAILFAST báo lỗi ở đúng dòng") {
    createLines()
    val call = s"from_csv(s, '$schema', map('mode', 'FAILFAST'))"
    checkNative(s"select id, $call from lines where id = 0")
    Seq(3, 4).foreach { id =>
      checkNativeFails(s"select $call from lines where id = $id", "MALFORMED",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")
    }
  }

  test("tuỳ chọn chưa hỗ trợ thì chạy bằng Spark") {
    createLines()
    val reason = FallbackReason.EXPRESSION
    checkFallback("select from_csv(s, 'a int', map('locale', 'de-DE')) from lines", reason)
    checkFallback("select from_csv(s, 'a int', map('multiLine', 'true')) from lines", reason)
    checkFallback("select from_csv(s, 'a binary') from lines", reason)
  }
}
