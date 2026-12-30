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

/** Đọc file JSON mỗi dòng một bản ghi phải giống Spark, ca khó thì Spark đọc. */
class JsonScanSuite extends NativeEngineTestBase {

  private val schema = "id int, s string, d decimal(10,2), x double, f boolean, " +
    "day date, at timestamp, n struct<a: bigint, b: array<string>>, " +
    "m map<string, int>, _corrupt_record string"

  private val good = Seq(
    """{"id":1,"s":"tiếng Việt","d":"1,234.5","x":"NaN","f":true}""",
    """{"id":2,"s":{"é" : 1.50},"d":-0.005,"x":-0,"day":"2024-02-29"}""",
    """{"id":3,"s":1.50,"at":"2024-01-02T03:04:05.123+07:00","x":1e400}""",
    """{"id":4,"n":{"a":9,"b":["p",null,[1, 2]],"c":0},"m":{"k":1,"k":2}}""",
    """[{"id":5},{"id":6,"s":""}]""",
    "",
    "   ",
    "[]",
    """{"ID":7,"s":null} rác phía sau""",
    """{"id":8,"id":9}""")

  private val bad = Seq(
    """{"id":"sai","s":"còn lại"}""",
    """{"id":2147483648,"s":"tràn"}""",
    """{"id":10,"day":""}""",
    """{"id":11""",
    "abc",
    "12",
    "null",
    """[1,2]""")

  private def withJson(lines: Seq[String], options: (String, String)*)(f: => Unit): Unit =
    withTempPath { dir =>
      assert(dir.mkdirs())
      Files.write(new File(dir, "part.json").toPath, lines.mkString("\n").getBytes(UTF_8))
      withTempView("t") {
        spark.read.schema(schema).options(options.toMap).json(dir.getCanonicalPath)
          .createOrReplaceTempView("t")
        f
      }
    }

  private def metric(query: String, name: String, confs: (String, String)*): Long = {
    val plan = checkNative(query, confs: _*)
    nativePlans(plan).collect {
      case e: NativeExec if e.readsParquet => e.metrics(name).value
    }.sum
  }

  private def checkRead(query: String, confs: (String, String)*): Unit =
    assert(metric(query, "nativeFiles", confs: _*) > 0, query)

  private val all = "select *, id + 1 from t"

  test("bản ghi đúng, dòng trắng và mảng gốc") {
    withJson(good) {
      checkRead(all)
      checkRead("select count(*) from t")
    }
  }

  test("bản ghi hỏng ở chế độ PERMISSIVE") {
    bad.foreach { line =>
      withClue(line) {
        withJson(good :+ line) {
          checkRead(all)
        }
      }
    }
  }

  test("DROPMALFORMED bỏ bản ghi hỏng") {
    withJson(good ++ bad, "mode" -> "DROPMALFORMED") {
      checkRead("select id, s, n, m, id + 1 from t")
    }
  }

  test("FAILFAST báo đúng lỗi của Spark") {
    withJson(good :+ "abc", "mode" -> "FAILFAST") {
      checkNativeFails(all, "MALFORMED_RECORD_IN_PARSING")
    }
  }

  test("có bộ lọc sớm thì file có bản ghi hỏng do Spark đọc") {
    withJson(good ++ bad) {
      assert(metric("select id, s, id + 1 from t where id > 1", "sparkFiles") > 0)
    }
  }

  test("ngày không theo dạng chuẩn do Spark đọc") {
    withJson(good :+ """{"id":20,"day":"2024-1-5"}""") {
      assert(metric(all, "sparkFiles") > 0)
    }
  }

  test("cắt nhỏ file không trùng và không sót dòng") {
    withJson((0 until 200).map(i => s"""{"id":$i,"s":"${"x" * (i % 70)}"}""")) {
      checkRead("select id, s, id + 1 from t",
        "spark.sql.files.maxPartitionBytes" -> "64",
        "spark.sql.files.openCostInBytes" -> "0")
    }
  }

  test("tuỳ chọn và kiểu chưa hỗ trợ đọc bằng Spark") {
    Seq("allowComments" -> "true", "locale" -> "de-DE").foreach { option =>
      withClue(option) {
        withJson(good, option) {
          checkPartlyNative("select id + 1 from t", FallbackReason.FILE_SCAN)
        }
      }
    }
    withTempPath { dir =>
      spark.range(3).selectExpr("cast(id as float) as v").write.json(dir.getCanonicalPath)
      withTempView("t") {
        spark.read.schema("v float").json(dir.getCanonicalPath).createOrReplaceTempView("t")
        checkPartlyNative("select v + 1 from t", FallbackReason.FILE_SCAN)
      }
    }
  }
}
