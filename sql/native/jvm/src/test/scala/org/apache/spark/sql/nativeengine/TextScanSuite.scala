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

/** Đọc file TEXT bằng Rust phải giống Spark, gồm cả cách cắt dòng và cắt đoạn file. */
class TextScanSuite extends NativeEngineTestBase {

  private def withText(content: Array[Byte], options: (String, String)*)(f: => Unit): Unit =
    withTempPath { dir =>
      assert(dir.mkdirs())
      Files.write(new File(dir, "part.txt").toPath, content)
      withTempView("t") {
        spark.read.options(options.toMap).text(dir.getCanonicalPath).createOrReplaceTempView("t")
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

  private val mixed = "\uFEFFa\nbb\r\nccc\r\r\ntiếng Việt\n\n cuối".getBytes(UTF_8)

  test("các kiểu xuống dòng, BOM và dòng rỗng") {
    withText(mixed) {
      checkRead("select value, length(value) from t")
      checkRead("select count(*) from t")
    }
  }

  test("byte không phải UTF-8 được giữ nguyên") {
    withText(Array[Byte](-1, -2, '\n', 'a')) {
      checkRead("select value, octet_length(value) from t")
    }
  }

  test("cắt nhỏ file không trùng và không sót dòng") {
    val content = (0 until 300).map(i => s"dòng $i" + "x" * (i % 90)).mkString("\r\n")
    withText(content.getBytes(UTF_8)) {
      val confs = Seq(
        "spark.sql.files.maxPartitionBytes" -> "64",
        "spark.sql.files.openCostInBytes" -> "0")
      checkRead("select value, length(value) from t", confs: _*)
      checkRead("select count(*), sum(length(value)) from t", confs: _*)
    }
  }

  test("dấu phân cách dòng riêng") {
    withText("a|b|\r\nc||d".getBytes(UTF_8), "lineSep" -> "|") {
      checkRead("select value, length(value) from t")
    }
  }

  test("dấu phân cách lặp ký tự đầu do Spark đọc") {
    withText("a::b::c".getBytes(UTF_8), "lineSep" -> "::") {
      val query = "select value, length(value) from t"
      assert(metric(query, "sparkFiles") > 0)
    }
  }

  test("file bzip2 bị cắt đoạn do Spark đọc") {
    withTempPath { dir =>
      spark.range(100).selectExpr("cast(id as string)")
        .write.option("compression", "bzip2").text(dir.getCanonicalPath)
      withTempView("t") {
        spark.read.text(dir.getCanonicalPath).createOrReplaceTempView("t")
        assert(metric("select value, length(value) from t", "sparkFiles",
          "spark.sql.files.maxPartitionBytes" -> "64",
          "spark.sql.files.openCostInBytes" -> "0") > 0)
      }
    }
  }

  test("wholetext đọc bằng Rust, tắt cấu hình thì Spark đọc") {
    withText(mixed, "wholetext" -> "true") {
      checkRead("select value from t where value is not null")
    }
    withText(mixed) {
      checkPartlyNative("select value from t where value is not null", FallbackReason.FILE_SCAN,
        NativeEngineConf.TEXT_ENABLED.key -> "false")
    }
  }
}
