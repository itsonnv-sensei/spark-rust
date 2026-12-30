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

import java.io.{File, FileOutputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.zip.GZIPOutputStream

/** Dòng khó giữa file thì Spark đọc tiếp đúng chỗ, kể cả khi bộ lọc đã được đẩy xuống. */
class TextResumeSuite extends NativeEngineTestBase {

  // Batch nhỏ để engine đã trả nhiều batch trước khi gặp dòng khó
  private val SmallBatch = "spark.sql.execution.arrow.maxRecordsPerBatch" -> "10"
  private val SmallSplits = Seq(
    "spark.sql.files.maxPartitionBytes" -> "400", "spark.sql.files.openCostInBytes" -> "0")

  private val json = (0 until 100).map {
    case 55 => """{"id":55,"k":"x","s":"d55"}"""
    case i => s"""{"id":$i,"k":${i % 3},"s":"d$i"}"""
  }

  private val csv = "id,k,s" +: (0 until 100).map {
    case 55 => "55,1,a\"b"
    case i => s"$i,${i % 3},d$i"
  }

  private val queries = Seq(
    "select id, k, s from t where k > 0",
    "select id, s from t where id >= 20 and k <> 1",
    "select s, id + 1 from t where k is null or id > 50",
    "select id, k, s from t")

  private def withTable(format: String, name: String, text: String, options: (String, String)*)(
      f: => Unit): Unit = withTempPath { dir =>
    assert(dir.mkdirs())
    val file = new FileOutputStream(new File(dir, name))
    val output = if (name.endsWith(".gz")) new GZIPOutputStream(file) else file
    try output.write(text.getBytes(UTF_8)) finally output.close()
    withTempView("t") {
      spark.read.schema("id int, k int, s string").options(options.toMap).format(format)
        .load(dir.getCanonicalPath).createOrReplaceTempView("t")
      f
    }
  }

  private def checkAll(): Unit = queries.foreach { query =>
    withClue(query) {
      checkNative(query, SmallBatch)
      checkNative(query, SmallBatch +: SmallSplits: _*)
    }
  }

  test("JSON có WHERE, mọi kiểu xuống dòng") {
    Seq("\n", "\r\n", "\r").foreach { end =>
      withTable("json", "a.json", json.mkString("", end, end))(checkAll())
    }
    withTable("json", "a.json", json.mkString("^"), "lineSep" -> "^")(checkAll())
  }

  test("CSV có WHERE và dòng tiêu đề") {
    Seq("\n", "\r\n", "\r").foreach { end =>
      withTable("csv", "a.csv", csv.mkString("", end, end), "header" -> "true")(checkAll())
    }
  }

  test("file nén có WHERE") {
    withTable("json", "a.json.gz", json.mkString("\n"))(checkAll())
    withTable("csv", "a.csv.gz", csv.mkString("\n"), "header" -> "true")(checkAll())
  }

  test("FAILFAST không báo lỗi cho bản ghi đã bị bộ lọc bỏ") {
    withTable("json", "a.json", json.mkString("\n"), "mode" -> "FAILFAST") {
      checkNative("select id, k, s from t where id > 60", SmallBatch)
      checkNativeFails(
        "select id, k, s from t where id > 50", "CANNOT_PARSE_JSON_FIELD", SmallBatch)
    }
  }
}
