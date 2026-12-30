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

import java.io.{ByteArrayOutputStream, File}
import java.nio.charset.StandardCharsets.{ISO_8859_1, US_ASCII, UTF_16, UTF_8}
import java.nio.file.Files
import java.util.zip.GZIPOutputStream

import org.apache.spark.sql.DataFrame

/** CSV, JSON nhiều dòng, TEXT nguyên file và bảng mã phải giống Spark. */
class MultiLineTextSuite extends NativeEngineTestBase {

  private val NoAqe = "spark.sql.adaptive.enabled" -> "false"

  private def withFiles(inputs: Seq[(String, Array[Byte])], read: String => DataFrame)(
      f: => Unit): Unit =
    withTempPath { dir =>
      assert(dir.mkdirs())
      inputs.foreach { case (name, content) =>
        Files.write(new File(dir, name).toPath, content)
      }
      withTempView("t") {
        read(dir.getCanonicalPath).createOrReplaceTempView("t")
        f
      }
    }

  private def parts(contents: Seq[Array[Byte]]): Seq[(String, Array[Byte])] =
    contents.zipWithIndex.map { case (content, i) => s"part-$i" -> content }

  private def utf8(contents: String*): Seq[(String, Array[Byte])] =
    parts(contents.map(_.getBytes(UTF_8)))

  private def csv(schema: String, options: (String, String)*): String => DataFrame =
    (path: String) => spark.read.schema(schema).options(options.toMap).csv(path)

  private def json(schema: String, options: (String, String)*): String => DataFrame =
    (path: String) => spark.read.schema(schema).options(options.toMap).json(path)

  private def wholeText: String => DataFrame =
    (path: String) => spark.read.option("wholetext", "true").text(path)

  /** Số file engine tự đọc và số file Spark đọc. */
  private def files(query: String, confs: (String, String)*): (Long, Long) = {
    val plan = checkNative(query, confs: _*)
    val scans = nativePlans(plan).collect { case e: NativeExec if e.readsParquet => e }
    (scans.map(_.metrics("nativeFiles").value).sum, scans.map(_.metrics("sparkFiles").value).sum)
  }

  private def checkRead(query: String, confs: (String, String)*): Unit = {
    val (native, fallback) = files(query, confs: _*)
    assert(native > 0 && fallback == 0, query)
  }

  private def checkBySpark(query: String, confs: (String, String)*): Unit =
    assert(files(query, confs: _*)._2 > 0, query)

  private def gzip(content: String): Array[Byte] = {
    val bytes = new ByteArrayOutputStream()
    val output = new GZIPOutputStream(bytes)
    output.write(content.getBytes(UTF_8))
    output.close()
    bytes.toByteArray
  }

  test("CSV multiLine do Spark ghi, không nén và nén") {
    Seq("none", "gzip").foreach { codec =>
      withTempPath { dir =>
        spark.range(300).selectExpr(
          "id",
          "case when id % 3 = 0 then concat('dòng\nmới, \"', id, '\"') " +
            "when id % 3 = 1 then '' end as s",
          "cast(id as decimal(10,2)) as m")
          .repartition(2)
          .write.option("header", "true").option("compression", codec)
          .csv(dir.getCanonicalPath)
        withTempView("t") {
          val read = csv("id long, s string, m decimal(10,2)",
            "header" -> "true", "multiLine" -> "true")
          read(dir.getCanonicalPath).createOrReplaceTempView("t")
          checkRead("select * from t")
          checkRead("select count(*) from t")
          checkRead("select s, id + 1 from t")
        }
      }
    }
  }

  test("CSV multiLine viết tay: CRLF, ô nhiều dòng, dòng rỗng, dòng cuối không xuống dòng") {
    val lf = "a,b,c\n1,\"x\ny\",p\"q\n\n2,\"\",\n3,\"r\rs\",\"t,u\"\n4,v"
    val crlf = "a,b,c\r\n1,\"x\r\ny\nz\",w\r\n\r\n2,\"\\\"q\\\"\",s\r\n3,,\r\n"
    for (header <- Seq("true", "false"); mode <- Seq("PERMISSIVE", "DROPMALFORMED")) {
      withClue(s"header=$header mode=$mode: ") {
        withFiles(utf8(lf, crlf), csv("a string, b string, c string",
            "header" -> header, "mode" -> mode, "multiLine" -> "true")) {
          checkRead("select * from t")
          checkRead("select count(*) from t")
        }
      }
    }
  }

  test("CSV multiLine có chú thích và ký tự thoát trùng dấu nháy") {
    val content = "# \"bỏ\n1,\"a\"\"\n#b\"\n#\n2,\"\"\"\""
    withFiles(utf8(content), csv("i int, s string",
        "comment" -> "#", "escape" -> "\"", "multiLine" -> "true")) {
      checkRead("select *, i + 1 from t")
    }
  }

  test("CSV multiLine: FAILFAST và cột bản ghi hỏng do Spark đọc") {
    val content = "1,\"a\nb\"\nx,c\n3,d"
    withFiles(utf8(content), csv("a int, b string",
        "mode" -> "FAILFAST", "multiLine" -> "true")) {
      checkNativeFails("select *, a + 1 from t", "MALFORMED_RECORD_IN_PARSING", NoAqe)
    }
    withFiles(utf8(content), csv("a int, b string, _corrupt_record string",
        "multiLine" -> "true")) {
      checkBySpark("select *, a + 1 from t")
    }
  }

  test("CSV multiLine có BOM") {
    val content = "\uFEFFa,b\n1,\"x\ny\"\n2,z"
    withFiles(utf8(content), csv("a int, b string", "header" -> "true", "multiLine" -> "true")) {
      checkRead("select *, a + 1 from t")
    }
    withFiles(utf8(content), csv("a string, b string", "multiLine" -> "true")) {
      checkBySpark("select * from t")
    }
  }

  test("CSV multiLine gặp dòng khó ở cuối, có và không có bộ lọc đẩy xuống") {
    val rows = (0 until 30000).map(i => s"$i,\"a\nb\"").mkString("", "\n", "\n")
    val hard = utf8(rows + "30000,\"x\"y\n30001,z")
    withFiles(hard, csv("a int, b string", "multiLine" -> "true")) {
      checkBySpark("select *, a + 1 from t")
      checkBySpark("select a, b, a + 1 from t where a > 100")
      checkBySpark("select count(*) from t where a % 2 = 0")
    }
    withFiles(utf8(rows), csv("a int, b string", "multiLine" -> "true")) {
      checkRead("select a, b, a + 1 from t where a > 100")
    }
  }

  test("CSV ngoặc kép giữa ô không nằm trong ngoặc") {
    val content = "1,cc\"c,ddd\"\n2,a\\\"b,c\"\"d"
    Seq("true", "false").foreach { multiLine =>
      withFiles(utf8(content), csv("i int, s string, u string", "multiLine" -> multiLine)) {
        checkRead("select *, i + 1 from t")
      }
    }
  }

  test("JSON multiLine: object, mảng ở gốc, file rỗng và phần thừa phía sau") {
    val contents = utf8(
      "{\n  \"id\": 1,\n  \"s\": \"a\\nb\",\n  \"n\": {\"x\": [1, 2]}\n}\n",
      "[\n {\"id\": 2, \"s\": {\"é\" : 1.50}},\r\n {\"id\": 3, \"n\": {\"x\": []}}\n] rác",
      "[]",
      "  \n",
      "{\"id\": 4, \"s\": [1,\n 2]} {\"id\": 5}",
      "{'id': 6, 's': '}'}")
    withFiles(contents, json("id int, s string, n struct<x: array<int>>", "multiLine" -> "true")) {
      checkRead("select * from t")
      checkRead("select count(*) from t")
      checkRead("select id + 1, s from t where id > 1")
    }
  }

  test("JSON multiLine có bản ghi hỏng thì Spark đọc cả file") {
    val bad = Seq("{\"id\": \"x\"}", "[{\"id\": 1}, 2]", "{\"id\": 1", "12",
      "[{\"id\": 1}, {\"id\": \"x\"}]", "[{\"id\": 1},]", "[{\"id\": 1}, null]")
    for (content <- bad; mode <- Seq("PERMISSIVE", "DROPMALFORMED")) {
      withClue(s"$content $mode: ") {
        withFiles(utf8("{\"id\": 0}", content), json("id int, _corrupt_record string",
            "mode" -> mode, "multiLine" -> "true")) {
          checkBySpark("select *, id + 1 from t")
        }
      }
    }
    withFiles(utf8("[{\"id\": 1}, {\"id\": 2"), json("id int",
        "mode" -> "FAILFAST", "multiLine" -> "true")) {
      checkNativeFails("select id + 1 from t", "MALFORMED_RECORD_IN_PARSING", NoAqe)
    }
  }

  test("JSON multiLine có BOM hoặc nén thì giá trị chép byte gốc do Spark đọc") {
    val read = json("s string", "multiLine" -> "true")
    withFiles(utf8("\uFEFF{\"s\": \"a\"}"), read) {
      checkRead("select s, length(s) from t")
    }
    withFiles(utf8("\uFEFF{\"s\": {\"a\": 1.50}}"), read) {
      checkBySpark("select s, length(s) from t")
    }
    withFiles(Seq("part-0.gz" -> gzip("{\"s\": \"a\"}")), read) {
      checkRead("select s, length(s) from t")
    }
    withFiles(Seq("part-0.gz" -> gzip("{\"s\": {\"a\" : 1.50}}")), read) {
      checkBySpark("select s, length(s) from t")
    }
  }

  test("JSON sai kiểu trong STRUCT, MAP, ARRAY của STRUCT giữ phần đọc được") {
    val lines = Seq(
      """{"id":1,"n":{"a":"x","b":"y"}}""",
      """{"id":2,"m":{"k":1,"j":"x","i":2},"n":{"a":1}}""",
      """{"id":3,"l":[{"a":"x"},{"a":2}],"n":{"a":{"z":1},"b":2}}""",
      """{"id":4,"n":5,"m":[1]}""",
      """{"id":5,"n":{"a":1,"a":"x"}}""",
      """{"id":6,"ms":{"k":{"a":"x"},"j":{"a":1}}}""",
      """{"id":7,"ms":{"k":5,"j":{"a":1}},"n":{"a":2}}""",
      """{"id":8,"n":{"a":"","b":""}}""")
    val schema = "id int, n struct<a: int, b: string>, m map<string, int>, " +
      "l array<struct<a: int>>, ms map<string, struct<a: int>>, _corrupt_record string"
    Seq("PERMISSIVE", "DROPMALFORMED").foreach { mode =>
      withClue(mode) {
        withFiles(utf8(lines.mkString("\n")), json(schema, "mode" -> mode)) {
          checkRead("select *, id + 1 from t")
        }
      }
    }
    // Phần tử vô hướng sai kiểu trong ARRAY làm Jackson đọc lệch nên Spark đọc
    withFiles(utf8("""{"id":1,"l":["x",{"a":2}]}"""), json(schema)) {
      checkBySpark("select *, id + 1 from t")
    }
  }

  test("CSV đọc theo bảng mã ISO-8859-1 và US-ASCII") {
    val oneLine = "é,ñ ü\n\"x,y\",z".getBytes(ISO_8859_1)
    val multiLine = "é,ñ ü\n\"x\ny\",z".getBytes(ISO_8859_1)
    for (encoding <- Seq("ISO-8859-1", "US-ASCII", "utf-8")) {
      withClue(s"$encoding: ") {
        withFiles(parts(Seq(oneLine)), csv("a string, b string", "encoding" -> encoding)) {
          if (encoding != "utf-8") {
            checkRead("select a, b, length(a) from t")
          } else {
            checkBySpark("select a, b, length(a) from t")
          }
        }
        withFiles(parts(Seq(multiLine)), csv("a string, b string",
            "charset" -> encoding, "multiLine" -> "true")) {
          if (encoding != "utf-8") {
            checkRead("select a, b, length(a) from t")
          } else {
            checkBySpark("select a, b, length(a) from t")
          }
        }
      }
    }
  }

  test("JSON đọc theo bảng mã") {
    val content = "{\"a\":\"é\"}\n\n{\"a\":\"ü\"}".getBytes(ISO_8859_1)
    withFiles(parts(Seq(content)), json("a string",
        "encoding" -> "ISO-8859-1", "lineSep" -> "\n")) {
      checkRead("select a, length(a) from t")
    }
    withFiles(parts(Seq(content)), json("a string",
        "encoding" -> "US-ASCII", "lineSep" -> "\n")) {
      checkBySpark("select a, length(a) from t")
    }
    withFiles(utf8("{\"a\":\"é\"}"), json("a string", "encoding" -> "UTF-8")) {
      checkRead("select a, length(a) from t")
    }
    withFiles(utf8("{\"a\":1.50}"), json("a string", "encoding" -> "UTF-8")) {
      checkBySpark("select a, length(a) from t")
    }
    withFiles(parts(Seq("{\"a\":\"é\"}".getBytes(ISO_8859_1))), json("a string",
        "encoding" -> "ISO-8859-1", "multiLine" -> "true")) {
      checkRead("select a, length(a) from t")
    }
    withFiles(parts(Seq("{\"a\":\"é\"}".getBytes(UTF_16))), json("a string",
        "encoding" -> "UTF-16", "multiLine" -> "true")) {
      checkPartlyNative("select length(a) from t", FallbackReason.FILE_SCAN)
    }
    withFiles(parts(Seq("a,b".getBytes(US_ASCII))), csv("a string, b string",
        "encoding" -> "US-ASCII")) {
      checkRead("select a, b, length(a) from t")
    }
  }

  test("TEXT wholetext giữ nguyên byte, kể cả file rỗng, file lớn và file nén") {
    val contents = parts(Seq(
      "\uFEFFa\r\nb\n".getBytes(UTF_8),
      Array[Byte](),
      Array[Byte](-1, 0, '\n'),
      ("x" * 3000000).getBytes(UTF_8))) :+ ("part-9.gz" -> gzip("nén\nhai dòng\n"))
    withFiles(contents, wholeText) {
      checkRead("select value, octet_length(value) from t")
      checkRead("select count(*) from t")
      checkRead("select length(value) from t where value <> ''")
    }
  }
}
