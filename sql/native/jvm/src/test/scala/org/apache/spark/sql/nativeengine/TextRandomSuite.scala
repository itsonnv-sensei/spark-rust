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

import scala.util.Random

import org.apache.spark.sql.DataFrame

/** So engine với Spark trên nhiều file CSV, JSON nhỏ sinh ngẫu nhiên từ các ký tự dễ nhầm. */
class TextRandomSuite extends ParquetTestBase {

  private val FileCount = 400

  private val CsvPieces = Seq("a", "b1", "7", "é", ",", ",", ",", "\"", "\"", "\"\"", "\\", " ",
    "\t", "#", "'", "\n", "\n", "\"x y\"", "\"p,q\"", "\"m\nn\"", "\"\\\"\"")

  /** Mỗi file là một phân vùng nên dòng sai chỉ ra được file nào. */
  private def withFiles(contents: Seq[String], read: String => DataFrame)(f: => Unit): Unit =
    withTempPath { dir =>
      contents.zipWithIndex.foreach { case (content, i) =>
        val file = new File(dir, s"p=$i/part")
        assert(file.getParentFile.mkdirs())
        Files.write(file.toPath, content.getBytes(UTF_8))
      }
      withTempView("t") {
        read(dir.getCanonicalPath).createOrReplaceTempView("t")
        f
      }
    }

  /** Engine phải tự đọc ít nhất một phần file, nếu không test chẳng so được gì. */
  private def check(contents: Seq[String], read: String => DataFrame)(query: String): Unit =
    withFiles(contents, read) {
      val (outcome, plan) = compare(query, Nil)
      val bySpark = parquetMetric(plan, "sparkFiles")
      assert(bySpark * 10 < contents.length * 9L, s"$query: Spark đọc $bySpark file\n$outcome")
    }

  private def csvContent(random: Random, lineBreak: String): String = {
    val length = 1 + random.nextInt(14)
    Seq.fill(length)(CsvPieces(random.nextInt(CsvPieces.length))).mkString
      .replace("\n", lineBreak)
  }

  private def checkCsv(seed: Long, options: (String, String)*): Unit =
    Seq("\n", "\r\n").foreach { lineBreak =>
      withClue(s"seed=$seed, options=$options, crlf=${lineBreak.length == 2}: ") {
        val random = new Random(seed)
        check(
          Seq.fill(FileCount)(csvContent(random, lineBreak)),
          spark.read.schema("a string, b string, c int").options(options.toMap).csv(_)
        )("select * from t")
      }
    }

  test("CSV ngẫu nhiên, mỗi dòng một bản ghi") {
    checkCsv(1)
    checkCsv(2, "escape" -> "\"")
    checkCsv(3, "ignoreLeadingWhiteSpace" -> "true", "ignoreTrailingWhiteSpace" -> "true")
    checkCsv(4, "comment" -> "#", "mode" -> "DROPMALFORMED")
  }

  test("CSV ngẫu nhiên có multiLine") {
    val multiLine = "multiLine" -> "true"
    checkCsv(11, multiLine)
    checkCsv(12, multiLine, "escape" -> "\"")
    checkCsv(13, multiLine, "ignoreLeadingWhiteSpace" -> "true",
      "ignoreTrailingWhiteSpace" -> "true")
    checkCsv(14, multiLine, "comment" -> "#", "mode" -> "DROPMALFORMED")
    checkCsv(15, multiLine, "header" -> "true", "escape" -> "\"")
  }

  private val JsonSchema = "a int, b string, s struct<x: int, y: string>, l array<int>, " +
    "m map<string, int>, t array<struct<x: int>>, _corrupt_record string"

  private def value(random: Random, depth: Int): String =
    random.nextInt(if (depth > 2) 6 else 9) match {
      case 0 => "null"
      case 1 => random.nextInt(100).toString
      case 2 => "\"chữ " + random.nextInt(9) + "\""
      case 3 => "1.5"
      case 4 => "true"
      case 5 => "\"\""
      case 6 => Seq.fill(random.nextInt(3))(value(random, depth + 1)).mkString("[", ", ", "]")
      case _ => jsonObject(random, depth + 1)
    }

  private def typed(random: Random, name: String, depth: Int): String = name match {
    case _ if random.nextInt(5) == 0 => value(random, depth)
    case "a" | "x" => random.nextInt(50).toString
    case "l" => Seq.fill(random.nextInt(3))(random.nextInt(9)).mkString("[", ",", "]")
    case "m" => s"""{"k": ${random.nextInt(9)}, "h": ${value(random, 3)}}"""
    case "s" => s"""{"x": ${value(random, 3)}, "y": "n"}"""
    case "t" => s"""[{"x": ${value(random, 3)}}, {"x": 3}]"""
    case _ => "\"đúng\""
  }

  private def jsonObject(random: Random, depth: Int): String = {
    val space = if (random.nextBoolean()) " " else ""
    val names = Seq("a", "b", "s", "l", "m", "t", "x", "y")
    Seq.fill(random.nextInt(5))(names(random.nextInt(names.length)))
      .map(name => s"""$space"$name"$space:$space${typed(random, name, depth)}""")
      .mkString("{", ",", "}")
  }

  private def jsonContent(random: Random, separator: String): String = {
    val objects = Seq.fill(1 + random.nextInt(4))(jsonObject(random, 0))
    val content = if (random.nextInt(4) == 0) {
      objects.mkString("[", s",$separator", "]")
    } else {
      objects.mkString(separator)
    }
    // Một phần nhỏ số file bị xoá mất một ký tự để có bản ghi hỏng
    if (random.nextInt(8) == 0) {
      val at = random.nextInt(content.length)
      content.take(at) + content.drop(at + 1)
    } else {
      content
    }
  }

  test("JSON ngẫu nhiên, từng dòng và multiLine") {
    Seq("false", "true").foreach { multiLine =>
      withClue(s"multiLine=$multiLine: ") {
        val random = new Random(21)
        val contents = Seq.fill(FileCount)(jsonContent(random, "\n"))
        val read = (path: String) =>
          spark.read.schema(JsonSchema).option("multiLine", multiLine).json(path)
        check(contents, read)("select * from t")
        check(contents, read)("select a, s, m, t from t where a > 10")
      }
    }
  }
}
