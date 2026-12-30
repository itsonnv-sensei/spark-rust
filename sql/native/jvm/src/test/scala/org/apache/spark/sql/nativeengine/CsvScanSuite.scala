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

/** Đọc file CSV bằng engine, kết quả so với Spark. */
class CsvScanSuite extends NativeEngineTestBase {

  private val Schema = "i INT, l LONG, d DOUBLE, m DECIMAL(10,2), b BOOLEAN, s STRING, " +
    "day DATE, t TIMESTAMP, n TIMESTAMP_NTZ, _corrupt_record STRING"

  private val Lines = Seq(
    "1,2,1.5,\"1,234.50\",true,abc,2020-01-02,2020-01-02 03:04:05,2020-01-02T03:04:05.5",
    "-1,9223372036854775807,NaN,0.005,FALSE,\"a,b\",2021-02-28,2020-01-02 03:04:05+07:00,",
    ",,-Inf,,,\"\",,,",
    "",
    "x,1,2,3,yes,\"q\\\"uote\",2021-02-29,2020-13-01,2020-01-01",
    "2,3",
    "3,4,5,6,true,s,2020-01-01,2020-01-01,2020-01-01,thừa")

  /** Ghi mỗi phần tử thành một file rồi đặt tên bảng `t`. */
  private def withCsv(files: Seq[Seq[String]], options: (String, String)*)(f: => Unit): Unit =
    withTempPath { dir =>
      dir.mkdirs()
      files.zipWithIndex.foreach { case (lines, i) =>
        Files.write(new File(dir, s"part-$i.csv").toPath, lines.mkString("\n").getBytes(UTF_8))
      }
      withTempView("t") {
        spark.read.schema(Schema).options(options.toMap).csv(dir.getPath)
          .createOrReplaceTempView("t")
        f
      }
    }

  test("các kiểu cột và ba chế độ xử lý bản ghi hỏng") {
    Seq("PERMISSIVE", "DROPMALFORMED").foreach { mode =>
      withCsv(Seq(Lines), "mode" -> mode) {
        checkNative("select * from t")
        checkNative("select s, i from t")
        checkNative("select count(*) from t")
      }
    }
    withCsv(Seq(Lines), "mode" -> "FAILFAST") {
      checkNativeFails("select * from t", "MALFORMED_RECORD_IN_PARSING")
    }
  }

  test("tiêu đề ở nhiều file và file bị cắt nhỏ") {
    val header = "i,l,d,m,b,s,day,t,n"
    val rows = (1 to 40).map(k => s"$k,$k,$k.5,$k,true,s$k,2020-01-01,2020-01-01,2020-01-01")
    withCsv(Seq(header +: rows, header +: rows), "header" -> "true") {
      checkNative("select * from t", "spark.sql.files.maxPartitionBytes" -> "64")
      checkNative("select count(*) from t", "spark.sql.files.maxPartitionBytes" -> "64")
    }
    withCsv(Seq(header +: rows), "header" -> "true", "enforceSchema" -> "false") {
      checkNative("select i, s from t")
    }
  }

  test("chú thích dài hơn một batch đứng trước tiêu đề, dòng sau đó do Spark đọc") {
    val header = "i,l,d,m,b,s,day,t,n"
    val lines = Seq("# một", "# hai", "", "", header, "1,2,3,4,true,\"a\"b", "2,3,4,5,true,c")
    withCsv(Seq(lines), "header" -> "true", "comment" -> "#") {
      Seq("1", "2", "3", "100").foreach { rows =>
        val small = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> rows
        checkNative("select i, s from t", small)
        checkNative("select count(*) from t", small)
      }
    }
  }

  test("tuỳ chọn phân cách, chú thích, khoảng trắng và giá trị thay thế") {
    val lines = Seq(
      "# chú thích", " 1 | NULL | +inf ", "2|3|nan|4|true|'x|y'", "3|4|5|5|false|''")
    withCsv(Seq(lines), "sep" -> "|", "quote" -> "'", "comment" -> "#",
      "ignoreLeadingWhiteSpace" -> "true", "ignoreTrailingWhiteSpace" -> "true",
      "nullValue" -> "NULL", "emptyValue" -> "rỗng", "nanValue" -> "nan",
      "positiveInf" -> "+inf") {
      checkNative("select * from t")
    }
  }

  test("dòng không chắc chắn do Spark đọc") {
    withCsv(Seq(Seq("1,2,3,4,true,a\"b", "2,3,4,5,true,\"mở", "3,4,5,6,true,\"a\"b"))) {
      checkNative("select * from t")
    }
  }

  test("tuỳ chọn chưa hỗ trợ") {
    Seq("locale" -> "de-DE", "lineSep" -> ";").foreach { option =>
      withCsv(Seq(Lines), option) {
        checkFallback("select * from t", FallbackReason.FILE_SCAN)
      }
    }
  }
}
