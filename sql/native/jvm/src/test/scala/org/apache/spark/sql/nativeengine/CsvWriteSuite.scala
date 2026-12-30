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
import java.nio.file.Files

import scala.collection.mutable

import org.apache.spark.sql.execution.{CommandResultExec, QueryExecution, SparkPlan}
import org.apache.spark.sql.util.QueryExecutionListener

/** Ghi CSV và `to_csv` bằng Rust rồi so từng byte với Spark. */
class CsvWriteSuite extends NativeEngineTestBase {

  // Cú pháp chuỗi của SQL, dấu gạch chéo ngược do bộ phân tích SQL xử lý
  private val Strings =
    """array('', ' ', '   ', 'a', ' a b ', '"', 'a"b', '"a"', '\\', 'a\\b', 'a\\,b', 'a\\"b'
      |  , ',', 'a,b', '#x', 'x#', '\n', 'a\nb', '\r', 'a\r\nb', 'tiếng Việt 😀', 'a;b||c!§-'
      |  , '\t x \t', repeat('dài,', 3000), '" a "', cast(null as string))""".stripMargin

  private def createSource(): Unit = createData("nguon",
    s"""select id as stt
       |  , element_at($Strings, cast(id % 26 + 1 as int)) as s
       |  , element_at($Strings, cast((id * 7 + 3) % 26 + 1 as int)) as s2
       |  , case when id % 4 = 0 then null when id % 4 = 1 then X'' when id % 4 = 2 then X'00FF80'
       |         else X'61FF2C22E282' end as bin
       |  , cast(id % 100 - 50 as int) as i
       |  , date_from_unix_date(cast(id * 20000 - 1500000 as int)) as ngay
       |  , timestamp'1880-01-01 00:00:00.000456' + make_dt_interval(cast(id * 700 as int)) as ts
       |  , timestamp_ntz'1969-12-31 23:59:59.999999' + make_dt_interval(0, 0, 0, id) as ntz
       |  , make_time(cast(id % 24 as int), cast(id % 60 as int),
       |      cast(id % 3 * 1.25 as decimal(16, 6))) as gio
       |  , make_ym_interval(cast(id % 5 - 2 as int), cast(id % 12 as int)) as nam
       |  , make_dt_interval(cast(id % 3 - 1 as int), 5, 6, 7.000008) as ngay_gio
       |from range(0, 130)""".stripMargin, 1)

  private val StringQuery = "select s, s2, i from nguon where stt >= 0"

  private val TimeQuery =
    "select ngay, ts, ntz, gio, nam, ngay_gio, cast(nam as interval month) as thang, " +
      "cast(ngay_gio as interval hour to minute) as phut from nguon where stt >= 0"

  private def capture(action: => Unit): Seq[SparkPlan] = {
    val plans = mutable.ArrayBuffer.empty[SparkPlan]
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, duration: Long): Unit =
        plans.synchronized(plans += qe.executedPlan)

      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
    }
    spark.sparkContext.listenerBus.waitUntilEmpty()
    spark.listenerManager.register(listener)
    try {
      action
      spark.sparkContext.listenerBus.waitUntilEmpty()
    } finally {
      spark.listenerManager.unregister(listener)
    }
    plans.toSeq
  }

  private def usedNative(plans: Seq[SparkPlan]): Boolean = plans.flatMap { plan =>
    collectWithSubqueries(plan) {
      case command: CommandResultExec => collect(command.commandPhysicalPlan) { case p => p }
      case p => Seq(p)
    }.flatten
  }.exists {
    case write: NativeWriteFilesExec => Fallback.of(write).isEmpty
    case _ => false
  }

  private def contents(dir: File): Seq[Seq[Byte]] = dir.listFiles().toSeq
    .filterNot(f => f.getName.startsWith(".") || f.getName.startsWith("_"))
    .sortBy(_.getName.takeWhile(_ != '-'))
    .map(f => Files.readAllBytes(f.toPath).toSeq)

  /** Ghi `query` bằng Spark và bằng engine rồi so từng file. */
  private def checkWrite(
      query: String,
      options: Map[String, String] = Map.empty,
      native: Boolean = true): Unit = withTempDir { root =>
    val results = Seq(false, true).map { engine =>
      val dir = new File(root, engine.toString)
      var plans: Seq[SparkPlan] = Nil
      withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
        val writer = spark.sql(query).write.options(options)
        plans = capture(writer.csv(dir.getCanonicalPath))
      }
      (contents(dir), plans)
    }
    val (expected, _) = results.head
    val (actual, plans) = results.last
    assert(usedNative(plans) == native, s"Sai đường ghi với $options:\n${plans.mkString("\n")}")
    assert(actual.size == expected.size, s"Khác số file với options $options")
    expected.zip(actual).foreach { case (wanted, got) =>
      // Chỉ in đoạn quanh byte khác đầu tiên
      val at = wanted.zip(got).indexWhere { case (a, b) => a != b }
      val from = math.max((if (at < 0) math.min(wanted.size, got.size) else at) - 40, 0)
      def text(bytes: Seq[Byte]) = new String(bytes.slice(from, from + 100).toArray, "UTF-8")
      assert(got == wanted,
        s"Khác nội dung với options $options:\nSpark: ${text(wanted)}\nEngine: ${text(got)}")
    }
  }

  test("chuỗi đủ trường hợp đặt ngoặc kép với tuỳ chọn mặc định") {
    createSource()
    checkWrite(StringQuery)
    checkWrite(StringQuery, Map("header" -> "true", "lineSep" -> "\r\n"))
  }

  test("từng tuỳ chọn ghi chuỗi giống Spark") {
    createSource()
    Seq(
      Map("quoteAll" -> "true"),
      Map("escapeQuotes" -> "false"),
      Map("ignoreLeadingWhiteSpace" -> "false"),
      Map("ignoreTrailingWhiteSpace" -> "false"),
      Map("ignoreLeadingWhiteSpace" -> "false", "ignoreTrailingWhiteSpace" -> "false"),
      Map("ignoreLeadingWhiteSpace" -> "false", "quoteAll" -> "true"),
      Map("quote" -> "'"),
      Map("quote" -> ""),
      Map("escape" -> "\""),
      Map("charToEscapeQuoteEscaping" -> "\\"),
      Map("charToEscapeQuoteEscaping" -> "x", "quoteAll" -> "true"),
      Map("comment" -> "a"),
      Map("nullValue" -> "NULL"),
      Map("nullValue" -> "  "),
      Map("nullValue" -> "\"n\""),
      Map("emptyValue" -> ""),
      Map("emptyValue" -> "RỖNG"),
      Map("treatNullAsEmptyString" -> "true"),
      Map("sep" -> "||"),
      Map("sep" -> "§"),
      Map("sep" -> "-"),
      Map("sep" -> "\\t"),
      Map("lineSep" -> "!")
    ).foreach(checkWrite(StringQuery, _))
    withSQLConf("spark.sql.legacy.nullValueWrittenAsQuotedEmptyStringCsv" -> "true") {
      checkWrite(StringQuery)
    }
  }

  test("bảng một cột bỏ dòng rỗng như Spark") {
    createSource()
    Seq("s", "i", "ngay", "ts").foreach { column =>
      checkWrite(s"select $column from nguon where stt >= 0")
      checkWrite(s"select $column from nguon where stt >= 0", Map("emptyValue" -> ""))
    }
    checkWrite("select cast(null as string) as c from nguon where stt >= 0",
      Map("header" -> "true"))
  }

  test("BINARY theo từng kiểu hiển thị và chuỗi sai UTF-8") {
    createSource()
    val query = "select bin, cast(bin as string) as hong, i from nguon where stt >= 0"
    checkWrite(query)
    Seq("UTF-8", "BASIC", "BASE64", "HEX", "HEX_DISCRETE").foreach { style =>
      withSQLConf("spark.sql.binaryOutputStyle" -> style)(checkWrite(query))
    }
  }

  test("ngày giờ, TIME và INTERVAL với mẫu mặc định và mẫu riêng") {
    createSource()
    Seq(
      Map.empty[String, String],
      Map("timeZone" -> "Europe/Amsterdam"),
      Map("timeZone" -> "Asia/Ho_Chi_Minh"),
      Map("timeZone" -> "UTC"),
      Map("dateFormat" -> "dd/MM/yyyy", "timestampFormat" -> "dd/MM/yyyy HH:mm",
        "timestampNTZFormat" -> "yyyyMMdd'T'HHmmss.SSSSSS"),
      Map("dateFormat" -> "EEE, d MMM yyyy", "timestampFormat" -> "yyyy-MM-dd HH:mm:ssXXX")
    ).foreach(checkWrite(TimeQuery, _))
    // Mẫu mặc định khi bỏ phần giây của chênh lệch múi giờ
    withSQLConf("spark.sql.files.supportSecondOffsetFormat" -> "false")(checkWrite(TimeQuery))
  }

  test("tuỳ chọn engine chưa làm để Spark ghi") {
    createSource()
    checkWrite(StringQuery, Map("encoding" -> "UTF-16"), native = false)
    checkWrite(StringQuery, Map("locale" -> "fr-FR"), native = false)
    checkWrite("select ts from nguon where stt >= 0",
      Map("timestampFormat" -> "yyyy-MM-dd'T'HH:mmZ"), native = false)
    checkWrite("select gio from nguon where stt >= 0",
      Map("timeFormat" -> "HH:mm"), native = false)
  }

  test("to_csv với chuỗi và tuỳ chọn") {
    createSource()
    checkNative("select to_csv(struct(s, s2, i)) from nguon")
    checkNative("select to_csv(struct(s, stt)) from nguon")
    checkNative("select to_csv(struct(s)) from nguon where s is not null")
    checkNative("select to_csv(struct(bin, cast(bin as string) as hong)) from nguon")
    Seq(
      "'quoteAll', 'true'",
      "'sep', '||', 'nullValue', 'NULL'",
      "'escapeQuotes', 'false', 'ignoreLeadingWhiteSpace', 'false'",
      "'emptyValue', '', 'quote', ''",
      "'lineSep', '!'"
    ).foreach { options =>
      checkNative(s"select to_csv(struct(s, s2), map($options)) from nguon")
    }
  }

  test("to_csv với ngày giờ, TIME và INTERVAL") {
    createSource()
    checkNative("select to_csv(struct(ngay, ts, ntz, gio, nam, ngay_gio)) from nguon")
    checkNative("select to_csv(struct(ngay, ts), map('dateFormat', 'dd/MM/yyyy', " +
      "'timestampFormat', 'dd/MM/yyyy HH:mm:ss')) from nguon")
    checkNative("select to_csv(struct(ts, ntz)) from nguon",
      "spark.sql.session.timeZone" -> "Europe/Amsterdam")
  }

  test("to_csv ngoài phần hỗ trợ để Spark tính") {
    createSource()
    checkFallback("select to_csv(struct(s, i), map('locale', 'fr-FR')) from nguon",
      FallbackReason.EXPRESSION)
    checkFallback("select to_csv(struct(ts), map('timeZone', 'Asia/Tokyo')) from nguon",
      FallbackReason.EXPRESSION)
  }
}
