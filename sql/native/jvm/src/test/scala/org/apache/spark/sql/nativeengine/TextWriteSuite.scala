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

import java.io.{File, FileInputStream}
import java.nio.file.Files

import scala.collection.mutable

import org.apache.hadoop.fs.Path
import org.apache.hadoop.io.compress.CompressionCodecFactory

import org.apache.spark.sql.execution.{CommandResultExec, QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.command.DataWritingCommandExec
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.util.Utils

/** Ghi TEXT, CSV, JSON bằng Rust rồi so nội dung từng file với bản Spark ghi. */
class TextWriteSuite extends NativeEngineTestBase {

  private val Source = "from nguon where stt >= 0"

  private def createSource(partitions: Int = 1): Unit = createData("nguon",
    """select id as stt
      |  , id % 2 = 0 as b
      |  , cast(id % 100 as tinyint) as t
      |  , cast(id as smallint) as s
      |  , cast(id as int) as i
      |  , case when id % 9 = 0 then null else id * 1000000000 end as l
      |  , case when id % 7 = 0 then cast('NaN' as float)
      |         when id % 7 = 1 then cast('-0.0' as float)
      |         when id % 7 = 2 then cast('-Infinity' as float)
      |         else cast(id / 3 as float) end as f
      |  , case when id % 7 = 0 then cast('NaN' as double)
      |         when id % 7 = 1 then cast('-0.0' as double)
      |         when id % 7 = 2 then cast('Infinity' as double)
      |         else id * 1.0e20 / 7 end as d
      |  , cast(id as decimal(7, 2)) as d1
      |  , cast(id as decimal(38, 18)) / 10000000000 as d2
      |  , date_from_unix_date(cast(id * 20000 - 1500000 as int)) as ngay
      |  , timestamp'1880-01-01 00:00:00.000456' + make_dt_interval(cast(id * 700 as int)) as ts
      |  , timestamp_ntz'1969-12-31 23:59:59.999999' + make_dt_interval(0, 0, 0, id) as ntz
      |  , case when id % 5 = 0 then null
      |         when id % 5 = 1 then ''
      |         else concat(' chuỗi "', id, '" \\ / , ; \t \n \r 😀 ', char(1), char(127)) end as c
      |  , cast(concat('b', id % 30) as binary) as bin
      |  , cast(id % 3 as int) as p
      |from range(0, 200)""".stripMargin, partitions)

  /** Chạy câu ghi và trả các kế hoạch đã chạy. */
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

  private def nodes(plans: Seq[SparkPlan]): Seq[SparkPlan] = plans.flatMap { plan =>
    collectWithSubqueries(plan) {
      case command: CommandResultExec => collect(command.commandPhysicalPlan) { case p => p }
      case p => Seq(p)
    }.flatten
  }

  /** Nội dung đã giải nén của từng file, khoá là đường dẫn đã bỏ phần mã job. */
  private def contents(dir: File): Map[String, Seq[Byte]] = {
    val codecs = new CompressionCodecFactory(spark.sessionState.newHadoopConf())
    def walk(file: File): Seq[File] =
      if (file.isDirectory) file.listFiles().toSeq.flatMap(walk) else Seq(file)
    walk(dir)
      .filterNot(f => f.getName.startsWith(".") || f.getName.startsWith("_"))
      .map { file =>
        val codec = codecs.getCodec(new Path(file.toURI))
        val bytes = if (codec == null) {
          Files.readAllBytes(file.toPath)
        } else {
          Utils.tryWithResource(codec.createInputStream(new FileInputStream(file)))(
            _.readAllBytes())
        }
        val name = dir.toPath.relativize(file.toPath).toString
          .replaceAll("-[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", "")
        name -> bytes.toSeq
      }.toMap
  }

  /** Thống kê của câu ghi, phải giống nhau ở hai bên. */
  private def statistics(plans: Seq[SparkPlan]): Seq[Seq[Long]] = nodes(plans).collect {
    case write: DataWritingCommandExec =>
      Seq("numFiles", "numOutputRows", "numOutputBytes").map(write.cmd.metrics(_).value)
  }

  private def usedNative(plans: Seq[SparkPlan]): Boolean = nodes(plans).exists {
    case write: NativeWriteFilesExec => Fallback.of(write).isEmpty
    case _ => false
  }

  /** Ghi `query` bằng Spark và bằng engine rồi so từng file. */
  private def checkWrite(
      query: String,
      format: String,
      options: Map[String, String] = Map.empty,
      partitionBy: Seq[String] = Nil,
      sortBy: Seq[String] = Nil,
      native: Boolean = true): Unit = withTempDir { root =>
    val results = Seq(false, true).map { engine =>
      val dir = new File(root, engine.toString)
      var plans: Seq[SparkPlan] = Nil
      withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
        val df = spark.sql(query)
        val sorted = sortBy match {
          case Seq(first, rest @ _*) => df.sortWithinPartitions(first, rest: _*)
          case _ => df
        }
        val writer = sorted.write.format(format).options(options)
        val target = if (partitionBy.isEmpty) writer else writer.partitionBy(partitionBy: _*)
        plans = capture(target.save(dir.getCanonicalPath))
      }
      (contents(dir), plans)
    }
    val (expected, sparkPlans) = results.head
    val (actual, enginePlans) = results.last
    assert(usedNative(enginePlans) == native, s"Sai đường ghi:\n${enginePlans.mkString("\n")}")
    assert(actual.keySet == expected.keySet, s"Khác danh sách file với options $options")
    expected.foreach { case (name, bytes) =>
      assert(actual(name) == bytes, s"Khác nội dung file $name với options $options:\n" +
        new String(actual(name).take(2000).toArray, "UTF-8"))
    }
    // File nén có thể khác cách chia khối nên chỉ so số byte khi không nén
    if (!options.contains("compression")) {
      assert(statistics(enginePlans) == statistics(sparkPlans))
    }
  }

  private val TextQuery = s"select c $Source"

  private val CsvQuery =
    s"select stt, b, t, s, i, l as `a,b`, f, d, d1, d2, ngay as `q\"x` $Source"

  private val JsonQuery =
    s"""select *
       |  , struct(i, c, l, array(d, null) as m) as st
       |  , array(c, null, 'x') as ar
       |  , map(c, l) as ms
       |  , map(ngay, ts, date'2000-01-01', null) as md
       |  , map(d, f) as mf
       |  , map(d2, b) as mdec
       |  , cast(null as int) as trong
       |$Source and c is not null""".stripMargin

  test("TEXT giống Spark từng byte kể cả dòng null, dấu xuống dòng và chuỗi rỗng") {
    createSource()
    checkWrite(TextQuery, "text")
    checkWrite(TextQuery, "text", Map("lineSep" -> "\r\n"))
    checkWrite(TextQuery, "text", Map("lineSep" -> "||"))
  }

  test("CSV có tiêu đề, dấu phân cách, dấu xuống dòng như Spark") {
    createSource()
    Seq(
      Map.empty[String, String],
      Map("header" -> "true"),
      Map("header" -> "true", "sep" -> ";", "lineSep" -> "\r\n"),
      Map("delimiter" -> "\t"),
      Map("sep" -> "|", "timeZone" -> "Asia/Ho_Chi_Minh")
    ).foreach(checkWrite(CsvQuery, "csv", _))
  }

  test("JSON mọi kiểu nhận được như Spark") {
    createSource()
    checkWrite(JsonQuery, "json")
    checkWrite(s"select * $Source", "json", Map("ignoreNullFields" -> "false"))
    checkWrite(JsonQuery, "json",
      Map("timeZone" -> "America/Los_Angeles", "lineSep" -> "\r\n"))
    withSQLConf("spark.sql.session.timeZone" -> "Europe/Amsterdam") {
      checkWrite(JsonQuery, "json")
    }
  }

  test("JSON có mẫu ngày giờ, sortKeys và mã ký tự ngoài ASCII như Spark") {
    createSource()
    Seq(
      Map("sortKeys" -> "true"),
      Map("writeNonAsciiCharacterAsCodePoint" -> "true"),
      Map("dateFormat" -> "dd/MM/yyyy", "timestampFormat" -> "yyyy-MM-dd HH:mm:ss.SSSSSS",
        "timestampNTZFormat" -> "HH:mm 'ngày' yyyy/MM/dd"),
      Map("timestampFormat" -> "yyyy/MM/dd HH:mm:ssXXX", "timeZone" -> "America/Los_Angeles",
        "sortKeys" -> "true", "writeNonAsciiCharacterAsCodePoint" -> "true",
        "ignoreNullFields" -> "false")
    ).foreach(checkWrite(JsonQuery, "json", _))
  }

  test("phân vùng động và maxRecordsPerFile") {
    createSource()
    Seq("text" -> s"select c, p $Source", "csv" -> s"select stt, i, p $Source",
      "json" -> s"select stt, c, p $Source").foreach { case (format, query) =>
      val keys = if (format == "text") Seq("p", "c") else Seq("p", "stt")
      checkWrite(query, format, partitionBy = Seq("p"), sortBy = keys)
      checkWrite(query, format, Map("maxRecordsPerFile" -> "7", "header" -> "true"),
        partitionBy = Seq("p"), sortBy = keys)
    }
    checkWrite(s"select stt, i $Source", "csv",
      Map("maxRecordsPerFile" -> "50", "header" -> "true"))
  }

  test("không có dòng nào vẫn ra file như Spark, CSV vẫn có tiêu đề") {
    createSource()
    // AQE thay phần không có dòng bằng LocalTableScan của Spark
    withSQLConf("spark.sql.adaptive.enabled" -> "false") {
      checkWrite(s"select c $Source and stt > 100000", "text")
      checkWrite(s"select stt, i $Source and stt > 100000", "csv", Map("header" -> "true"))
      checkWrite(s"select stt, i $Source and stt > 100000", "json")
      checkWrite(s"select stt, i, p $Source and stt > 100000", "json", partitionBy = Seq("p"),
        sortBy = Seq("p"))
    }
  }

  test("nhiều partition và dữ liệu lớn hơn một khúc") {
    createSource(3)
    checkWrite(s"select stt, i $Source", "csv", Map("header" -> "true"))
    checkWrite(s"select repeat('x', 100000) as c $Source", "text")
  }

  test("từng kiểu nén đọc lại đúng nội dung") {
    createSource()
    Seq("none", "gzip", "bzip2", "snappy", "lz4", "deflate").foreach { codec =>
      val options = Map("compression" -> codec)
      checkWrite(TextQuery, "text", options)
      checkWrite(s"select stt, i $Source", "csv", options + ("header" -> "true"))
      checkWrite(JsonQuery, "json", options)
    }
  }

  test("insert vào bảng using csv, json, text giống Spark") {
    createSource()
    Seq("csv" -> "stt, i", "json" -> "stt, c", "text" -> "c").foreach { case (format, columns) =>
      withTempDir { root =>
        val results = Seq(false, true).map { engine =>
          val dir = new File(root, engine.toString)
          val table = s"bang_${format}_$engine"
          var plans: Seq[SparkPlan] = Nil
          withTable(table) {
            withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
              spark.sql(s"create table $table using $format location '${dir.toURI}' " +
                s"as select $columns $Source limit 0")
              plans = capture(spark.sql(s"insert overwrite $table select $columns $Source"))
            }
          }
          (contents(dir), plans)
        }
        assert(usedNative(results.last._2), s"Bảng $format không ghi bằng engine")
        assert(results.last._1.values.toSet == results.head._1.values.toSet)
      }
    }
  }

  test("tuỳ chọn và kiểu chưa hỗ trợ để Spark ghi") {
    createSource()
    checkWrite(s"select stt, ngay $Source", "csv", Map("encoding" -> "UTF-16"), native = false)
    Seq("pretty" -> "true", "locale" -> "fr-FR", "encoding" -> "UTF-16LE").foreach { option =>
      checkWrite(s"select stt, ts $Source", "json", Map(option), native = false)
    }
    checkWrite(TextQuery, "text", Map("encoding" -> "ISO-8859-1"), native = false)
    withSQLConf(NativeEngineConf.TEXT_WRITE_ENABLED.key -> "false") {
      checkWrite(TextQuery, "text", native = false)
    }
  }
}
