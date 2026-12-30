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
import java.util.TimeZone

import scala.collection.mutable

import org.apache.spark.sql.execution.{CommandResultExec, QueryExecution, SparkPlan}
import org.apache.spark.sql.util.QueryExecutionListener

/** Ghi ORC bằng Rust rồi đọc lại bằng Spark, so với bản Spark ghi và dữ liệu gốc. */
class OrcWriteSuite extends NativeEngineTestBase {

  private val Source = "select * from nguon where stt >= 0"

  private def withZone(id: String)(f: => Unit): Unit = {
    val before = TimeZone.getDefault
    TimeZone.setDefault(TimeZone.getTimeZone(id))
    try f finally TimeZone.setDefault(before)
  }

  private def createSource(): Unit = createData("nguon",
    """select id as stt
      |  , id % 2 = 0 as b
      |  , cast(id % 100 as tinyint) as t
      |  , cast(id % 30000 as smallint) as sm
      |  , cast(id div 700 as int) as i
      |  , case when id % 9 = 0 then null else id * 1000000000 end as l
      |  , case when id % 7 = 0 then cast('NaN' as float)
      |         when id % 7 = 1 then cast('-0.0' as float)
      |         else cast(id / 3 as float) end as f
      |  , id * 1.0e20 / 7 as d
      |  , cast(id % 90000 as decimal(7, 2)) as d1
      |  , cast(id as decimal(38, 18)) / 10000000000 as d2
      |  , date_from_unix_date(cast(id * 20 - 300000 as int)) as ngay
      |  , timestamp'1960-01-01 00:00:00.000456' + make_dt_interval(0, 0, 0, id * 90001) as ts
      |  , timestamp_ntz'1969-12-31 23:59:59.999999' + make_dt_interval(0, 0, 0, id) as ntz
      |  , case when id % 5 = 0 then null
      |         when id % 5000 = 1 then repeat('é', 700)
      |         else concat('chuỗi ', id) end as c
      |  , concat('k', id % 30) as k
      |  , cast(concat('b', id % 30) as binary) as bin
      |  , make_ym_interval(0, cast(id % 100 as int)) as ym
      |  , make_dt_interval(0, 0, 0, id) as dt
      |  , case when id % 11 = 0 then null else array(cast(id as int), null) end as a
      |  , map(concat('m', id % 3), id) as m
      |  , case when id % 13 = 0 then null
      |         else struct(cast(id as int) as x, concat('s', id % 4) as y) end as st
      |  , cast(null as int) as rong
      |  , cast(id % 3 as int) as p
      |from range(0, 30000)""".stripMargin, 1)

  /** Chạy câu ghi, trả true khi có toán tử ghi của engine không phải quay về Spark. */
  private def usedNative(action: => Unit): Boolean = {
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
    plans.toSeq.flatMap { plan =>
      collectWithSubqueries(plan) {
        case command: CommandResultExec => collect(command.commandPhysicalPlan) { case p => p }
        case p => Seq(p)
      }.flatten
    }.exists {
      case write: NativeWriteFilesExec => Fallback.of(write).isEmpty
      case _ => false
    }
  }

  private def dataFiles(file: File): Seq[File] =
    if (file.isDirectory) {
      file.listFiles().toSeq.flatMap(dataFiles)
    } else {
      Seq(file).filterNot(f => f.getName.startsWith(".") || f.getName.startsWith("_"))
    }

  /** Ghi bằng Spark và bằng engine, rồi để `verify` đọc hai thư mục khi đã tắt engine. */
  private def checkWrite(
      query: String = Source,
      options: Map[String, String] = Map.empty,
      partitionBy: Seq[String] = Nil,
      native: Boolean = true)(verify: (String, String) => Unit = sameRows): Unit = {
    withTempDir { root =>
      val dirs = Seq(false, true).map { engine =>
        val dir = new File(root, engine.toString).getCanonicalPath
        withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
          val writer = spark.sql(query).write.format("orc").options(options)
          val target = if (partitionBy.isEmpty) writer else writer.partitionBy(partitionBy: _*)
          val used = usedNative(target.save(dir))
          assert(used == (engine && native), s"Sai đường ghi với options $options")
        }
        dir
      }
      assert(dataFiles(new File(dirs.head)).size == dataFiles(new File(dirs.last)).size)
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        verify(dirs.head, dirs.last)
      }
    }
  }

  private def sameRows(expected: String, actual: String): Unit =
    checkAnswer(spark.read.orc(actual), spark.read.orc(expected).collect().toSeq)

  test("mọi kiểu và mọi kiểu nén đọc lại giống bản Spark ghi") {
    withZone("UTC") {
      createSource()
      Seq("none", "zlib", "snappy", "lz4", "zstd").foreach { codec =>
        checkWrite(options = Map("compression" -> codec))()
      }
    }
  }

  test("ngày giờ xa xưa ở các múi giờ có đổi giờ") {
    Seq("America/Los_Angeles", "Asia/Ho_Chi_Minh", "Europe/Paris", "GMT+07:30").foreach { zone =>
      withZone(zone) {
        // Từ năm 1 tới năm 3800, có cả các ngày không tồn tại trong lịch lai
        createData("co",
          """select id
            |  , timestamp_seconds(-62135000000 + id * 40000000 + id / 7) as ts
            |  , timestamp_micros(-12219379200000000 + id * 1500000000001) as khoang_trong
            |  , timestamp_micros(-2500000 + id * 1501) as sat_1970
            |  , timestamp_seconds(1700000000 + id * 40000) as moi
            |  , date_from_unix_date(cast(id * 300 - 730000 as int)) as ngay
            |  , date'1582-10-01' + cast(id % 30 as int) as ngay_trong
            |from range(0, 3000)""".stripMargin, 1)
        checkWrite(query = "select * from co", options = Map("orc.row.index.stride" -> "1000")) {
          (expected, actual) =>
            sameRows(expected, actual)
            withSQLConf("spark.sql.orc.filterPushdown" -> "true") {
              Seq("ts < timestamp'0500-01-01'", "ts > timestamp'1890-01-01'",
                "moi > timestamp'2024-11-03 01:30:00'", "sat_1970 < timestamp'1970-01-01'",
                "ngay < date'1200-01-01'", "khoang_trong = timestamp'1582-10-15'").foreach { c =>
                checkAnswer(spark.read.orc(actual).where(c),
                  spark.read.orc(expected).where(c).collect().toSeq)
              }
            }
        }
      }
    }
  }

  test("đẩy điều kiện dùng đúng chỉ mục dòng và thống kê") {
    withZone("America/Los_Angeles") {
      createSource()
      val conditions = Seq(
        "stt = 12345", "stt > 29500", "i = 7", "l is null and stt < 100",
        "k = 'k5' and stt between 9990 and 10010", "c = 'chuỗi 23456'", "c is null and stt > 29000",
        "d > 4.0e23", "d1 = 12345.00", "ngay < date'1150-01-01'", "ts > timestamp'2040-01-01'",
        "b = true and stt < 20", "rong is not null", "st.x = 4321", "f = 1000.0")
      Seq("zlib", "none").foreach { codec =>
        Seq(Map("orc.row.index.stride" -> "1000"),
          Map("orc.row.index.stride" -> "1000", "orc.stripe.size" -> "200000",
            "orc.compress.size" -> "1024")).foreach { sizes =>
          checkWrite(options = sizes + ("compression" -> codec)) { (_, actual) =>
            withSQLConf("spark.sql.orc.filterPushdown" -> "true") {
              conditions.foreach { condition =>
                checkAnswer(spark.read.orc(actual).where(condition),
                  spark.sql(s"$Source and ($condition)").collect().toSeq)
              }
            }
          }
        }
      }
    }
  }

  test("gộp đẩy xuống lấy đúng thống kê trong footer") {
    withZone("UTC") {
      createSource()
      val columns = "count(*), count(c), count(rong), min(b), max(b), min(t), max(sm), min(i)" +
        ", max(l), min(d), max(d), min(ngay), max(ngay), max(stt)"
      checkWrite(options = Map("orc.stripe.size" -> "200000")) { (_, actual) =>
        withSQLConf("spark.sql.orc.aggregatePushdown" -> "true",
          "spark.sql.sources.useV1SourceList" -> "") {
          checkAnswer(spark.read.orc(actual).selectExpr(columns.split(", "): _*),
            spark.sql(s"select $columns from nguon").collect().toSeq)
        }
      }
    }
  }

  test("bảng có partition và giới hạn số dòng mỗi file") {
    withZone("UTC") {
      createSource()
      checkWrite(
        query = s"$Source order by p, stt",
        options = Map("maxRecordsPerFile" -> "4000"),
        partitionBy = Seq("p"))()
      checkWrite(options = Map("maxRecordsPerFile" -> "7000"))()
    }
  }

  test("không có dòng nào vẫn ra file đọc được") {
    withZone("UTC") {
      createSource()
      checkWrite(query = "select * from nguon where stt < 0")()
    }
  }

  test("ghi bảng có bucket") {
    withZone("UTC") {
      createSource()
      withTable("orc_spark", "orc_rust") {
        Seq(false -> "orc_spark", true -> "orc_rust").foreach { case (engine, table) =>
          withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
            val writer = spark.sql(Source).write.format("orc").bucketBy(4, "stt")
            assert(usedNative(writer.saveAsTable(table)) == engine)
          }
        }
        withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
          checkAnswer(spark.table("orc_rust"), spark.table("orc_spark").collect().toSeq)
          checkAnswer(spark.table("orc_rust").where("stt = 77"),
            spark.table("orc_spark").where("stt = 77").collect().toSeq)
        }
      }
    }
  }

  test("tuỳ chọn chưa hỗ trợ thì Spark ghi") {
    withZone("UTC") {
      createSource()
      Seq("orc.bloom.filter.columns" -> "stt", "orc.dictionary.key.threshold" -> "0.5")
        .foreach { option =>
        checkWrite(options = Map(option), native = false)()
      }
    }
  }
}
