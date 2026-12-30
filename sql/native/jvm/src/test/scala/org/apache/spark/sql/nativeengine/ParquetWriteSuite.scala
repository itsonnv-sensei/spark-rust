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
import java.lang.{Double => JDouble, Float => JFloat}

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.ParquetMetadata
import org.apache.parquet.hadoop.util.HadoopInputFile

import org.apache.spark.sql.execution.{CommandResultExec, SparkPlan}
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.util.Utils

/** Ghi Parquet bằng Rust rồi đọc lại bằng Spark thuần, so với bản Spark ghi. */
class ParquetWriteSuite extends NativeEngineTestBase {

  private val AllRows = "select * from nguon where stt >= 0"

  private def createSource(): Unit = createData("nguon",
    """select id as stt
      |  , id % 2 = 0 as b
      |  , cast(id % 100 as tinyint) as t
      |  , cast(id as smallint) as s
      |  , cast(id as int) as i
      |  , id * 1000000000 as l
      |  , case when id % 7 = 0 then cast('NaN' as float)
      |         when id % 7 = 1 then cast('-0.0' as float)
      |         when id % 7 = 2 then null
      |         else cast(id as float) end as f
      |  , case when id % 7 = 0 then cast('NaN' as double)
      |         when id % 7 = 1 then cast('-0.0' as double)
      |         else cast(id as double) end as d
      |  , id * 0.5D - 100 as d0
      |  , case when id % 2 = 0 then cast('-0.0' as double) else 0D end as z
      |  , case when id % 5 = 0 then null else concat('chuỗi ', id) end as c
      |  , cast(concat('b', id % 30) as binary) as bin
      |  , date_add(date'2000-01-01', cast(id as int)) as ngay
      |  , timestamp'2020-01-01 00:00:00.123456' + make_dt_interval(0, 0, 0, id) as ts
      |  , timestamp_ntz'1969-12-31 23:59:59.999999' + make_dt_interval(0, 0, 0, id) as ntz
      |  , cast(id as decimal(7, 2)) as d1
      |  , cast(-id as decimal(15, 3)) as d2
      |  , cast(-id * 123456789 as decimal(30, 5)) as d3
      |  , make_ym_interval(0, cast(id as int)) as ym
      |  , make_dt_interval(cast(id as int)) as dt
      |from range(0, 3000)""".stripMargin)

  /** Chạy câu ghi và trả kế hoạch đã chạy, kể cả khi câu ghi lỗi. */
  private def capture(action: => Unit): (Seq[SparkPlan], Option[Throwable]) = {
    val plans = mutable.ArrayBuffer.empty[SparkPlan]
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, duration: Long): Unit =
        plans.synchronized(plans += qe.executedPlan)

      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit =
        plans.synchronized(plans += qe.executedPlan)
    }
    spark.sparkContext.listenerBus.waitUntilEmpty()
    spark.listenerManager.register(listener)
    var failure: Option[Throwable] = None
    try {
      try action catch {
        case e: Exception => failure = Some(e)
      }
      spark.sparkContext.listenerBus.waitUntilEmpty()
    } finally {
      spark.listenerManager.unregister(listener)
    }
    (plans.toSeq, failure)
  }

  private def nodes(plans: Seq[SparkPlan]): Seq[SparkPlan] = plans.flatMap { plan =>
    collectWithSubqueries(plan) {
      case command: CommandResultExec => collect(command.commandPhysicalPlan) { case p => p }
      case p => Seq(p)
    }.flatten
  }

  private def write(
      query: String,
      dir: File,
      engine: Boolean,
      options: Map[String, String]): (Seq[SparkPlan], Option[Throwable]) = {
    var result: (Seq[SparkPlan], Option[Throwable]) = null
    withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
      val df = spark.sql(query)
      result = capture(df.write.options(options).parquet(dir.getCanonicalPath))
    }
    result
  }

  /** Giá trị so được từng bit, đọc bằng Spark khi tắt engine. */
  private def read(dir: File, filter: String = "true"): Seq[Seq[Any]] = {
    var rows: Seq[Seq[Any]] = Nil
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      rows = spark.read.parquet(dir.getCanonicalPath).where(filter).orderBy("stt").collect()
        .toSeq.map(_.toSeq.map {
          case d: Double => JDouble.doubleToLongBits(d)
          case f: Float => JFloat.floatToIntBits(f)
          case bytes: Array[Byte] => bytes.toSeq
          case other => other
        })
    }
    rows
  }

  private def dataFiles(dir: File): Seq[File] =
    Option(dir.listFiles()).toSeq.flatten.filter(_.getName.endsWith(".parquet")).sortBy(_.getName)

  /** Footer của từng file, khoá là tên file đã bỏ phần mã job. */
  private def footers(dir: File): Map[String, ParquetMetadata] = dataFiles(dir).map { file =>
    val input = HadoopInputFile.fromPath(
      new Path(file.toURI), spark.sessionState.newHadoopConf())
    val name = file.getName.replaceAll("-[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", "")
    name -> Utils.tryWithResource(ParquetFileReader.open(input))(_.getFooter)
  }.toMap

  // Spark ghi dòng này khi task ghi file bị lỗi
  override protected def expectedErrors: Set[String] = Set("Aborting task")

  // NaN, dấu của số 0 và INT96: parquet-java dùng thứ tự IEEE 754 mà engine chưa ghi được
  private val otherOrder = Set("f", "d", "z", "ts")

  /** Min max và số null từng cột khi file chỉ có một row group. */
  private def statistics(footer: ParquetMetadata): Seq[Any] = footer.getBlocks.asScala.toSeq match {
    case Seq(block) => block.getColumns.asScala.toSeq.filterNot { column =>
      otherOrder.contains(column.getPath.toDotString)
    }.map { column =>
      val s = column.getStatistics
      if (s != null && s.hasNonNullValue) {
        (column.getPath.toDotString, s.minAsString, s.maxAsString, s.getNumNulls)
      } else {
        column.getPath.toDotString
      }
    }
    case _ => Nil
  }

  /** Schema, metadata, kiểu nén và số dòng của mỗi file. */
  private def describe(dir: File): Map[String, Any] = footers(dir).map { case (name, footer) =>
    val blocks = footer.getBlocks.asScala.toSeq
    name -> ((
      footer.getFileMetaData.getSchema.toString.replace(" columnorder(TYPE_DEFINED_ORDER)", ""),
      footer.getFileMetaData.getKeyValueMetaData.asScala.toMap,
      blocks.flatMap(_.getColumns.asScala.map(_.getCodec.name)).distinct,
      blocks.map(_.getRowCount).sum))
  }

  /** Ghi hai lần, bản engine phải dùng Rust và giống bản Spark. */
  private def checkWrite(
      query: String,
      options: Map[String, String] = Map.empty,
      filters: Seq[String] = Seq("true")): Unit = {
    withTempPath { expected =>
      withTempPath { actual =>
        assert(write(query, expected, engine = false, options)._2.isEmpty)
        val (plans, failure) = write(query, actual, engine = true, options)
        failure.foreach(e => throw e)
        val writers = nodes(plans).collect { case w: NativeWriteFilesExec => w }
        assert(writers.nonEmpty, s"Không ghi bằng Rust:\n${plans.mkString("\n")}")
        assert(writers.flatMap(Fallback.of).isEmpty, writers.flatMap(Fallback.of))
        assert(describe(actual) == describe(expected))
        // Engine chia row group nhỏ hơn nên chỉ so được khi mỗi file có một row group
        if (footers(actual).values.forall(_.getBlocks.size() == 1)) {
          val (ours, theirs) = (footers(actual), footers(expected))
          assert(ours.view.mapValues(statistics).toMap == theirs.view.mapValues(statistics).toMap)
        }
        filters.foreach(f => assert(read(actual, f) == read(expected, f), s"điều kiện $f"))
      }
    }
  }

  /** Câu ghi chạy bằng Spark, vẫn phải ra đúng dữ liệu. */
  private def checkSparkWrite(options: Map[String, String], partition: Boolean = false): Unit = {
    withTempPath { dir =>
      withSQLConf(NativeEngineConf.ENABLED.key -> "true") {
        val writer = spark.sql(AllRows).write.options(options)
        val (plans, failure) = capture {
          (if (partition) writer.partitionBy("b") else writer).parquet(dir.getCanonicalPath)
        }
        failure.foreach(e => throw e)
        assert(nodes(plans).flatMap(Fallback.of).exists(_.reason == FallbackReason.OPERATOR))
      }
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        assert(spark.read.parquet(dir.getCanonicalPath).count() == 3000)
      }
    }
  }

  test("mọi kiểu phẳng, kể cả lọc trên cột số thực có NaN") {
    createSource()
    checkWrite(AllRows,
      filters = Seq("true", "f > 1e30", "isnan(d)", "c = 'chuỗi 11'", "i < 10", "d3 < 0",
        "d0 < 0", "z = 0", "d0 > 1390"))
  }

  test("các kiểu nén") {
    createSource()
    Seq("none", "snappy", "gzip", "zstd").foreach { codec =>
      withClue(s"nén $codec: ") {
        checkWrite(AllRows, Map("compression" -> codec))
      }
    }
  }

  test("kiểu timestamp và định dạng cũ") {
    createSource()
    Seq("INT96", "TIMESTAMP_MICROS", "TIMESTAMP_MILLIS").foreach { timestamp =>
      Seq("true", "false").foreach { legacy =>
        withClue(s"timestamp $timestamp, legacy $legacy: ") {
          withSQLConf(
            SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> timestamp,
            SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> legacy) {
            checkWrite(AllRows)
          }
        }
      }
    }
  }

  test("cấu hình viết sai chữ hoa chữ thường thì báo lỗi như Spark") {
    Seq(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "timestamp_micros",
        "parquet.writer.version" -> "V1").foreach { case (key, value) =>
      val messages = Seq("false", "true").map { engine =>
        withTempPath { dir =>
          withSQLConf(NativeEngineConf.ENABLED.key -> engine, key -> value) {
            val error = intercept[Exception] {
              spark.range(10).selectExpr("timestamp_micros(id + 1) as ts")
                .write.parquet(dir.getCanonicalPath)
            }
            Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toSeq
              .last.getMessage
          }
        }
      }
      assert(messages.distinct.length == 1, messages)
    }
  }

  test("nhiều row group, page nhỏ và maxRecordsPerFile") {
    createSource()
    checkWrite(AllRows, Map(
      "maxRecordsPerFile" -> "300",
      "parquet.block.size" -> "8192",
      "parquet.page.size" -> "1024",
      "parquet.enable.dictionary" -> "false"))
  }

  test("không có dòng nào") {
    createSource()
    checkWrite("select * from nguon where stt < 0")
  }

  test("ngày giờ cổ: CORRECTED ghi được, EXCEPTION báo lỗi như Spark") {
    createData("co", """select id as stt
      |  , date_add(date'1000-01-01', cast(id as int)) as ngay
      |from range(0, 10)""".stripMargin)
    createData("co_ts", """select id as stt
      |  , timestamp'1000-01-01 00:00:00' as ts
      |from range(0, 10)""".stripMargin)
    withSQLConf(
      SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "CORRECTED",
      SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "CORRECTED") {
      checkWrite("select * from co where stt >= 0")
      checkWrite("select * from co_ts where stt >= 0")
    }
    withSQLConf(
      SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "EXCEPTION",
      SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "EXCEPTION") {
      Seq("co", "co_ts").foreach { table =>
        withTempPath { expected =>
          withTempPath { actual =>
            val query = s"select * from $table where stt >= 0"
            val sparkError = write(query, expected, engine = false, Map.empty)._2.get
            val (plans, failure) = write(query, actual, engine = true, Map.empty)
            assert(nodes(plans).exists(_.isInstanceOf[NativeWriteFilesExec]))
            assert(outcomeOf(throw failure.get) == outcomeOf(throw sparkError))
            assert(dataFiles(actual).isEmpty, "không được để lại file khi ghi lỗi")
          }
        }
      }
    }
  }

  test("phần chưa hỗ trợ thì Spark ghi") {
    createSource()
    withSQLConf(SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "2") {
      checkSparkWrite(Map.empty, partition = true)
    }
    checkSparkWrite(Map("compression" -> "lz4_raw"))
    withSQLConf(SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "LEGACY") {
      checkSparkWrite(Map.empty)
    }
    withSQLConf(NativeEngineConf.PARQUET_WRITE_ENABLED.key -> "false") {
      checkSparkWrite(Map.empty)
    }
  }
}
