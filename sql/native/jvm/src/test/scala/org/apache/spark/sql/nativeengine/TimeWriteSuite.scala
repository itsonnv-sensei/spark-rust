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

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path
import org.apache.orc.{OrcFile, TypeDescription}
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile

import org.apache.spark.sql.execution.{CommandResultExec, QueryExecution, SparkPlan}
import org.apache.spark.sql.util.QueryExecutionListener

/** Ghi TIME vào Parquet và ORC bằng Rust, so schema và dữ liệu với bản Spark ghi. */
class TimeWriteSuite extends NativeEngineTestBase {

  private val Source = "select * from thoi_gian where stt >= 0"

  // time(0), time(3) và time(6) lưu micro giây, time(9) giữ cả nano giây
  private def createSource(): Unit = createData("thoi_gian",
    """with goc as (
      |  select id as stt
      |    , case when id % 7 = 0 then null
      |        else make_time(cast(id % 24 as int), cast(id * 7 % 60 as int),
      |          cast((id * 1000037 % 60000000) / 1000000 as decimal(16, 6))) end as gio
      |  from range(0, 3000)
      |)
      |select stt
      |  , gio
      |  , cast(gio as time(0)) as giay
      |  , cast(gio as time(3)) as mili
      |  , case when stt = 1 then cast('23:59:59.999999999' as time(9))
      |         else cast(gio as time(9)) end as nano
      |  , array(gio, null) as a
      |  , struct(cast(gio as time(0)) as x, cast(gio as time(9)) as y) as st
      |  , map(concat('k', stt % 3), cast(gio as time(3))) as m
      |from goc""".stripMargin, 1)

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

  /** Schema và metadata của Spark trong footer Parquet. */
  private def parquetFooter(file: File): (String, Map[String, String]) = {
    val input = HadoopInputFile.fromPath(
      new Path(file.toURI), spark.sessionState.newHadoopConf())
    val reader = ParquetFileReader.open(input)
    try {
      val meta = reader.getFooter.getFileMetaData
      val own = meta.getKeyValueMetaData.asScala.toMap
        .filter { case (key, _) => key.startsWith("org.apache.spark") }
      // parquet-java ghi thứ tự cột khác nên bỏ chú thích này như ParquetWriteSuite
      (meta.getSchema.toString.replace(" columnorder(TYPE_DEFINED_ORDER)", ""), own)
    } finally {
      reader.close()
    }
  }

  /** Cây kiểu kèm thuộc tính, toString của TypeDescription không in thuộc tính. */
  private def orcTypes(schema: TypeDescription): String = {
    val attributes = schema.getAttributeNames.asScala
      .map(name => s"$name=${schema.getAttributeValue(name)}")
      .mkString("[", ",", "]")
    val children = Option(schema.getChildren)
      .fold("")(_.asScala.map(orcTypes).mkString("(", ",", ")"))
    s"${schema.getCategory}$attributes$children"
  }

  private def orcFooter(file: File): (String, String) = {
    val options = OrcFile.readerOptions(spark.sessionState.newHadoopConf())
    val reader = OrcFile.createReader(new Path(file.toURI), options)
    try {
      (reader.getSchema.toString, orcTypes(reader.getSchema))
    } finally {
      reader.close()
    }
  }

  /** Ghi bằng Spark và bằng engine, rồi để `verify` xem hai thư mục khi đã tắt engine. */
  private def checkWrite(format: String, options: Map[String, String])(
      verify: (String, String) => Unit): Unit = {
    withTempDir { root =>
      val dirs = Seq(false, true).map { engine =>
        val dir = new File(root, engine.toString).getCanonicalPath
        withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
          val writer = spark.sql(Source).write.format(format).options(options)
          assert(usedNative(writer.save(dir)) == engine, s"Sai đường ghi $format")
        }
        dir
      }
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        val written = spark.read.format(format).load(dirs.last)
        checkAnswer(written, spark.read.format(format).load(dirs.head).collect().toSeq)
        checkAnswer(written, spark.sql(Source).collect().toSeq)
        verify(dirs.head, dirs.last)
      }
    }
  }

  test("Parquet ghi TIME với đúng đơn vị, chú thích và metadata") {
    createSource()
    Seq("uncompressed", "snappy").foreach { codec =>
      checkWrite("parquet", Map("compression" -> codec)) { (expected, actual) =>
        val wanted = dataFiles(new File(expected)).map(parquetFooter)
        assert(dataFiles(new File(actual)).map(parquetFooter) == wanted)
        Seq("gio > time'12:00:00'", "giay = time'01:07:01'", "nano >= time'23:59:59'")
          .foreach { condition =>
            checkAnswer(spark.read.parquet(actual).where(condition),
              spark.read.parquet(expected).where(condition).collect().toSeq)
          }
      }
    }
  }

  test("ORC ghi TIME là LONG kèm thuộc tính kiểu") {
    createSource()
    Seq("none", "zstd").foreach { codec =>
      checkWrite("orc", Map("compression" -> codec)) { (expected, actual) =>
        val wanted = dataFiles(new File(expected)).map(orcFooter)
        assert(dataFiles(new File(actual)).map(orcFooter) == wanted)
      }
    }
  }
}
