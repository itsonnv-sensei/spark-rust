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
import java.util.Arrays

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.avro.file.DataFileReader
import org.apache.avro.generic.GenericDatumReader

import org.apache.spark.sql.execution.{CommandResultExec, QueryExecution, SparkPlan}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.util.QueryExecutionListener

/** Ghi Avro bằng Rust rồi so với bản Spark ghi: từng byte khi không nén, dữ liệu khi có nén. */
class AvroWriteSuite extends NativeEngineTestBase {

  // Tên ngắn avro không đăng ký trong classpath của test
  private val Format = "org.apache.spark.sql.avro.AvroFileFormat"
  private val Source = "select * from nguon where stt >= 0"
  private val Plain = Map("compression" -> "uncompressed")
  private val Uuid = "[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"

  override protected def expectedErrors: Set[String] = Set("Aborting task")

  private def createSource(): Unit = createData("nguon",
    """select id as stt
      |  , id % 2 = 0 as b
      |  , cast(id % 100 as tinyint) as t
      |  , cast(id % 30000 as smallint) as sm
      |  , cast(id div 7 as int) - 100 as i
      |  , case when id % 9 = 0 then null else id * 1000000000 end as l
      |  , case when id % 7 = 0 then cast('NaN' as float)
      |         when id % 7 = 1 then cast('-0.0' as float)
      |         else cast(id / 3 as float) end as f
      |  , id * 1.0e20 / 7 as d
      |  , cast(id % 90000 - 2500 as decimal(7, 2)) as d1
      |  , cast(id - 2500 as decimal(38, 18)) / 10000000000 as d2
      |  , date_from_unix_date(cast(id * 20 - 10000 as int)) as ngay
      |  , timestamp'1960-01-01 00:00:00.000456' + make_dt_interval(0, 0, 0, id * 90001) as ts
      |  , timestamp_ntz'1969-12-31 23:59:59.999999' + make_dt_interval(0, 0, 0, id) as ntz
      |  , case when id % 5 = 0 then null
      |         when id % 500 = 1 then repeat('é', 700)
      |         else concat('chuỗi ', id) end as c
      |  , cast(concat('b', id % 30) as binary) as bin
      |  , make_ym_interval(0, cast(id % 100 as int)) as ym
      |  , make_dt_interval(0, 0, 0, id) as dt
      |  , make_time(cast(id % 24 as int), cast(id % 60 as int),
      |      cast((id % 60000000) / 1000000 as decimal(16, 6))) as gio
      |  , case when id % 11 = 0 then null else array(cast(id as int), null) end as a
      |  , map_from_arrays(array('e', 'b', 'a', concat('k', id % 5)), array(1, null, 3, 4)) as m
      |  , map_from_entries(transform(sequence(0, cast(id % 40 as int)),
      |      x -> struct(concat('khoá', x), x))) as nhieu
      |  , case when id % 13 = 0 then null
      |         else struct(cast(id as int) as x, concat('s', id % 4) as y) end as st
      |  , array(struct(cast(id % 3 as int) as x,
      |      array(cast(id as decimal(20, 4))) as y)) as long_nhau
      |  , cast(null as int) as rong
      |  , cast(id % 3 as int) as p
      |from range(0, 5000)""".stripMargin, 1)

  /** Chạy câu ghi, trả true khi có toán tử ghi của engine không phải quay về Spark. */
  private def usedNative(action: => Unit): Boolean = {
    val plans = mutable.ArrayBuffer.empty[SparkPlan]
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, duration: Long): Unit =
        plans.synchronized(plans += qe.executedPlan)

      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit =
        plans.synchronized(plans += qe.executedPlan)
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

  /** Xếp theo đường dẫn đã bỏ mã ngẫu nhiên của job để ghép từng cặp file. */
  private def sortedFiles(dir: String): Seq[File] =
    dataFiles(new File(dir)).sortBy(_.getPath.stripPrefix(dir).replaceAll(Uuid, ""))

  /** Nội dung file khi thay marker ngẫu nhiên, là 16 byte cuối, bằng số 0. */
  private def withoutMarker(file: File): Array[Byte] = {
    val bytes = Files.readAllBytes(file.toPath)
    val marker = bytes.takeRight(16)
    val out = bytes.clone()
    var i = 0
    while (i + 16 <= bytes.length) {
      if (Arrays.equals(bytes, i, i + 16, marker, 0, 16)) {
        Arrays.fill(out, i, i + 16, 0.toByte)
        i += 16
      } else {
        i += 1
      }
    }
    out
  }

  /** Schema và metadata trong tiêu đề. */
  private def headerOf(file: File): (String, Map[String, String]) = {
    val reader = new DataFileReader[AnyRef](file, new GenericDatumReader[AnyRef]())
    try {
      val meta = reader.getMetaKeys.asScala.map(key => key -> reader.getMetaString(key)).toMap
      (reader.getSchema.toString, meta)
    } finally {
      reader.close()
    }
  }

  private def sameBytes(expected: String, actual: String): Unit = {
    sortedFiles(expected).zip(sortedFiles(actual)).foreach { case (wanted, written) =>
      assert(Arrays.equals(withoutMarker(written), withoutMarker(wanted)),
        s"Khác byte ở ${written.getName}")
    }
  }

  private def sameContent(expected: String, actual: String): Unit = {
    sortedFiles(expected).zip(sortedFiles(actual)).foreach { case (wanted, written) =>
      assert(headerOf(written) == headerOf(wanted))
    }
    checkAnswer(spark.read.format(Format).load(actual),
      spark.read.format(Format).load(expected).collect().toSeq)
  }

  /** Ghi bằng Spark và bằng engine, rồi để `verify` đọc hai thư mục khi đã tắt engine. */
  private def checkWrite(
      query: String = Source,
      options: Map[String, String] = Plain,
      partitionBy: Seq[String] = Nil,
      confs: Seq[(String, String)] = Nil,
      native: Boolean = true)(verify: (String, String) => Unit = sameBytes): Unit = {
    withTempDir { root =>
      val dirs = Seq(false, true).map { engine =>
        val dir = new File(root, engine.toString).getCanonicalPath
        withSQLConf(confs :+ (NativeEngineConf.ENABLED.key -> engine.toString): _*) {
          val writer = spark.sql(query).write.format(Format).options(options)
          val target = if (partitionBy.isEmpty) writer else writer.partitionBy(partitionBy: _*)
          val used = usedNative(target.save(dir))
          assert(used == (engine && native), s"Sai đường ghi với options $options")
        }
        dir
      }
      assert(sortedFiles(dirs.head).size == sortedFiles(dirs.last).size)
      assert(sortedFiles(dirs.head).map(_.getName.replaceAll(Uuid, "")) ==
        sortedFiles(dirs.last).map(_.getName.replaceAll(Uuid, "")))
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        verify(dirs.head, dirs.last)
      }
    }
  }

  test("mọi kiểu ghi không nén giống Spark từng byte") {
    createSource()
    checkWrite()()
  }

  test("ba kiểu nén đọc lại giống bản Spark ghi") {
    createSource()
    Seq(
      ("snappy", Nil),
      ("deflate", Nil),
      ("deflate", Seq(SQLConf.AVRO_DEFLATE_LEVEL.key -> "9")),
      ("zstandard", Nil),
      ("zstandard", Seq(SQLConf.AVRO_ZSTANDARD_LEVEL.key -> "19"))).foreach {
      case (codec, confs) =>
        checkWrite(options = Map("compression" -> codec), confs = confs)(sameContent)
    }
  }

  test("tên record, namespace và khối nhỏ vẫn giống từng byte") {
    createSource()
    checkWrite(options = Plain ++ Map(
      "recordName" -> "banGhi",
      "recordNamespace" -> "vn.thu",
      "avro.mapred.sync.interval" -> "64"))()
  }

  test("bảng có partition và giới hạn số dòng mỗi file") {
    createSource()
    checkWrite(
      query = s"$Source order by p, stt",
      options = Plain + ("maxRecordsPerFile" -> "700"),
      partitionBy = Seq("p"))()
    checkWrite(options = Plain + ("maxRecordsPerFile" -> "1300"))()
  }

  test("không có dòng nào vẫn ra file chỉ có tiêu đề") {
    createSource()
    checkWrite(
      query = "select * from nguon where stt < 0",
      confs = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"))()
  }

  test("ghi bảng có bucket") {
    createSource()
    // Spark không đọc lại được bảng Avro có TINYINT, SMALLINT
    val query = "select stt, i, l, d, d1, ngay, ts, c, bin, st from nguon where stt >= 0"
    withTable("avro_spark", "avro_rust") {
      Seq(false -> "avro_spark", true -> "avro_rust").foreach { case (engine, table) =>
        withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
          val writer = spark.sql(query).write.format(Format).bucketBy(4, "stt")
          assert(usedNative(writer.saveAsTable(table)) == engine)
        }
      }
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        checkAnswer(spark.table("avro_rust"), spark.table("avro_spark").collect().toSeq)
        checkAnswer(spark.table("avro_rust").where("stt = 77"),
          spark.table("avro_spark").where("stt = 77").collect().toSeq)
      }
    }
  }

  test("ngày quá cũ ở chế độ EXCEPTION báo lỗi như Spark") {
    createSource()
    val query = "select if(stt = 7, date'1500-01-01', ngay) as ngay from nguon where stt >= 0"
    withTempDir { root =>
      val outcomes = Seq(false, true).map { engine =>
        val dir = new File(root, engine.toString).getCanonicalPath
        withSQLConf(
          NativeEngineConf.ENABLED.key -> engine.toString,
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.AVRO_REBASE_MODE_IN_WRITE.key -> "EXCEPTION") {
          var outcome: Outcome = null
          val used = usedNative {
            outcome = outcomeOf {
              spark.sql(query).write.format(Format).save(dir)
              Nil
            }
          }
          assert(used == engine)
          outcome
        }
      }
      assert(outcomes.head.isInstanceOf[Failure])
      assert(outcomes.head == outcomes.last)
    }
  }

  test("phần chưa hỗ trợ thì Spark ghi") {
    createSource()
    checkWrite(options = Map("compression" -> "bzip2"), native = false)(sameContent)
    val schema = """{"type":"record","name":"topLevelRecord",
      |"fields":[{"name":"stt","type":["long","null"]}]}""".stripMargin
    checkWrite(
      query = "select stt from nguon where stt >= 0",
      options = Plain + ("avroSchema" -> schema),
      native = false)()
    checkWrite(
      confs = Seq(SQLConf.AVRO_REBASE_MODE_IN_WRITE.key -> "LEGACY"),
      native = false)(sameContent)
    checkWrite(
      confs = Seq(NativeEngineConf.AVRO_WRITE_ENABLED.key -> "false"),
      native = false)()
  }
}
