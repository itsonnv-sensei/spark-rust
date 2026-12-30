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
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.execution.{CommandResultExec, QueryExecution, SparkPlan}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.util.Utils

/** So cây thư mục, footer và dữ liệu của hai lần ghi bằng Spark và bằng Rust. */
abstract class ParquetWriteComparison extends NativeEngineTestBase {

  // Spark ghi dòng này khi task ghi file bị lỗi
  override protected def expectedErrors: Set[String] = Set("Aborting task")

  /** Chạy `action` và trả các kế hoạch đã chạy cùng lỗi nếu có. */
  protected def capture(action: => Unit): (Seq[SparkPlan], Option[Throwable]) = {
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

  protected def nodes(plans: Seq[SparkPlan]): Seq[SparkPlan] = plans.flatMap { plan =>
    collectWithSubqueries(plan) {
      case command: CommandResultExec => collect(command.commandPhysicalPlan) { case p => p }
      case p => Seq(p)
    }.flatten
  }

  protected def assertNativeWrite(plans: Seq[SparkPlan]): Unit = {
    val writers = nodes(plans).collect { case w: NativeWriteFilesExec => w }
    assert(writers.nonEmpty, s"Không ghi bằng Rust:\n${plans.mkString("\n")}")
    assert(writers.flatMap(Fallback.of).isEmpty, writers.flatMap(Fallback.of))
  }

  private def files(dir: File): Seq[File] =
    Option(dir.listFiles()).toSeq.flatten.flatMap { file =>
      if (file.isDirectory) files(file) else Seq(file)
    }.filter(_.getName.endsWith(".parquet"))

  /** Khoá là đường dẫn tương đối đã bỏ mã job, giá trị là schema, metadata và số dòng. */
  protected def layout(dir: File): Map[String, Any] = files(dir).map { file =>
    val input = HadoopInputFile.fromPath(
      new Path(file.toURI), spark.sessionState.newHadoopConf())
    val footer = Utils.tryWithResource(ParquetFileReader.open(input))(_.getFooter)
    val name = dir.toURI.relativize(file.toURI).getPath
      .replaceAll("-[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", "")
    val blocks = footer.getBlocks.asScala.toSeq
    name -> ((
      footer.getFileMetaData.getSchema.toString.replace(" columnorder(TYPE_DEFINED_ORDER)", ""),
      footer.getFileMetaData.getKeyValueMetaData.asScala.toMap,
      blocks.map(_.getRowCount).sum))
  }.toMap

  /** Đọc bằng Spark thuần, xếp theo stt. Không có file thì Spark không suy ra được schema. */
  protected def rows(dir: File): Seq[String] = {
    var result: Seq[String] = Nil
    if (files(dir).nonEmpty) withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      result = spark.read.parquet(dir.getCanonicalPath).orderBy("stt").collect()
        .toSeq.map(_.toString)
    }
    result
  }

  protected def assertSame(actual: File, expected: File): Unit = {
    assert(layout(actual) == layout(expected))
    assert(rows(actual) == rows(expected))
  }

  /** Ghi hai lần bằng DataFrameWriter, bản engine phải dùng Rust và giống bản Spark. */
  protected def checkWrite(
      query: String,
      partitions: Seq[String] = Nil,
      options: Map[String, String] = Map.empty): Unit = {
    withTempPath { expected =>
      withTempPath { actual =>
        def write(dir: File): Unit = {
          val writer = spark.sql(query).write.options(options)
          val partitioned = if (partitions.isEmpty) writer else writer.partitionBy(partitions: _*)
          partitioned.parquet(dir.getCanonicalPath)
        }
        withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
          write(expected)
        }
        withSQLConf(NativeEngineConf.ENABLED.key -> "true") {
          val (plans, failure) = capture(write(actual))
          failure.foreach(e => throw e)
          assertNativeWrite(plans)
        }
        assertSame(actual, expected)
      }
    }
  }
}

/** Ghi Parquet chia theo cột partition. */
class ParquetPartitionWriteSuite extends ParquetWriteComparison {

  private def createSource(): Unit = createData("nguon",
    """select id as stt
      |  , element_at(array('a/b', 'c=d', 'e%f', 'g:h', 'có dấu cách', '', null, 'x#y')
      |      , cast(id % 8 as int) + 1) as chuoi
      |  , date_add(date'2024-01-01', cast(id % 3 as int)) as ngay
      |  , cast(id % 4 as int) as so
      |  , cast(id % 3 - 1 as decimal(20, 3)) as tien
      |  , timestamp'2024-01-01 10:20:30.5' + make_dt_interval(0, cast(id % 2 as int)) as gio
      |  , id % 2 = 0 as co
      |  , case when id % 5 = 0 then null else concat('giá trị ', id) end as v
      |  , cast(id % 2 as double) as thuc
      |from range(0, 600)""".stripMargin)

  private val Columns = "select stt, v, chuoi, ngay, so, tien, gio, co from nguon where stt >= 0"

  test("từng kiểu cột partition") {
    createSource()
    Seq("chuoi", "ngay", "so", "tien", "gio", "co").foreach { column =>
      withClue(s"cột $column: ") {
        checkWrite(Columns, Seq(column))
      }
    }
  }

  test("nhiều cột partition, maxRecordsPerFile và row group nhỏ") {
    createSource()
    checkWrite(Columns, Seq("so", "chuoi", "ngay"))
    checkWrite(Columns, Seq("so", "chuoi"), Map("maxRecordsPerFile" -> "7"))
    checkWrite(Columns, Seq("ngay"), Map("parquet.block.size" -> "1024"))
  }

  test("không có dòng nào thì không có file dữ liệu") {
    createSource()
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      checkWrite("select stt, v, so from nguon where stt < 0", Seq("so"))
    }
  }

  test("insert overwrite với partition tĩnh, động và cả hai") {
    createSource()
    Seq("static", "dynamic").foreach { mode =>
      withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> mode) {
        withTable("dich_spark", "dich_rust") {
          val tables = Seq("dich_spark" -> "false", "dich_rust" -> "true")
          tables.foreach { case (table, engine) =>
            spark.sql(s"create table $table (stt bigint, v string, p string, q int) " +
              "using parquet partitioned by (p, q)")
            withSQLConf(NativeEngineConf.ENABLED.key -> engine) {
              val statements = Seq(
                s"insert into $table select stt, v, chuoi, so from nguon",
                s"insert overwrite table $table partition (p = 'moi', q) " +
                  "select stt, v, so from nguon where stt % 2 = 0",
                s"insert overwrite table $table partition (p = 'a/b', q = 1) " +
                  "select stt, v from nguon where stt % 3 = 0",
                s"insert overwrite table $table " +
                  "select stt, v, chuoi, so from nguon where stt < 100")
              statements.foreach { statement =>
                val (plans, failure) = capture(spark.sql(statement).collect())
                failure.foreach(e => throw e)
                if (engine == "true") {
                  assertNativeWrite(plans)
                }
              }
            }
          }
          def location(table: String): File = new File(
            spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location)
          withClue(s"chế độ $mode: ") {
            assertSame(location("dich_rust"), location("dich_spark"))
          }
        }
      }
    }
  }

  test("cột partition số thực và writer đồng thời thì Spark ghi") {
    createSource()
    def check(partition: String): Unit = withTempPath { dir =>
      withSQLConf(NativeEngineConf.ENABLED.key -> "true") {
        val writer = spark.sql("select stt, v, so, thuc from nguon").write
        val (plans, failure) =
          capture(writer.partitionBy(partition).parquet(dir.getCanonicalPath))
        failure.foreach(e => throw e)
        assert(!nodes(plans).exists(_.isInstanceOf[NativeWriteFilesExec]))
      }
      assert(rows(dir).size == 600)
    }
    check("thuc")
    withSQLConf(SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "2") {
      check("so")
    }
  }
}
