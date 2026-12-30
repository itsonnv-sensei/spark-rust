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

import org.apache.spark.sql.execution.{CommandResultExec, SparkPlan}
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.util.QueryExecutionListener

/** Phần dùng chung: chạy câu ghi, lấy kế hoạch và đọc lại từng file. */
trait WriteComparison extends NativeEngineTestBase {

  /** Chạy câu ghi khi bật engine và trả các nút của kế hoạch đã chạy. */
  protected def writeNodes(action: => Unit): Seq[SparkPlan] = {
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
    }
  }

  protected def assertNativeWrite(nodes: Seq[SparkPlan]): Unit = {
    val writers = nodes.collect { case w: NativeWriteFilesExec => w }
    assert(writers.nonEmpty, s"Không ghi bằng Rust:\n${nodes.mkString("\n")}")
    assert(writers.flatMap(Fallback.of).isEmpty, writers.flatMap(Fallback.of))
  }

  /** Đường dẫn đã bỏ mã job của từng file và các dòng của nó theo đúng thứ tự trong file. */
  protected def filesOf(root: File): Map[String, Seq[String]] = {
    def walk(file: File): Seq[File] =
      if (file.isDirectory) file.listFiles().toSeq.flatMap(walk) else Seq(file)
    var result: Map[String, Seq[String]] = Map.empty
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      result = walk(root).filter(_.getName.endsWith(".parquet")).map { file =>
        val name = root.toURI.relativize(file.toURI).getPath
          .replaceAll("-[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", "")
        name -> spark.read.parquet(file.getCanonicalPath).collect().toSeq.map(_.toString)
      }.toMap
    }
    result
  }
}

/** Ghi Parquet khi con của nút ghi là toán tử Spark trả dòng. */
class RowSourceWriteSuite extends WriteComparison {

  private val MinBytes = NativeEngineConf.PARQUET_WRITE_ROW_SOURCE_MIN_BYTES.key

  private def checkRowWrite(query: String): Unit = {
    withTempPath { expected =>
      withTempPath { actual =>
        withSQLConf(MinBytes -> "0") {
          withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
            spark.sql(query).write.parquet(expected.getCanonicalPath)
          }
          assertNativeWrite(writeNodes {
            spark.sql(query).write.parquet(actual.getCanonicalPath)
          })
        }
        assert(filesOf(actual) == filesOf(expected))
      }
    }
  }

  private def createSource(): Unit = createData("nguon",
    """select id
      |  , case when id % 5 = 0 then null else concat('chuỗi ', id) end as c
      |  , case when id % 7 = 0 then cast('NaN' as double)
      |         when id % 7 = 1 then cast('-0.0' as double) else id * 0.5D end as d
      |  , cast(id as decimal(30, 5)) as m
      |  , array(id, null) as a
      |  , map(cast(id as string), id) as mp
      |  , named_struct('x', id, 'y', cast(null as int)) as st
      |from range(0, 500)""".stripMargin)

  test("đọc từ RDD có sẵn") {
    createSource()
    checkRowWrite("select * from nguon")
  }

  test("đọc từ range") {
    checkRowWrite("select * from range(0, 5000, 1, 3)")
  }

  test("đọc từ LocalTableScan và partition rỗng") {
    checkRowWrite("select * from values (1, 'a'), (2, null) as t(i, s)")
    checkRowWrite("select * from range(0, 2, 1, 5)")
  }

  test("dữ liệu nhỏ hơn ngưỡng thì Spark ghi") {
    withTempPath { dir =>
      val nodes = writeNodes {
        spark.sql("select * from range(0, 10)").write.parquet(dir.getCanonicalPath)
      }
      assert(!nodes.exists(_.isInstanceOf[NativeWriteFilesExec]))
      assert(nodes.flatMap(Fallback.of).exists(_.reason == FallbackReason.OPERATOR))
    }
  }
}
