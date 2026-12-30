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

import org.apache.spark.sql.execution.{CommandResultExec, QueryExecution, SparkPlan}
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.util.Utils

/** Phần dùng chung của các test ghi rồi đọc lại file. */
trait FileRoundTripTestBase extends ParquetTestBase {

  // Spark ghi dòng này khi task ghi file bị lỗi
  override protected def expectedErrors: Set[String] = Set("Aborting task")

  /** Chạy câu ghi, trả true khi engine là bên ghi. */
  protected def wroteNatively(action: => Unit): Boolean = {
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

  /** Ghi `query` bằng Spark rồi bằng engine, `verify` chạy khi đã tắt engine. */
  protected def checkWrite(query: String, format: String)(
      verify: (String, String) => Unit): Unit = withTempPath { expected =>
    withTempPath { actual =>
      Seq(expected -> false, actual -> true).foreach { case (dir, engine) =>
        withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
          val writer = spark.sql(query).write.format(format)
          val native = wroteNatively(writer.save(dir.getCanonicalPath))
          assert(native == engine, s"Sai bên ghi $format, engine=$engine")
        }
      }
      withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        verify(expected.getCanonicalPath, actual.getCanonicalPath)
      }
    }
  }

  /** Hai thư mục phải cho cùng các dòng khi đọc bằng một định dạng. */
  protected def sameFileRows(format: String)(expected: String, actual: String): Unit = {
    def read(dir: String) = spark.read.format(format).load(dir)
    checkAnswer(read(actual), read(expected).collect().toSeq)
  }

  /** Schema và metadata của từng file Parquet trong thư mục, theo thứ tự tên. */
  protected def parquetFooters(dir: String): Seq[(String, Map[String, String])] =
    new File(dir).listFiles().toSeq.filter(_.getName.endsWith(".parquet")).sortBy(_.getName)
      .map { file =>
        val input =
          HadoopInputFile.fromPath(new Path(file.toURI), spark.sessionState.newHadoopConf())
        val footer = Utils.tryWithResource(ParquetFileReader.open(input))(_.getFooter)
        val metadata = footer.getFileMetaData
        val schema = metadata.getSchema.toString.replace(" columnorder(TYPE_DEFINED_ORDER)", "")
        schema -> metadata.getKeyValueMetaData.asScala.toMap
      }
}
