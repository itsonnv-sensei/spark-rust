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

import java.util.Locale
import java.util.concurrent.atomic.AtomicInteger

import scala.util.Try
import scala.util.control.NonFatal

import org.apache.spark.SparkConf
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.{SparkSession, SQLQueryTestSuite}
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate,
  SparkListenerSQLExecutionStart}
import org.apache.spark.sql.internal.StaticSQLConf

/**
 * Chạy các file SQL có sẵn của Spark khi bật engine rồi so với file kết quả chuẩn của Spark.
 *
 * Chỉ chạy file có tên khớp `spark.nativeEngine.test.sqlFiles`. File cũng hỏng khi tắt engine
 * thì được tính là bỏ qua.
 */
class SqlFileSuite extends SQLQueryTestSuite {

  private val nativeQueries = new AtomicInteger()
  private var executedFiles = 0

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(StaticSQLConf.SPARK_SESSION_EXTENSIONS.key, NativeEngineConf.EXTENSIONS_CLASS)
    .set(NativeEngineConf.LIBRARY_PATH.key, sys.props("spark.nativeEngine.test.library"))

  // Tài nguyên test của Spark nằm trong file jar, mà Spark không đọc được dữ liệu trong jar
  override protected def testFile(fileName: String): String =
    getWorkspaceFilePath("sql", "core", "src", "test", "resources", fileName).toUri.toString

  // Các file này in cả kế hoạch vật lý, trong đó tên toán tử đương nhiên khác Spark
  override protected def ignoreList: Set[String] = super.ignoreList + "explain"

  // Câu EXPLAIN in tên toán tử vật lý nên tắt engine, các câu khác trong file vẫn chạy bằng Rust
  override protected def getNormalizedQueryExecutionResult(
      session: SparkSession, sql: String): (String, Seq[String]) = {
    val key = NativeEngineConf.ENABLED.key
    if (sql.trim.toLowerCase(Locale.ROOT).startsWith("explain")) {
      val enabled = session.conf.get(key)
      session.conf.set(key, "false")
      try super.getNormalizedQueryExecutionResult(session, sql)
      finally session.conf.set(key, enabled)
    } else {
      super.getNormalizedQueryExecutionResult(session, sql)
    }
  }

  // Lọc lúc đăng ký test chứ không lọc danh sách, vì file có dòng IMPORT còn tra file khác ở đó
  override protected def createScalaTestCase(testCase: TestCase): Unit = {
    val wanted = sys.props.get("spark.nativeEngine.test.sqlFiles").filter(_.nonEmpty).map(_.r)
    // Các file này khởi động Python hoặc lệnh ngoài, engine Rust không tham gia phần đó
    val external = "(udf|udaf|udtf)/|transform\\.sql".r
    // Test loại analyzer dừng trước bước lập kế hoạch vật lý nên engine không tham gia
    if (!testCase.isInstanceOf[AnalyzerTest] && external.findPrefixOf(testCase.name).isEmpty &&
        wanted.exists(_.findPrefixOf(testCase.name).isDefined)) {
      super.createScalaTestCase(testCase)
    }
  }

  override protected def runQueriesWithSparkConfigDimensions(
      queries: Seq[String],
      testCase: TestCase,
      sparkConfigSet: Array[(String, String)],
      sparkConfigDims: Seq[Seq[(String, String)]]): Unit = {
    def run(engine: Boolean): Unit = super.runQueriesWithSparkConfigDimensions(queries, testCase,
      sparkConfigSet :+ (NativeEngineConf.ENABLED.key -> engine.toString), sparkConfigDims)

    executedFiles += 1
    try run(engine = true) catch {
      case NonFatal(e) =>
        Try(run(engine = false)).failed.foreach { baseline =>
          cancel(s"Tắt engine cũng hỏng: ${baseline.getMessage}")
        }
        throw e
    }
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sparkContext.addSparkListener(new SparkListener {
      private def count(plan: SparkPlanInfo): Unit =
        if (hasNative(plan)) nativeQueries.incrementAndGet()

      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case start: SparkListenerSQLExecutionStart => count(start.sparkPlanInfo)
        case update: SparkListenerSQLAdaptiveExecutionUpdate => count(update.sparkPlanInfo)
        case _ =>
      }
    })
  }

  private def hasNative(plan: SparkPlanInfo): Boolean =
    plan.simpleString.startsWith("Native") || plan.children.exists(hasNative)

  // Engine tự quay về Spark, nên test xanh chưa chứng tỏ Rust đã chạy
  override def afterAll(): Unit = {
    try {
      spark.sparkContext.listenerBus.waitUntilEmpty()
      logWarning(s"$nativeQueries kế hoạch có toán tử Rust trong $executedFiles file SQL")
      assert(executedFiles == 0 || nativeQueries.get() > 0, "Không câu nào chạy bằng Rust")
    } finally {
      super.afterAll()
    }
  }
}
