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

import java.lang.{Double => JDouble, Float => JFloat}

import scala.concurrent.duration._
import scala.util.control.NonFatal

import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.Logger

import org.apache.spark.{SparkConf, SparkThrowable}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.internal.StaticSQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.util.Utils

/**
 * Khung test so engine với Spark. Kết quả đúng luôn lấy từ Spark khi tắt engine, không viết tay.
 *
 * Mọi test phải dùng [[checkNative]] hoặc [[checkFallback]]. Engine tự quay về Spark khi không hỗ
 * trợ, nên chỉ so kết quả thì test vẫn qua dù Rust chưa chạy dòng nào.
 *
 * Sau mỗi test, khung tự kiểm tra engine đã trả hết tài nguyên, xem [[checkCleanup]].
 */
trait NativeEngineTestBase extends SharedSparkSession with AdaptiveSparkPlanHelper {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(StaticSQLConf.SPARK_SESSION_EXTENSIONS.key, NativeEngineConf.EXTENSIONS_CLASS)
    .set(NativeEngineConf.LIBRARY_PATH.key, sys.props("spark.nativeEngine.test.library"))

  // Lỗi khi đóng tài nguyên chỉ được ghi vào log, nên phải đọc log mới thấy
  private val cleanupLoggers =
    Seq(Utils.getClass.getName.stripSuffix("$"), classOf[NativeEngine].getName)
      .map(LogManager.getLogger(_).asInstanceOf[Logger])
  private var cleanupErrors: LogAppender = _

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    cleanupErrors = new LogAppender("lỗi dọn dẹp của engine")
    cleanupErrors.setThreshold(Level.ERROR)
    cleanupErrors.start()
    cleanupLoggers.foreach(_.addAppender(cleanupErrors))
  }

  override protected def afterEach(): Unit = {
    try checkCleanup() finally {
      cleanupLoggers.foreach(_.removeAppender(cleanupErrors))
      super.afterEach()
    }
  }

  /** Không còn lần chạy nào mở, bộ nhớ Arrow đã trả hết và không có lỗi khi đóng tài nguyên. */
  protected def checkCleanup(maxWait: FiniteDuration = 10.seconds): Unit = {
    // Task bị huỷ có thể kết thúc sau khi câu truy vấn đã trả lỗi, nên phải chờ
    eventually(timeout(maxWait), interval(20.milliseconds)) {
      assert(NativeEngine.openExecutions() == 0, "lần chạy của engine chưa đóng")
      val allocator = ArrowUtils.rootAllocator
      assert(allocator.getAllocatedMemory == 0 && allocator.getChildAllocators.isEmpty,
        s"bộ nhớ Arrow chưa trả hết:\n${allocator.toVerboseString}")
    }
    val errors = cleanupErrors.loggingEvents
    errors.headOption.foreach { first =>
      fail(s"${errors.size} lỗi khi đóng tài nguyên, lỗi đầu: " +
        first.getMessage.getFormattedMessage, first.getThrown)
    }
  }

  /** Kết quả của một lần chạy: các dòng, hoặc lỗi mà người dùng thấy. */
  protected sealed trait Outcome
  protected case class Rows(rows: Seq[Any]) extends Outcome
  protected case class Failure(
      condition: String,
      sqlState: String,
      parameters: Map[String, String],
      fragments: Seq[String]) extends Outcome

  /**
   * Chạy bằng Spark rồi bằng engine, so kết quả hoặc lỗi, và bắt buộc có toán tử Rust.
   * Trả về kế hoạch đã chạy để kiểm tra thêm.
   */
  protected def checkNative(query: String, confs: (String, String)*): SparkPlan = {
    val (native, plan) = compare(query, confs)
    assert(nativePlans(plan).nonEmpty,
      s"Câu truy vấn chạy hoàn toàn bằng Spark.\n${describe(query, native, plan)}")
    plan
  }

  /** Như [[checkNative]], nhưng phải còn phần chạy bằng Spark với đúng lý do mong đợi. */
  protected def checkPartlyNative(
      query: String, reason: FallbackReason.Value, confs: (String, String)*): SparkPlan = {
    val plan = checkNative(query, confs: _*)
    assert(fallbacks(plan).exists(_.reason == reason),
      s"Không thấy lý do $reason, chỉ có ${fallbacks(plan)}.\nKế hoạch:\n$plan")
    plan
  }

  /** Như [[checkNative]], nhưng bắt buộc không có toán tử Rust và có đúng lý do mong đợi. */
  protected def checkFallback(
      query: String, reason: FallbackReason.Value, confs: (String, String)*): Unit = {
    val (native, plan) = compare(query, confs)
    assert(nativePlans(plan).isEmpty,
      s"Câu truy vấn đáng lẽ phải chạy bằng Spark.\n${describe(query, native, plan)}")
    assert(fallbacks(plan).exists(_.reason == reason),
      s"Không thấy lý do $reason, chỉ có ${fallbacks(plan)}." +
        s"\n${describe(query, native, plan)}")
  }

  /** Chạy một khối ở cả hai chế độ ANSI và LEGACY. */
  protected def withEachAnsiMode(f: => Unit): Unit = Seq("true", "false").foreach { ansi =>
    withClue(s"spark.sql.ansi.enabled=$ansi: ") {
      withSQLConf("spark.sql.ansi.enabled" -> ansi)(f)
    }
  }

  protected def nativePlans(plan: SparkPlan): Seq[SparkPlan] =
    collectWithSubqueries(plan) { case p: NativePlan => p }

  protected def fallbacks(plan: SparkPlan): Seq[Fallback] =
    collectWithSubqueries(plan) { case p => Fallback.of(p) }.flatten.distinct

  private def compare(query: String, confs: Seq[(String, String)]): (Outcome, SparkPlan) =
    withSQLConf(confs: _*) {
      val (expected, _) = run(query, engine = false)
      val (actual, plan) = run(query, engine = true)
      assert(actual == expected,
        s"Engine khác Spark.\nSpark: $expected\n${describe(query, actual, plan)}")
      (actual, plan)
    }

  private def run(query: String, engine: Boolean): (Outcome, SparkPlan) =
    withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
      val df = spark.sql(query)
      (outcomeOf(normalize(df)), df.queryExecution.executedPlan)
    }

  /** Chạy một khối và ghi lại các dòng, hoặc lỗi mà nó ném ra. */
  protected def outcomeOf(rows: => Seq[Any]): Outcome = try Rows(rows) catch {
    case NonFatal(e) => failure(e)
  }

  /** Bỏ thứ tự dòng nếu câu truy vấn không sắp xếp, và đổi giá trị sang dạng so được từng bit. */
  private def normalize(df: DataFrame): Seq[Any] = {
    val rows = df.collect().toSeq.map(normalizeValue)
    if (df.queryExecution.sparkPlan.outputOrdering.nonEmpty) rows else rows.sortBy(_.toString)
  }

  private def normalizeValue(value: Any): Any = value match {
    case row: Row => row.toSeq.map(normalizeValue)
    // Hai hàm này phân biệt -0.0 với 0.0 nhưng coi mọi NaN là một.
    case d: Double => s"double:${JDouble.doubleToLongBits(d).toHexString}($d)"
    case f: Float => s"float:${JFloat.floatToIntBits(f).toHexString}($f)"
    case bytes: Array[Byte] => bytes.toSeq
    case other => other
  }

  /** Lấy lỗi của Spark nằm sâu nhất, vì lỗi trong task có thể bị bọc nhiều lớp. */
  private def failure(e: Throwable): Failure = {
    val causes = Iterator.iterate(e)(_.getCause).takeWhile(_ != null).take(20).toSeq
    causes.collect { case s: SparkThrowable if s.getCondition != null => s }.lastOption match {
      case Some(s) =>
        import scala.jdk.CollectionConverters._
        Failure(s.getCondition, s.getSqlState, s.getMessageParameters.asScala.toMap,
          s.getQueryContext.toSeq.filter(_ != null).map(_.fragment()))
      // Lỗi không thuộc hệ thống lỗi của Spark thì không được coi là kết quả hợp lệ.
      case None => throw e
    }
  }

  private def describe(query: String, outcome: Outcome, plan: SparkPlan): String =
    s"Câu truy vấn: $query\nEngine: $outcome\nKế hoạch:\n$plan"
}
