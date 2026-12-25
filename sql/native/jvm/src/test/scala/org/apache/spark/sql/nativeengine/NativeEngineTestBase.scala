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

import scala.util.control.NonFatal

import org.apache.spark.{SparkConf, SparkThrowable}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.internal.StaticSQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Khung test so engine với Spark. Kết quả đúng luôn lấy từ Spark khi tắt engine, không viết tay.
 *
 * Mọi test phải dùng [[checkNative]] hoặc [[checkFallback]]. Engine tự quay về Spark khi không hỗ
 * trợ, nên chỉ so kết quả thì test vẫn qua dù Rust chưa chạy dòng nào.
 */
trait NativeEngineTestBase extends SharedSparkSession with AdaptiveSparkPlanHelper {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set(StaticSQLConf.SPARK_SESSION_EXTENSIONS.key,
      NativeEngineConf.EXTENSIONS_CLASS)

  /** Kết quả của một lần chạy: các dòng, hoặc lỗi mà người dùng thấy. */
  protected sealed trait Outcome
  protected case class Rows(rows: Seq[Any]) extends Outcome
  protected case class Failure(
      condition: String,
      sqlState: String,
      parameters: Map[String, String],
      fragments: Seq[String]) extends Outcome

  /** Chạy bằng Spark rồi bằng engine, so kết quả hoặc lỗi, và bắt buộc có toán tử Rust. */
  protected def checkNative(query: String, confs: (String, String)*): Unit = {
    val (native, plan) = compare(query, confs)
    assert(nativePlans(plan).nonEmpty,
      s"Câu truy vấn chạy hoàn toàn bằng Spark.\n${describe(query, native, plan)}")
  }

  /** Như [[checkNative]], nhưng bắt buộc không có toán tử Rust và có đúng lý do mong đợi. */
  protected def checkFallback(
      query: String, reason: FallbackReason.Value, confs: (String, String)*): Unit = {
    val (native, plan) = compare(query, confs)
    assert(nativePlans(plan).isEmpty,
      s"Câu truy vấn đáng lẽ phải chạy bằng Spark.\n${describe(query, native, plan)}")
    val reasons = collectWithSubqueries(plan) { case p => Fallback.of(p) }.flatten
    assert(reasons.exists(_.reason == reason),
      s"Không thấy lý do $reason, chỉ có $reasons.\n${describe(query, native, plan)}")
  }

  /** Chạy một khối ở cả hai chế độ ANSI và LEGACY. */
  protected def withEachAnsiMode(f: => Unit): Unit = Seq("true", "false").foreach { ansi =>
    withClue(s"spark.sql.ansi.enabled=$ansi: ") {
      withSQLConf("spark.sql.ansi.enabled" -> ansi)(f)
    }
  }

  protected def nativePlans(plan: SparkPlan): Seq[SparkPlan] =
    collectWithSubqueries(plan) { case p: NativePlan => p }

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
