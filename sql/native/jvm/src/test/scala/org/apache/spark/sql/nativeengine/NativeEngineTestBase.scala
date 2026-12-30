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
import java.util.HexFormat

import scala.collection.mutable
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.arrow.memory.BufferAllocator
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.Logger

import org.apache.spark.{SparkConf, SparkThrowable}
import org.apache.spark.sql.{DataFrame, Encoder, Encoders, Row}
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.catalyst.util.{ArrayData, MapData}
import org.apache.spark.sql.execution.{SparkPlan, SQLExecution}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.exchange.Exchange
import org.apache.spark.sql.expressions.Aggregator
import org.apache.spark.sql.functions.udaf
import org.apache.spark.sql.internal.StaticSQLConf
import org.apache.spark.sql.nativeengine.serde.NativeTopKExec
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

/**
 * Khung test so engine với Spark. Kết quả đúng luôn lấy từ Spark khi tắt engine, không viết tay.
 *
 * Mọi test phải dùng [[checkNative]] hoặc [[checkFallback]], vì chỉ so kết quả thì test vẫn qua
 * dù Rust chưa chạy dòng nào.
 *
 * Sau mỗi test, khung tự kiểm tra engine đã trả hết tài nguyên, xem [[checkCleanup]].
 */
trait NativeEngineTestBase extends SharedSparkSession with AdaptiveSparkPlanHelper {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(StaticSQLConf.SPARK_SESSION_EXTENSIONS.key, NativeEngineConf.EXTENSIONS_CLASS)
    .set(NativeEngineConf.LIBRARY_PATH.key, sys.props("spark.nativeEngine.test.library"))
    // Các suite kiểm tra từng biểu thức có bản Rust hay chưa, riêng HostExpressionSuite bật lại
    .set(NativeEngineConf.HOST_EXPRESSIONS_ENABLED.key, "false")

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

  /** Dòng log lỗi mà Spark tự ghi khi suite cố ý làm hỏng task. */
  protected def expectedErrors: Set[String] = Set.empty

  /** Không còn lần chạy nào mở, bộ nhớ Arrow đã trả hết và không có lỗi khi đóng tài nguyên. */
  protected def checkCleanup(maxWait: FiniteDuration = 10.seconds): Unit = {
    val root = ArrowUtils.rootAllocator
    val reported = NativeEngineTestBase.reportedLeaks
    def leaks = root.getChildAllocators.asScala.toSet -- reported
    // Task bị huỷ có thể kết thúc sau khi câu truy vấn đã trả lỗi, nên phải chờ
    try eventually(timeout(maxWait), interval(20.milliseconds)) {
      assert(NativeEngine.openExecutions() == 0, "lần chạy của engine chưa đóng")
      assert(leaks.isEmpty && root.getAllocatedMemory == reported.map(_.getAllocatedMemory).sum,
        s"bộ nhớ Arrow chưa trả hết:\n${root.toVerboseString}")
    } finally {
      reported ++= leaks
    }
    val errors = cleanupErrors.loggingEvents
      .filterNot(e => expectedErrors.contains(e.getMessage.getFormattedMessage))
    errors.headOption.foreach { first =>
      fail(s"${errors.size} lỗi khi đóng tài nguyên, lỗi đầu: " +
        first.getMessage.getFormattedMessage, first.getThrown)
    }
  }

  /** Đăng ký hàm `spark_only(chuỗi)` và hàm gộp `spark_sum(số)` mà chỉ Spark tính được. */
  protected def registerSparkOnly(): Unit = {
    spark.udf.register("spark_only", (s: String) => s)
    spark.udf.register("spark_sum", udaf(NativeEngineTestBase.SparkSum))
  }

  /** Kết quả của một lần chạy: các dòng, hoặc lỗi mà người dùng thấy. */
  protected sealed trait Outcome
  protected case class Rows(rows: Seq[Any]) extends Outcome {
    // Chỉ in phần đầu, vì ghép cả kết quả lớn vào thông báo lỗi có thể làm hết heap
    override def toString: String =
      s"${rows.size} dòng: " + rows.iterator.take(50).map(_.toString.take(300)).mkString(", ")
  }
  protected case class Failure(
      condition: String,
      sqlState: String,
      parameters: Map[String, String],
      fragments: Seq[String]) extends Outcome

  /**
   * So kết quả hoặc lỗi của Spark với engine. Bắt buộc có toán tử Rust, mọi Project và Filter đều
   * chạy bằng Rust.
   */
  protected def checkNative(query: String, confs: (String, String)*): SparkPlan = {
    val (native, plan) = runNative(query, confs)
    // Toán tử khác như đọc dữ liệu, sắp xếp thì đương nhiên do Spark chạy
    val missed = fallbacks(plan).filterNot(_.reason == FallbackReason.OPERATOR)
    assert(missed.isEmpty,
      s"Còn phần chạy bằng Spark: $missed.\n${describe(query, native, plan)}")
    plan
  }

  /** Như [[checkNative]], và câu truy vấn phải báo lỗi. */
  protected def checkNativeFails(
      query: String, condition: String, confs: (String, String)*): Unit = {
    val (native, plan) = runNative(query, confs)
    native match {
      case f: Failure => assert(f.condition.startsWith(condition), describe(query, native, plan))
      case _ => fail(s"Câu truy vấn đáng lẽ phải lỗi.\n${describe(query, native, plan)}")
    }
  }

  private def runNative(query: String, confs: Seq[(String, String)]): (Outcome, SparkPlan) = {
    val (native, plan) = compare(query, confs)
    assert(nativePlans(plan).nonEmpty,
      s"Câu truy vấn chạy hoàn toàn bằng Spark.\n${describe(query, native, plan)}")
    (native, plan)
  }

  /** Phải có cả toán tử Rust lẫn phần chạy bằng Spark với đúng lý do mong đợi. */
  protected def checkPartlyNative(
      query: String, reason: FallbackReason.Value, confs: (String, String)*): SparkPlan = {
    val (_, plan) = runNative(query, confs)
    assert(fallbacks(plan).exists(_.reason == reason),
      s"Không thấy lý do $reason, chỉ có ${fallbacks(plan)}.\nKế hoạch:\n$plan")
    plan
  }

  /** Bắt buộc không có toán tử Rust, trừ việc đọc file, và có đúng lý do mong đợi. */
  protected def checkFallback(
      query: String, reason: FallbackReason.Value, confs: (String, String)*): Unit = {
    val (native, plan) = compare(query, confs)
    val operators = nativePlans(plan).filter {
      case native: NativeExec => native.operators.nonEmpty
      case _ => true
    }
    assert(operators.isEmpty,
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

  /** Chỉ so kết quả hai bên, không đòi phần nào phải chạy bằng Rust. */
  protected def compare(query: String, confs: Seq[(String, String)]): (Outcome, SparkPlan) =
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

  /** Tính sẵn `query` bằng Spark rồi đặt tên, để câu test không phải chạy lại phần tạo dữ liệu. */
  protected def createData(name: String, query: String, partitions: Int = 3): Unit =
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      val df = spark.sql(query)
      val rows = spark.sparkContext.parallelize(df.collect().toSeq, partitions)
      spark.createDataFrame(rows, df.schema).createOrReplaceTempView(name)
    }

  /** Chạy một khối và ghi lại các dòng, hoặc lỗi mà nó ném ra. */
  protected def outcomeOf(rows: => Seq[Any]): Outcome = try Rows(rows) catch {
    case NonFatal(e) => failure(e)
  }

  /** Đổi giá trị sang dạng so được từng bit, và chỉ bỏ thứ tự dòng khi Spark không giữ nó. */
  protected def normalize(df: DataFrame): Seq[Any] = {
    val plan = df.queryExecution.executedPlan
    // Đọc dòng dạng trong vì collect đổi mọi byte sai UTF-8 thành cùng một ký tự
    val rows = SQLExecution.withNewExecutionId(df.queryExecution)(plan.executeCollect()).toSeq
      .map(row => df.schema.zipWithIndex.map { case (field, i) =>
        if (row.isNullAt(i)) null else normalizeField(row, i, field.dataType)
      })
    // Shuffle do engine thêm để gộp top K không làm mất thứ tự
    val merged = collectWithSubqueries(plan) {
      case n: NativeExec if n.operators.exists {
        case top: NativeTopKExec => top.merged
        case _ => false
      } => n.children.flatMap(c => collectWithSubqueries(c) { case e: Exchange => e }.headOption)
    }.flatten
    val shuffled = collectWithSubqueries(plan) {
      case e: Exchange if !merged.exists(_ eq e) => e
    }.nonEmpty
    val sorted = df.queryExecution.sparkPlan.outputOrdering.nonEmpty
    if (sorted || !shuffled) rows else rows.sortBy(_.toString)
  }

  private def normalizeField(row: InternalRow, i: Int, dataType: DataType): Any = dataType match {
    case _: StringType => hex(row.getUTF8String(i))
    case _: ArrayType | _: MapType | _: StructType => nested(row.get(i, dataType), dataType)
    case _: AtomicType => normalizeValue(row.get(i, dataType))
    case _ => normalizeValue(CatalystTypeConverters.convertToScala(row.get(i, dataType), dataType))
  }

  /** Giữ thứ tự cặp của MAP và byte gốc của chuỗi nằm bên trong. */
  private def nested(value: Any, dataType: DataType): Any = (value, dataType) match {
    case (null, _) => null
    case (array: ArrayData, ArrayType(elementType, _)) =>
      (0 until array.numElements()).map { i =>
        if (array.isNullAt(i)) null else nested(array.get(i, elementType), elementType)
      }
    case (map: MapData, MapType(keyType, valueType, _)) =>
      nested(map.keyArray(), ArrayType(keyType)) -> nested(map.valueArray(), ArrayType(valueType))
    case (row: InternalRow, StructType(fields)) =>
      fields.toSeq.zipWithIndex.map { case (field, i) =>
        if (row.isNullAt(i)) null else nested(row.get(i, field.dataType), field.dataType)
      }
    case (string: UTF8String, _) => hex(string)
    case _ => normalizeValue(value)
  }

  private def hex(string: UTF8String): String =
    s"string:${HexFormat.of().formatHex(string.getBytes)}"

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

private object NativeEngineTestBase {
  /** Allocator rò đã báo một lần, để các test sau không phải chờ và báo lại cùng một lỗi. */
  val reportedLeaks: mutable.Set[BufferAllocator] = mutable.Set.empty

  /** Tổng viết bằng Scala, engine không bao giờ gộp thay được. */
  object SparkSum extends Aggregator[Long, Long, Long] {
    override def zero: Long = 0L
    override def reduce(sum: Long, value: Long): Long = sum + value
    override def merge(left: Long, right: Long): Long = left + right
    override def finish(sum: Long): Long = sum
    override def bufferEncoder: Encoder[Long] = Encoders.scalaLong
    override def outputEncoder: Encoder[Long] = Encoders.scalaLong
  }
}
