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
import java.sql.Timestamp

import scala.collection.mutable

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, Encoders}
import org.apache.spark.sql.execution.{FilterExec, GenerateExec, SparkPlan}
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec}
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
import org.apache.spark.sql.execution.streaming.runtime.{MemoryStream, StreamingQueryWrapper}
import org.apache.spark.sql.functions.{avg, broadcast, col, count, max, min, sum, window}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/** Dòng dữ liệu của luồng thử. */
case class NativeStreamEvent(k: Int, name: String, ts: Timestamp, v: Long, d: Double)

/** Phần không giữ state của truy vấn streaming chạy bằng Rust, so với Spark. */
class StreamingSuite extends NativeEngineTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")

  /** Kết quả sau từng lô cùng những gì người dùng thấy ở tiến độ của truy vấn. */
  private case class Run(
      steps: Seq[Seq[String]],
      inputRows: Seq[Long],
      watermarks: Seq[String],
      nodes: Seq[NativeExec],
      reasons: Seq[Fallback]) {
    def operators: Seq[SparkPlan] = nodes.flatMap(_.operators)
  }

  private def event(i: Int, second: Int): NativeStreamEvent = NativeStreamEvent(
    i % 5,
    if (i % 7 == 0) null else s"khoá ${i % 3}",
    new Timestamp(1700000000000L + second * 1000L),
    i * 3L - 20,
    if (i % 11 == 0) Double.NaN else i * 0.1)

  // Lô cuối có dòng đến muộn hơn watermark
  private val batches: Seq[Seq[NativeStreamEvent]] = Seq(
    (0 until 40).map(i => event(i, i % 30)),
    (40 until 90).map(i => event(i, 30 + i % 40)),
    (90 until 130).map(i => event(i, if (i % 4 == 0) 1 else 100 + i % 20)))

  private def newSource(): MemoryStream[NativeStreamEvent] =
    MemoryStream[NativeStreamEvent](spark, 3)(Encoders.product[NativeStreamEvent])

  private def feeds(
      source: MemoryStream[NativeStreamEvent],
      data: Seq[Seq[NativeStreamEvent]]): Seq[() => Unit] =
    data.map { batch => () => {
      source.addData(batch)
      ()
    } }

  private def withCheckpoint[T](f: File => T): T = {
    val dir = Utils.createTempDir()
    try f(dir) finally Utils.deleteRecursively(dir)
  }

  /** Mỗi bước thêm dữ liệu rồi chờ xử lý hết, ghi lại kết quả, số dòng đọc và watermark. */
  private def drive(
      df: DataFrame,
      mode: String,
      engine: Boolean,
      checkpoint: File,
      sink: mutable.Buffer[String],
      steps: Seq[() => Unit]): Run =
    withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
      val write: (DataFrame, Long) => Unit = (batch, _) => {
        val rows = batch.collect().map(_.toString)
        sink.synchronized {
          // Chế độ complete trả lại toàn bộ kết quả ở mỗi lô
          if (mode == "complete") sink.clear()
          sink ++= rows
        }
      }
      val query = df.writeStream
        .outputMode(mode)
        .option("checkpointLocation", checkpoint.getCanonicalPath)
        .foreachBatch(write)
        .start()
      try {
        val results = steps.map { step =>
          step()
          query.processAllAvailable()
          val plan = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
            .lastExecution.executedPlan
          val nodes = collectWithSubqueries(plan) { case n: NativeExec => n }
          (sink.synchronized(sink.toList.sorted), nodes, fallbacks(plan))
        }
        val progress = query.recentProgress.toSeq.filter(_.numInputRows > 0)
        Run(
          results.map(_._1),
          progress.map(_.numInputRows),
          progress.map(p => Option(p.eventTime.get("watermark")).getOrElse("")),
          results.flatMap(_._2),
          results.flatMap(_._3).distinct)
      } finally {
        query.stop()
      }
    }

  private def once(mode: String, engine: Boolean)(query: DataFrame => DataFrame): Run =
    withCheckpoint { checkpoint =>
      val source = newSource()
      drive(query(source.toDF()), mode, engine, checkpoint, mutable.Buffer.empty[String],
        feeds(source, batches))
    }

  /** Chạy cùng các lô khi tắt rồi bật engine, so sau từng lô. */
  private def check(mode: String)(query: DataFrame => DataFrame): Run = {
    val expected = once(mode, engine = false)(query)
    val actual = once(mode, engine = true)(query)
    assert(actual.steps == expected.steps,
      s"Engine khác Spark: ${actual.steps}\nSpark: ${expected.steps}")
    assert(actual.inputRows == expected.inputRows)
    assert(actual.watermarks == expected.watermarks)
    assert(expected.nodes.isEmpty)
    actual
  }

  test("append: Project, Filter, Generate và nối với bảng tĩnh") {
    val labels = spark.range(0, 3)
      .selectExpr("cast(id as int) as k", "concat('nhóm ', cast(id as string)) as label")
    val run = check("append") { df =>
      df.where(col("v") % 2 === 0)
        .join(broadcast(labels), "k")
        .selectExpr("k", "label", "upper(name)", "d / 2", "explode(array(v, v + 1)) as e")
    }
    Seq[Class[_ <: SparkPlan]](
      classOf[FilterExec], classOf[GenerateExec], classOf[BroadcastHashJoinExec]).foreach {
      kind => assert(run.operators.exists(kind.isInstance(_)), s"$kind chưa chạy bằng Rust")
    }
  }

  test("cửa sổ trượt có watermark ở chế độ append") {
    val run = check("append") { df =>
      df.withWatermark("ts", "10 seconds")
        .groupBy(window(col("ts"), "10 seconds", "5 seconds"), col("k"))
        .agg(count("*"), sum("v"), min("v"), max("ts"), avg("d"), sum("d"))
    }
    assert(run.operators.exists(_.isInstanceOf[HashAggregateExec]))
    assert(run.watermarks.distinct.size > 1, run.watermarks)
    assert(run.steps.last.nonEmpty)
  }

  test("rollup ở chế độ update") {
    val run = check("update")(_.rollup(col("k"), col("name")).agg(count("*"), sum("v"), max("d")))
    assert(run.operators.exists(_.isInstanceOf[HashAggregateExec]))
  }

  test("gộp ở chế độ complete, không khoá và khoá chuỗi") {
    val global = check("complete")(_.agg(count("*"), sum("v"), min("ts"), avg("v")))
    val named = check("complete") {
      _.groupBy("name").agg(count("v"), sum(col("v").cast("decimal(10,2)")), avg("d"))
    }
    Seq(global, named).foreach { run =>
      assert(run.operators.exists(_.isInstanceOf[HashAggregateExec]))
    }
  }

  /** Chạy hai lô, dừng, rồi chạy tiếp từ checkpoint với engine bật hoặc tắt. */
  private def resumed(first: Boolean, second: Boolean, mode: String)(
      query: DataFrame => DataFrame): Seq[Seq[String]] =
    withCheckpoint { checkpoint =>
      val source = newSource()
      val df = query(source.toDF())
      val sink = mutable.Buffer.empty[String]
      val before = drive(df, mode, first, checkpoint, sink, feeds(source, batches.take(2)))
      val after = drive(df, mode, second, checkpoint, sink, feeds(source, batches.drop(2)))
      before.steps ++ after.steps
    }

  private def checkResume(mode: String)(query: DataFrame => DataFrame): Unit = {
    val expected = resumed(first = false, second = false, mode)(query)
    Seq((false, true), (true, false), (true, true)).foreach { case (first, second) =>
      val actual = resumed(first, second, mode)(query)
      assert(actual == expected, s"engine $first rồi $second: $actual\nSpark: $expected")
    }
  }

  test("khởi động lại từ checkpoint và đổi engine giữa chừng, gộp theo khoá") {
    checkResume("update")(_.groupBy("k", "name").agg(count("*"), sum("v"), sum("d")))
  }

  test("khởi động lại từ checkpoint có watermark") {
    checkResume("append") {
      _.withWatermark("ts", "10 seconds")
        .groupBy(window(col("ts"), "10 seconds"), col("name"))
        .agg(count("*"), sum("v"))
    }
  }

  test("khử trùng lặp giữ đúng partition khi đổi engine") {
    checkResume("append")(_.selectExpr("name", "v % 4 as m").dropDuplicates("name", "m"))
  }

  private def writeFile(dir: File, step: Int): Unit =
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.range(step * 100L, step * 100L + 100, 1, 2)
        .selectExpr("cast(id % 5 as int) as k", "id as v")
        .write.mode("append").parquet(dir.getCanonicalPath)
    }

  private def fromFiles(engine: Boolean)(query: DataFrame => DataFrame): Run =
    withCheckpoint { base =>
      val input = new File(base, "in")
      assert(input.mkdirs())
      val df = spark.readStream.schema("k int, v bigint").parquet(input.getCanonicalPath)
      val steps = Seq(0, 1, 2).map(step => () => writeFile(input, step))
      drive(query(df), "update", engine, new File(base, "checkpoint"),
        mutable.Buffer.empty[String], steps)
    }

  test("nguồn file, engine chỉ tự đọc khi không có bộ lọc đẩy xuống") {
    val plain: DataFrame => DataFrame =
      _.selectExpr("k + 1 as k", "v * 2 as v").groupBy("k").agg(count("*"), sum("v"))
    val filtered: DataFrame => DataFrame =
      _.where("k > 0").groupBy("k").agg(count("*"), sum("v"))
    Seq((plain, true), (filtered, false)).foreach { case (query, readsNatively) =>
      val expected = fromFiles(engine = false)(query)
      val actual = fromFiles(engine = true)(query)
      assert(actual.steps == expected.steps)
      assert(actual.inputRows == expected.inputRows)
      assert(actual.operators.exists(_.isInstanceOf[HashAggregateExec]))
      assert(actual.nodes.exists(_.readsParquet) == readsNatively, actual.reasons)
    }
  }

  test("LIMIT trên luồng để Spark chạy cả truy vấn") {
    val run = check("append")(_.select("k", "v").where("v > 0").limit(1000))
    assert(run.nodes.isEmpty)
    assert(run.reasons.exists(_.reason == FallbackReason.OPERATOR), run.reasons)
  }

  test("bước gộp ngoài danh sách do Spark giữ state") {
    val run = check("complete")(_.groupBy("k").agg(max("name"), count("*")))
    assert(!run.operators.exists(_.isInstanceOf[BaseAggregateExec]))
  }
}
