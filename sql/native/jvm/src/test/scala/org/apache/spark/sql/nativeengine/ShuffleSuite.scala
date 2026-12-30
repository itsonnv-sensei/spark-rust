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

import scala.concurrent.duration._

import org.apache.spark.{SparkConf, SparkEnv, TestUtils}
import org.apache.spark.sql.execution.{SortExec, SparkPlan, SparkScriptTransformationExec}
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec
import org.apache.spark.sql.execution.aggregate.ObjectHashAggregateExec
import org.apache.spark.sql.execution.exchange.{ReusedExchangeExec, ShuffleExchangeExec,
  ShuffleExchangeLike}
import org.apache.spark.sql.execution.joins.SortMergeJoinExec
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.util.Utils

/** Phần dùng chung của các test chạy các bước sau shuffle. */
trait ShuffleStageTestBase extends ParquetTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.nativeEngine.shuffle.enabled", "true")
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "4")
    .set(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key, "-1")

  protected var base: File = _

  protected val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  protected val legacy = SQLConf.ANSI_ENABLED.key -> "false"
  protected val aqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true"
  protected val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  protected val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"
  protected val noCoalesce = SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false"
  protected val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"

  /** Các tổ hợp cấu hình đại diện cho ANSI, AQE, codegen và batch nhỏ. */
  protected val variants: Seq[Seq[(String, String)]] = Seq(
    Seq(ansi, aqe),
    Seq(legacy, noAqe),
    Seq(legacy, aqe, noCodegen),
    Seq(ansi, noAqe, smallBatch))

  override def beforeAll(): Unit = {
    super.beforeAll()
    base = Utils.createTempDir()
  }

  override def afterAll(): Unit = {
    try Utils.deleteRecursively(base) finally super.afterAll()
  }

  /** Ghi Parquet rồi tạo view có lọc, để dưới shuffle luôn có một đoạn Rust. */
  protected def parquetView(name: String, query: String): Unit = {
    val path = new File(base, name)
    writeParquet(spark.sql(query), path)
    spark.read.parquet(path.getCanonicalPath).where("id >= 0").createOrReplaceTempView(name)
  }

  protected def operators(plan: SparkPlan, classes: Class[_]*): Seq[SparkPlan] =
    collectWithSubqueries(plan) { case p if classes.exists(_.isInstance(p)) => p }

  /** Chạy bằng Spark khi tắt engine rồi trả kế hoạch cuối, để chắc test thử đúng toán tử. */
  protected def sparkPlanOf(query: String, confs: (String, String)*): SparkPlan =
    withSQLConf(confs :+ (NativeEngineConf.ENABLED.key -> "false"): _*) {
      val df = spark.sql(query)
      df.collect()
      df.queryExecution.executedPlan
    }

  /** Kế hoạch cuối không còn toán tử Spark nào thuộc danh sách. */
  protected def checkGone(plan: SparkPlan, classes: Class[_]*): Unit = {
    val left = operators(plan, classes: _*)
    assert(left.isEmpty, s"Còn toán tử Spark ${left.map(_.nodeName)}.\nKế hoạch:\n$plan")
  }

  /** So kết quả, mọi shuffle chạy bằng Rust và không còn các toán tử đã nêu. */
  protected def checkStage(
      query: String, gone: Seq[Class[_]], confs: (String, String)*): SparkPlan = {
    val plan = checkNative(query, confs: _*)
    checkGone(plan, gone :+ classOf[ShuffleExchangeExec]: _*)
    assert(operators(plan, classOf[NativeShuffleExchangeExec], classOf[ReusedExchangeExec])
      .nonEmpty, s"Không có shuffle bằng Rust.\nKế hoạch:\n$plan")
    plan
  }
}

/** Shuffle dạng cột: phân vùng, đọc lại, AQE, lỗi và số đo. */
class ShuffleSuite extends ShuffleStageTestBase {

  // Tên cột và biểu thức sinh giá trị, null xen kẽ
  private val columns: Seq[(String, String)] = Seq(
    "c_bool" -> "k % 2 = 0",
    "c_i8" -> "cast(k - 20 as tinyint)",
    "c_i16" -> "cast((k - 20) * 1000 as smallint)",
    "c_i32" -> "cast((k - 20) * 100000000 as int)",
    "c_i64" -> "(k - 20) * 400000000000000000L",
    "c_f" -> floating("float"),
    "c_d" -> floating("double"),
    "c_dec7" -> "cast((k - 20) * 1.25 as decimal(7,2))",
    "c_dec18" -> "cast((k - 20) * 1234567890.12 as decimal(18,2))",
    "c_dec38" -> ("cast(concat(cast(k - 20 as string), '123456789012345678901234567.5') " +
      "as decimal(38,4))"),
    "c_dt" -> "date_add(date'1970-01-01', (k - 20) * 1000)",
    "c_ts" -> "timestamp_micros((k - 20) * 3600000000001L)",
    "c_ntz" -> "cast(timestamp_micros((k - 20) * 86400000007L) as timestamp_ntz)",
    "c_s" -> ("case when k is null then null when k = 3 then '' " +
      "when k = 4 then cast(X'ff00c3' as string) else concat('khoá ', repeat('ạ', k)) end"),
    "c_bin" -> "cast(concat('b', cast(k as string)) as binary)")

  private def floating(t: String): String =
    s"case when k is null then null when k = 1 then cast('NaN' as $t) " +
      s"when k = 2 then cast('-0.0' as $t) when k = 3 then cast('0.0' as $t) " +
      s"when k = 4 then cast('Infinity' as $t) when k = 5 then cast('-Infinity' as $t) " +
      s"else cast(k * 0.1D as $t) end"

  private val allColumns = columns.map(_._1).mkString(", ")

  override def beforeAll(): Unit = {
    super.beforeAll()
    val exprs = columns.map { case (name, expr) => s"$expr as $name" }.mkString(", ")
    parquetView("t", "with src as (select id, cast(if(id % 13 = 0, null, id % 41) as int) as k " +
      s"from range(0, 3000, 1, 3)) select id, cast(id % 9 as int) as g, $exprs from src")
    parquetView("empty_t", "select id, cast(id % 3 as int) as g from range(0, 10, 1, 2)")
    parquetView("many", "select id from range(0, 200000, 1, 2)")
    spark.udf.register("plus_one", (x: Long) => x + 1)
  }

  private def exchanges(plan: SparkPlan): Seq[NativeShuffleExchangeExec] =
    collectWithSubqueries(plan) { case e: NativeShuffleExchangeExec => e }

  private def check(query: String, confs: (String, String)*): SparkPlan =
    checkStage(query, Nil, confs: _*)

  /** Cặp partition và id của từng dòng, cột đầu của câu truy vấn phải là id. */
  private def placement(query: String, engine: Boolean): (Int, Seq[(Int, Long)]) =
    withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
      val df = spark.sql(query)
      val rdd = df.queryExecution.toRdd
      val rows = rdd.mapPartitionsWithIndex { (p, it) => it.map(r => (p, r.getLong(0))) }
        .collect().toSeq.sorted
      if (engine) {
        assert(exchanges(df.queryExecution.executedPlan).nonEmpty, df.queryExecution.executedPlan)
      }
      (rdd.getNumPartitions, rows)
    }

  private def checkPlacement(query: String): Unit = Seq(aqe, noAqe).foreach { mode =>
    withSQLConf(mode, noCoalesce) {
      assert(placement(query, engine = true) == placement(query, engine = false),
        s"Dòng nằm khác partition so với Spark: $query")
    }
  }

  columns.map(_._1).foreach { column =>
    test(s"distribute by $column đặt mỗi dòng đúng partition như Spark") {
      val query = s"select id, $allColumns from t distribute by $column"
      checkPlacement(query)
      check(query, ansi)
    }
  }

  test("distribute by nhiều cột và biểu thức") {
    Seq(allColumns, "c_i32 + 1, upper(c_s)", "c_d, c_s, c_dec38").foreach { keys =>
      val query = s"select id, c_s, c_d from t distribute by $keys"
      checkPlacement(query)
      variants.foreach(confs => check(query, confs: _*))
    }
  }

  test("repartition theo cột với một và nhiều partition, hằng số, ít dòng") {
    Seq(
      s"select /*+ repartition(1, g) */ id, $allColumns from t",
      s"select /*+ repartition(7, g) */ id, $allColumns from t",
      "select /*+ repartition(200, id) */ id, c_s from t where id < 30",
      "select id, c_s from t distribute by 'x'"
    ).foreach { query =>
      checkPlacement(query)
      variants.foreach(confs => check(query, confs: _*))
    }
  }

  test("gộp không khoá dùng một partition") {
    val query = "select count(*), sum(id), max(c_i64), count(c_s) from t"
    variants.foreach(confs => check(query, confs: _*))
  }

  test("bảng rỗng và partition rỗng") {
    variants.foreach { confs =>
      compare("select /*+ repartition(5, g) */ id, g from empty_t where id > 100", confs)
      compare("select count(*), sum(id) from empty_t where id > 100", confs)
    }
    check("select /*+ repartition(16, g) */ id, g from empty_t", noAqe)
  }

  test("sort by sau shuffle giữ đúng thứ tự trong partition") {
    val query = "select c_d, c_s, id from t distribute by g sort by c_d desc nulls first, c_s, id"
    checkStage(query, Seq(classOf[SortExec]), ansi, noAqe)
    checkStage(query, Seq(classOf[SortExec]), legacy, noCoalesce, smallBatch)
  }

  test("RoundRobin mặc định sắp dòng trước khi xoay vòng") {
    val query = "select /*+ repartition(5) */ id, c_s from t"
    Seq(aqe, noAqe).foreach { mode =>
      check(query, mode)
      check(query, mode, smallBatch)
    }
  }

  test("shuffle theo khoảng đặt mỗi dòng đúng partition như Spark") {
    Seq("c_i32", "c_d desc", "c_f nulls last, c_s desc", "c_s", "c_dec38, c_ts desc",
      "g, c_bool", "c_i32 + 1").foreach { keys =>
      val query = s"select id, $allColumns from t order by $keys"
      checkPlacement(query)
      variants.foreach(confs => check(query, confs: _*))
    }
  }

  test("shuffle theo khoảng: ít dòng, rỗng, khoá hằng, lấy mẫu lại, nhiều partition") {
    Seq("select id from t where id < 3 order by id", "select id from t where id < 0 order by id",
      "select id from t order by cast(null as int), id", "select id from t order by g",
      "select id, c_i32 from t order by c_i32, id limit 100 offset 10").foreach { query =>
      variants.foreach(confs => compare(query, confs))
      compare(query, Seq(SQLConf.SHUFFLE_PARTITIONS.key -> "200"))
      compare(query, Seq(SQLConf.RANGE_EXCHANGE_SAMPLE_SIZE_PER_PARTITION.key -> "1"))
    }
    compare("select id from t order by 100 div (id - 1500)", Seq(ansi))
  }

  test("xoay vòng khi tắt sortBeforeRepartition và khi một partition") {
    val unsorted = SQLConf.SORT_BEFORE_REPARTITION.key -> "false"
    withSQLConf(unsorted) {
      Seq(2, 5, 8).foreach { n =>
        checkPlacement(s"select /*+ repartition($n) */ id, c_s from t")
      }
    }
    check("select /*+ repartition(5) */ id, c_s from t", unsorted, smallBatch)
    check("select /*+ repartition(1) */ id, c_s from t", ansi)
  }

  test("dùng lại exchange") {
    val query =
      "with a as (select c_i32 as k, count(*) as c, sum(id) as s from t group by c_i32) " +
      "select x.c, x.s, y.c, y.s from a x join a y on x.k = y.k"
    Seq(aqe, noAqe).foreach { mode =>
      val plan = check(query, mode)
      assert(operators(plan, classOf[ReusedExchangeExec]).nonEmpty, plan)
    }
    check("select /*+ repartition(3, g) */ id, g from t union all " +
      "select /*+ repartition(3, g) */ id, g from t", noAqe)
  }

  test("AQE gộp partition") {
    val confs = Seq(aqe, SQLConf.SHUFFLE_PARTITIONS.key -> "50")
    Seq(
      "select g, count(*), sum(id) from t group by g",
      "select /*+ repartition(c_i32) */ id, c_i32, c_s from t"
    ).foreach { query =>
      val plan = check(query, confs: _*)
      val reads = collect(plan) { case r: AQEShuffleReadExec => r }
      assert(reads.exists(_.hasCoalescedPartition), plan)
    }
  }

  test("số dòng trong thống kê của exchange") {
    Seq(aqe, noAqe).foreach { mode =>
      val plan = check("select /*+ repartition(7, c_i32) */ id from t", mode, smallBatch)
      val shuffles = collect(plan) { case e: ShuffleExchangeLike => e }
      assert(shuffles.map(_.runtimeStatistics.rowCount) == Seq(Some(BigInt(3000))), plan)
    }
  }

  test("toán tử Spark đọc các dòng sau shuffle") {
    val source = s"(select /*+ repartition(3, g) */ id, g, $allColumns from t)"
    variants.foreach { confs =>
      val (_, udf) = compare(s"select plus_one(id), $allColumns from $source", confs)
      assert(exchanges(udf).nonEmpty, udf)
      val (_, agg) = compare(
        s"select g, hll_sketch_agg(id) from $source group by g", confs)
      assert(exchanges(agg).nonEmpty, agg)
      assert(operators(agg, classOf[ObjectHashAggregateExec]).nonEmpty, agg)
      compare(s"select id, explode(array(c_i32, g)) from $source", confs)
    }
  }

  test("lỗi trước, trong và sau shuffle") {
    Seq(
      "select /*+ repartition(3, q) */ 100 div (id - 1500) as q from t",
      "select id from t distribute by 100 div (id - 1500)",
      "select 100 div (id - 1500) from (select /*+ repartition(3, id) */ id from t)"
    ).foreach { query =>
      Seq(Seq(ansi, aqe), Seq(ansi, noAqe), Seq(ansi, noCodegen, smallBatch)).foreach { confs =>
        checkNativeFails(query, "DIVIDE_BY_ZERO", confs: _*)
      }
      check(query, legacy)
    }
    // Sau lỗi vẫn chạy tiếp được
    check("select g, count(*) from t group by g")
  }

  test("LIMIT dừng trước dòng lỗi ở phía sau shuffle") {
    parquetView("one_file", "select id from range(0, 1000, 1, 1)")
    val query = "select id, 100 div (id - 900) as q from " +
      "(select /*+ repartition(1, id) */ id from one_file) limit 5"
    Seq(aqe, noAqe).foreach(checkNative(query, ansi, _, smallBatch))
  }

  test("LIMIT dừng sớm khi còn nhiều dữ liệu") {
    variants.foreach { confs =>
      compare("select count(*) from " +
        "(select /*+ repartition(2, id) */ id from many limit 3)", confs)
      compare("select count(*) from (select id from many distribute by id limit 70000)", confs)
    }
  }

  test("transform đọc shuffle trên luồng phụ") {
    assume(TestUtils.testCommandAvailable("bash"))
    val query = "select transform(id, c_dec18, c_dt) using 'cat' as (a, b, c) from " +
      "(select /*+ repartition(3, id) */ id, c_dec18, c_dt from t)"
    variants.foreach { confs =>
      val (_, plan) = compare(query, confs)
      assert(exchanges(plan).nonEmpty, plan)
      assert(operators(plan, classOf[SparkScriptTransformationExec]).nonEmpty, plan)
      // Script còn đang được cấp dữ liệu thì task đã kết thúc
      compare("select count(*) from (select transform(id) using 'cat' as (a) from " +
        "(select /*+ repartition(2, id) */ id from many) limit 3)", confs)
    }
    // Batch mà luồng phụ còn có thể đọc chỉ được trả sau khi dọn rác
    eventually(timeout(30.seconds), interval(100.milliseconds)) {
      System.gc()
      assert(ArrowUtils.rootAllocator.getChildAllocators.isEmpty)
    }
  }
}

/** Bộ nhớ ngoài heap nhỏ để buộc sắp xếp, window, join và shuffle đổ ra file tạm. */
class ShuffleSpillSuite extends ShuffleStageTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.memory.offHeap.enabled", "true")
    .set("spark.memory.offHeap.size", "48m")
    .set("spark.buffer.pageSize", "1m")
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "2")

  override def beforeAll(): Unit = {
    super.beforeAll()
    parquetView("big", "select id, 0 as k, cast(id % 1000 as int) as v, " +
      "concat(repeat('x', 40), cast(id as string)) as s from range(0, 1000000, 1, 2)")
    parquetView("two", "select id, 0 as k from range(0, 2, 1, 1)")
  }

  override protected def afterEach(): Unit = {
    try {
      eventually(timeout(10.seconds), interval(50.milliseconds)) {
        val env = SparkEnv.get
        assert(env.memoryManager.executionMemoryUsed == 0, "còn bộ nhớ chưa trả")
        val left = env.blockManager.diskBlockManager.getAllFiles()
          .filter(_.getName.startsWith("temp_local_"))
        assert(left.isEmpty, s"còn file tạm: $left")
      }
    } finally super.afterEach()
  }

  test("window trên một nhóm lớn hơn bộ nhớ") {
    val query = "select count(*), max(c), sum(length(s)), sum(r) from (select s, " +
      "count(*) over (partition by k) as c, " +
      "row_number() over (partition by k order by v, id) as r from big)"
    Seq(aqe, noAqe).foreach { mode =>
      checkStage(query, Seq(classOf[WindowExec], classOf[SortExec]), ansi, mode)
    }
  }

  test("nhóm trùng khoá của sort merge join lớn hơn bộ nhớ") {
    val query = "select /*+ merge(l) */ count(*), sum(length(r.s)), sum(l.id), sum(r.id) " +
      "from two l join big r on l.k = r.k"
    checkStage(query, Seq(classOf[SortMergeJoinExec], classOf[SortExec]), ansi)
  }

  test("shuffle chuỗi nhiều hơn bộ nhớ") {
    val query = "select count(*), sum(length(s)), sum(id) from " +
      "(select /*+ repartition(8, id) */ id, s from big)"
    Seq(aqe, noAqe).foreach(checkStage(query, Nil, _))
  }

  test("lỗi và LIMIT khi đã đổ đĩa không để lại file tạm") {
    checkNativeFails("select 100 div (r - 900000) from (select " +
      "row_number() over (partition by k order by id) as r, s from big)", "DIVIDE_BY_ZERO", ansi)
    compare("select count(*) from (select s, " +
      "row_number() over (partition by k order by s) as r from big limit 3)", Seq(ansi))
  }
}
