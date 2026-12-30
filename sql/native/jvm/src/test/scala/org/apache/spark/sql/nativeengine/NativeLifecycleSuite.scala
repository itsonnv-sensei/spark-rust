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

import java.io.IOException
import java.nio.file.{Files, Paths}
import java.util.UUID
import java.util.concurrent.{Callable, CountDownLatch, ExecutionException, FutureTask, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._

import org.apache.arrow.c.{ArrowArrayStream, Data}
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.{Field, Schema}

import org.apache.spark.{SparkException, TaskContext}
import org.apache.spark.memory.MemoryConsumer
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.optimizer.{CollapseProject, CombineFilters}
import org.apache.spark.sql.catalyst.optimizer.{PushDownPredicates, PushPredicateThroughNonJoin}
import org.apache.spark.sql.classic
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.nativeengine.proto.EngineError
import org.apache.spark.sql.test.TestSparkSession
import org.apache.spark.sql.types.{BooleanType, LongType, StructType}
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.util.{LongAccumulator, ThreadUtils}

/** Lỗi riêng của nguồn, dùng để kiểm tra ngoại lệ gốc còn nguyên. */
private[nativeengine] class LifecycleSourceException(message: String)
  extends RuntimeException(message)

/** Nguồn dữ liệu và trạng thái chung giữa driver và task, phải nằm trong object. */
private[nativeengine] object LifecycleProbe {

  // Mọi cột không null để bộ lọc chỉ là một cột boolean, không bị thêm isnotnull
  val schema: StructType = new StructType()
    .add("id", LongType, nullable = false)
    .add("flag", BooleanType, nullable = false)
    .add("top", BooleanType, nullable = false)

  // Số dòng đã sinh trước khi báo task đang chạy, đủ để engine qua vài batch
  private val StartedAfter = 50000L

  @volatile var stop = false
  @volatile var started = new CountDownLatch(1)
  @volatile var ended = new CountDownLatch(1)
  val attempts = new AtomicInteger()

  def reset(): Unit = {
    stop = false
    started = new CountDownLatch(1)
    ended = new CountDownLatch(1)
    attempts.set(0)
  }

  /** Nguồn vô hạn không tự kiểm tra huỷ, chỉ thoát khi có cờ stop hoặc quá hạn an toàn. */
  def endless(flag: Boolean, top: Boolean): Int => Iterator[InternalRow] = _ => {
    TaskContext.get().addTaskCompletionListener[Unit](_ => ended.countDown())
    val deadline = System.nanoTime() + 20.seconds.toNanos
    Iterator.iterate(0L)(_ + 1)
      .takeWhile(i => !stop && (i % 1024 != 0 || System.nanoTime() < deadline))
      .map { i =>
        if (i == StartedAfter) started.countDown()
        InternalRow(i, flag, top)
      }
  }

  /** Mỗi partition có id riêng, cờ flag đúng ở dòng chẵn. */
  def numbered(count: Int): Int => Iterator[InternalRow] = partition =>
    Iterator.range(0, count).map(i => InternalRow(partition * 10000L + i, i % 2 == 0, true))

  /** Nguồn rất dài, đếm số dòng đã đọc, cờ flag đúng mỗi every dòng. */
  def counted(read: LongAccumulator, every: Int): Int => Iterator[InternalRow] = _ =>
    Iterator.range(0, 1000000).map { i =>
      read.add(1L)
      InternalRow(i.toLong, i % every == 0, true)
    }

  /** Ném lỗi ở đúng một vị trí. */
  def failingAt(position: Int): Int => Iterator[InternalRow] = _ =>
    Iterator.range(0, 1000).map { i =>
      if (i == position) throw new LifecycleSourceException(s"lỗi nguồn ở dòng $i")
      InternalRow(i.toLong, i % 2 == 0, true)
    }

  /** Chiếm hết bộ nhớ của task, bị ép ghi ra đĩa thì báo lỗi như khi đĩa hỏng. */
  def hoarding(rows: Iterator[InternalRow]): Iterator[InternalRow] = {
    val context = TaskContext.get()
    val manager = context.taskMemoryManager()
    val hoarder = new MemoryConsumer(manager, manager.getTungstenMemoryMode) {
      override def spill(size: Long, trigger: MemoryConsumer): Long =
        if (trigger eq this) 0L else throw new IOException("đĩa hỏng")
    }
    val held = hoarder.acquireMemory(1L << 40)
    context.addTaskCompletionListener[Unit](_ => hoarder.freeMemory(held))
    rows
  }

  /** Chỉ lần thử đầu của mỗi task bị lỗi. */
  def flakyAt(position: Int): Int => Iterator[InternalRow] = partition => {
    attempts.incrementAndGet()
    val firstAttempt = TaskContext.get().attemptNumber() == 0
    Iterator.range(0, 1000).map { i =>
      if (firstAttempt && i == position) {
        throw new LifecycleSourceException(s"lỗi tạm thời ở dòng $i")
      }
      InternalRow(partition * 10000L + i, i % 2 == 0, true)
    }
  }
}

/** Phần dùng chung của các suite kiểm tra vòng đời. */
trait NativeLifecycleSupport extends NativeEngineTestBase {

  protected val batchSize = 100

  protected val smallBatch: (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> batchSize.toString

  // Giữ nguyên các tầng Project và Filter để UDF tách được hai đoạn Rust
  protected val keepLayers: (String, String) = SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
    Seq(PushDownPredicates, PushPredicateThroughNonJoin, CombineFilters, CollapseProject)
      .map(_.ruleName).mkString(",")

  protected val simple = "select id from src where flag"

  // Bộ lọc UDF ở giữa chạy bằng Spark, chia câu truy vấn thành hai đoạn Rust
  protected val nested: String = "select id from (select id, top from " +
    "(select * from src where flag) a where same_id(id) >= 0) b where top"

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    spark.udf.register("same_id", (v: Long) => v)
  }

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    LifecycleProbe.reset()
  }

  /** So với Spark, chấp nhận phần chạy bằng Spark khi câu truy vấn có UDF. */
  protected def checkSegments(query: String, confs: (String, String)*): SparkPlan =
    if (query.contains("same_id")) {
      checkPartlyNative(query, FallbackReason.EXPRESSION, confs: _*)
    } else {
      checkNative(query, confs: _*)
    }

  /** Tạo view src từ nguồn tự viết, xong thì bỏ view. */
  protected def withSource(
      rows: Int => Iterator[InternalRow], partitions: Int = 1)(f: => Unit): Unit = {
    val rdd = spark.sparkContext.parallelize(0 until partitions, partitions)
      .mapPartitionsWithIndex((index, _) => rows(index))
    withTempView("src") {
      spark.internalCreateDataFrame(rdd, LifecycleProbe.schema).createOrReplaceTempView("src")
      f
    }
  }
}

/** Huỷ, dừng sớm, lỗi và chạy song song không được làm sai kết quả hay rò tài nguyên. */
class NativeLifecycleSuite extends NativeLifecycleSupport {

  /** Chạy câu truy vấn ở luồng khác, huỷ khi task đang chạy, rồi chờ task dừng hẳn. */
  private def checkCancel(
      query: String, segments: Int, interrupt: Boolean, flag: Boolean, top: Boolean): Unit = {
    withSource(LifecycleProbe.endless(flag, top)) {
      withSQLConf(smallBatch, keepLayers) {
        val df = spark.sql(query)
        val plan = df.queryExecution.executedPlan
        assert(nativePlans(plan).size >= segments, plan.toString)
        val rdd = df.queryExecution.toRdd

        val sc = spark.sparkContext
        val group = s"huy-${UUID.randomUUID()}"
        val body: Callable[Unit] = () => {
          sc.setJobGroup(group, "huỷ đoạn Rust", interrupt)
          rdd.foreach(_ => ())
        }
        val job = new FutureTask[Unit](body)
        val thread = new Thread(job, group)
        thread.setDaemon(true)
        try {
          thread.start()
          assert(LifecycleProbe.started.await(10, TimeUnit.SECONDS), "task chưa chạy")
          sc.cancelJobGroup(group)
          val error = intercept[ExecutionException](job.get(10, TimeUnit.SECONDS))
          assert(error.getCause.getMessage.contains("cancel"), error.getCause.toString)
          assert(LifecycleProbe.ended.await(10, TimeUnit.SECONDS), "task không dừng sau khi huỷ")
        } finally {
          LifecycleProbe.stop = true
          thread.join(30.seconds.toMillis)
        }
      }
    }
  }

  Seq(false, true).foreach { interrupt =>
    Seq("giữ mọi dòng" -> true, "loại mọi dòng" -> false).foreach { case (name, flag) =>
      test(s"huỷ job khi bộ lọc $name, interruptOnCancel=$interrupt") {
        checkCancel(simple, 1, interrupt, flag, top = true)
      }
    }

    Seq(
      ("giữ mọi dòng", true, true),
      ("đoạn trên loại hết", true, false),
      ("đoạn dưới loại hết", false, true)
    ).foreach { case (name, flag, top) =>
      test(s"huỷ job có hai đoạn Rust, $name, interruptOnCancel=$interrupt") {
        checkCancel(nested, 2, interrupt, flag, top)
      }
    }
  }

  Seq((simple, 1, 2, 5), (simple, 1, 1000, 3), (nested, 2, 2, 5)).foreach {
    case (query, segments, every, limit) =>
      test(s"LIMIT $limit dừng sớm, $segments đoạn Rust, giữ 1 trên $every dòng") {
        val read = spark.sparkContext.longAccumulator("số dòng đã đọc")
        withSource(LifecycleProbe.counted(read, every)) {
          val limited = s"$query limit $limit"
          val plan = checkSegments(limited, smallBatch, keepLayers)
          assert(nativePlans(plan).size >= segments, plan.toString)

          read.reset()
          withSQLConf(smallBatch, keepLayers) {
            assert(spark.sql(limited).collect().length == limit)
          }
          // Mỗi đoạn Rust được đọc trước không quá hai batch
          val needed = (limit - 1) * every + 1
          assert(read.sum >= needed && read.sum <= needed + 2 * segments * batchSize,
            s"đọc ${read.sum} dòng, cần $needed")
        }
      }
  }

  test("LIMIT trên nguồn vô hạn nhiều partition") {
    withSource(LifecycleProbe.endless(flag = true, top = true), partitions = 4) {
      try {
        checkNative(s"$simple limit 7", smallBatch)
      } finally {
        LifecycleProbe.stop = true
      }
    }
  }

  // Vị trí lỗi gồm dòng đầu, giữa batch và batch thứ ba
  private val errorPositions = Seq(0, 50, 250)

  private def divideQuery(position: Int): String =
    s"select id, q from (select id, flag, 10 / (same_id(id) - $position) as q from src) a " +
      "where flag"

  private val ansi: (String, String) = SQLConf.ANSI_ENABLED.key -> "true"

  errorPositions.foreach { position =>
    test(s"lỗi ANSI ở toán tử Spark dưới đoạn Rust, dòng $position") {
      withSource(LifecycleProbe.numbered(1000)) {
        checkPartlyNative(
          divideQuery(position), FallbackReason.EXPRESSION, ansi, smallBatch, keepLayers)
      }
    }

    Seq(simple -> 1, nested -> 2).foreach { case (query, segments) =>
      test(s"ngoại lệ gốc của nguồn còn nguyên, $segments đoạn Rust, dòng $position") {
        withSource(LifecycleProbe.failingAt(position)) {
          withSQLConf(smallBatch, keepLayers) {
            val df = spark.sql(query)
            val plan = df.queryExecution.executedPlan
            assert(nativePlans(plan).size >= segments, plan.toString)

            val error = intercept[Exception](df.collect())
            val causes = Iterator.iterate[Throwable](error)(_.getCause)
              .takeWhile(_ != null).take(20).toSeq
            val original = causes.collectFirst { case e: LifecycleSourceException => e }
            assert(original.map(_.getMessage).contains(s"lỗi nguồn ở dòng $position"),
              causes.mkString("\n"))
          }
        }
      }
    }
  }

  // Giới hạn cuối cùng lấy đúng dòng ngay trước dòng lỗi
  Seq(50 -> 5, 50 -> 25, 250 -> 125).foreach { case (position, limit) =>
    test(s"LIMIT $limit dừng trước lỗi ANSI ở dòng $position") {
      withSource(LifecycleProbe.numbered(1000)) {
        checkSegments(s"${divideQuery(position)} limit $limit", ansi, smallBatch, keepLayers)
      }
    }

    test(s"LIMIT $limit dừng trước ngoại lệ của nguồn ở dòng $position") {
      withSource(LifecycleProbe.failingAt(position)) {
        checkNative(s"$simple limit $limit", smallBatch)
        val plan = checkSegments(s"$nested limit $limit", smallBatch, keepLayers)
        assert(nativePlans(plan).size >= 2, plan.toString)
      }
    }
  }

  test("partition rỗng xen kẽ partition có dữ liệu") {
    val data = LifecycleProbe.numbered(250)
    val rows: Int => Iterator[InternalRow] =
      partition => if (partition % 2 == 0) Iterator.empty else data(partition)
    withSource(rows, partitions = 8) {
      checkNative(simple, smallBatch)
      checkNative("select id as x, flag from src where top", smallBatch)
    }
  }

  test("RDD không có partition nào và mọi dòng bị lọc hết qua nhiều batch") {
    withTempView("src") {
      spark.internalCreateDataFrame(
        spark.sparkContext.emptyRDD[InternalRow], LifecycleProbe.schema)
        .createOrReplaceTempView("src")
      checkNative(simple, smallBatch)
    }
    withSource(_ => Iterator.range(0, 1050).map(i => InternalRow(i.toLong, false, true))) {
      checkNative(simple, smallBatch)
      checkNative(s"select count(*) from ($simple) a", smallBatch)
    }
  }

  test("đoạn không có cột đầu ra trên nhiều batch") {
    withSource(LifecycleProbe.numbered(1050), partitions = 3) {
      Seq(true, false).foreach { aqe =>
        val adaptive = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString
        checkNative("select count(*) from src where flag", smallBatch, adaptive)
        // count được gộp ngay trong Rust, còn spark_sum do Spark gộp nên đoạn Rust không có cột
        registerSparkOnly()
        val plan = checkPartlyNative("select spark_sum(1L) from src where flag",
          FallbackReason.EXPRESSION, smallBatch, adaptive)
        assert(nativePlans(plan).exists(_.output.isEmpty), plan.toString)
      }
    }
  }

  test("nhiều partition chạy song song") {
    withSource(LifecycleProbe.numbered(5000), partitions = 16) {
      checkNative(simple)
      checkNative("select id as x, flag from src where top", smallBatch)
    }
  }

  test("nhiều câu truy vấn chạy cùng lúc từ nhiều luồng") {
    withSource(LifecycleProbe.numbered(3000), partitions = 16) {
      val queries = Seq(
        simple,
        "select id as x, flag from src where top",
        s"select sum(id), count(*) from ($simple) a")

      def runQuery(query: String): (Seq[String], Boolean) = {
        val df = spark.sql(query)
        val rows = df.collect().toSeq.map(_.toString).sorted
        (rows, nativePlans(df.queryExecution.executedPlan).nonEmpty)
      }

      val expected = withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
        queries.map(runQuery(_)._1)
      }
      val pool = ThreadUtils.newDaemonFixedThreadPool(4, "truy-van-song-song")
      try {
        implicit val context: ExecutionContext = ExecutionContext.fromExecutorService(pool)
        val runs = (0 until 12).map { i =>
          Future((i % queries.size, runQuery(queries(i % queries.size))))
        }
        ThreadUtils.awaitResult(Future.sequence(runs), 30.seconds).foreach {
          case (index, (rows, native)) =>
            assert(native, s"không chạy bằng Rust: ${queries(index)}")
            assert(rows == expected(index), queries(index))
        }
      } finally {
        pool.shutdownNow()
      }
    }
  }

  test("bên khác trong task ghi đĩa lỗi khi engine xin bộ nhớ thì task hỏng như Spark") {
    Seq("false", "true").foreach { engine =>
      withSQLConf(NativeEngineConf.ENABLED.key -> engine) {
        val df = spark.range(0, 100000, 1, 1).selectExpr("id", "hash(id) as h")
          .sortWithinPartitions("h")
        val plan = df.queryExecution.executedPlan
        assert(nativePlans(plan).nonEmpty == engine.toBoolean, plan)
        val rows = df.queryExecution.toRdd.mapPartitions(LifecycleProbe.hoarding)
        val error = intercept[SparkException](rows.count())
        assert(error.getMessage.contains("SPILL_OUT_OF_MEMORY"), error.getMessage)
      }
    }
  }

  test("task kết thúc khi mới đọc một phần kết quả của đoạn Rust") {
    Seq(simple -> 1, nested -> 2).foreach { case (query, segments) =>
      withSource(LifecycleProbe.numbered(1000), partitions = 4) {
        withSQLConf(smallBatch, keepLayers) {
          val df = spark.sql(query)
          val plan = df.queryExecution.executedPlan
          assert(nativePlans(plan).size >= segments, plan.toString)
          val first = df.queryExecution.toRdd
            .mapPartitions(_.take(1).map(_.getLong(0)))
            .collect()
          assert(first.toSeq == Seq(0L, 10000L, 20000L, 30000L))
        }
      }
    }
  }

  private def libraryPath: String = sys.props("spark.nativeEngine.test.library")

  test("kế hoạch là byte rác thì open ném lỗi INTERNAL và đã nhận luồng đầu vào") {
    val engine = NativeEngine.load(libraryPath)
    val allocator = ArrowUtils.rootAllocator.newChildAllocator("kế hoạch rác", 0, Long.MaxValue)
    val input = ArrowArrayStream.allocateNew(allocator)
    val output = ArrowArrayStream.allocateNew(allocator)
    val closed = new AtomicBoolean()
    try {
      Data.exportArrayStream(allocator, new EmptyReader(allocator, closed), input)
      val hooks = new NativeEngine.TaskHooks {
        override def isCancelled(): Boolean = false
        override def acquireMemory(bytes: Long): Long = bytes
        override def releaseMemory(bytes: Long): Unit = ()
      }
      val error = intercept[NativeEngine.EngineException] {
        engine.open(Array.fill[Byte](64)(-1), Array(input.memoryAddress()), 0L, hooks,
          output.memoryAddress())
      }
      assert(error.error().getKindCase == EngineError.KindCase.INTERNAL, error.getMessage)
      assert(input.snapshot().release == 0, "engine chưa nhận quyền sở hữu luồng đầu vào")
      assert(closed.get, "luồng đầu vào đã nhận nhưng không được giải phóng")
      assert(output.snapshot().release == 0, "open lỗi nhưng vẫn tạo luồng đầu ra")
    } finally {
      // Giải phóng phần còn lại để một lỗi không kéo theo lỗi rò bộ nhớ
      Seq(input, output).foreach { stream =>
        if (stream.snapshot().release != 0) stream.release()
        stream.close()
      }
      allocator.close()
    }
  }

  test("không nạp được thêm thư viện ở đường dẫn khác") {
    val engine = NativeEngine.load(libraryPath)
    withTempDir { dir =>
      val other = dir.toPath.resolve(System.mapLibraryName("spark_native_engine"))
      Files.copy(Paths.get(libraryPath), other)
      intercept[NativeEngine.LoadException](NativeEngine.load(other.toString))
    }
    assert(NativeEngine.load(libraryPath) eq engine)
  }
}

/** Luồng Arrow không có cột và không có dòng, ghi lại lúc được giải phóng. */
private[nativeengine] class EmptyReader(allocator: BufferAllocator, closed: AtomicBoolean)
  extends ArrowReader(allocator) {
  override def loadNextBatch(): Boolean = false
  override def bytesRead(): Long = 0L
  override protected def closeReadSource(): Unit = closed.set(true)
  override protected def readSchema(): Schema =
    new Schema(java.util.Collections.emptyList[Field]())
}

/** Task chạy lại cần master cho phép thử nhiều lần, nên dùng session riêng. */
class NativeLifecycleRetrySuite extends NativeLifecycleSupport {

  override protected def createSparkSession: classic.SparkSession = {
    classic.SparkSession.cleanupAnyExistingSession()
    new TestSparkSession(sparkConf, 3, 2)
  }

  Seq(0, 250).foreach { position =>
    Seq(simple -> 1, nested -> 2).foreach { case (query, segments) =>
      test(s"task chạy lại sau lỗi ở dòng $position, $segments đoạn Rust") {
        withSource(LifecycleProbe.flakyAt(position), partitions = 2) {
          val plan = checkSegments(query, smallBatch, keepLayers)
          assert(nativePlans(plan).size >= segments, plan.toString)

          LifecycleProbe.attempts.set(0)
          withSQLConf(smallBatch, keepLayers) {
            val ids = spark.sql(query).collect().toSeq.map(_.getLong(0)).sorted
            val expected = Seq(0L, 10000L).flatMap(base => (0L until 1000L by 2).map(base + _))
            assert(ids == expected)
          }
          assert(LifecycleProbe.attempts.get == 4, "mỗi partition phải chạy đúng hai lần")
        }
      }
    }
  }
}
