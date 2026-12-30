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
import java.nio.{ByteBuffer, ByteOrder}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.{Callable, CountDownLatch, ExecutionException, FutureTask, TimeUnit}
import java.util.concurrent.atomic.AtomicLong

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.io.LocalInputFile

import org.apache.spark.TaskContext
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/** Cho UDF chạy phía Spark dừng lại đúng một dòng để kịp huỷ job. Phải nằm trong object. */
private[nativeengine] object ParquetReadProbe {

  @volatile private var blockAt = 0L
  @volatile var started = new CountDownLatch(1)
  private val calls = new AtomicLong()

  def reset(at: Long): Unit = {
    blockAt = at
    started = new CountDownLatch(1)
    calls.set(0)
  }

  /** Lần gọi thứ blockAt chờ tới khi task bị huỷ hoặc quá hạn an toàn. */
  def visit(value: Long): Long = {
    if (calls.incrementAndGet() == blockAt) {
      started.countDown()
      val context = TaskContext.get()
      val deadline = System.nanoTime() + 20.seconds.toNanos
      while (!context.isInterrupted() && System.nanoTime() < deadline) {
        Thread.sleep(10)
      }
    }
    value
  }
}

/** Lỗi đọc file phải giống Spark, và không đường nào được làm rò luồng file hay bộ nhớ. */
class ParquetReadErrorSuite extends ParquetTestBase {

  /** Vị trí một đoạn cột của một row group trong file. */
  private case class Chunk(rowGroup: Int, column: String, start: Int, size: Int)

  /** File lành dùng làm gốc để chép ra rồi làm hỏng. */
  private case class Source(bytes: Array[Byte], chunks: Seq[Chunk]) {
    def lastRowGroup: Int = chunks.map(_.rowGroup).max
  }

  private val schema = "id BIGINT, v INT, s STRING"
  private val all = "select id, v, s from t where v >= 0"
  private val smallRows = 4000
  private val largeRows = 20000

  private val singlePartition = SQLConf.FILES_MIN_PARTITION_NUM.key -> "1"
  private val smallBatch = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "100"
  private val interpreted = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"
  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"

  private val modes: Seq[(String, Seq[(String, String)])] = Seq(
    "mặc định" -> Nil,
    "không sinh mã" -> Seq(interpreted),
    "batch nhỏ" -> Seq(smallBatch))

  // Trang không nén bị hỏng ở header, trang nén bị hỏng ở đầu khối nén
  private val magics: Map[String, Seq[Byte]] = Map(
    "zstd" -> Seq(0x28, 0xb5, 0x2f, 0xfd).map(_.toByte),
    "gzip" -> Seq(0x1f, 0x8b, 0x08).map(_.toByte))
  private val codecs = Seq("uncompressed", "zstd", "gzip")

  private var root: File = _
  private var sources: Map[String, Source] = _
  private var large: Array[Byte] = _

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    root = Utils.createTempDir()
    sources = codecs.map(codec => codec -> writeSource(codec, smallRows, codec)).toMap
    large = writeSource("large", largeRows, "uncompressed").bytes

    // Nhiều file, mỗi file nhiều row group
    writeParquet(rows(6000, 6), new File(root, "many"), writeOptions("uncompressed"))
    // Cùng thư mục có một file Rust đọc được và một file lz4 kiểu Hadoop phải để Spark đọc
    Seq("snappy", "lz4").foreach { codec =>
      withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS",
          SQLConf.PARQUET_COMPRESSION.key -> codec) {
        writeParquet(
          spark.range(0, 3000, 1, 1).selectExpr("id", "timestamp_seconds(id) as ts"),
          new File(root, "mixed"))
      }
    }

    spark.udf.register("cho_huy", (v: Long) => ParquetReadProbe.visit(v))
    spark.udf.register("hong_o_2500", (v: Long) => {
      if (v == 2500) throw new LifecycleSourceException("lỗi ở toán tử Spark")
      v
    })
  }

  override protected def afterAll(): Unit = {
    try Utils.deleteRecursively(root) finally super.afterAll()
  }

  private def rows(count: Int, partitions: Int) =
    spark.range(0, count, 1, partitions)
      .selectExpr("id", "cast(id % 100 as int) as v", "concat('dong-', id) as s")

  private def writeOptions(codec: String): Map[String, String] = Map(
    "compression" -> codec,
    "parquet.block.size" -> "16384",
    "parquet.enable.dictionary" -> "false")

  private def writeSource(name: String, count: Int, codec: String): Source = {
    val dir = new File(root, name)
    writeParquet(rows(count, 1), dir, writeOptions(codec))
    val Array(file) = dir.listFiles().filter { f =>
      f.getName.startsWith("part-") && f.getName.endsWith(".parquet")
    }
    val reader = ParquetFileReader.open(new LocalInputFile(file.toPath))
    val chunks = try {
      reader.getFooter.getBlocks.asScala.toSeq.zipWithIndex.flatMap { case (block, group) =>
        block.getColumns.asScala.map { c =>
          Chunk(group, c.getPath.toDotString, c.getStartingPos.toInt, c.getTotalSize.toInt)
        }
      }
    } finally {
      reader.close()
    }
    val source = Source(Files.readAllBytes(file.toPath), chunks)
    assert(source.lastRowGroup >= 2, s"cần ít nhất 3 row group, có ${source.lastRowGroup + 1}")
    source
  }

  private def overwrite(bytes: Array[Byte], from: Int, length: Int, value: Int): Array[Byte] = {
    val copy = bytes.clone()
    java.util.Arrays.fill(copy, from, from + length, value.toByte)
    copy
  }

  /** Làm hỏng trang dữ liệu đầu tiên của một cột trong một row group. */
  private def corruptPage(
      codec: String, rowGroup: Int, column: String, bytes: Array[Byte] = null): Array[Byte] = {
    val source = sources(codec)
    val target = Option(bytes).getOrElse(source.bytes)
    val chunk = source.chunks.find(c => c.rowGroup == rowGroup && c.column == column).get
    magics.get(codec) match {
      case Some(magic) =>
        val at = source.bytes.toSeq.indexOfSlice(magic, chunk.start)
        assert(at >= 0 && at < chunk.start + chunk.size, s"không thấy khối nén $codec")
        overwrite(target, at, magic.length, 0)
      case None => overwrite(target, chunk.start, 16, 0xff)
    }
  }

  /**
   * Ghi từng mảng byte thành một file rồi tạo view t. Dùng java.nio để không sinh file crc, tránh
   * lỗi checksum của Hadoop.
   */
  private def withFiles(files: Array[Byte]*)(f: Seq[File] => Unit): Unit = withTempDir { dir =>
    val written = files.zipWithIndex.map { case (bytes, i) =>
      val file = new File(dir, s"part-$i.parquet")
      Files.write(file.toPath, bytes)
      file
    }
    withTempView("t") {
      spark.read.schema(schema).parquet(dir.getCanonicalPath).createOrReplaceTempView("t")
      f(written)
    }
  }

  private def withDirectory(name: String)(f: => Unit): Unit = withTempView("t") {
    spark.read.parquet(new File(root, name).getCanonicalPath).createOrReplaceTempView("t")
    f
  }

  private def rowCount(query: String, confs: (String, String)*): Int =
    withSQLConf(confs: _*)(spark.sql(query).collect().length)

  // Nhóm F: file hỏng phần đầu hoặc cuối, lỗi lộ ra khi mở file

  private def footerLength(bytes: Array[Byte]): Int =
    ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt

  private val brokenFiles: Seq[(String, Array[Byte] => Array[Byte])] = Seq(
    "không phải Parquet" -> ((_: Array[Byte]) => ("đây là file văn bản\n" * 100).getBytes(UTF_8)),
    "chỉ có 4 byte magic" -> ((bytes: Array[Byte]) => bytes.take(4)),
    "cắt mất byte cuối" -> ((bytes: Array[Byte]) => bytes.dropRight(1)),
    "cắt còn một nửa" -> ((bytes: Array[Byte]) => bytes.take(bytes.length / 2)),
    "sai magic cuối file" -> ((bytes: Array[Byte]) => overwrite(bytes, bytes.length - 4, 4, 0)),
    "độ dài footer quá lớn" ->
      ((bytes: Array[Byte]) => overwrite(bytes, bytes.length - 8, 3, 0xff)),
    "độ dài footer âm" -> ((bytes: Array[Byte]) => overwrite(bytes, bytes.length - 8, 4, 0xff)),
    "footer toàn byte rác" -> { (bytes: Array[Byte]) =>
      val length = footerLength(bytes)
      overwrite(bytes, bytes.length - 8 - length, length, 0xff)
    })

  test("file lành đọc bằng Rust ở mọi codec dùng trong suite") {
    codecs.foreach { codec =>
      withFiles(sources(codec).bytes) { _ =>
        modes.foreach { case (_, confs) => checkReadByRust(all, confs: _*) }
      }
    }
  }

  brokenFiles.foreach { case (name, damage) =>
    test(s"lỗi mở file, $name, giống Spark") {
      withFiles(damage(sources("uncompressed").bytes)) { _ =>
        checkNativeFails(all, "FAILED_READ_FILE")
        checkNativeFails(all, "FAILED_READ_FILE", interpreted)
      }
    }

    test(s"file lành đứng trước file $name: đọc hết thì lỗi, LIMIT đủ dòng thì không") {
      val bad = damage(sources("uncompressed").bytes)
      // Spark xếp file lớn đọc trước
      assert(large.length > bad.length)
      withFiles(large, bad) { _ =>
        checkNativeFails(all, "FAILED_READ_FILE", singlePartition)
        checkNativeFails(all, "FAILED_READ_FILE", singlePartition, smallBatch)
        val limited = s"$all limit 10"
        checkFiles(limited, 1, 0)(singlePartition)
        assert(rowCount(limited, singlePartition) == 10)
      }
    }
  }

  test("file 0 byte nằm cạnh file lành thì không lỗi") {
    withFiles(sources("uncompressed").bytes, Array.emptyByteArray) { _ =>
      checkFiles(all, 1, 0)()
    }
  }

  test("nhiều partition, một file hỏng") {
    withFiles(large, large, sources("uncompressed").bytes.dropRight(1)) { _ =>
      checkNativeFails(all, "FAILED_READ_FILE")
      checkNativeFails(all, "FAILED_READ_FILE", smallBatch)
    }
  }

  test("file bị xoá sau khi lập kế hoạch") {
    withFiles(sources("uncompressed").bytes) { files =>
      assert(files.head.delete())
      checkNativeFails(all, "FAILED_READ_FILE")
      checkNativeFails(all, "FAILED_READ_FILE", interpreted)
    }
  }

  test("file thứ hai bị xoá: đọc hết thì lỗi, LIMIT đủ dòng thì không") {
    withFiles(large, sources("uncompressed").bytes) { files =>
      assert(files(1).delete())
      checkNativeFails(all, "FAILED_READ_FILE", singlePartition)
      checkFiles(s"$all limit 10", 1, 0)(singlePartition)
      assert(rowCount(s"$all limit 10", singlePartition) == 10)
    }
  }

  // Nhóm F: file hỏng giữa trang dữ liệu, footer vẫn lành

  for {
    codec <- codecs
    (position, last) <- Seq("đầu" -> false, "cuối" -> true)
    (mode, confs) <- modes
  } {
    test(s"trang hỏng ở row group $position, codec $codec, $mode") {
      val group = if (last) sources(codec).lastRowGroup else 0
      withFiles(corruptPage(codec, group, "id")) { _ =>
        checkNativeFails(all, "FAILED_READ_FILE", confs: _*)
      }
    }
  }

  codecs.foreach { codec =>
    test(s"LIMIT trong row group đầu không chạm row group hỏng phía sau, codec $codec") {
      withFiles(corruptPage(codec, 1, "id")) { _ =>
        modes.foreach { case (_, confs) =>
          val limited = s"$all limit 10"
          checkReadByRust(limited, confs: _*)
          assert(rowCount(limited, confs: _*) == 10)
        }
      }
    }

    test(s"cột hỏng không được chọn thì vẫn đọc được, codec $codec") {
      val source = sources(codec)
      val bytes = (0 to source.lastRowGroup).foldLeft(source.bytes) { (damaged, group) =>
        corruptPage(codec, group, "s", damaged)
      }
      withFiles(bytes) { _ =>
        checkReadByRust("select id, v from t where v >= 0")
        checkNativeFails(all, "FAILED_READ_FILE")
      }
    }
  }

  Seq(
    ("đầu", false, s"id >= ${smallRows - 100}"),
    ("cuối", true, "id < 100")
  ).foreach { case (position, last, condition) =>
    test(s"row group $position bị hỏng nhưng bị loại nhờ min max: $condition") {
      val source = sources("uncompressed")
      val group = if (last) source.lastRowGroup else 0
      withFiles(corruptPage("uncompressed", group, "id")) { _ =>
        val query = s"select id, v, s from t where $condition"
        val plan = checkReadByRust(query)
        assert(parquetMetric(plan, "skippedRowGroups") > 0, plan.toString)
        // Đối chứng: không đẩy điều kiện thì row group hỏng được đọc
        checkNativeFails(
          query, "FAILED_READ_FILE", SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false")
      }
    }
  }

  test("file thứ hai hỏng giữa trang: đọc hết thì lỗi, LIMIT đủ dòng thì không") {
    val bad = corruptPage("uncompressed", 0, "id")
    assert(large.length > bad.length)
    withFiles(large, bad) { _ =>
      modes.foreach { case (_, confs) =>
        val settings = singlePartition +: confs
        checkNativeFails(all, "FAILED_READ_FILE", settings: _*)
        checkFiles(s"$all limit 10", 1, 0)(settings: _*)
        // Giới hạn sát ranh giới giữa file lành và file hỏng
        Seq(largeRows - 1, largeRows, largeRows + 1).foreach { limit =>
          checkNative(s"$all limit $limit", settings: _*)
        }
      }
    }
  }

  // Nhóm G: trả tài nguyên. Khung test tự kiểm tra luồng file, bộ nhớ Arrow và lần chạy còn mở

  Seq("many" -> "select id, v, s from t where v >= 0",
      "mixed" -> "select id, ts from t where id >= 0").foreach { case (dir, query) =>
    test(s"LIMIT dừng sớm không rò luồng file, thư mục $dir") {
      withDirectory(dir) {
        Seq(1, 101, 1500, 3500).foreach { limit =>
          checkNative(s"$query limit $limit")
          checkNative(s"$query limit $limit", smallBatch, singlePartition)
          checkCleanup()
        }
      }
    }

    test(s"task chỉ lấy một dòng rồi kết thúc, thư mục $dir") {
      withDirectory(dir) {
        withSQLConf(smallBatch, singlePartition) {
          val df = spark.sql(query)
          val plan = df.queryExecution.executedPlan
          assert(nativePlans(plan).nonEmpty, plan.toString)
          val first = df.queryExecution.toRdd.mapPartitions(_.take(1).map(_.getLong(0))).collect()
          assert(first.length == 1)
        }
      }
    }

    test(s"toán tử Spark phía trên ném lỗi giữa chừng, thư mục $dir") {
      withDirectory(dir) {
        withSQLConf(smallBatch, singlePartition) {
          val df = spark.sql(query.replace("select id", "select hong_o_2500(id)"))
          val plan = df.queryExecution.executedPlan
          assert(nativePlans(plan).nonEmpty, plan.toString)
          val error = intercept[Exception](df.collect())
          val causes = Iterator.iterate[Throwable](error)(_.getCause)
            .takeWhile(_ != null).take(20).toSeq
          assert(causes.exists(_.isInstanceOf[LifecycleSourceException]), causes.mkString("\n"))
        }
      }
    }
  }

  modes.foreach { case (mode, confs) =>
    test(s"lỗi chia cho 0 ở chế độ ANSI giữa lúc đọc file, $mode") {
      withDirectory("many") {
        val query = "select id, 10 / (v - 50) as q from t where v >= 0"
        checkNativeFails(query, "DIVIDE_BY_ZERO", Seq(ansi, singlePartition) ++ confs: _*)
      }
    }
  }

  /** Chạy ở luồng khác, huỷ job khi UDF phía Spark đang giữ dòng thứ blockAt. */
  private def checkCancel(query: String, blockAt: Long, interrupt: Boolean): Unit = {
    ParquetReadProbe.reset(blockAt)
    withSQLConf(smallBatch, singlePartition) {
      val df = spark.sql(query)
      val plan = df.queryExecution.executedPlan
      assert(nativePlans(plan).nonEmpty, plan.toString)
      val rdd = df.queryExecution.toRdd

      val sc = spark.sparkContext
      val group = s"huy-doc-${UUID.randomUUID()}"
      val body: Callable[Unit] = () => {
        sc.setJobGroup(group, "huỷ lúc đọc Parquet", interrupt)
        rdd.foreach(_ => ())
      }
      val job = new FutureTask[Unit](body)
      val thread = new Thread(job, group)
      thread.setDaemon(true)
      try {
        thread.start()
        assert(ParquetReadProbe.started.await(10, TimeUnit.SECONDS), "task chưa chạy tới điểm dừng")
        sc.cancelJobGroup(group)
        val error = intercept[ExecutionException](job.get(30, TimeUnit.SECONDS))
        assert(error.getCause.getMessage.contains("cancel"), error.getCause.toString)
      } finally {
        sc.cancelJobGroup(group)
        thread.join(30.seconds.toMillis)
        waitForTasksToFinish()
      }
    }
  }

  Seq(false, true).foreach { interrupt =>
    // Dòng 1001 của mỗi trường hợp sau nằm ở file thứ hai
    Seq("ở file đầu" -> 1L, "sau khi đã sang file khác" -> 1001L).foreach {
      case (name, blockAt) =>
        test(s"huỷ job đang đọc $name, interruptOnCancel=$interrupt") {
          withDirectory("many") {
            checkCancel("select cho_huy(id) from t where v >= 0", blockAt, interrupt)
          }
        }
    }

    test(s"huỷ job đang đọc thư mục lẫn file Rust và Spark, interruptOnCancel=$interrupt") {
      Seq(1L, 3001L).foreach { blockAt =>
        withDirectory("mixed") {
          checkCancel("select cho_huy(id), ts from t where id >= 0", blockAt, interrupt)
        }
        checkCleanup()
      }
    }
  }

  // Nhóm G: số đo đọc bằng Spark

  /** numOutputRows của scan và tổng inputMetrics.recordsRead của mọi task. */
  private def readMetrics(query: String, engine: Boolean): (Long, Long) = {
    val records = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
        records.addAndGet(taskEnd.taskMetrics.inputMetrics.recordsRead)
      }
    }
    val sc = spark.sparkContext
    sc.listenerBus.waitUntilEmpty()
    sc.addSparkListener(listener)
    try {
      withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
        val df = spark.sql(query)
        df.collect()
        sc.listenerBus.waitUntilEmpty()
        val scanned = collect(df.queryExecution.executedPlan) {
          case scan: FileSourceScanExec => scan.metrics("numOutputRows").value
        }
        assert(scanned.length == 1, df.queryExecution.executedPlan.toString)
        (scanned.head, records.get)
      }
    } finally {
      sc.removeSparkListener(listener)
    }
  }

  // Điều kiện trên v % 7 và id % 7 không đẩy xuống được nên không row group nào bị bỏ
  Seq(
    ("many", "select id, v, s from t where v % 7 >= 0", 6000L, 6L, 0L),
    ("many", "select id from t where v % 7 < 0", 6000L, 6L, 0L),
    ("mixed", "select id, ts from t where id % 7 >= 0", 6000L, 1L, 1L)
  ).foreach { case (dir, query, total, native, bySpark) =>
    test(s"số đo đọc bằng Spark khi không bỏ row group, thư mục $dir: $query") {
      withDirectory(dir) {
        Seq(Nil, Seq(smallBatch), Seq(interpreted)).foreach { confs =>
          withSQLConf(confs: _*) {
            checkFiles(query, native, bySpark)()
            val expected = readMetrics(query, engine = false)
            assert(expected == ((total, total)))
            assert(readMetrics(query, engine = true) == expected)
          }
        }
      }
    }
  }
}
