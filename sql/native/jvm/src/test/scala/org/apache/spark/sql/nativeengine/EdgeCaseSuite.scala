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

import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration._

import org.apache.spark.TaskContext
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.optimizer.{CollapseProject, CombineFilters}
import org.apache.spark.sql.catalyst.optimizer.{PushDownPredicates, PushPredicateThroughNonJoin}
import org.apache.spark.sql.execution.exchange.Exchange
import org.apache.spark.sql.execution.streaming.runtime.StreamingQueryWrapper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.TaskInputThreads

/** Batch mà một luồng phụ còn giữ sau khi task đã kết thúc. */
private object EdgeCaseProbe {
  val batch = new AtomicReference[ColumnarBatch]()
}

/** Các tình huống hiếm: dừng sớm, bảng rất rộng, giá trị rất lớn, nhiều partition. */
class EdgeCaseSuite extends NativeEngineTestBase {

  private val ansi: (String, String) = SQLConf.ANSI_ENABLED.key -> "true"

  private def batch(rows: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> rows.toString

  private val keepLayers: (String, String) = SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
    Seq(PushDownPredicates, PushPredicateThroughNonJoin, CombineFilters, CollapseProject)
      .map(_.ruleName).mkString(",")

  private def view(name: String, ddl: String, rows: Seq[Row], partitions: Int = 1): Unit =
    spark.createDataFrame(spark.sparkContext.parallelize(rows, partitions),
      StructType.fromDDL(ddl)).createOrReplaceTempView(name)

  override def beforeAll(): Unit = {
    super.beforeAll()
    view("t", "id bigint, a int, b int", (0 until 100).map(i => Row(i.toLong, i, i % 5)), 3)
    view("big", "id bigint, s string", (0 until 10000).map(i => Row(i.toLong, s"dòng $i")))
    // Một partition thì Spark không chèn shuffle, nên phép gộp đọc thẳng từ LIMIT
    view("stop", "x int", (0 until 20).map(i => Row(if (i == 12) 0 else 1)))
    spark.table("stop").coalesce(1).createOrReplaceTempView("stop")
    // Hai lỗi khác loại nằm ở hai dòng, mỗi bảng một thứ tự
    def twoErrors(name: String, overflow: Int, zero: Int): Unit =
      view(name, "id bigint, a int, b int, c int", (0 until 1000).map { i =>
        Row(i.toLong, if (i == overflow) Int.MaxValue else 1, if (i == zero) 0 else 1, 1)
      })
    twoErrors("overflow_first", 300, 700)
    twoErrors("zero_first", 700, 300)
    view("narrow", "id bigint, a tinyint, b tinyint", (0 until 1000).map { i =>
      val v: Byte = if (i == 300) 100 else if (i == 301) 127 else 1
      Row(i.toLong, v, v)
    })
  }

  // Dừng sớm khi dòng kế tiếp bị lỗi.

  Seq(3, 4, 12, 4096).foreach { size =>
    test(s"LIMIT trong subquery dừng ngay trước dòng lỗi, batch $size dòng") {
      Seq(4, 11, 12).foreach { n =>
        Seq(s"select 10 div x as q from stop limit $n",
          s"select x as q from stop where 10 div x > 0 limit $n").foreach { source =>
          checkNative(s"select sum(q), count(*) from ($source)", ansi, batch(size))
          checkNative(s"select q from ($source) order by q", ansi, batch(size))
        }
      }
      checkNativeFails("select sum(q) from (select 10 div x as q from stop limit 13)",
        "DIVIDE_BY_ZERO", ansi, batch(size))
    }
  }

  test("LIMIT trong subquery dừng trước lỗi của toán tử Spark bên dưới") {
    spark.udf.register("same_int", (v: Int) => v)
    val source = "(select x, 10 div same_int(x) as q from stop) a"
    Seq(4, 12, 4096).foreach { size =>
      checkPartlyNative(s"select sum(r) from (select q + x as r from $source limit 12)",
        FallbackReason.EXPRESSION, ansi, batch(size), keepLayers)
    }
  }

  Seq("overflow_first", "zero_first").foreach { name =>
    test(s"Filter và Project lỗi khác loại ở hai dòng: $name") {
      val query = s"select id, a + c as r from $name where a div b >= 0"
      Seq(7, 4096).foreach { size =>
        checkNativeFails(query, "", ansi, batch(size))
        checkNative(s"$query limit 300", ansi, batch(size))
        checkNativeFails(s"$query limit 301", "", ansi, batch(size))
      }
    }
  }

  test("lỗi mang giá trị của đúng dòng đầu tiên") {
    Seq(7, 300, 4096).foreach { size =>
      checkNativeFails("select id, a + b as r from narrow", "", ansi, batch(size))
      checkNativeFails("select id from narrow where a + b > 0", "", ansi, batch(size))
    }
  }

  // Bảng nhiều cột hơn giới hạn sinh mã thì Spark tính điều kiện đúng thứ tự viết.

  Seq(99, 100, 101).foreach { width =>
    test(s"thứ tự điều kiện lọc trên bảng $width cột, ANSI") {
      val names = (3 to width).map(i => s"c$i")
      val rows = Seq[(Any, Any)]((null, 0), (1, null), (1, 5), (0, 5)).map { case (a, b) =>
        Row.fromSeq(Seq(a, b) ++ names.map(_ => 1))
      }
      withTempView("wide") {
        view("wide", (Seq("a", "b") ++ names).map(_ + " int").mkString(", "), rows)
        Seq(
          "a is not null and 10 div b > 0 and a > 0",
          "10 div coalesce(b, 0) > 0 and b is not null",
          "b is not null and 10 div b > 0 and a is not null",
          "10 div b > 0 and a > 0",
          "a > 0 and 10 div b > 0").foreach { condition =>
          Seq("true", "false").foreach { legacy =>
            checkNative(s"select * from wide where $condition", ansi,
              SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> legacy)
          }
        }
      }
    }
  }

  // Giá trị và biểu thức rất lớn.

  test("hằng chuỗi 300 KB trong so sánh, CASE và COALESCE với batch 10000 dòng") {
    val long = "repeat('x', 300000)"
    checkNative(s"select id from big where s = $long or id = 7")
    checkNative(s"select id, s < $long as r from big")
    checkNative(s"select id, case when id = 5 then $long end as r from big")
    checkNative(s"select id, coalesce(s, $long) as r from big")
    checkNative(s"select id, s in ($long, 'dòng 9') as r from big")
  }

  test("cột chỉ gồm hằng chuỗi 300 KB") {
    val query = "select id, repeat('x', 300000) as s from big"
    withSQLConf(NativeEngineConf.ENABLED.key -> "true") {
      val df = spark.sql(query)
      assert(nativePlans(df.queryExecution.executedPlan).nonEmpty)
      df.write.format("noop").mode("overwrite").save()
    }
  }

  test("CASE 2000 nhánh chuỗi không giữ quá nhiều bộ nhớ") {
    val branches = (0 until 2000).map(i => s"when id = $i then 'giá trị số $i'").mkString(" ")
    checkNative(s"select id, case $branches else s end as r from big")
  }

  test("IN có 20000 hằng số") {
    val list = (0 until 20000).map(i => s"'dòng ${i * 3}'").mkString(", ")
    checkNative(s"select id from big where s in ($list)")
  }

  // Tài nguyên.

  test("gộp nhiều partition vào một task thì trả tài nguyên ngay khi hết partition") {
    withSQLConf(NativeEngineConf.ENABLED.key -> "true") {
      val df = spark.range(0, 2000, 1, 200).selectExpr("id", "id as v").where("id % 2 = 0")
      assert(nativePlans(df.queryExecution.executedPlan).nonEmpty)
      val open = df.queryExecution.toRdd.coalesce(1).mapPartitions { rows =>
        rows.map(_ => NativeEngine.openExecutions())
      }.collect()
      assert(open.length == 1000)
      assert(open.max <= 2, s"có lúc giữ ${open.max} lần chạy cùng lúc")
    }
  }

  // Dữ liệu đi qua engine.

  test("đầu vào dạng cột qua nhiều batch: Parquet và cache") {
    withTempPath { dir =>
      spark.range(0, 5000, 1, 2).selectExpr("id",
        "if(id % 7 = 0, null, concat('s', id % 13)) as s",
        "cast(id % 100 as int) as a", "cast(id % 11 as int) as b")
        .write.parquet(dir.getCanonicalPath)
      withTempView("pq") {
        spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("pq")
        val small = SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> "7"
        val query = "select id, coalesce(s, 'x') as s, case when b <> 0 then a div b end as r " +
          "from pq where a % 3 <> 0"
        checkNative(query, ansi, small, batch(100))
        checkNativeFails("select id, a div b as r from pq", "DIVIDE_BY_ZERO", ansi, small)
        spark.table("pq").cache()
        try {
          checkNative(query, ansi, batch(100))
        } finally {
          spark.table("pq").unpersist(true)
        }
      }
    }
  }

  test("DECIMAL đi qua ở mọi cách lưu của Spark, có lọc và nhiều batch") {
    def dec(v: String): java.math.BigDecimal = new java.math.BigDecimal(v)
    val rows = (0 until 100).map { i =>
      val sign = if (i % 2 == 0) "" else "-"
      val values: Seq[Any] = if (i % 9 == 0) {
        Seq.fill(6)(null)
      } else {
        Seq("999.99", i.toString, "0.0001", "999999999999999999", "0.0000000000000000001", "1.5")
          .map(v => dec(sign + v))
      }
      Row.fromSeq(Seq(i.toLong, i % 3 == 0) ++ values)
    }
    withTempView("dec") {
      view("dec", "id bigint, f boolean, a decimal(5,2), b decimal(9,0), c decimal(10,4), " +
        "d decimal(18,0), e decimal(19,19), g decimal(38,37)", rows, 2)
      checkNative("select * from dec where f", batch(3))
      checkNative("select g, e, d, c, b, a, id from dec", batch(1))
    }
  }

  test("hơn 30 toán tử liền nhau được tách thành nhiều đoạn") {
    val query = (1 to 40).foldLeft("select id, a from t") { (inner, i) =>
      s"select id, a + 1 as a from ($inner) x$i where a <> ${i * 3}"
    }
    val plan = checkNative(query, keepLayers, ansi)
    assert(nativePlans(plan).size >= 2, plan.toString)
  }

  test("biểu thức sâu quanh ngưỡng nằm dưới 28 toán tử") {
    (18 to 34 by 2).foreach { terms =>
      val sum = Seq.fill(terms)("a").mkString(" + ")
      val query = (1 to 28).foldLeft(s"select id, $sum as s from t where $sum >= 0") {
        (inner, i) => s"select id, s from ($inner) x$i where id <> $i"
      }
      withClue(s"$terms số hạng: ") {
        withSQLConf(keepLayers, ansi) {
          def rows(engine: Boolean): Seq[Row] =
            withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
              spark.sql(query).collect().toSeq
            }
          assert(rows(engine = true) == rows(engine = false))
        }
      }
    }
  }

  test("maxRecordsPerBatch bằng 0 hoặc âm, maxBytesPerBatch rất nhỏ") {
    Seq("0", "-1").foreach { records =>
      val confs = Seq(SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> records,
        SQLConf.ARROW_EXECUTION_MAX_BYTES_PER_BATCH.key -> "100", ansi)
      checkNativeFails("select id, a + c as r from overflow_first", "", confs: _*)
      checkNative("select id from t where a > 3", confs: _*)
    }
  }

  test("đối số hàm gộp và khoá sắp xếp vượt 256 MB trong một batch") {
    createData("wide", "select id, 40000 as n from range(0, 1000, 1, 1)", partitions = 1)
    checkNative("select sum(size(sequence(id, id + n))) as r from wide")
    checkNative("select id, n from wide sort by sequence(-id, n - id)")
  }

  test("count_min_sketch lớn trên nhiều nhóm, có nhóm chỉ gồm null") {
    createData("groups", "select id % 300 as k, if(id % 300 < 200, null, id) as v " +
      "from range(0, 3000, 1, 2)")
    checkNative("select k, xxhash64(s) as h from (select k, " +
      "count_min_sketch(v, 0.0001d, 0.95d, 1) as s from groups group by k)")
  }

  test("Project và Filter trên truy vấn streaming chạy bằng Rust") {
    withTempPath { dir =>
      spark.range(10).write.parquet(dir.getCanonicalPath)
      withTempView("stream_out") {
        val query = spark.readStream.schema("id bigint").parquet(dir.getCanonicalPath)
          .where("id > 2").selectExpr("id + 1 as r")
          .writeStream.format("memory").queryName("stream_out")
          .trigger(Trigger.AvailableNow()).start()
        try {
          query.processAllAvailable()
          val plan = query.asInstanceOf[StreamingQueryWrapper]
            .streamingQuery.lastExecution.executedPlan
          assert(nativePlans(plan).nonEmpty, plan.toString)
          checkAnswer(spark.table("stream_out"), (4L to 10L).map(Row(_)))
        } finally {
          query.stop()
        }
      }
    }
  }

  // Lý do quay về Spark.

  test("đường dẫn thư viện sai thì quay về Spark") {
    checkFallback("select id, a + b as r from t", FallbackReason.LIBRARY_NOT_FOUND,
      NativeEngineConf.LIBRARY_PATH.key -> "/khong/co/libspark_native_engine.so")
  }

  test("InSet với ngưỡng 0") {
    withTempView("fp") {
      view("fp", "id bigint, a double",
        Seq(Row(1L, 1.0), Row(2L, Double.NaN), Row(3L, -0.0), Row(4L, null)))
      val low = SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> "0"
      checkNative("select id, a in (1.0D, 0.0D) as r, a in (2.0D, null) as n, " +
        "a in (cast('NaN' as double), null) as s from fp", low)
      checkNative("select id, a in (5, 7) as r from t", low)
    }
  }

  test("try_abs, try_negative và dấu cộng một ngôi trên số thực chạy bằng Rust") {
    withTempView("fp") {
      view("fp", "id bigint, a double, f float",
        Seq(Row(1L, -1.5, -0.0f), Row(2L, Double.NaN, Float.MinValue), Row(3L, null, null)))
      checkNative("select id, try_abs(a), try_negative(a), try_abs(f), try_negative(f), +a from fp")
    }
  }

  test("subquery trong Filter chạy bằng Rust") {
    checkNative("select * from t where a > (select max(b) from t)")
  }

  test("khác biệt đã biết: Spark tính trước biểu thức con dùng chung") {
    withTempView("shared") {
      view("shared", "a int, b bigint, c bigint", Seq(Row(0, null, null)))
      def outcome(engine: Boolean): Outcome =
        withSQLConf(ansi, NativeEngineConf.ENABLED.key -> engine.toString) {
          outcomeOf(spark.sql(
            "select b + (10 div a) as x, c + (10 div a) as y from shared").collect().toSeq)
        }
      outcome(engine = false) match {
        case f: Failure => assert(f.condition == "DIVIDE_BY_ZERO")
        case other => fail(s"Spark không còn báo lỗi, cần sửa mục 9 của HO_TRO.md: $other")
      }
      assert(outcome(engine = true) == Rows(Seq(Row(null, null))))
    }
  }

  // Hàm đọc tên file theo dòng đang đọc nên Rust không được đọc trước dòng nào ở bên dưới.

  test("input_file_name() phía trên bộ lọc") {
    withTempPath { dir =>
      spark.range(0, 60, 1, 3).selectExpr("id", "cast(id % 4 as int) as a")
        .write.parquet(dir.getCanonicalPath)
      withTempView("files") {
        spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("files")
        val name = "input_file_name() as f, input_file_block_start() as s, " +
          "input_file_block_length() as l"
        checkFallback(s"select $name, id from files where a > 0",
          FallbackReason.NON_DETERMINISTIC)
        // Bước gộp đứng trên Project chỉ đọc cột f đã có sẵn nên được chạy bằng Rust
        checkPartlyNative(
          s"select f, count(*) from (select $name, id from files where a > 0) group by f",
          FallbackReason.NON_DETERMINISTIC)
        // Phía trên exchange thì tên file đã nằm trong dữ liệu
        val plan = checkPartlyNative(
          s"select f, id + 1 as r from (select $name, id from files where a > 0 " +
            "distribute by id) where id > 5",
          FallbackReason.NON_DETERMINISTIC, keepLayers)
        val aboveExchange = nativePlans(plan).forall(collect(_) { case e: Exchange => e }.nonEmpty)
        assert(aboveExchange, plan.toString)
      }
    }
  }

  /** Tách riêng để không biến cục bộ nào của test còn giữ batch khi dọn rác. */
  private def keepLastBatch(): Unit = {
    val df = spark.sql("select id, s from big where id >= 100")
    nativePlans(df.queryExecution.executedPlan).head.executeColumnar().mapPartitions { batches =>
      TaskInputThreads.registerUnawaited(TaskContext.get())
      EdgeCaseProbe.batch.set(batches.next())
      Iterator.single(1)
    }.collect()
  }

  private def readKeptBatch(): (Long, String) = {
    val batch = EdgeCaseProbe.batch.getAndSet(null)
    (batch.column(0).getLong(0), batch.column(1).getUTF8String(0).toString)
  }

  test("batch cuối còn đọc được khi task có luồng phụ không được chờ") {
    withSQLConf(NativeEngineConf.ENABLED.key -> "true")(keepLastBatch())
    assert(ArrowUtils.rootAllocator.getAllocatedMemory > 0)
    assert(readKeptBatch() == (100L, "dòng 100"))
    // Hết người giữ thì bộ nhớ phải được trả sau khi dọn rác
    eventually(timeout(30.seconds), interval(100.milliseconds)) {
      System.gc()
      assert(ArrowUtils.rootAllocator.getAllocatedMemory == 0)
    }
  }
}
