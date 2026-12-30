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

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.plans.LeftSingle
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, ShuffledHashJoinExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/** Broadcast hash join chạy bằng Rust, bên quét là Parquet hoặc luồng dòng. */
class JoinSuite extends ParquetTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")
    .set(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key, "10485760")

  private var base: File = _

  private val sources = Seq("r" -> "luồng dòng", "p" -> "Parquet")

  private val ansi = SQLConf.ANSI_ENABLED.key -> "true"
  private val legacy = SQLConf.ANSI_ENABLED.key -> "false"
  private val aqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true"
  private val noAqe = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
  private val noCodegen = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"

  private def batch(rows: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> rows.toString

  // Dữ liệu

  // Mọi cột khoá suy ra từ k nên k null thì cả dòng khoá null
  private val keyExprs: Seq[(String, String)] = Seq(
    "k_b" -> "k % 2 = 0",
    "k_i8" -> "cast(k - 12 as tinyint)",
    "k_i16" -> "cast((k - 12) * 1000 as smallint)",
    "k_i32" -> "cast((k - 12) * 10000000 as int)",
    "k_i64" -> "(k - 12) * 100000000000L",
    "k_dec7" -> "cast((k - 12) * 1.25 as decimal(7,2))",
    "k_dec18" -> "cast((k - 12) * 1234567890.12 as decimal(18,2))",
    "k_dec38" -> ("cast(concat(cast(k - 12 as string), '123456789012345678901234567.5') " +
      "as decimal(38,4))"),
    "k_dt" -> "date_add(date'2020-01-01', k - 12)",
    "k_ts" -> "timestamp_micros((k - 12) * 3600000001L)",
    "k_ntz" -> "cast(timestamp_micros((k - 12) * 3600000007L) as timestamp_ntz)",
    "k_s" -> ("case when k is null then null when k = 3 then '' " +
      "when k = 4 then cast(X'ff00c3' as string) else concat('khoá ', cast(k as string)) end"),
    "k_bin" -> "cast(concat('b', cast(k as string)) as binary)",
    "k_f" -> floatKey("float"),
    "k_d" -> floatKey("double"))

  private val exactKeys = keyExprs.map(_._1).filterNot(Set("k_f", "k_d"))

  private def floatKey(t: String): String =
    s"case when k is null then null when k = 1 then cast('NaN' as $t) " +
      s"when k = 2 then cast('-0.0' as $t) when k = 3 then cast('0.0' as $t) " +
      s"else cast(k * 0.5D as $t) end"

  // Khoá của bên quét trải trên 35 giá trị, bên dựng 25, nên có trùng và có dòng không khớp
  private def table(rows: Int, keys: Int, partitions: Int): String = {
    val columns = keyExprs.map { case (name, expr) => s"$expr as $name" }.mkString(", ")
    "with src as (select id, cast(if(id % 13 = 0, null, id % " + keys + ") as int) as k, " +
      "cast(if(id % 6 = 0, null, id % 11 - 5) as int) as v " +
      s"from range(0, $rows, 1, $partitions)) select id, v, $columns from src"
  }

  private val Big = "4294967296L"

  override def beforeAll(): Unit = {
    super.beforeAll()
    base = Utils.createTempDir()

    register("s", table(240, 35, 3), 3)
    register("b", table(60, 25, 2), 2)
    register("hot", "select cast(1 as int) as k, id from range(0, 12000, 1, 2)", 2)
    register("probe", values("id, k", Seq("1L, 1", "2L, 2", "3L, null", "4L, 1")), 1)

    // Dòng 1 lỗi điều kiện, dòng 2 lỗi khoá
    register("err_cond", values("id, k, v", Seq("1, 1L, 5", s"2, $Big, 7")), 1)
    // Dòng 1 lỗi khoá, dòng 2 lỗi điều kiện
    register("err_key", values("id, k, v", Seq(s"1, $Big, 7", "2, 1L, 5")), 1)
    // Dòng 2 lỗi khi chiếu sau phép nối
    register("err_late", values("id, k, v", Seq("1, 1L, 7", "2, 1L, 5", "3, 1L, 9")), 1)
    register("err_dim", values("k, w", Seq("1, 5")), 1)
    // Khoá đầu null còn khoá sau sẽ tràn nếu bị tính
    register("err_null", values("id, n, s, k", Seq(
      s"1, cast(null as int), cast(null as string), $Big",
      "2, 1, 'a', 1L")), 1)
    register("err_pair", values("n, s, w", Seq("1, 'a', 1")), 1)

    writeParquet(spark.range(0, 600, 1, 6).selectExpr("id", "cast(id % 9 as int) as p"),
      new File(base, "many"))
    view("many")
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.range(0, 400, 1, 2).selectExpr("id", "cast(id % 8 as int) as p")
        .write.partitionBy("p").parquet(new File(base, "fact").getCanonicalPath)
    }
    view("fact")
    writeParquet(spark.range(0, 6, 1, 1).selectExpr("cast(id as int) as p",
      "cast(id % 3 as int) as w"), new File(base, "dim"))
    view("dim")
  }

  override def afterAll(): Unit = {
    try Utils.deleteRecursively(base) finally super.afterAll()
  }

  private def values(names: String, rows: Seq[String]): String =
    s"select * from values ${rows.mkString("(", "), (", ")")} as t($names)"

  private def view(name: String): Unit =
    spark.read.parquet(new File(base, name).getCanonicalPath).createOrReplaceTempView(name)

  /** Đăng ký cùng một dữ liệu thành hai view: name_r là luồng dòng, name_p là Parquet. */
  private def register(name: String, query: String, partitions: Int): Unit = {
    val (rows, schema) = withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      val df = spark.sql(query)
      (df.queryExecution.toRdd.map(_.copy()).collect().toSeq, df.schema)
    }
    def frame = spark.internalCreateDataFrame(
      spark.sparkContext.parallelize(rows, partitions), schema)
    frame.createOrReplaceTempView(s"${name}_r")
    val path = new File(base, name)
    writeParquet(frame, path)
    spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView(s"${name}_p")
  }

  // Hàm kiểm tra

  private def hashJoins(plan: SparkPlan): Seq[BroadcastHashJoinExec] =
    collectWithSubqueries(plan) { case j: BroadcastHashJoinExec => j }

  /** Spark dùng broadcast hash join, còn kế hoạch của engine không còn toán tử đó. */
  private def checkJoin(query: String, confs: (String, String)*): SparkPlan = {
    val planned = withSQLConf(confs :+ (NativeEngineConf.ENABLED.key -> "false"): _*) {
      // Subquery lọc phân vùng ở bước này chưa có kế hoạch vật lý nên không duyệt vào
      spark.sql(query).queryExecution.sparkPlan.collect { case j: BroadcastHashJoinExec => j }
    }
    assert(planned.nonEmpty, s"Spark không dùng broadcast hash join: $query")
    val plan = checkNative(query, confs: _*)
    assert(hashJoins(plan).isEmpty, s"Phép nối không chạy bằng Rust: $query\n$plan")
    plan
  }

  /** Phép nối ở lại Spark với đúng lý do, các toán tử khác vẫn chạy bằng Rust. */
  private def checkJoinFallback(
      query: String, reason: FallbackReason.Value, confs: (String, String)*): SparkPlan = {
    val plan = checkPartlyNative(query, reason, confs: _*)
    assert(hashJoins(plan).nonEmpty, s"Phép nối đáng lẽ ở lại Spark: $query\n$plan")
    plan
  }

  // Giữ nguyên thứ tự dòng, vì khung test sắp lại khi kế hoạch có broadcast
  private def rows(query: String, engine: Boolean): Seq[String] =
    withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
      spark.sql(query).collect().toSeq.map(_.toSeq.map {
        case bytes: Array[Byte] => bytes.toSeq
        case other => other
      }.toString)
    }

  private def checkOrder(query: String, confs: (String, String)*): Unit = {
    checkJoin(query, confs: _*)
    withSQLConf(confs: _*) {
      assert(rows(query, engine = true) == rows(query, engine = false),
        s"Thứ tự dòng khác Spark: $query")
    }
  }

  private val payload = "l.id, r.id, l.v, r.v, l.k_s, r.k_s, r.k_bin, r.k_dec38"

  /** Mọi loại nối trên cùng một điều kiện ON, l và r là bí danh hai bên. */
  private def joinQueries(src: String, on: String): Seq[String] = {
    val s = s"s_$src"
    val b = s"b_$src"
    Seq(
      s"select /*+ broadcast(r) */ $payload from $s l join $b r on $on",
      s"select /*+ broadcast(l) */ $payload from $b l join $s r on $on",
      s"select /*+ broadcast(r) */ $payload from $s l left join $b r on $on",
      s"select /*+ broadcast(l) */ $payload from $b l right join $s r on $on",
      s"select /*+ broadcast(r) */ l.id, l.v, l.k_s from $s l left semi join $b r on $on",
      s"select /*+ broadcast(r) */ l.id, l.v, l.k_s from $s l left anti join $b r on $on")
  }

  // Existence không nhận hint nên bên dựng phải là Parquet để tự broadcast
  private def existenceQueries(src: String, on: String): Seq[String] = Seq(
    s"select l.id, l.v from s_$src l where exists (select 1 from b_p r where $on) or l.v > 3",
    s"select l.id, exists (select 1 from b_p r where $on) as found from s_$src l")

  private def checkAllTypes(src: String, on: String, confs: (String, String)*): Unit =
    (joinQueries(src, on) ++ existenceQueries(src, on)).foreach(checkJoin(_, confs: _*))

  private def equal(keys: Seq[String]): String =
    keys.map(k => s"l.$k = r.$k").mkString(" and ")

  // Khoá

  exactKeys.foreach { key =>
    test(s"mọi loại nối với khoá $key") {
      checkAllTypes("p", equal(Seq(key)))
    }
  }

  sources.foreach { case (src, label) =>
    test(s"mọi loại nối trên cả hai chế độ ANSI, $label") {
      withEachAnsiMode {
        checkAllTypes(src, equal(Seq("k_i32")))
      }
    }
  }

  Seq(
    Seq("k_i8", "k_i16"),
    Seq("k_i32", "k_i16"),
    Seq("k_i32", "k_i64"),
    Seq("k_s", "k_dec38"),
    Seq("k_dt", "k_ts", "k_b"),
    exactKeys
  ).foreach { keys =>
    test(s"mọi loại nối với nhiều khoá ${keys.mkString(", ")}") {
      checkAllTypes("p", equal(keys))
    }
  }

  Seq(
    "số học" -> "l.k_i32 + 1 = r.k_i32 + 1",
    "hàm chuỗi" -> "upper(l.k_s) = upper(r.k_s) and concat(l.k_s, 'x') = concat(r.k_s, 'x')",
    "coalesce và if" -> "coalesce(l.v, 100) = if(r.v is null, 100, r.v)",
    "ngày theo múi giờ" -> "cast(l.k_ts as date) = cast(r.k_ts as date)",
    "giờ theo múi giờ" -> "hour(l.k_ts) = hour(r.k_ts)",
    "khác kiểu" -> "l.k_i16 = r.k_i8 * 1000L"
  ).foreach { case (name, on) =>
    test(s"khoá là biểu thức: $name") {
      checkAllTypes("p", on)
    }
  }

  test("khoá lồng quá sâu ở một trong hai bên thì về Spark") {
    def deep(column: String): String = (1 to 70).foldLeft(column)((e, _) => s"abs($e)")
    Seq(s"${deep("l.k_i32")} = r.k_i32", s"l.k_i32 = ${deep("r.k_i32")}").foreach { on =>
      checkJoinFallback(
        s"select /*+ broadcast(r) */ l.id, r.v + 1 from s_r l join b_r r on $on",
        FallbackReason.EXPRESSION)
    }
  }

  test("chuỗi dài bị nhân bản qua phép nối") {
    // 300 cặp, mỗi cặp hai chuỗi 1 MB, vượt giới hạn byte của một batch nhiều lần
    def side(char: String, rows: Int): String =
      s"(select id, concat(repeat('$char', 1000000), id) as s, id div 1000 as k from range($rows))"
    checkJoin("select /*+ broadcast(r) */ l.id, r.id, length(l.s), length(r.s), " +
      s"right(concat(l.s, r.s), 3) from ${side("a", 3)} l join ${side("b", 100)} r on l.k = r.k")
  }

  test("khoá so sánh null an toàn") {
    Seq("k_i32", "k_s", "k_ts", "k_dec18", "k_b").foreach { key =>
      joinQueries("p", s"l.$key <=> r.$key").foreach(checkJoin(_))
    }
  }

  sources.foreach { case (src, label) =>
    test(s"khoá FLOAT và DOUBLE có NaN và -0.0, $label") {
      Seq("k_f", "k_d").foreach { key =>
        val queries = joinQueries(src, equal(Seq(key))) ++
          existenceQueries(src, equal(Seq(key))) ++
          joinQueries(src, s"l.$key <=> r.$key and l.k_i32 = r.k_i32")
        queries.foreach { query =>
          assert(rows(query, engine = true).sorted == rows(query, engine = false).sorted,
            s"Engine khác Spark: $query")
        }
      }
    }
  }

  // Thứ tự dòng, khoá trùng, fan-out, rỗng

  sources.foreach { case (src, label) =>
    test(s"thứ tự dòng khi khoá trùng nhiều dòng, $label") {
      Seq("k_i32", "k_s", "k_b").foreach { key =>
        joinQueries(src, equal(Seq(key))).foreach(checkOrder(_))
      }
      joinQueries(src, equal(Seq("k_i8", "k_i16"))).foreach(checkOrder(_, batch(7)))
      joinQueries(src, "l.k_b = r.k_b and l.v < r.v").foreach(checkOrder(_, batch(1)))
    }

    test(s"bên dựng có khoá duy nhất, $label") {
      val unique = s"(select * from b_$src where id < 25)"
      Seq("k_i32", "k_s").foreach { key =>
        checkOrder(s"select /*+ broadcast(r) */ $payload from s_$src l " +
          s"join $unique r on l.$key = r.$key")
        checkOrder(s"select /*+ broadcast(r) */ $payload from s_$src l " +
          s"left join $unique r on l.$key = r.$key", batch(7))
      }
    }

    test(s"một dòng khớp nhiều hơn batch, $label") {
      Seq(
        s"select /*+ broadcast(h) */ l.id, h.id from probe_$src l join hot_$src h on l.k = h.k",
        s"select /*+ broadcast(h) */ l.id, h.id from probe_$src l " +
          s"left join hot_$src h on l.k = h.k and h.id < l.id * 10",
        s"select /*+ broadcast(h) */ l.id from probe_$src l " +
          s"left semi join hot_$src h on l.k = h.k and h.id > 11000",
        s"select /*+ broadcast(h) */ l.id from probe_$src l " +
          s"left anti join hot_$src h on l.k = h.k and h.id > 11000 + l.id * 600"
      ).foreach { query =>
        // Phép nhân tràn số ở chế độ ANSI làm LEFT và ANTI ở lại Spark
        checkOrder(query, legacy)
        checkOrder(query, legacy, batch(997))
      }
    }

    test(s"bên dựng rỗng, bên quét rỗng và không dòng nào khớp, $label") {
      val none = s"(select * from b_$src where id < 0)"
      val empty = s"(select * from s_$src where id < 0)"
      Seq("join", "left join", "left semi join", "left anti join").foreach { join =>
        val select = if (join.startsWith("left s") || join.startsWith("left a")) {
          "l.id, l.k_s"
        } else {
          payload
        }
        Seq(
          s"s_$src l $join $none r on l.k_i32 = r.k_i32",
          s"$empty l $join b_$src r on l.k_i32 = r.k_i32",
          s"s_$src l $join b_$src r on l.k_i32 = r.k_i32 + 7"
        ).foreach { from =>
          checkJoin(s"select /*+ broadcast(r) */ $select from $from", noAqe)
        }
      }
      existenceQueries(src, "r.k_i32 = l.k_i32 and r.id < 0").foreach(checkJoin(_, noAqe))
    }
  }

  // Điều kiện phụ

  // Các điều kiện không thể lỗi ở cả ANSI
  Seq(
    "l.v < r.v",
    "(l.v > r.v or r.v is null)",
    "r.v is null",
    "l.v > 0",
    "r.v > 0",
    "(l.k_s < r.k_s or l.v = r.v)",
    "coalesce(l.v, r.v) > 0",
    "l.v is not null and r.v in (1, 2, 3)",
    "l.k_ts <= r.k_ts and not (l.k_dec18 = r.k_dec18)"
  ).foreach { condition =>
    test(s"mọi loại nối với điều kiện phụ $condition") {
      checkAllTypes("p", s"l.k_b = r.k_b and l.k_i8 = r.k_i8 and $condition", ansi)
    }
  }

  sources.foreach { case (src, label) =>
    test(s"điều kiện chia ở chế độ LEGACY không lỗi nên chạy bằng Rust, $label") {
      checkAllTypes(src, "l.k_i32 = r.k_i32 and 100 div (l.v - r.v) > 0", legacy)
    }

    test(s"điều kiện có thể lỗi chạy bằng Rust, $label") {
      val on = "l.k_i32 = r.k_i32 and l.v + r.v > 0"
      joinQueries(src, on).take(2).foreach(checkJoin(_, ansi))
      // Lọc trên bên quét để luôn còn một đoạn Rust
      Seq(
        s"l.id, r.id from s_$src l left join b_$src r on $on where l.id >= 0",
        s"l.id, r.id from b_$src r right join s_$src l on $on where l.id >= 0",
        s"l.id from s_$src l left semi join b_$src r on $on where l.id >= 0",
        s"l.id from s_$src l left anti join b_$src r on $on where l.id >= 0"
      ).foreach { query =>
        checkJoin(s"select /*+ broadcast(r) */ $query", ansi)
      }
      checkJoin(s"select l.id from s_$src l where l.id >= 0 and " +
        s"(l.v > 3 or exists (select 1 from b_p r where $on))", ansi)
    }
  }

  // Lỗi

  sources.foreach { case (src, label) =>
    val errorConfs = Seq(Seq(ansi), Seq(ansi, batch(1)), Seq(ansi, noCodegen), Seq(ansi, noAqe))

    test(s"lỗi điều kiện và lỗi khoá: dòng quét nhỏ hơn được báo, $label") {
      Seq("err_cond" -> "DIVIDE_BY_ZERO", "err_key" -> "CAST_OVERFLOW").foreach {
        case (name, condition) =>
          val query = s"select /*+ broadcast(r) */ l.id, r.w from ${name}_$src l " +
            s"join err_dim_$src r on cast(l.k as int) = r.k and 100 div (l.v - r.w) >= 0"
          errorConfs.foreach(confs => checkNativeFails(query, condition, confs: _*))
      }
    }

    test(s"lỗi ở Project phía trên phép nối và LIMIT dừng trước dòng lỗi, $label") {
      val query = s"select /*+ broadcast(r) */ l.id, 100 div (l.v - r.w) as q " +
        s"from err_late_$src l join err_dim_$src r on l.k = r.k"
      errorConfs.foreach(confs => checkNativeFails(query, "DIVIDE_BY_ZERO", confs: _*))
      checkJoin(query, legacy)
      checkNative(s"$query limit 1", ansi)
      checkNative(s"select /*+ broadcast(r) */ l.id from err_late_$src l join err_dim_$src r " +
        "on l.k = r.k and 100 div (l.v - r.w) >= 0 limit 1", ansi)
    }

    test(s"lỗi trong khoá của bên quét và bên dựng, $label") {
      val probe = s"select /*+ broadcast(r) */ l.id, r.w from err_late_$src l " +
        s"left join err_dim_$src r on 100 div (l.v - 5) = r.k"
      errorConfs.foreach(confs => checkNativeFails(probe, "DIVIDE_BY_ZERO", confs: _*))
      checkJoin(probe, legacy)
      val build = s"select /*+ broadcast(r) */ l.id from err_late_$src l " +
        s"join err_dim_$src r on l.k = 100 div (r.w - 5)"
      checkNativeFails(build, "DIVIDE_BY_ZERO", ansi)
      checkJoin(build, legacy, noAqe)
    }

    // Spark gói hai khoá INT thành một BIGINT nên khoá đầu null thì không tính khoá sau.
    // Rust luôn tính hết các khoá nên để Spark nối.
    test(s"khoá đầu null với hai khoá số nguyên không được gây lỗi, $label") {
      val query = s"select /*+ broadcast(r) */ l.id, r.w from err_null_$src l " +
        s"left join err_pair_$src r on l.n = r.n and cast(l.k as int) = r.w"
      Seq(Seq(ansi), Seq(ansi, noCodegen), Seq(ansi, batch(1))).foreach { confs =>
        checkJoinFallback(query, FallbackReason.EXPRESSION, confs: _*)
      }
    }

    test(s"khoá đầu null với khoá chuỗi vẫn tính khoá sau nên lỗi, $label") {
      val query = s"select /*+ broadcast(r) */ l.id, r.w from err_null_$src l " +
        s"left join err_pair_$src r on l.s = r.s and cast(l.k as int) = r.w"
      Seq(Seq(ansi), Seq(ansi, noCodegen), Seq(ansi, batch(1))).foreach { confs =>
        checkNativeFails(query, "CAST_OVERFLOW", confs: _*)
      }
    }
  }

  // Kế hoạch nhiều tầng

  sources.foreach { case (src, label) =>
    test(s"nhiều phép nối chồng nhau, $label") {
      checkOrder(s"select /*+ broadcast(x), broadcast(y) */ l.id, x.id, y.id, x.k_dec18 " +
        s"from s_$src l join b_$src x on l.k_i32 = x.k_i32 " +
        s"left join b_$src y on l.k_s = y.k_s and y.v > x.v")
      checkJoin(s"select /*+ broadcast(x), broadcast(y), broadcast(z) */ l.id, x.v, z.v " +
        s"from s_$src l join b_$src x on l.k_i32 = x.k_i32 " +
        s"left anti join b_$src y on x.k_s = y.k_s and y.v = l.v " +
        s"left join b_$src z on x.k_i64 = z.k_i64 and z.id < 30 where l.v + x.v > 0", legacy)
      // Bên dựng cũng chứa một phép nối
      checkOrder(s"select /*+ broadcast(r) */ l.id, r.a, r.c from s_$src l join " +
        s"(select /*+ broadcast(y) */ x.k_i32 as key, x.id as a, y.id as c " +
        s"from b_$src x join b_$src y on x.k_s = y.k_s) r on l.k_i32 = r.key")
    }

    test(s"nối rồi GROUP BY, $label") {
      checkJoin(s"select /*+ broadcast(r) */ r.k_s, count(*), sum(l.v), sum(r.id), max(l.id) " +
        s"from s_$src l join b_$src r on l.k_i32 = r.k_i32 group by r.k_s")
      checkJoin(s"select /*+ broadcast(r) */ count(*), count(r.id), sum(l.id) " +
        s"from s_$src l left join b_$src r on l.k_i32 = r.k_i32")
    }

    test(s"tự nối dùng lại exchange, $label") {
      val query = s"select /*+ broadcast(x), broadcast(y) */ l.id, x.v, y.v " +
        s"from s_$src l join b_$src x on l.k_i32 = x.k_i32 " +
        s"join b_$src y on l.k_i32 = y.k_i32"
      val plan = checkJoin(query, noAqe)
      assert(collectWithSubqueries(plan) { case e: ReusedExchangeExec => e }.nonEmpty, plan)
      checkOrder(query, noAqe)
      checkOrder(query, aqe)
    }

    test(s"cột của mọi kiểu lấy từ cả hai bên, $label") {
      Seq("join", "left join").foreach { join =>
        checkOrder(s"select /*+ broadcast(r) */ l.*, r.* from s_$src l " +
          s"$join b_$src r on l.k_i32 = r.k_i32")
      }
      checkOrder(s"select /*+ broadcast(l) */ l.*, r.* from b_$src l " +
        s"right join s_$src r on l.k_i32 = r.k_i32", batch(7))
      // Không lấy cột nào của bên dựng hoặc bên quét
      checkJoin(s"select /*+ broadcast(r) */ l.id from s_$src l join b_$src r on l.k_s = r.k_s")
      checkJoin(s"select /*+ broadcast(r) */ r.id from s_$src l join b_$src r on l.k_s = r.k_s")
      checkJoin(s"select /*+ broadcast(r) */ count(*) " +
        s"from s_$src l join b_$src r on l.k_s = r.k_s")
    }
  }

  // Cấu hình thực thi

  Seq(
    "AQE bật" -> Seq(aqe),
    "AQE tắt" -> Seq(noAqe),
    "tắt whole stage" -> Seq(noCodegen),
    "tắt whole stage và AQE" -> Seq(noCodegen, noAqe),
    "batch 1 dòng" -> Seq(batch(1)),
    "batch 7 dòng" -> Seq(batch(7))
  ).foreach { case (name, confs) =>
    sources.foreach { case (src, label) =>
      test(s"các loại nối tiêu biểu, $name, $label") {
        checkAllTypes(src, "l.k_i32 = r.k_i32 and l.v <= r.v", confs: _*)
      }
    }
  }

  // Parquet nhiều file, phân vùng, subquery, hint

  test("nhiều file Parquet dùng chung một bảng") {
    Seq("join", "left join").foreach { join =>
      val query = s"select /*+ broadcast(d) */ m.id, m.p, d.w from many m $join dim d on m.p = d.p"
      val plan = checkJoin(query)
      assert(parquetMetric(plan, "nativeFiles") > 0 && parquetMetric(plan, "sparkFiles") == 0,
        plan)
      checkOrder(query, batch(7))
    }
  }

  test("bảng phân vùng nối trên cột phân vùng, có và không lọc bên chiều") {
    Seq(noAqe, aqe).foreach { mode =>
      checkJoin("select /*+ broadcast(d) */ f.id, f.p, d.w from fact f join dim d on f.p = d.p",
        mode)
      checkJoin("select /*+ broadcast(d) */ f.id, f.p from fact f join dim d " +
        "on f.p = d.p where d.w = 1", mode)
      checkJoin("select f.id from fact f left semi join dim d on f.p = d.p and d.w > 0", mode)
    }
  }

  test("IN, EXISTS, NOT EXISTS và EXISTS trong OR") {
    Seq("k_i32", "k_s").foreach { key =>
      Seq(
        s"$key in (select $key from b_p)",
        s"exists (select 1 from b_p r where r.$key = l.$key and r.v > l.v)",
        s"not exists (select 1 from b_p r where r.$key = l.$key)",
        s"not exists (select 1 from b_p r where r.$key = l.$key and r.v > l.v)",
        s"v > 3 or $key in (select $key from b_p where v > 0)",
        s"v > 3 or not exists (select 1 from b_p r where r.$key = l.$key)"
      ).foreach { predicate =>
        checkJoin(s"select id, v from s_p l where $predicate")
      }
    }
    // Không thể null nên NOT IN thành anti join thường
    checkJoin("select id from s_p where coalesce(k_i32, -1) not in " +
      "(select coalesce(k_i32, -2) from b_p)")
  }

  test("NOT IN có null ở bên dựng, bên quét, và bên dựng rỗng") {
    Seq("k_i32", "k_s", "k_i64", "k_dec38").foreach { key =>
      Seq("", " where id % 13 <> 0", " where id < 0", " where k_i32 is null").foreach { filter =>
        val query = s"select id from s_p where $key not in (select $key from b_p$filter)"
        checkNative(query, noAqe)
        // AQE bỏ hẳn phép nối khi bên dựng có null, vì kết quả chắc chắn rỗng
        compare(query, Seq(aqe))
        checkNative(s"select id from s_p where id >= 0 and $key not in " +
          s"(select $key from b_p$filter)", noAqe, batch(7))
      }
    }
  }

  test("nối không có khoá bằng nhau") {
    Seq(Seq(ansi), Seq(legacy, batch(7)), Seq(noAqe)).foreach { confs =>
      Seq(
        s"select /*+ broadcast(r) */ $payload from s_p l join b_p r on l.v < r.v",
        s"select /*+ broadcast(l) */ $payload from b_p l join s_p r on l.v < r.v",
        "select /*+ broadcast(r) */ l.id, r.id from s_p l cross join b_p r",
        "select /*+ broadcast(r) */ count(*) from s_p l cross join b_p r",
        s"select /*+ broadcast(r) */ $payload from s_p l left join b_p r on l.v < r.v - 3",
        s"select /*+ broadcast(l) */ $payload from b_p l right join s_p r on l.v < r.v - 3",
        "select /*+ broadcast(r) */ l.id, r.id from s_p l left join " +
          "(select * from b_p where id < 0) r on l.v < r.v",
        "select /*+ broadcast(r) */ l.id from s_p l left semi join b_p r on l.v < r.v",
        "select /*+ broadcast(r) */ l.id from s_p l left anti join b_p r on l.v < r.v",
        "select l.id, exists (select 1 from b_p r where r.v > l.v) from s_p l"
      ).foreach(checkNative(_, confs: _*))
    }
    // Phép trừ có thể tràn ở chế độ ANSI, nên các loại dừng sớm chỉ chạy bằng Rust ở LEGACY
    Seq("select /*+ broadcast(r) */ l.id from s_p l left semi join b_p r on l.v < r.v - 5",
      "select /*+ broadcast(r) */ l.id from s_p l left anti join b_p r on l.v < r.v - 5",
      "select l.id, exists (select 1 from b_p r where r.v > l.v + 4) from s_p l").foreach { q =>
      checkNative(q, legacy, batch(7))
    }
  }

  test("nối không có khoá giữ đúng thứ tự dòng của Spark") {
    Seq("l join b_p r on l.v < r.v", "l left join b_p r on l.v < r.v - 3").foreach { join =>
      val query = s"select /*+ broadcast(r) */ l.id, r.id from s_p $join"
      withSQLConf(noAqe, batch(11)) {
        assert(rows(query, engine = true) == rows(query, engine = false), query)
      }
    }
  }

  test("nối không có khoá: lỗi ở cặp đầu tiên và FULL OUTER") {
    val divide = "100 div (l.v - r.v) > 0"
    checkNativeFails(s"select /*+ broadcast(r) */ l.id, r.id from s_p l join b_p r on $divide",
      "DIVIDE_BY_ZERO", ansi)
    checkNative(s"select /*+ broadcast(r) */ l.id, r.id from s_p l join b_p r on $divide", legacy)
    checkNative(
      s"select /*+ broadcast(r) */ l.id + 1 from s_p l left semi join b_p r on $divide", ansi)
    checkNative(
      "select /*+ broadcast(r) */ l.id + 1, r.id from s_p l full outer join b_p r on l.v < r.v - 3")
  }

  test("subquery vô hướng") {
    // Không có hàm gộp nên Spark dùng LeftSingle
    checkJoin("select l.id, (select r.v from b_p r where r.id = l.id) as x from s_p l " +
      "where l.id >= 0", noAqe)
    checkJoin("select l.id, (select max(r.v) from b_p r where r.k_i32 = l.k_i32) as x " +
      "from s_p l")
    checkJoin("select l.id, (select count(*) from b_p r where r.k_s = l.k_s) as x from s_p l")
  }

  test("subquery vô hướng chạy bằng shuffled hash join") {
    val confs = Seq(noAqe, SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      "spark.sql.join.forceApplyShuffledHashJoin" -> "true")
    val unique = "select l.id, (select r.v from b_p r where r.id = l.id) as x from s_p l"
    val planned = withSQLConf(confs :+ (NativeEngineConf.ENABLED.key -> "false"): _*) {
      spark.sql(unique).queryExecution.sparkPlan.collect { case j: ShuffledHashJoinExec => j }
    }
    assert(planned.exists(_.joinType == LeftSingle), planned)
    checkNative(unique, confs: _*)
    checkNative("select l.id, (select r.v from b_p r where r.id = l.id and r.v <= l.v) as x " +
      "from s_p l", confs :+ batch(7): _*)
    checkNativeFails("select l.id, (select r.v from b_p r where r.k_i32 = l.k_i32) as x " +
      "from s_p l", "SCALAR_SUBQUERY_TOO_MANY_ROWS", confs: _*)
  }

  test("tự broadcast theo ngưỡng và không broadcast khi tắt ngưỡng") {
    val query = "select l.id, r.id from s_p l join b_p r on l.k_i32 = r.k_i32"
    checkJoin(query)
    val merged = checkNative(query, SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1")
    assert(hashJoins(merged).isEmpty && fallbacks(merged).isEmpty, merged)
    // AQE có thể đổi sort merge join thành broadcast lúc chạy
    val plan = checkNative(
      "select l.id, r.id from s_r l join b_r r on l.k_i32 = r.k_i32", aqe)
    assert(hashJoins(plan).isEmpty, plan)
  }

  test("khoá bên dựng có giá trị mà Rust phải nhờ JVM tính") {
    createData("pages",
      "select * from values (1, 'http://a.com/x'), (2, 'http://[::1]:80/x'), " +
        "(3, 'http://a_b.com/'), (4, 'mailto:x'), (5, null) as t(id, url)")
    val query = "select /*+ broadcast(r) */ l.id, r.id from pages l join pages r " +
      "on parse_url(l.url, 'HOST') = parse_url(r.url, 'HOST')"
    checkJoin(query)
    createData("pages", "select * from values (1, 'http://a.com/x'), (2, 'inva lid') as t(id, url)")
    checkNativeFails(query, "INVALID_URL", ansi, noAqe)
  }

  // Giải phóng bảng

  // Hàm riêng để không còn biến nào giữ kế hoạch sau khi trả về
  private def runRepeatedly(before: Int): Unit = {
    val df = spark.sql("select /*+ broadcast(r) */ l.id, r.id " +
      "from s_p l join b_p r on l.k_i32 = r.k_i32")
    val first = df.collect().length
    assert(NativeEngine.openTables() > 0, "đang giữ broadcast thì bảng phải còn mở")
    (1 to 10).foreach(_ => assert(df.collect().length == first))
    assert(NativeEngine.openTables() <= before + 1, "bảng bị dựng lại cho mỗi lần chạy")
  }

  test("chạy lặp lại nhiều lần không rò bảng") {
    val before = NativeEngine.openTables()
    runRepeatedly(before)
    (1 to 5).foreach { i =>
      checkJoin(s"select /*+ broadcast(r) */ l.id, r.id from s_p l " +
        s"join (select * from b_p where id < ${20 + i}) r on l.k_s = r.k_s")
      checkNativeFails("select /*+ broadcast(r) */ l.id from err_late_p l " +
        "join err_dim_p r on l.k = r.k and 100 div (l.v - r.w) >= 0", "DIVIDE_BY_ZERO", ansi)
    }
    // Bảng chỉ được giải phóng sau khi broadcast bị thu gom
    eventually(timeout(30.seconds), interval(200.milliseconds)) {
      System.gc()
      assert(NativeEngine.openTables() <= before, "bảng chưa được giải phóng")
    }
  }
}
