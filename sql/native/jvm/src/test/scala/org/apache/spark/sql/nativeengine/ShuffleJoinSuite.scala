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

import org.apache.spark.sql.execution.{SortExec, SparkPlan}
import org.apache.spark.sql.execution.joins.{ShuffledHashJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.internal.SQLConf

/**
 * Sort merge join và shuffled hash join chạy bằng Rust.
 *
 * Không chọn cột khoá nối ở dạng nguyên, vì khi đó khung test đòi đúng thứ tự dòng mà Spark
 * không cam kết giữa các dòng cùng khoá.
 */
class ShuffleJoinSuite extends ShuffleStageTestBase {

  private val Smj: Class[_] = classOf[SortMergeJoinExec]
  private val Shj: Class[_] = classOf[ShuffledHashJoinExec]

  // Mọi cột khoá suy ra từ k nên k null thì cả dòng khoá null
  private val keys: Seq[(String, String)] = Seq(
    "k" -> "k",
    "k_b" -> "k % 2 = 0",
    "k_i8" -> "cast(k - 12 as tinyint)",
    "k_i16" -> "cast((k - 12) * 1000 as smallint)",
    "k_i64" -> "(k - 12) * 100000000000L",
    "k_dec18" -> "cast((k - 12) * 1234567890.12 as decimal(18,2))",
    "k_dec38" -> ("cast(concat(cast(k - 12 as string), '123456789012345678901234567.5') " +
      "as decimal(38,4))"),
    "k_dt" -> "date_add(date'1970-01-01', (k - 12) * 500)",
    "k_ts" -> "timestamp_micros((k - 12) * 3600000001L)",
    "k_ntz" -> "cast(timestamp_micros((k - 12) * 3600000007L) as timestamp_ntz)",
    "k_s" -> ("case when k is null then null when k = 3 then '' " +
      "when k = 4 then cast(X'ff00c3' as string) else concat('khoá ', cast(k as string)) end"),
    "k_bin" -> "cast(concat('b', cast(k as string)) as binary)",
    "k_f" -> floating("float"),
    "k_d" -> floating("double"))

  private def floating(t: String): String =
    s"case when k is null then null when k = 1 then cast('NaN' as $t) " +
      s"when k = 2 then cast('-0.0' as $t) when k = 3 then cast('0.0' as $t) " +
      s"else cast(k * 0.5D as $t) end"

  private def table(rows: Int, distinct: Int, partitions: Int): String = {
    val columns = keys.filter(_._1 != "k").map { case (n, e) => s"$e as $n" }.mkString(", ")
    s"with src as (select id, cast(if(id % 13 = 0, null, id % $distinct) as int) as k, " +
      "cast(if(id % 6 = 0, null, id % 11 - 5) as int) as v " +
      s"from range(0, $rows, 1, $partitions)) select id, v, k, $columns from src"
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    parquetView("s", table(400, 35, 3))
    parquetView("b", table(150, 25, 2))
    parquetView("hot", "select id, 1 as k from range(0, 6000, 1, 3)")
    parquetView("probe", "select id, cast(if(id = 2, null, 1) as int) as k from range(0, 4, 1, 2)")
    // Khoá 0 chiếm chín phần mười số dòng
    parquetView("skew", "select id, cast(if(id % 10 < 9, 0, id % 200 + 1) as int) as k " +
      "from range(0, 12000, 1, 6)")
    parquetView("dim", "select id, cast(id as int) as k from range(0, 201, 1, 2)")
  }

  // Loại nối, gợi ý bên nào và cặp bảng
  private val joinTypes = Seq(
    ("join", "r", "s", "b"),
    ("join", "l", "b", "s"),
    ("left join", "r", "s", "b"),
    ("left join", "l", "b", "s"),
    ("right join", "l", "b", "s"),
    ("right join", "r", "s", "b"),
    ("full join", "r", "s", "b"),
    ("full join", "l", "b", "s"),
    ("left semi join", "r", "s", "b"),
    ("left anti join", "r", "s", "b"))

  // Bọc chuỗi trong concat để Spark không coi cột ra còn giữ thứ tự khoá
  private val payload = "l.id, r.id, l.v, r.v, concat(l.k_s, '|'), concat(r.k_s, '|'), " +
    "cast(r.k_dec38 as string)"

  private def joinQueries(hint: String, on: String): Seq[String] = joinTypes.map {
    case (join, side, left, right) =>
      val columns = if (join.startsWith("left s") || join.startsWith("left a")) {
        "l.id, l.v, concat(l.k_s, '|')"
      } else {
        payload
      }
      val target = if (hint == "merge") "l" else side
      s"select /*+ $hint($target) */ $columns from $left l $join $right r on $on"
  }

  /** Spark dùng đúng loại join, còn kế hoạch của engine không còn join, sort và shuffle Spark. */
  private def checkJoin(query: String, join: Class[_], confs: (String, String)*): SparkPlan = {
    val planned = sparkPlanOf(query, confs: _*)
    assert(operators(planned, join).nonEmpty,
      s"Spark không dùng ${join.getSimpleName}: $query\n$planned")
    checkStage(query, Seq(Smj, Shj, classOf[SortExec]), confs: _*)
  }

  private val strategies: Seq[(String, Class[_], String)] =
    Seq(("merge", Smj, "sort merge"), ("shuffle_hash", Shj, "hash"))

  private def equal(columns: Seq[String]): String =
    columns.map(c => s"l.$c = r.$c").mkString(" and ")

  strategies.foreach { case (hint, operator, name) =>
    variants.zipWithIndex.foreach { case (confs, i) =>
      test(s"$name join, mọi loại nối, cấu hình $i") {
        joinQueries(hint, equal(Seq("k"))).foreach(checkJoin(_, operator, confs: _*))
      }
    }

    keys.map(_._1).filter(_ != "k").foreach { key =>
      test(s"$name join với khoá $key") {
        joinQueries(hint, equal(Seq(key))).foreach(checkJoin(_, operator, ansi))
      }
    }

    test(s"$name join với nhiều khoá và khoá là biểu thức") {
      Seq(
        equal(Seq("k", "k_s", "k_dec38")),
        equal(Seq("k_b", "k_dt", "k_ts")),
        "l.k + 1 = r.k + 1",
        "upper(l.k_s) = upper(r.k_s)",
        "l.k_i16 = r.k_i8 * 1000L",
        "coalesce(l.k, -1) = coalesce(r.k, -1)"
      ).foreach { on =>
        joinQueries(hint, on).foreach(checkJoin(_, operator, legacy))
      }
    }

    test(s"$name join với khoá so sánh null an toàn") {
      Seq("l.k <=> r.k", "l.k_s <=> r.k_s", "l.k_d <=> r.k_d").foreach { on =>
        joinQueries(hint, on).foreach(checkJoin(_, operator, ansi))
      }
    }

    // Các điều kiện không thể lỗi ở cả ANSI
    Seq(
      "l.v < r.v",
      "(l.v > r.v or r.v is null)",
      "r.v is null",
      "l.v > 0",
      "r.v > 0",
      "coalesce(l.v, r.v) > 0",
      "(l.k_s < r.k_s or l.v = r.v)"
    ).foreach { condition =>
      test(s"$name join với điều kiện phụ $condition") {
        joinQueries(hint, s"l.k = r.k and $condition").foreach { query =>
          checkJoin(query, operator, ansi)
          checkJoin(query, operator, legacy, smallBatch, noCodegen)
        }
      }
    }

    test(s"$name join khi một khoá trùng rất nhiều dòng") {
      Seq(
        "l.id, r.id from probe l join hot r on l.k = r.k",
        "l.id, r.id from probe l left join hot r on l.k = r.k and r.id > 5990",
        "l.id, r.id from hot l full join probe r on l.k = r.k and l.id < r.id",
        "l.id from probe l left semi join hot r on l.k = r.k and r.id > 5000",
        "l.id from probe l left anti join hot r on l.k = r.k and r.id > 5998 + l.id"
      ).foreach { body =>
        val query = s"select /*+ $hint(r) */ $body"
        checkJoin(query, operator, legacy)
        checkJoin(query, operator, legacy, SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key ->
          "997")
      }
    }

    test(s"$name join khi một bên rỗng hoặc không dòng nào khớp") {
      // Bộ tối ưu của Spark không biết trước điều kiện này luôn sai
      val none = "(select * from b where id % 7 = 9)"
      val nothing = "(select * from s where id % 7 = 9)"
      Seq("join", "left join", "right join", "full join", "left anti join").foreach { join =>
        val columns = if (join == "left anti join") "l.id" else "l.id, r.id"
        Seq(
          s"s l $join $none r on l.k = r.k",
          s"$nothing l $join b r on l.k = r.k",
          s"s l $join b r on l.k = r.k + 1000"
        ).foreach { from =>
          val query = s"select /*+ $hint(r) */ $columns from $from"
          // AQE có thể bỏ cả phép nối nên chỉ so kết quả
          compare(query, Seq(aqe))
          checkNative(query, noAqe)
        }
      }
    }

    test(s"$name join với USING") {
      Seq("join", "left join", "right join", "full join").foreach { join =>
        Seq("k", "k_s").foreach { key =>
          val query = s"select /*+ $hint(r) */ concat($key, '|'), l.id, r.id " +
            s"from s l $join b r using ($key)"
          checkJoin(query, operator, ansi)
        }
      }
    }

    test(s"$name join từ EXISTS và NOT EXISTS") {
      Seq(
        s"exists (select 1 from b r where r.k = l.k and r.v > l.v)",
        s"not exists (select 1 from b r where r.k = l.k)",
        s"not exists (select 1 from b r where r.k = l.k and r.v > l.v)",
        s"k in (select k from b)"
      ).foreach { predicate =>
        val query = s"select id, v from s l where $predicate"
        val confs = if (operator == Shj) {
          Seq(aqe, SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "64MB")
        } else {
          Seq(aqe)
        }
        checkJoin(query, operator, confs: _*)
      }
    }

    test(s"$name join rồi GROUP BY và nối ba bảng") {
      variants.foreach { confs =>
        checkJoin(s"select /*+ $hint(r) */ count(*), count(r.id), sum(l.id), max(r.v) " +
          "from s l left join b r on l.k = r.k", operator, confs: _*)
        checkJoin(s"select /*+ $hint(x), $hint(y) */ l.id, x.id, y.id from s l " +
          "join b x on l.k = x.k left join b y on l.k_s = y.k_s and y.v > x.v",
          operator, confs: _*)
      }
    }
  }

  test("existence join từ EXISTS trong OR") {
    Seq("r.k = l.k", "r.k_s = l.k_s and r.v > l.v").foreach { on =>
      variants.foreach { confs =>
        checkJoin(s"select id, v from s l where v > 3 or exists (select 1 from b r where $on)",
          Smj, confs: _*)
      }
      checkJoin(s"select id, v from s l where v > 3 or not exists (select 1 from b r where $on)",
        Smj, ansi)
    }
  }

  test("sort merge join giữ thứ tự khoá trong từng partition") {
    Seq("join", "left join", "right join", "left semi join").foreach { join =>
      Seq("k", "k_s", "k_d").foreach { key =>
        val side = if (join == "right join") "r" else "l"
        // Chỉ chọn khoá nên khung test so đúng thứ tự
        checkJoin(s"select /*+ merge(l) */ $side.$key from s l $join b r on l.$key = r.$key",
          Smj, noAqe)
      }
    }
  }

  test("chuỗi dài bị nhân bản qua phép nối") {
    // 300 cặp, mỗi cặp hai chuỗi 500 KB, vượt giới hạn byte của một batch nhiều lần
    def side(char: String, rows: Int): String =
      s"(select id, concat(repeat('$char', 500000), id) as s, id div 1000 as k " +
        s"from hot where id < $rows)"
    Seq("merge", "shuffle_hash").foreach { hint =>
      checkNative(s"select /*+ $hint(r) */ l.id, r.id, length(l.s), length(r.s), " +
        s"right(concat(l.s, r.s), 3) from ${side("a", 3)} l join ${side("b", 100)} r on l.k = r.k")
    }
  }

  test("dữ liệu lệch được AQE chia partition") {
    val confs = Seq(aqe,
      SQLConf.SHUFFLE_PARTITIONS.key -> "8",
      SQLConf.SKEW_JOIN_SKEWED_PARTITION_FACTOR.key -> "2",
      SQLConf.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD.key -> "1KB",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "2KB")
    Seq("merge", "shuffle_hash").foreach { hint =>
      Seq("join", "left join").foreach { join =>
        val query = s"select /*+ $hint(r) */ l.id, r.id from skew l $join dim r on l.k = r.k"
        val planned = sparkPlanOf(query, confs: _*)
        val skewed = collect(planned) {
          case j: SortMergeJoinExec if j.isSkewJoin => j
          case j: ShuffledHashJoinExec if j.isSkewJoin => j
        }
        assert(skewed.nonEmpty, s"Dữ liệu chưa đủ lệch: $query\n$planned")
        // Engine được phép trả join lệch về Spark nên chỉ so kết quả
        compare(query, confs)
      }
    }
  }

  test("lỗi ở điều kiện và ở khoá") {
    parquetView("err", "select * from values (1L, 1, 1L, 5), (2L, 1, 4294967296L, 7) " +
      "as t(id, k, big, v)")
    parquetView("one", "select * from values (1L, 1, 5) as t(id, k, w)")
    Seq("merge", "shuffle_hash").foreach { hint =>
      val condition = s"select /*+ $hint(r) */ l.id from err l join one r " +
        "on l.k = r.k and 100 div (l.v - r.w) >= 0"
      val key = s"select /*+ $hint(r) */ l.id from err l join one r on cast(l.big as int) = r.k"
      Seq(Seq(ansi), Seq(ansi, noAqe), Seq(ansi, noCodegen, smallBatch)).foreach { confs =>
        checkNativeFails(condition, "DIVIDE_BY_ZERO", confs: _*)
        checkNativeFails(key, "CAST_OVERFLOW", confs: _*)
      }
      checkNative(condition, legacy)
      checkNative(key, legacy)
      // Điều kiện có thể lỗi ở join không phải INNER được phép về Spark
      Seq("left join", "full join").foreach { join =>
        compare(s"select /*+ $hint(r) */ l.id, r.id from err l $join one r " +
          "on l.k = r.k and 100 div (l.v - r.w) >= 0", Seq(ansi))
      }
    }
  }
}
