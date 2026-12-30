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

import scala.util.Random

import org.apache.spark.sql.internal.SQLConf

/** So engine với Spark trên phép nối và hàm cửa sổ sinh ngẫu nhiên. */
class JoinWindowRandomSuite extends RandomQueries {
  import RandomValues._
  import SqlKind._

  private val JoinData: Seq[TableColumn] = Seq(
    TableColumn("k1", "int", r => r.nextInt(8).toString),
    TableColumn("k2", "double",
      r => quote(pick(r, Seq("0.0", "-0.0", "NaN", "1.5", "-2.0")))),
    TableColumn("k3", "string", r => quote(pick(r, Seq("", "a", "B", "chữ", "😀")))),
    TableColumn("k4", "decimal(10,2)",
      r => quote(pick(r, Seq("1.00", "-2.50", "0.00", "99.99")))),
    TableColumn("k5", "array<int>",
      r => pick(r, Seq("array(1)", "array(1, null)", "array()"))),
    TableColumn("v1", "int", r => (r.nextInt(101) - 50).toString),
    TableColumn("v2", "bigint", r => (r.nextInt(2000) - 1000).toString),
    TableColumn("v3", "string", r => pick(r, edges(Str))),
    TableColumn("v4", "double", r => pick(r, edges(F64))))

  private val WindowData: Seq[TableColumn] = Seq(
    TableColumn("p", "int", r => r.nextInt(4).toString),
    TableColumn("q", "string", r => quote(pick(r, Seq("a", "b")))),
    TableColumn("o", "int", r => r.nextInt(9).toString),
    TableColumn("o2", "double", r => quote(pick(r,
      Seq("0.0", "-0.0", "1.0", "1.5", "3.0", "NaN", "Infinity", "-Infinity")))),
    TableColumn("od", "date", r => s"date_from_unix_date(${19000 + r.nextInt(10)})"),
    TableColumn("ot", "timestamp",
      r => s"timestamp_seconds(${1700000000 + r.nextInt(12) * 1800})"),
    TableColumn("v1", "int", r => (r.nextInt(101) - 50).toString),
    TableColumn("v2", "bigint", r => (r.nextInt(2000001) - 1000000).toString),
    // Bội của 0.25 cộng theo thứ tự nào cũng ra cùng một tổng, và không có số 0 âm
    TableColumn("v3", "double", r => {
      if (r.nextInt(30) == 0) quote(pick(r, Seq("NaN", "Infinity")))
      else ((r.nextInt(801) - 400) * 0.25).toString
    }),
    TableColumn("v4", "string", r => pick(r, edges(Str))),
    TableColumn("v5", "decimal(10,2)",
      r => quote(java.math.BigDecimal.valueOf(r.nextInt(2001) - 1000L, 2).toPlainString)),
    TableColumn("v6", "double", r => pick(r, edges(F64))))

  override def beforeAll(): Unit = {
    super.beforeAll()
    createData("join_a", valuesQuery(randomFor(0, 1), 90, JoinData))
    createData("join_b", valuesQuery(randomFor(0, 2), 60, JoinData))
    createData("win", valuesQuery(randomFor(0, 3), 150, WindowData))
  }

  private val Kinds = Seq("join", "left join", "right join", "full join", "left semi join",
    "left anti join", "cross join")

  private val Extras = Seq("a.v1 < b.v1", "a.v1 + b.v1 > 0", "a.v3 <> b.v3", "a.v4 <= b.v4",
    "a.v4 = b.v4", "a.v2 % 3 = b.v1 % 3", "a.v1 > 0", "b.v1 is null or a.v1 > b.v1",
    "a.k2 > b.k2", "a.k3 < b.k3 and a.v1 <> b.v1")

  private val Hints = Seq("", "", "broadcast(b)", "broadcast(a)", "merge(b)", "shuffle_hash(b)",
    "shuffle_hash(a)", "shuffle_replicate_nl(b)")

  private case class JoinQuery(
      hint: String,
      kind: String,
      keys: Seq[String],
      extra: Option[String],
      columns: Seq[String]) {

    def sql: String = {
      val comment = if (hint.isEmpty) "" else s"/*+ $hint */ "
      val condition = (keys ++ extra.map(e => s"($e)")).mkString(" and ")
      val clause =
        if (kind != "cross join") s" on ${if (condition.isEmpty) "true" else condition}"
        else if (condition.isEmpty) ""
        else s" where $condition"
      s"select $comment${columns.mkString(", ")} from join_a a $kind join_b b$clause"
    }

    def smaller: Iterator[JoinQuery] =
      (extra.map(_ => copy(extra = None)).toList ++
        keys.indices.map(i => copy(keys = keys.patch(i, Nil, 1))) ++
        Some(copy(hint = "")).filter(_ => hint.nonEmpty) ++
        Some(copy(columns = columns.take(1))).filter(_ => columns.size > 1)).iterator
  }

  private def joinQuery(random: Random): JoinQuery = {
    val kind = pick(random, Kinds)
    val keys = if (kind == "cross join") {
      Nil
    } else {
      random.shuffle(Seq("k1", "k2", "k3", "k4", "k5")).take(random.nextInt(3))
        .map(k => s"a.$k ${pick(random, Seq("=", "=", "<=>"))} b.$k")
    }
    val wanted = if (keys.isEmpty) random.nextInt(8) != 0 else random.nextBoolean()
    val extra = if (wanted) Some(pick(random, Extras)) else None
    val columns = if (kind == "left semi join" || kind == "left anti join") {
      Seq("a.id", "a.k2", "a.v3")
    } else {
      Seq("a.id", "b.id", "a.k2", "b.k3", "a.v3", "b.v4")
    }
    JoinQuery(pick(random, Hints), kind, keys, extra, columns)
  }

  // IN, NOT IN, EXISTS và truy vấn con vô hướng được Spark đổi thành các kiểu nối đặc biệt
  private def subquery(random: Random): String = {
    val key = pick(random, Seq("k1", "k2", "k3", "k4"))
    val inner = pick(random,
      Seq("b.v1 > 0", "b.v1 > 40", "b.k1 is not null", "b.v1 > a.v1", "b.k1 = a.k1"))
    pick(random, Seq(
      s"select a.id, a.$key from join_a a where a.$key not in " +
        s"(select b.$key from join_b b where $inner)",
      s"select a.id from join_a a where exists " +
        s"(select 1 from join_b b where b.$key = a.$key and $inner) or a.v1 > 25",
      s"select a.id from join_a a where a.$key in " +
        s"(select b.$key from join_b b where $inner) or a.v1 < -25",
      "select a.id, (select b.v3 from join_b b where b.id = a.id) as s from join_a a",
      s"select a.id from join_a a where (a.k1, a.$key) not in " +
        s"(select b.k1, b.$key from join_b b where $inner)"))
  }

  private val NoBroadcast = Seq(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1")

  test("phép nối ngẫu nhiên giống Spark") {
    val tally = new Tally
    val modes = Seq(Legacy, Ansi ++ NoBroadcast, Legacy ++ Interpreted ++ NoBroadcast,
      Ansi ++ Interpreted)
    modes.zipWithIndex.foreach { case (confs, mode) =>
      (0 until 40).iterator.takeWhile(_ => !tally.full).foreach { index =>
        val random = randomFor(20 + mode, index)
        if (index % 5 == 4) {
          compareCase(tally, subquery(random), confs)(identity, _ => Iterator.empty)
        } else {
          compareCase(tally, joinQuery(random), confs)(_.sql, _.smaller)
        }
      }
    }
    finish(tally)
  }

  private val OrderKeys = Seq("o", "o2", "od", "q", "v1", "v4", "v5")

  // Xếp hạng chỉ phụ thuộc khoá nên không cần khoá phá hoà
  private val Ranking = Seq("rank()", "dense_rank()", "percent_rank()", "cume_dist()")

  // Không phụ thuộc thứ tự giữa các dòng cùng khoá. Ký hiệu a còng là chỗ đặt mệnh đề over
  private val Unordered = Seq("count(*) @", "count(v1) @", "sum(v1) @", "sum(v2) @",
    "sum(v3) @", "sum(v5) @", "avg(v1) @", "avg(v3) @", "avg(v5) @", "min(v1) @", "max(v4) @",
    "min(v3) @", "max(v3) @", "min(v5) @", "bit_and(v1) @", "bit_or(v1) @", "bit_xor(v2) @",
    "bool_and(v1 > 0) @", "bool_or(v1 > 0) @", "count_if(v1 > 0) @", "max_by(v4, id) @",
    "min_by(v1, id) @", "sort_array(collect_list(v1) @)", "sort_array(collect_set(v4) @)",
    "try_sum(v2) @", "try_avg(v1) @")

  // Chỉ tất định khi thứ tự là đầy đủ
  private val Sequenced = Seq("first_value(v1) @", "first_value(v4, true) @", "last_value(v2) @",
    "last_value(v1, true) @", "nth_value(v1, 2) @", "nth_value(v4, 1) ignore nulls @",
    "collect_list(v1) @", "var_pop(v3) @", "stddev_samp(v1) @", "skewness(v1) @",
    "kurtosis(v3) @", "covar_pop(v1, v3) @", "corr(v1, v2) @", "min(v6) @", "max(v6) @",
    "sum(v6) @", "avg(v6) @")

  // Các hàm này không nhận khung
  private val Offsets = Seq("row_number() @", "ntile(3) @", "ntile(7) @", "lag(v1) @",
    "lag(v4, 2, 'x') @", "lead(v1, 1, -1) @", "lead(v5, 3) @", "lag(v6, -1) @")

  private val Bounds = Seq("unbounded preceding", "3 preceding", "1 preceding", "current row",
    "1 following", "3 following", "unbounded following")

  private def partition(random: Random): String = pick(random,
    Seq("partition by p", "partition by q", "partition by p, q", "partition by o2", ""))

  private def direction(random: Random): String =
    pick(random, Seq("asc", "desc")) + " " + pick(random, Seq("nulls first", "nulls last"))

  private def totalOrder(random: Random): String =
    s"order by ${pick(random, OrderKeys)} ${direction(random)}, id"

  private def rowsFrame(random: Random): String = {
    val low = random.nextInt(Bounds.length - 1)
    val from = math.max(low, 1)
    val high = from + random.nextInt(Bounds.length - from)
    s"rows between ${Bounds(low)} and ${Bounds(high)}"
  }

  // Khung RANGE có độ lệch chỉ được sắp theo một khoá
  private def rangeSpec(random: Random): String = {
    val (key, before, after) = pick(random, Seq(
      ("o", "2", "1"),
      ("o", "0", "3"),
      ("o2", "0.5D", "1.5D"),
      ("od", "interval '2' day", "interval '1' day"),
      ("od", "1", "2"),
      ("ot", "interval '1' hour", "interval '1' hour"),
      ("v5", "cast(1.5 as decimal(10,2))", "cast(2 as decimal(10,2))")))
    val lower = pick(random, Seq("unbounded preceding", "current row", s"$before preceding"))
    val upper = pick(random, Seq("unbounded following", "current row", s"$after following"))
    s"order by $key ${direction(random)} range between $lower and $upper"
  }

  private def windowColumn(random: Random): String = random.nextInt(5) match {
    case 0 =>
      val order = s"order by ${pick(random, OrderKeys)} ${direction(random)}"
      s"${pick(random, Ranking)} over (${partition(random)} $order)"
    case 1 =>
      val spec = if (random.nextInt(3) == 0) "" else rangeSpec(random)
      pick(random, Unordered).replace("@", s"over (${partition(random)} $spec)")
    case 2 =>
      val spec = s"over (${partition(random)} ${totalOrder(random)})"
      pick(random, Offsets).replace("@", spec)
    case 3 =>
      val spec = s"over (${partition(random)} order by id ${direction(random)} " +
        "range between 9 preceding and 4 following)"
      pick(random, Sequenced ++ Unordered).replace("@", spec)
    case _ =>
      val frame = if (random.nextInt(4) == 0) "" else rowsFrame(random)
      val spec = s"over (${partition(random)} ${totalOrder(random)} $frame)"
      pick(random, Sequenced ++ Unordered).replace("@", spec)
  }

  private case class Windows(columns: Seq[String]) {
    def sql: String = {
      val list = columns.zipWithIndex.map { case (column, i) => s"$column as w$i" }
      s"select id, ${list.mkString(", ")} from win"
    }

    def smaller: Iterator[Windows] = columns.indices.iterator
      .filter(_ => columns.size > 1)
      .map(i => Windows(columns.patch(i, Nil, 1)))
  }

  // Lấy K dòng đầu mỗi nhóm, Spark thêm bước WindowGroupLimit
  private def topRows(random: Random): String = {
    val rank = pick(random, Seq("row_number", "rank", "dense_rank"))
    val order = if (rank == "row_number") {
      totalOrder(random)
    } else {
      s"order by ${pick(random, OrderKeys)} ${direction(random)}"
    }
    s"with ranked as (select id, $rank() over (${partition(random)} $order) as rn from win) " +
      s"select id, rn from ranked where rn <= ${1 + random.nextInt(3)}"
  }

  test("hàm cửa sổ ngẫu nhiên giống Spark") {
    val tally = new Tally
    val modes =
      Seq(Legacy, Ansi, Legacy ++ Interpreted, Ansi ++ Interpreted)
    modes.zipWithIndex.foreach { case (confs, mode) =>
      (0 until 28).iterator.takeWhile(_ => !tally.full).foreach { index =>
        val random = randomFor(30 + mode, index)
        if (index % 7 == 6) {
          compareCase(tally, topRows(random), confs)(identity, _ => Iterator.empty)
        } else {
          val query = Windows(Seq.fill(1 + random.nextInt(4))(windowColumn(random)))
          compareCase(tally, query, confs)(_.sql, _.smaller)
        }
      }
    }
    finish(tally)
  }
}
