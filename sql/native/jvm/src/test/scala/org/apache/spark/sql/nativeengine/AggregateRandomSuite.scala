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

/**
 * So GROUP BY ngẫu nhiên. Hàm phụ thuộc thứ tự dòng chỉ chạy trên bảng một partition, bảng nhiều
 * partition chỉ cộng số thực chính xác.
 */
class AggregateRandomSuite extends RandomQueries {
  import RandomValues._
  import SqlKind._

  private val RowCount = 300

  private val Keys = Seq("k1", "k2", "k3", "k4", "k5", "k6", "k7", "(k1 % 3)", "upper(k2)",
    "(v1 > 0)")

  // Ký hiệu a còng là chỗ đặt mệnh đề filter. Các hàm này không phụ thuộc thứ tự dòng
  private val Stable = Seq(
    "count(*)@", "count(v1)@", "count(k1, v7)@", "count(distinct v1)@", "count(distinct v7)@",
    "count(distinct v4)@", "sum(v1)@", "sum(v2)@", "sum(v3)@", "sum(v5)@", "sum(v6)@",
    "sum(distinct v1)@", "sum(distinct v5)@", "avg(v1)@", "avg(v2)@", "avg(v3)@", "avg(v5)@",
    "avg(v6)@", "avg(distinct v2)@", "min(v1)@", "max(v1)@", "min(v3)@", "max(v3)@", "min(v5)@",
    "max(v6)@", "min(v7)@", "max(v7)@", "min(v8)@", "max(v9)@", "min(v10)@", "min(k7)@",
    "max(struct(v1, id))@", "bit_and(v1)@", "bit_or(v2)@", "bit_xor(v1)@", "bool_and(v8)@",
    "bool_or(v8)@", "count_if(v8)@", "sort_array(collect_list(v1)@)",
    "sort_array(collect_set(v1)@)", "sort_array(collect_list(v7)@)",
    "sort_array(collect_set(v7)@)", "max_by(v7, id)@", "min_by(v1, id)@", "max_by(v4, id)@",
    "min_by(k7, id)@", "approx_count_distinct(v1)@", "approx_count_distinct(v7)@",
    "percentile(v1, 0.5)@", "median(v2)@", "percentile_cont(0.25) within group (order by v1)@",
    "percentile_disc(0.75) within group (order by v1 desc)@", "mode(k1, true)@",
    "listagg(v7, ',') within group (order by v7, id)@", "try_sum(v2)@", "try_avg(v1)@")

  // Kết quả đổi theo thứ tự cộng hoặc thứ tự dòng
  private val Sequential = Seq(
    "first(v1)@", "first(v7, true)@", "last(v4)@", "last(v1, true)@", "any_value(v7)@",
    "var_pop(v3)@", "var_samp(v1)@", "stddev_pop(v5)@", "stddev_samp(v4)@", "skewness(v1)@",
    "kurtosis(v2)@", "covar_pop(v1, v3)@", "covar_samp(v3, v1)@", "corr(v1, v2)@",
    "regr_slope(v3, v1)@", "regr_intercept(v3, v1)@", "regr_r2(v3, v1)@", "regr_count(v3, v1)@",
    "regr_sxx(v3, v1)@", "regr_avgx(v3, v1)@", "sum(v4)@", "avg(v4)@", "min(v4)@", "max(v4)@",
    "min(v11)@", "max(v11)@", "sum(v11)@", "collect_list(v7)@", "collect_list(v4)@",
    "listagg(v7, '|')@")

  private val Conditions = Seq("v8", "v1 > 0", "k1 is null", "k3 > 1", "v7 <> ''", "v4 < 0",
    "id % 3 = 0", "v1 is not null")

  private val Havings = Seq("count(*) > 1", "sum(v1) > 0", "max(v1) is not null",
    "min(v7) < 'b'", "count(v8) >= 2")

  private case class Aggregation(
      table: String,
      keys: Seq[String],
      grouping: String,
      aggregates: Seq[String],
      where: Option[String],
      having: Option[String]) {

    def sql: String = {
      val grouped = keys.zipWithIndex.map { case (key, i) => s"$key as g$i" }
      val marker = if (grouping.isEmpty) Nil else Seq("grouping_id() as gid")
      val computed = aggregates.zipWithIndex.map { case (aggregate, i) => s"$aggregate as a$i" }
      val list = keys.mkString(", ")
      val group = if (keys.isEmpty) "" else grouping match {
        case "rollup" => s" group by rollup($list)"
        case "cube" => s" group by cube($list)"
        case "sets" => s" group by grouping sets (($list), (${keys.head}), ())"
        case _ => s" group by $list"
      }
      s"select ${(grouped ++ marker ++ computed).mkString(", ")} from $table" +
        where.fold("")(c => s" where $c") + group + having.fold("")(c => s" having $c")
    }

    def smaller: Iterator[Aggregation] = {
      val fewer = aggregates.indices.iterator
        .filter(_ => aggregates.size > 1)
        .map(i => copy(aggregates = aggregates.patch(i, Nil, 1)))
      val simpler = where.map(_ => copy(where = None)).toList ++
        having.map(_ => copy(having = None)) ++
        Some(copy(grouping = "")).filter(_ => grouping.nonEmpty)
      val dropped = keys.indices.iterator.map { i =>
        val rest = keys.patch(i, Nil, 1)
        copy(keys = rest, grouping = if (rest.isEmpty) "" else grouping)
      }
      fewer ++ simpler ++ dropped
    }
  }

  private def data: Seq[TableColumn] = Seq(
    TableColumn("k1", "int", r => r.nextInt(5).toString),
    TableColumn("k2", "string", r => quote(pick(r, Seq("", "a", "B", "chữ")))),
    TableColumn("k3", "double",
      r => quote(pick(r, Seq("0.0", "-0.0", "NaN", "Infinity", "1.5")))),
    TableColumn("k4", "decimal(5,2)", r => quote(pick(r, Seq("1.00", "-2.50", "0.00")))),
    TableColumn("k5", "date",
      r => quote(pick(r, Seq("2024-03-10", "1969-12-31", "2000-02-29")))),
    TableColumn("k6", "boolean", r => r.nextBoolean().toString),
    TableColumn("k7", "array<int>",
      r => pick(r, Seq("array(1)", "array(1, null)", "array()", "array(2, 1)"))),
    TableColumn("v1", "int", r => {
      if (r.nextInt(20) == 0) pick(r, Seq("2147483647", "(-2147483648)"))
      else (r.nextInt(2001) - 1000).toString
    }),
    TableColumn("v2", "bigint", r => s"${r.nextLong() >> 25}L"),
    // Bội của 0.25 cộng theo thứ tự nào cũng ra cùng một tổng
    TableColumn("v3", "double", r => {
      if (r.nextInt(40) == 0) quote(pick(r, Seq("NaN", "Infinity", "-Infinity")))
      else ((r.nextInt(8001) - 4000) * 0.25).toString
    }),
    TableColumn("v4", "double", r => {
      if (r.nextBoolean()) pick(r, edges(F64)) else randomValue(F64, r)
    }),
    TableColumn("v5", "decimal(10,2)",
      r => quote(java.math.BigDecimal.valueOf(r.nextInt(2000001) - 1000000L, 2).toPlainString)),
    TableColumn("v6", "decimal(38,18)", r => {
      val fraction = Seq.fill(18)(r.nextInt(10)).mkString
      quote(s"${r.nextInt(2000001) - 1000000}.$fraction")
    }),
    TableColumn("v7", "string", r => {
      if (r.nextBoolean()) pick(r, edges(Str)) else randomValue(Str, r)
    }),
    TableColumn("v8", "boolean", r => r.nextBoolean().toString),
    TableColumn("v9", "timestamp", r => {
      if (r.nextBoolean()) pick(r, edges(Ts)) else randomValue(Ts, r)
    }),
    TableColumn("v10", "date", r => pick(r, edges(Day))),
    TableColumn("v11", "float", r => pick(r, edges(F32))))

  override def beforeAll(): Unit = {
    super.beforeAll()
    val query = valuesQuery(randomFor(0, 0), RowCount, data)
    createData("agg_one", query, partitions = 1)
    createData("agg_many", query, partitions = 3)
  }

  private def generate(random: Random, ordered: Boolean): Aggregation = {
    // Ít khoá ở bản có thứ tự, để Spark không chuyển sang gộp theo sắp xếp khi quá 128 nhóm
    val keys = random.shuffle(Keys).take(random.nextInt(if (ordered) 3 else 4))
    val pool =
      if (ordered) Sequential ++ Stable.filterNot(_.contains("(distinct ")) else Stable
    val chosen = Seq.fill(1 + random.nextInt(5))(pick(random, pool))
    val all = if (ordered) pick(random, Sequential) +: chosen else chosen
    val aggregates = all.map { template =>
      val filter =
        if (random.nextInt(5) == 0) s" filter (where ${pick(random, Conditions)})" else ""
      template.replace("@", filter)
    }
    val grouping =
      if (keys.isEmpty) "" else pick(random, Seq("", "", "", "rollup", "cube", "sets"))
    val where =
      if (random.nextInt(3) == 0) Some(pick(random, Conditions :+ "false")) else None
    val having = if (random.nextInt(4) == 0) Some(pick(random, Havings)) else None
    val table = if (ordered) "agg_one" else "agg_many"
    Aggregation(table, keys, grouping, aggregates, where, having)
  }

  private def rounds(confs: Seq[(String, String)], stream: Int): Unit = {
    val tally = new Tally
    (0 until 55).iterator.takeWhile(_ => !tally.full).foreach { index =>
      val query = generate(randomFor(stream, index), ordered = index % 4 == 3)
      compareCase(tally, query, confs)(_.sql, _.smaller)
    }
    finish(tally)
  }

  test("GROUP BY ngẫu nhiên giống Spark ở LEGACY") {
    rounds(Legacy, stream = 1)
  }

  test("GROUP BY ngẫu nhiên giống Spark ở ANSI") {
    rounds(Ansi, stream = 2)
  }

  test("GROUP BY ngẫu nhiên giống Spark ở LEGACY khi không sinh mã") {
    rounds(Legacy ++ Interpreted, stream = 3)
  }

  test("GROUP BY ngẫu nhiên giống Spark ở ANSI khi không sinh mã") {
    rounds(Ansi ++ Interpreted, stream = 4)
  }
}
