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

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.optimizer.{CollapseProject, SimplifyBinaryComparison}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/** Số thực phải giống Spark từng bit, kể cả NaN, số 0 âm và lỗi chia cho 0. */
class FloatingPointSuite extends NativeEngineTestBase {

  private case class Kind(name: String, dataType: DataType, values: Seq[Any]) {
    def lit(v: String): String = s"cast('$v' as $name)"
  }

  private val float = Kind("float", FloatType, Seq[Any](
    Float.NaN, Float.PositiveInfinity, Float.NegativeInfinity, 0.0f, -0.0f,
    Float.MinPositiveValue, -Float.MinPositiveValue, Float.MaxValue, -Float.MaxValue,
    1.0f, -1.0f, 0.1f, 5.5f, -5.5f, 3.0f, null))

  private val double = Kind("double", DoubleType, Seq[Any](
    Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity, 0.0, -0.0,
    Double.MinPositiveValue, -Double.MinPositiveValue, Double.MaxValue, -Double.MaxValue,
    1.0, -1.0, 0.1, 5.5, -5.5, 3.0, null))

  private val kinds = Seq(float, double)

  private def suffix(notNull: Boolean): String = if (notNull) "_nn" else ""

  private def pairRows(left: Kind, right: Kind, notNull: Boolean): Seq[Seq[Any]] = {
    val rows = for (x <- left.values; y <- right.values) yield Seq(x, y)
    if (notNull) rows.filterNot(_.contains(null)) else rows
  }

  private def view(name: String, columns: Seq[(String, DataType)], rows: Seq[Seq[Any]],
      notNull: Boolean, partitions: Int): Unit = {
    val struct = StructType(StructField("id", LongType, nullable = false) +:
      columns.map { case (column, dataType) => StructField(column, dataType, !notNull) })
    val data = rows.zipWithIndex.map { case (cells, id) => Row.fromSeq(id.toLong +: cells) }
    spark.createDataFrame(spark.sparkContext.parallelize(data, partitions), struct)
      .createOrReplaceTempView(name)
  }

  // Bộ ba giá trị mà thứ tự tính và việc gộp nhân cộng làm đổi bit kết quả.
  private def triples(kind: Kind): Seq[Seq[Any]] = {
    val isFloat = kind.dataType == FloatType
    def v(x: Double): Any = if (isFloat) Float.box(x.toFloat) else Double.box(x)
    val big = if (isFloat) 1e8 else 1e16
    val eps = math.pow(2, if (isFloat) -13 else -30)
    val fixed = Seq(
      Seq(v(big), v(-big), v(1)), Seq(v(1), v(big), v(-big)), Seq(v(0.1), v(0.2), v(0.3)),
      Seq(v(1 + eps), v(1 - eps), v(-1)), Seq(v(1 + eps), v(1 + eps), v(-1)),
      Seq(v(-0.0), v(0.0), v(-0.0)), Seq(v(-0.0), v(-0.0), v(0.0)), Seq(v(5.5), v(-5.5), v(3)),
      Seq(v(Double.NaN), v(1), v(2)), Seq(v(Double.PositiveInfinity), v(1), v(0)),
      Seq(kind.values(7), kind.values(7), kind.values(8)),
      Seq(kind.values(5), v(0.5), kind.values(5)),
      Seq(null, v(1), v(0)), Seq(v(1), null, v(0)), Seq(v(1), v(-1), null))
    val random = new Random(42)
    def next(): Any = v((random.nextDouble() - 0.5) * math.pow(10, random.nextInt(9) - 4))
    fixed ++ Seq.fill(200)(Seq(next(), next(), next()))
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    for (kind <- kinds; notNull <- Seq(false, true)) {
      val columns = Seq("a" -> kind.dataType, "b" -> kind.dataType)
      val pairs = pairRows(kind, kind, notNull)
      view(s"pairs_${kind.name}${suffix(notNull)}", columns, pairs, notNull, 3)
      view(s"pairs_${kind.name}${suffix(notNull)}_1", columns, pairs, notNull, 1)
      val single = kind.values.filter(v => !notNull || v != null).map(Seq(_))
      view(s"single_${kind.name}${suffix(notNull)}", Seq("a" -> kind.dataType), single, notNull, 3)
    }
    for (notNull <- Seq(false, true)) {
      view(s"mixed${suffix(notNull)}", Seq("a" -> FloatType, "b" -> DoubleType),
        pairRows(float, double, notNull), notNull, 3)
    }
    for (kind <- kinds) {
      val columns = Seq("a", "b", "c").map(_ -> kind.dataType)
      view(s"nested_${kind.name}", columns, triples(kind), notNull = false, 3)
      view(s"nested_${kind.name}_1", columns, triples(kind), notNull = false, 1)
    }
    assert(!spark.table("pairs_float_nn").schema("a").nullable)
  }

  private def ansi(enabled: Boolean): (String, String) =
    SQLConf.ANSI_ENABLED.key -> enabled.toString

  private def wholeStage(enabled: Boolean): (String, String) =
    SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> enabled.toString

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  private def exclude(rule: String): (String, String) =
    SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> rule

  private def assertSucceeds(query: String, confs: (String, String)*): Unit =
    withSQLConf(confs: _*) {
      val outcome = outcomeOf(spark.sql(query).collect().toSeq)
      assert(outcome.isInstanceOf[Rows], s"Câu đáng lẽ không lỗi: $query\n$outcome")
    }

  private def isZero(v: Any): Boolean = v match {
    case f: Float => f == 0
    case d: Double => d == 0
    case _ => false
  }

  private val divOps: Seq[(String, String)] =
    Seq("chia" -> "a / b", "%" -> "a % b", "pmod" -> "pmod(a, b)")

  // ANSI chỉ lỗi ở dòng có số chia bằng 0 và số bị chia khác null.
  private def checkDivide(kind: Kind, expr: String, isAnsi: Boolean, notNull: Boolean,
      samples: Int, confs: (String, String)*): Unit = {
    val all = confs :+ ansi(isAnsi)
    val table = s"pairs_${kind.name}${suffix(notNull)}"
    val bad = if (!isAnsi) {
      Nil
    } else {
      pairRows(kind, kind, notNull).zipWithIndex.collect {
        case (Seq(x, y), id) if x != null && isZero(y) => id
      }
    }
    val where = if (bad.isEmpty) "" else s" where id not in (${bad.mkString(", ")})"
    val good = s"select id, $expr as r from $table$where"
    checkNative(good, all: _*)
    assertSucceeds(good, all: _*)
    // Lấy cách đều để có cả số chia 0.0 lẫn -0.0.
    val condition = if (expr.contains("/")) "DIVIDE_BY_ZERO" else "REMAINDER_BY_ZERO"
    bad.indices.by(5).take(samples).foreach { i =>
      checkNativeFails(
        s"select $expr as r from ${table}_1 where id = ${bad(i)}", condition, all: _*)
    }
  }

  for (kind <- kinds; isAnsi <- Seq(true, false)) {
    test(s"cộng, trừ, nhân trên ${kind.name}, mọi cặp biên, ANSI=$isAnsi") {
      Seq(false, true).foreach { notNull =>
        checkNative(s"select id, a + b as s, a - b as d, a * b as p " +
          s"from pairs_${kind.name}${suffix(notNull)}", ansi(isAnsi))
      }
    }

    test(s"đổi dấu, abs, cộng một ngôi trên ${kind.name}, ANSI=$isAnsi") {
      Seq(false, true).foreach { notNull =>
        checkNative(s"select id, - a as n, abs(a) as m, + a as p, abs(- a) as q " +
          s"from single_${kind.name}${suffix(notNull)}", ansi(isAnsi))
      }
    }
  }

  for (kind <- kinds; (name, expr) <- divOps; isAnsi <- Seq(true, false)) {
    test(s"phép $name trên ${kind.name}, mọi cặp biên và số chia 0, ANSI=$isAnsi") {
      checkDivide(kind, expr, isAnsi, notNull = false, samples = 6)
      checkDivide(kind, expr, isAnsi, notNull = true, samples = 2)
    }
  }

  for (kind <- kinds; function <- Seq("try_add", "try_subtract", "try_multiply", "try_divide",
      "try_mod")) {
    test(s"$function trên ${kind.name}, mọi cặp biên, chế độ TRY") {
      for (isAnsi <- Seq(true, false); notNull <- Seq(false, true)) {
        checkNative(s"select id, $function(a, b) as r from pairs_${kind.name}${suffix(notNull)}",
          ansi(isAnsi))
      }
    }
  }

  private val comparisons = Seq("=", "<=>", "<>", "<", "<=", ">", ">=")

  private def compareColumns(left: String, right: String): String =
    comparisons.zipWithIndex.map { case (op, i) => s"$left $op $right as r$i" }.mkString(", ")

  private val comparedTables: Seq[String] = Seq("pairs_float", "pairs_double", "mixed")

  for (table <- comparedTables; notNull <- Seq(false, true)) {
    test(s"so sánh hai cột của $table${suffix(notNull)}, mọi cặp biên, cả hai chiều") {
      Seq("a" -> "b", "b" -> "a").foreach { case (l, r) =>
        checkNative(s"select id, ${compareColumns(l, r)} from $table${suffix(notNull)}")
      }
      comparisons.foreach { op =>
        checkNative(s"select id from $table${suffix(notNull)} where a $op b")
      }
    }
  }

  for (kind <- kinds) {
    test(s"so sánh cột ${kind.name} với hằng NaN, 0.0, -0.0 và vô cùng") {
      val constants = Seq("NaN", "0.0", "-0.0", "Infinity", "-Infinity")
      for (value <- constants; notNull <- Seq(false, true)) {
        val table = s"single_${kind.name}${suffix(notNull)}"
        val literal = kind.lit(value)
        checkNative(s"select id, ${compareColumns("a", literal)} from $table")
        checkNative(s"select id, ${compareColumns(literal, "a")} from $table")
      }
    }
  }

  // Tên, danh sách, có NaN, có null. Danh sách dài hơn 10 phần tử thành InSet.
  private case class InList(name: String, items: Seq[String]) {
    def hasNull: Boolean = items.contains(null)
    def isLong: Boolean = items.distinct.size > 10
    // Khác biệt đã biết khi Spark chạy thông dịch.
    def ambiguous: Boolean = isLong && hasNull && !items.contains("NaN")
    def sql(kind: Kind): String =
      items.map(v => if (v == null) "null" else kind.lit(v)).mkString("(", ", ", ")")
  }

  private val longBase =
    Seq("1.0", "-1.0", "0.1", "3.0", "5.5", "100", "101", "102", "103", "104", "105")

  private val inLists: Seq[InList] = Seq(
    InList("một NaN", Seq("NaN")),
    InList("NaN và 1", Seq("NaN", "1.0")),
    InList("-0.0 và 5.5", Seq("-0.0", "5.5")),
    InList("0.0 và 5.5", Seq("0.0", "5.5")),
    InList("NaN và null", Seq("NaN", null)),
    InList("-0.0 và null", Seq("-0.0", "5.5", null)),
    InList("hai số 0, vô cùng", Seq("0.0", "-0.0", "Infinity", "-Infinity")),
    InList("dài", longBase),
    InList("dài có NaN", longBase :+ "NaN"),
    InList("dài có -0.0", longBase :+ "-0.0"),
    InList("dài có 0.0", longBase :+ "0.0"),
    InList("dài có null", longBase :+ null),
    InList("dài có -0.0 và null", longBase ++ Seq("-0.0", null)),
    InList("dài có NaN và null", longBase ++ Seq("NaN", null)))

  private def checkIn(kind: Kind, lists: Seq[InList], confs: (String, String)*): Unit = {
    val columns = lists.zipWithIndex.map { case (list, i) =>
      s"a in ${list.sql(kind)} as r$i, a not in ${list.sql(kind)} as n$i"
    }.mkString(", ")
    Seq(false, true).foreach { notNull =>
      val table = s"single_${kind.name}${suffix(notNull)}"
      checkNative(s"select id, $columns from $table", confs: _*)
      lists.foreach { list =>
        withClue(s"${list.name}: ") {
          checkNative(s"select id, a from $table where a in ${list.sql(kind)}", confs: _*)
          // NOT IN với null loại mọi dòng nên chỉ lọc khi danh sách không có null.
          if (!list.hasNull) {
            checkNative(s"select id, a from $table where a not in ${list.sql(kind)}", confs: _*)
          }
        }
      }
    }
  }

  for (kind <- kinds) {
    test(s"IN và InSet trên ${kind.name}, có NaN, -0.0, 0.0, null") {
      checkIn(kind, inLists)
    }
  }

  test("IN trên cột float với hằng double") {
    inLists.foreach { list =>
      checkNative(s"select id, a in ${list.sql(double)} as r from single_float")
    }
  }

  private def filterConditions(kind: Kind): Seq[String] = {
    val nan = kind.lit("NaN")
    val negZero = kind.lit("-0.0")
    Seq("a > 1.0", "not (a > 1.0)", s"a > ${kind.lit("1.0")}", s"a >= $nan", s"a < $nan",
      s"a = $nan", s"a <> $nan", "a = 0.0", s"a = $negZero", s"a < $negZero", s"a >= $negZero",
      "a between -1.0 and 5.5", s"a not between $negZero and 3.0",
      s"a between ${kind.lit("-Infinity")} and $nan")
  }

  for (kind <- kinds) {
    test(s"Filter với so sánh và BETWEEN trên ${kind.name} giữ, loại NaN và null như Spark") {
      filterConditions(kind).foreach { condition =>
        Seq(false, true).foreach { notNull =>
          checkNative(s"select id, a from single_${kind.name}${suffix(notNull)} where $condition")
        }
      }
    }

    test(s"Filter a <=> null và hai cột trên ${kind.name}") {
      // Trên cột NOT NULL các điều kiện này bị bộ tối ưu bỏ hẳn.
      Seq("a <=> null", "not (a <=> null)").foreach { condition =>
        checkNative(s"select id, a from single_${kind.name} where $condition")
      }
      Seq("a between b and 5.5", "a > b or a <=> null", "not (a <=> b)", "a = b and a > 0.0")
        .foreach(c => checkNative(s"select id, a, b from pairs_${kind.name} where $c"))
    }

    test(s"Filter so cột ${kind.name} với chính nó, không rút gọn phép so sánh") {
      val keep = exclude(SimplifyBinaryComparison.ruleName)
      for (op <- comparisons; notNull <- Seq(false, true)) {
        val table = s"single_${kind.name}${suffix(notNull)}"
        checkNative(s"select id, a from $table where a $op a", keep)
        checkNative(s"select id, a $op a as r from $table", keep)
      }
      // Có luật rút gọn thì d = d thành IS NOT NULL.
      checkNative(s"select id, a from single_${kind.name} where a = a")
    }
  }

  private def conditionals(kind: Kind): Seq[String] = {
    val nan = kind.lit("NaN")
    val negZero = kind.lit("-0.0")
    Seq("if(a > b, a, b)", "if(a <=> b, - a, b)", s"if(a = b, $negZero, a)",
      s"case when a > b then a when a = b then b else $negZero end",
      s"case when a > 0.0 then a when b > 0.0 then $nan end",
      "coalesce(a, b)", s"coalesce(a, b, $nan)", s"coalesce(a, $negZero)",
      "nullif(a, b)", s"nullif(a, $nan)", s"nullif(a, $negZero)",
      "nvl(a, b)", s"nvl2(a, b, $nan)", s"nvl2(a, $negZero, b)")
  }

  for (kind <- kinds) {
    conditionals(kind).foreach { expr =>
      test(s"điều kiện $expr trên ${kind.name}") {
        withEachAnsiMode {
          Seq(false, true).foreach { notNull =>
            checkNative(s"select id, $expr as r from pairs_${kind.name}${suffix(notNull)}")
          }
        }
      }
    }

    test(s"nhánh có chia cho 0 chỉ tính ở dòng cần trên ${kind.name}, ANSI") {
      val negZero = kind.lit("-0.0")
      val queries = Seq(
        s"if(b = 0.0, $negZero, a % b)",
        s"case when b <> 0.0 then a / b else $negZero end",
        s"case when b = 0.0 then a when a > 0.0 then pmod(a, b) else a % b end",
        "b <> 0.0 and a % b > 0.0",
        "b = 0.0 or pmod(a, b) > 0.0",
        "coalesce(nvl2(b, if(b = 0.0, b, null), a), a / b)")
      for (expr <- queries; notNull <- Seq(false, true)) {
        val query = s"select id, $expr as r from pairs_${kind.name}${suffix(notNull)}"
        checkNative(query, ansi(true))
        assertSucceeds(query, ansi(true))
      }
    }
  }

  test("điều kiện trộn float và double") {
    withEachAnsiMode {
      Seq("if(a > b, a, b)", "coalesce(a, b)", "nullif(a, b)", "nvl(b, a)",
        "case when a = b then a else b end").foreach { expr =>
        Seq(false, true).foreach { notNull =>
          checkNative(s"select id, $expr as r from mixed${suffix(notNull)}")
        }
      }
    }
  }

  for (kind <- kinds; notNull <- Seq(false, true)) {
    test(s"nanvl và isnan trên ${kind.name}${suffix(notNull)} chạy bằng Rust") {
      val table = s"pairs_${kind.name}${suffix(notNull)}"
      Seq(s"select id, nanvl(a, b) as r from $table",
        s"select id, isnan(a) as r from $table",
        s"select * from $table where isnan(a)",
        s"select * from $table where nanvl(a, b) > 0.0"
      ).foreach(checkNative(_))
    }
  }

  // Biểu thức lồng và điều kiện để ANSI không lỗi, rỗng nếu biểu thức không thể lỗi.
  private val nestedExprs: Seq[(String, String)] = Seq(
    "a + b + c" -> "",
    "a + (b + c)" -> "",
    "c + a + b" -> "",
    "a * b + c" -> "",
    "a * b - c" -> "",
    "c - a * b" -> "",
    "a * b * c" -> "",
    "(a + b) * c" -> "",
    "abs(a - b) * c + (- a)" -> "",
    "(a - b) / (a + b)" -> "a + b <> 0.0",
    "(a * b + c) % c" -> "c <> 0.0",
    "pmod(a - b, c)" -> "c <> 0.0",
    "a / b / c" -> "b <> 0.0 and c <> 0.0")

  for (kind <- kinds; (expr, guard) <- nestedExprs) {
    test(s"biểu thức lồng $expr trên ${kind.name}, đúng từng bit") {
      val table = s"nested_${kind.name}"
      val query = s"select id, $expr as r from $table"
      checkNative(query, ansi(false))
      if (guard.isEmpty) {
        checkNative(query, ansi(true))
      } else {
        checkNative(s"$query where $guard", ansi(true))
        assertSucceeds(s"$query where $guard", ansi(true))
        // Một partition nên dòng lỗi đầu tiên là duy nhất.
        checkNative(s"select id, $expr as r from ${table}_1", ansi(true))
      }
    }
  }

  test("biểu thức lồng trộn float và double, đúng từng bit") {
    withEachAnsiMode {
      checkNative("select id, a + a + b as x, a * a + b as y, a + b * a as z, " +
        "(a - b) * (a + b) as w from mixed")
    }
  }

  private val sortKeys: Seq[String] = Seq("a + b", "a * b", "- a", "if(a > b, a, b)")

  for (kind <- kinds) {
    test(s"order by trên cột ${kind.name} do Rust tính, có NaN và -0.0") {
      for (expr <- sortKeys; direction <- Seq("asc", "desc")) {
        checkNative(s"select id, $expr as r from pairs_${kind.name} order by r $direction, id")
      }
    }

    test(s"group by trên cột ${kind.name} do Rust tính, có NaN và -0.0") {
      // Không gộp Project vào Aggregate để cột nhóm do Rust tính.
      val keep = exclude(CollapseProject.ruleName)
      sortKeys.foreach { expr =>
        checkNative(s"select r, count(*), min(id), max(id) from " +
          s"(select id, $expr as r from pairs_${kind.name}) group by r", keep)
      }
    }
  }

  for (kind <- kinds; (label, conf) <- Seq("tắt wholeStage" -> wholeStage(false),
      "batch 1 dòng" -> batch(1), "batch 7 dòng" -> batch(7))) {
    test(s"số học, so sánh, điều kiện trên ${kind.name} khi $label") {
      for (isAnsi <- Seq(true, false); notNull <- Seq(false, true)) {
        val table = s"pairs_${kind.name}${suffix(notNull)}"
        checkNative(s"select id, a + b as s, a - b as d, a * b as p, - a as n, abs(b) as m, " +
          s"${compareColumns("a", "b")} from $table", ansi(isAnsi), conf)
        val columns = conditionals(kind).zipWithIndex.map { case (expr, i) => s"$expr as r$i" }
        checkNative(s"select id, ${columns.mkString(", ")} from $table", ansi(isAnsi), conf)
        divOps.foreach { case (_, expr) =>
          checkDivide(kind, expr, isAnsi, notNull, 1, conf)
        }
      }
    }

    test(s"IN và Filter trên ${kind.name} khi $label") {
      // Danh sách một, hai phần tử đã kiểm ở trên nên bỏ qua để suite chạy nhanh.
      checkIn(kind, inLists.filter(list => !list.ambiguous && list.items.size > 2), conf)
      filterConditions(kind).foreach { condition =>
        checkNative(s"select id, a from single_${kind.name} where $condition", conf)
      }
    }
  }
}
