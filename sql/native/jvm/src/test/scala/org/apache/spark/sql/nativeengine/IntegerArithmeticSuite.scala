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

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.optimizer.InferFiltersFromConstraints
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/** Số học số nguyên phải giống Spark ở mọi chế độ, kể cả lỗi và thứ tự tính. */
class IntegerArithmeticSuite extends NativeEngineTestBase {

  private case class Kind(name: String, dataType: DataType, min: BigInt, max: BigInt,
      box: BigInt => Any) {
    def fits(v: BigInt): Boolean = v >= min && v <= max
  }

  private val tinyint =
    Kind("tinyint", ByteType, BigInt(Byte.MinValue), BigInt(Byte.MaxValue), _.toByte)
  private val smallint =
    Kind("smallint", ShortType, BigInt(Short.MinValue), BigInt(Short.MaxValue), _.toShort)
  private val int =
    Kind("int", IntegerType, BigInt(Int.MinValue), BigInt(Int.MaxValue), _.toInt)
  private val bigint =
    Kind("bigint", LongType, BigInt(Long.MinValue), BigInt(Long.MaxValue), _.toLong)
  private val kinds = Seq(tinyint, smallint, int, bigint)

  private type Values = Map[String, Option[BigInt]]
  // Left là lỗi ở chế độ ANSI. Chỉ dùng để tách dòng lỗi, kết quả đúng vẫn lấy từ Spark.
  private type Eval = Either[Unit, Option[BigInt]]

  private sealed trait Expr {
    def sql: String
    def eval(row: Values, kind: Kind): Eval
  }

  private case class Col(sql: String) extends Expr {
    override def eval(row: Values, kind: Kind): Eval = Right(row(sql))
  }

  private case class Unary(format: String, child: Expr, op: BigInt => BigInt) extends Expr {
    override def sql: String = format.format(child.sql)
    override def eval(row: Values, kind: Kind): Eval = child.eval(row, kind).flatMap {
      case Some(v) if !kind.fits(op(v)) => Left(())
      case v => Right(v.map(op))
    }
  }

  private case class Arith(format: String, left: Expr, right: Expr,
      op: (BigInt, BigInt) => BigInt, isTry: Boolean = false) extends Expr {
    override def sql: String = format.format(left.sql, right.sql)
    override def eval(row: Values, kind: Kind): Eval = left.eval(row, kind).flatMap {
      case None => Right(None)
      case Some(x) => right.eval(row, kind).flatMap {
        case None => Right(None)
        case Some(y) if kind.fits(op(x, y)) => Right(Some(op(x, y)))
        case _ => if (isTry) Right(None) else Left(())
      }
    }
  }

  // Phép chia tính vế phải trước. Giá trị kết quả không được dùng tiếp nên để là 0.
  private case class DivLike(format: String, left: Expr, right: Expr,
      isDiv: Boolean = false, isTry: Boolean = false) extends Expr {
    override def sql: String = format.format(left.sql, right.sql)
    override def eval(row: Values, kind: Kind): Eval = right.eval(row, kind).flatMap {
      case None => Right(None)
      case Some(y) if y == 0 && isTry => Right(None)
      case Some(y) => left.eval(row, kind).flatMap {
        case None => Right(None)
        case Some(x) =>
          val overflow = isDiv && kind == bigint && x == kind.min && y == -1
          if (y == 0 || overflow) Left(()) else Right(Some(BigInt(0)))
      }
    }
  }

  private val a = Col("a")
  private val b = Col("b")
  private val c = Col("c")
  private val d = Col("d")

  private def add(l: Expr, r: Expr): Expr = Arith("(%s + %s)", l, r, _ + _)
  private def sub(l: Expr, r: Expr): Expr = Arith("(%s - %s)", l, r, _ - _)
  private def mul(l: Expr, r: Expr): Expr = Arith("(%s * %s)", l, r, _ * _)
  private def divide(l: Expr, r: Expr): Expr = DivLike("(%s / %s)", l, r)
  private def div(l: Expr, r: Expr): Expr = DivLike("(%s div %s)", l, r, isDiv = true)
  private def mod(l: Expr, r: Expr): Expr = DivLike("(%s %% %s)", l, r)
  private def pmod(l: Expr, r: Expr): Expr = DivLike("pmod(%s, %s)", l, r)

  private val binaryOps: Seq[(String, Expr)] = Seq(
    "cộng" -> add(a, b), "trừ" -> sub(a, b), "nhân" -> mul(a, b), "chia" -> divide(a, b),
    "div" -> div(a, b), "%" -> mod(a, b), "pmod" -> pmod(a, b))

  private val tryOps: Seq[(String, Expr)] = Seq(
    "try_add" -> Arith("try_add(%s, %s)", a, b, _ + _, isTry = true),
    "try_subtract" -> Arith("try_subtract(%s, %s)", a, b, _ - _, isTry = true),
    "try_multiply" -> Arith("try_multiply(%s, %s)", a, b, _ * _, isTry = true),
    "try_divide" -> DivLike("try_divide(%s, %s)", a, b, isTry = true),
    "try_mod" -> DivLike("try_mod(%s, %s)", a, b, isTry = true))

  private val unaryOps: Seq[(String, Expr)] = Seq(
    "đổi dấu" -> Unary("(- %s)", a, -_),
    "abs" -> Unary("abs(%s)", a, _.abs),
    "cộng một ngôi" -> Unary("(+ %s)", a, identity))

  /** Dữ liệu của một view. Cột id là số thứ tự dòng. */
  private case class Data(name: String, kind: Kind, columns: Seq[String],
      rows: Seq[Seq[Option[BigInt]]], notNull: Boolean) {
    def values(id: Int): Values = columns.zip(rows(id)).toMap
  }

  private def edges(kind: Kind): Seq[Option[BigInt]] = Seq(
    Some(kind.min), Some(kind.min + 1), Some(BigInt(-1)), Some(BigInt(0)), Some(BigInt(1)),
    Some(BigInt(2)), Some(kind.max - 1), Some(kind.max), None)

  private def data(prefix: String, kind: Kind, columns: Seq[String],
      rows: Seq[Seq[Option[BigInt]]], notNull: Boolean): Data = {
    val kept = if (notNull) rows.filter(_.forall(_.isDefined)) else rows
    val suffix = if (notNull) "_nn" else ""
    Data(s"${prefix}_${kind.name}$suffix", kind, columns, kept, notNull)
  }

  private def pairs(kind: Kind, notNull: Boolean): Data = data("pairs", kind, Seq("a", "b"),
    for (x <- edges(kind); y <- edges(kind)) yield Seq(x, y), notNull)

  private def single(kind: Kind, notNull: Boolean): Data =
    data("single", kind, Seq("a"), edges(kind).map(Seq(_)), notNull)

  // Bộ bốn giá trị cho biểu thức lồng nhau: M là lớn nhất, m là nhỏ nhất, n là null.
  private def nested(kind: Kind, notNull: Boolean): Data = {
    val M = Some(kind.max)
    val m = Some(kind.min)
    val n = Option.empty[BigInt]
    def v(x: Int): Option[BigInt] = Some(BigInt(x))
    data("nested", kind, Seq("a", "b", "c", "d"), Seq(
      Seq(v(1), v(2), v(3), v(4)), Seq(M, v(1), n, v(0)), Seq(M, v(1), v(0), v(0)),
      Seq(M, v(1), v(1), v(1)), Seq(n, v(1), M, v(1)), Seq(v(1), n, M, v(1)),
      Seq(M, M, n, n), Seq(M, v(1), v(2), n), Seq(m, v(-1), v(0), v(1)),
      Seq(v(5), M, v(-1), n), Seq(n, M, v(-1), v(3)), Seq(v(7), m, v(1), v(2)),
      Seq(M, v(0), v(2), v(1)), Seq(m, v(0), v(1), v(1)), Seq(v(10), v(3), v(-3), v(1)),
      Seq(v(0), v(0), v(0), v(0)), Seq(n, n, n, n), Seq(v(7), v(5), v(5), n),
      Seq(m, v(-1), v(2), v(3)), Seq(v(-7), v(2), v(-3), v(-1))), notNull)
  }

  private def schema(columns: Seq[String], dataType: DataType, nullable: Boolean): StructType =
    StructType(StructField("id", LongType, nullable = false) +:
      columns.map(StructField(_, dataType, nullable)))

  private def view(name: String, struct: StructType, rows: Seq[Row], partitions: Int): Unit =
    spark.createDataFrame(spark.sparkContext.parallelize(rows, partitions), struct)
      .createOrReplaceTempView(name)

  // Mỗi bộ dữ liệu có view nhiều partition và view một partition cho câu lỗi.
  private def register(set: Data): Unit = {
    val struct = schema(set.columns, set.kind.dataType, !set.notNull)
    val rows = set.rows.zipWithIndex.map { case (cells, id) =>
      Row.fromSeq(id.toLong +: cells.map(_.map(set.kind.box).orNull))
    }
    view(set.name, struct, rows, 3)
    view(s"${set.name}_1", struct, rows, 1)
  }

  private val lateRows = 1000
  private val badRow = 700

  private val conditionRows: Seq[(String, Seq[(Any, Any, Any)])] = Seq(
    "cond_null" -> Seq((10, 0, null)),
    "cond_neg" -> Seq((10, 0, -1)),
    "cond_one" -> Seq((10, 0, 1)),
    "cond_ok" -> Seq((null, 0, null), (null, 0, 1), (10, null, null), (10, 2, null),
      (10, 2, 1), (-10, 2, 1), (10, 2, -1), (null, null, 1)))

  private def conditionView(name: String, rows: Seq[(Any, Any, Any)], notNull: Boolean): Unit = {
    val struct = StructType(Seq(
      StructField("id", LongType, nullable = false),
      StructField("a", IntegerType, !notNull),
      StructField("b", IntegerType, !notNull),
      StructField("c", IntegerType)))
    val values = rows.zipWithIndex.map { case ((x, y, z), id) => Row(id.toLong, x, y, z) }
    view(name, struct, values, 1)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    for (kind <- kinds; notNull <- Seq(false, true)) {
      register(pairs(kind, notNull))
      register(single(kind, notNull))
      register(nested(kind, notNull))
    }
    assert(!spark.table("pairs_int_nn").schema("a").nullable)

    val late = (0 until lateRows).map { id =>
      val bad = id == badRow
      Row(id.toLong, if (bad) Int.MaxValue else 1, if (bad) 0 else 1, 1)
    }
    view("late", schema(Seq("a", "b", "c"), IntegerType, nullable = true), late, 1)

    conditionRows.foreach { case (name, rows) => conditionView(name, rows, notNull = false) }
    conditionView("cond_null_nn", Seq((10, 0, null)), notNull = true)

    val small = Seq[(Any, Any)]((1, 2), (5, 0), (-7, 3), (null, 1), (4, null), (100, -100))
      .zipWithIndex.map { case ((x, y), id) => Row(id.toLong, x, y) }
    view("deep", schema(Seq("a", "b"), IntegerType, nullable = true), small, 3)
    view("deep_1", schema(Seq("a", "b"), IntegerType, nullable = true), small, 1)

    val decimals = Seq[(String, String)](("1.50", "2.000"), ("-7.25", "0.125"),
      (null, "1.000"), ("3.00", null), ("99999999.99", "-3.000"))
      .zipWithIndex.map { case ((x, y), id) =>
        Row(id.toLong, Option(x).map(BigDecimal(_).bigDecimal).orNull,
          Option(y).map(BigDecimal(_).bigDecimal).orNull)
      }
    view("decimals", StructType(Seq(
      StructField("id", LongType, nullable = false),
      StructField("x", DecimalType(10, 2)),
      StructField("y", DecimalType(12, 3)))), decimals, 2)
  }

  private def ansi(enabled: Boolean): (String, String) =
    SQLConf.ANSI_ENABLED.key -> enabled.toString

  private def wholeStage(enabled: Boolean): (String, String) =
    SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> enabled.toString

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  private def assertSucceeds(query: String, confs: Seq[(String, String)]): Unit =
    withSQLConf(confs: _*) {
      val outcome = outcomeOf(spark.sql(query).collect().toSeq)
      assert(outcome.isInstanceOf[Rows], s"Câu đáng lẽ không lỗi: $query\n$outcome")
    }

  /** Gộp mọi dòng không lỗi vào một câu, rồi chạy riêng tối đa `sample` dòng lỗi. */
  private def checkExpr(set: Data, expr: Expr, isAnsi: Boolean,
      confs: Seq[(String, String)] = Nil, sample: Int = Int.MaxValue): Unit = {
    val all = confs :+ ansi(isAnsi)
    val ids = set.rows.indices
    val bad = if (isAnsi) ids.filter(i => expr.eval(set.values(i), set.kind).isLeft) else Nil
    // Khác biệt đã biết: hai vế không null, vế trái lỗi và số chia bằng 0.
    val ambiguous = expr match {
      case div: DivLike if set.notNull => bad.filter { i =>
        val row = set.values(i)
        div.right.eval(row, set.kind) == Right(Some(BigInt(0))) &&
          div.left.eval(row, set.kind).isLeft
      }
      case _ => Nil
    }
    val where = if (bad.isEmpty) "" else s" where id not in (${bad.mkString(", ")})"
    val good = s"select id, ${expr.sql} as r from ${set.name}$where"
    checkNative(good, all: _*)
    assertSucceeds(good, all)
    bad.diff(ambiguous).take(sample).foreach { id =>
      checkNative(s"select ${expr.sql} as r from ${set.name}_1 where id = $id", all: _*)
    }
  }

  // Cột NOT NULL của kiểu khác bigint chỉ chạy vài dòng lỗi để suite không quá chậm.
  private def notNullSample(kind: Kind): Int = if (kind == bigint) Int.MaxValue else 3

  for (kind <- kinds; (name, expr) <- binaryOps; isAnsi <- Seq(true, false)) {
    test(s"phép $name trên ${kind.name}, mọi cặp biên, ANSI=$isAnsi") {
      checkExpr(pairs(kind, notNull = false), expr, isAnsi)
      checkExpr(pairs(kind, notNull = true), expr, isAnsi, sample = notNullSample(kind))
    }
  }

  for (kind <- kinds; (name, expr) <- tryOps) {
    test(s"$name trên ${kind.name}, mọi cặp biên, chế độ TRY") {
      for (isAnsi <- Seq(true, false); notNull <- Seq(false, true)) {
        checkExpr(pairs(kind, notNull), expr, isAnsi)
      }
    }
  }

  for (kind <- kinds; (name, expr) <- unaryOps) {
    test(s"$name trên ${kind.name}, giá trị biên, ANSI và LEGACY") {
      for (isAnsi <- Seq(true, false); notNull <- Seq(false, true)) {
        checkExpr(single(kind, notNull), expr, isAnsi)
      }
    }
  }

  for (kind <- kinds; function <- Seq("try_abs", "try_negative")) {
    test(s"$function trên ${kind.name} quay về Spark, chế độ TRY") {
      withEachAnsiMode {
        Seq(false, true).foreach { notNull =>
          val set = single(kind, notNull)
          checkFallback(s"select id, $function(a) as r from ${set.name}",
            FallbackReason.EVAL_MODE)
        }
      }
    }
  }

  for (kind <- kinds) {
    test(s"mọi phép trên ${kind.name} khi tắt wholeStage, ANSI và LEGACY") {
      for (isAnsi <- Seq(true, false); notNull <- Seq(false, true)) {
        (binaryOps ++ unaryOps.take(2)).foreach { case (_, expr) =>
          val set = if (expr.isInstanceOf[Unary]) single(kind, notNull) else pairs(kind, notNull)
          checkExpr(set, expr, isAnsi, Seq(wholeStage(false)), sample = 1)
        }
      }
    }
  }

  for (kind <- Seq(int, bigint); size <- Seq(1, 7)) {
    test(s"mọi phép trên ${kind.name} với batch $size dòng, chế độ ANSI") {
      (binaryOps ++ tryOps).foreach { case (_, expr) =>
        checkExpr(pairs(kind, notNull = false), expr, isAnsi = true, Seq(batch(size)), sample = 1)
      }
    }
  }

  private val nestedExprs: Seq[Expr] = Seq(
    sub(mul(add(a, b), c), d),
    mod(a, sub(b, c)),
    pmod(a, sub(b, c)),
    div(a, sub(b, c)),
    divide(a, sub(b, c)),
    divide(add(a, b), c),
    div(add(a, b), c),
    mod(add(a, b), c),
    pmod(add(a, b), c),
    add(add(a, b), c),
    add(c, add(a, b)),
    sub(c, mul(a, b)),
    mul(c, add(a, b)),
    add(Unary("(- %s)", a, -_), c),
    add(c, Unary("abs(%s)", b, _.abs)),
    Arith("try_add(%s, %s)", add(a, b), c, _ + _, isTry = true),
    Arith("try_multiply(%s, %s)", c, add(a, b), _ * _, isTry = true),
    add(Arith("try_multiply(%s, %s)", a, b, _ * _, isTry = true), c),
    DivLike("try_divide(%s, %s)", add(a, b), c, isTry = true),
    DivLike("try_mod(%s, %s)", add(a, b), c, isTry = true))

  nestedExprs.foreach { expr =>
    test(s"biểu thức lồng ${expr.sql} trên bigint, ANSI") {
      checkExpr(nested(bigint, notNull = false), expr, isAnsi = true)
      checkExpr(nested(bigint, notNull = true), expr, isAnsi = true)
    }
  }

  test("biểu thức lồng trên tinyint và int, LEGACY và ANSI tắt wholeStage") {
    for (kind <- Seq(tinyint, int); notNull <- Seq(false, true); expr <- nestedExprs) {
      checkExpr(nested(kind, notNull), expr, isAnsi = false)
    }
    nestedExprs.foreach { expr =>
      checkExpr(nested(tinyint, notNull = false), expr, isAnsi = true, Seq(wholeStage(false)),
        sample = 2)
    }
  }

  // Dòng lỗi nằm sau 700 dòng tốt trong cùng một partition.
  Seq(
    "cộng trong Project" -> "select id, a + c as r from late",
    "div trong Project" -> "select id, a div b as r from late",
    "% trong Project" -> "select id, a % b as r from late",
    "chia trong Project" -> "select id, a / b as r from late",
    "cộng trong Filter" -> "select id from late where a + c > 0",
    "div trong Filter" -> "select id from late where a div b >= 0"
  ).foreach { case (name, query) =>
    test(s"LIMIT trước và sau dòng lỗi: $name, ANSI") {
      // Batch nhỏ hơn và lớn hơn vị trí dòng lỗi.
      Seq(7, 4096).foreach { size =>
        Seq(1, badRow, badRow + 1).foreach { n =>
          checkNative(s"$query limit $n", ansi(true), batch(size))
        }
        checkNative(query, ansi(true), batch(size))
      }
      checkNative(s"$query limit $badRow", ansi(true), wholeStage(false))
      checkNative(query, ansi(true), wholeStage(false))
    }
  }

  test("Filter loại dòng có thể lỗi trước khi Project tính, ANSI và LEGACY") {
    withEachAnsiMode {
      for (kind <- kinds; notNull <- Seq(false, true)) {
        // Chỉ bigint mới tràn khi div cho -1.
        val guard = if (kind == bigint) "b <> 0 and b <> -1" else "b <> 0"
        val query = "select id, a / b, a div b, a % b, pmod(a, b) " +
          s"from ${pairs(kind, notNull).name} where $guard"
        Seq(true, false).foreach(stage => checkNative(query, wholeStage(stage)))
        checkNative(query, batch(5))
      }
      checkNative("select id, a + c, a div b, a % b from late where b <> 0")
      checkNative(s"select id, a + c, a div b from late where id <> $badRow", batch(7))
    }
  }

  test("thứ tự các phần điều kiện trong Filter quyết định dòng lỗi, ANSI") {
    Seq(
      "select id from late where b <> 0 and a div b >= 0",
      "select id from late where a div b >= 0 and b <> 0",
      s"select id from late where id < $badRow and a + c > 0",
      s"select id from late where a + c > 0 and id < $badRow"
    ).foreach { query =>
      Seq(true, false).foreach(stage => checkNative(query, ansi(true), wholeStage(stage)))
    }
  }

  private val conditions: Seq[String] = Seq(
    "c is not null and a div b > 0",
    "a div b > 0 and c is not null",
    "c > 0 and a div b > 0",
    "a div b > 0 and c > 0",
    "a div b > 0 and b is not null and c is not null",
    "a is not null and a div b > 0 and c is not null",
    "c + 1 > 0 and a % b = 0 and c is not null",
    "c is null and a div b > 0",
    "a div b > 0 and c is null",
    "(c > 0 or a > 0) and a div b > 0 and c is not null")

  private def conditionQueries(table: String): Seq[String] = conditions.flatMap { condition =>
    // Câu thứ hai dùng c sau khi lọc, khi đó cột có thể được coi là không null.
    Seq(s"select id from $table where $condition",
      s"select id, c + 1 as r, a, b from $table where $condition")
  }

  for {
    stage <- Seq(true, false)
    inOrder <- Seq(true, false)
    shortCircuit <- Seq(true, false)
  } {
    test(s"IS NOT NULL và div: wholeStage=$stage, inOrder=$inOrder, " +
        s"shortCircuit=$shortCircuit, ANSI") {
      val confs = Seq(ansi(true), wholeStage(stage),
        SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> inOrder.toString,
        SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> shortCircuit.toString)
      Seq("cond_null", "cond_null_nn").foreach { table =>
        conditions.foreach { condition =>
          checkNative(s"select id from $table where $condition", confs: _*)
        }
      }
      conditions.take(4).foreach { condition =>
        checkNative(s"select id, c + 1 as r from cond_null where $condition", confs: _*)
        checkNative(s"select id from cond_ok where $condition", confs: _*)
      }
    }
  }

  test("IS NOT NULL và div trên dòng có c khác null, ANSI và LEGACY") {
    for (table <- Seq("cond_neg", "cond_one"); stage <- Seq(true, false)) {
      conditions.foreach { condition =>
        checkNative(s"select id from $table where $condition", ansi(true), wholeStage(stage))
      }
    }
    conditionRows.foreach { case (table, _) =>
      conditionQueries(table).foreach(checkNative(_, ansi(false)))
    }
  }

  test("IS NOT NULL và div khi không suy thêm điều kiện lọc, ANSI") {
    val noInfer =
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> InferFiltersFromConstraints.ruleName
    for (inOrder <- Seq(true, false); shortCircuit <- Seq(true, false)) {
      conditions.foreach { condition =>
        checkNative(s"select id from cond_null where $condition", ansi(true), noInfer,
          SQLConf.EVALUATE_NOT_NULL_CHECKS_IN_ORDER.key -> inOrder.toString,
          SQLConf.LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key -> shortCircuit.toString)
      }
    }
  }

  private def sum(terms: Int): String =
    (0 until terms).map(i => if (i % 2 == 0) "a" else "b").mkString(" + ")

  test("tổng 20 số hạng chạy bằng Rust, ANSI và LEGACY") {
    withEachAnsiMode {
      Seq(true, false).foreach { stage =>
        checkNative(s"select id, ${sum(20)} as r from deep", wholeStage(stage))
        checkNative(s"select id from deep where ${sum(20)} > 0", wholeStage(stage))
      }
    }
  }

  test("tổng 200 số hạng quay về Spark với lý do EXPRESSION") {
    withEachAnsiMode {
      checkFallback(s"select id, ${sum(200)} as r from deep", FallbackReason.EXPRESSION)
      checkFallback(s"select * from deep where ${sum(200)} > 0", FallbackReason.EXPRESSION)
    }
  }

  test("chuỗi AND và OR 300 phần vẫn chạy bằng Rust") {
    val all = (0 until 300).map(i => s"a + $i <> b")
    val any = (0 until 300).map(i => s"a - $i > b")
    val (head, tail) = all.splitAt(150)
    val failing = (head ++ Seq("a div b > -1000") ++ tail).mkString(" and ")
    withEachAnsiMode {
      checkNative(s"select id from deep where ${all.mkString(" and ")}")
      checkNative(s"select id from deep where ${any.mkString(" or ")}")
      // Chỉ một dòng có số chia bằng 0 và nguồn một partition nên lỗi là duy nhất.
      checkNative(s"select id from deep_1 where $failing")
      checkNative(s"select id from deep_1 where $failing", batch(1))
    }
  }

  Seq("x + y", "x - y", "x * y", "x / y", "x div y", "x % y", "pmod(x, y)", "- x", "abs(x)")
    .foreach { expr =>
      test(s"phép $expr trên decimal quay về Spark, ANSI và LEGACY") {
        withEachAnsiMode {
          checkFallback(s"select id, $expr as r from decimals", FallbackReason.EXPRESSION)
        }
      }
    }
}
