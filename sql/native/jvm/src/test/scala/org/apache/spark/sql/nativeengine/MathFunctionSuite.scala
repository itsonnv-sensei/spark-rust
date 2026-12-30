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

import java.math.{BigDecimal => JBigDecimal, RoundingMode}
import java.nio.charset.StandardCharsets.UTF_8

import org.apache.spark.sql.internal.SQLConf

/** Hàm số của engine phải giống Spark từng bit, kể cả làm tròn, NaN, số 0 âm và lỗi tràn. */
class MathFunctionSuite extends NativeEngineTestBase {

  private case class IntKind(name: String, min: Long, max: Long)

  private val intKinds: Seq[IntKind] = Seq(
    IntKind("tinyint", Byte.MinValue, Byte.MaxValue),
    IntKind("smallint", Short.MinValue, Short.MaxValue),
    IntKind("int", Int.MinValue, Int.MaxValue),
    IntKind("bigint", Long.MinValue, Long.MaxValue))

  private def intValues(kind: IntKind): Seq[Long] = {
    val small = Seq[Long](0, 1, 4, 5, 6, 14, 15, 25, 35, 45, 49, 50, 51, 55, 99, 100, 125,
      149, 150, 250, 1250, 1350, 5000, 15000, 25000, 500000000L, 1500000000L,
      4999999999999999999L, 5000000000000000000L)
    val all = small ++ small.map(-_) ++
      Seq(kind.min, kind.min + 1, kind.min + 5, kind.max, kind.max - 1, kind.max - 5)
    all.distinct.filter(v => v >= kind.min && v <= kind.max)
  }

  private val doubleValues: Seq[Any] = Seq[Any](
    0.0, -0.0, 0.5, -0.5, 1.5, -1.5, 2.5, -2.5, 3.5, -0.4, -0.6, 0.125, -0.125, 1.005, -1.005,
    2.675, 0.1, 0.15, 0.25, 0.35, 5.0e-4, 2.0e-3, 1.0e-7, 999.9995, 1234567.894999,
    123456789.125, 100.0, -150.0, 250.0, 4503599627370495.5, 4503599627370497.0,
    9.007199254740993e15, 1.0e16, 1.0e22, 1.0e23, -1.0e23, 1.0e300, Double.MaxValue,
    -Double.MaxValue, Double.MinPositiveValue, -Double.MinPositiveValue,
    java.lang.Double.MIN_NORMAL, Double.NaN, Double.PositiveInfinity,
    Double.NegativeInfinity, null)

  private val floatValues: Seq[Any] = Seq[Any](
    0.0f, -0.0f, 0.5f, -0.5f, 1.5f, -2.5f, 3.5f, -0.4f, 0.125f, -0.125f, 1.005f, 2.675f, 0.1f,
    0.15f, 0.35f, 2.0e-3f, 1.0e-7f, 999.9995f, 1234567.9f, 8388607.5f, 1.6777216e7f, 1.0e10f,
    3.3554432e7f, 150.0f, -250.0f, Float.MaxValue, -Float.MaxValue, Float.MinPositiveValue,
    -Float.MinPositiveValue, Float.NaN, Float.PositiveInfinity, Float.NegativeInfinity, null)

  // Biên của việc đổi số thực đã làm tròn sang BIGINT.
  private val longEdges: Seq[Any] = Seq[Any](
    9.223372036854775807e18, -9.223372036854775808e18, 9.223372036854774784e18,
    -9.223372036854777856e18, 1.0e19, -1.0e19, 1.0e300, -1.0e300, 2147483647.5, -2147483648.5,
    Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity, -0.5, 0.5, null)

  private case class Dec(precision: Int, scale: Int) {
    val name: String = s"decimal($precision,$scale)"
    val view: String = s"dec_${precision}_$scale"

    val values: Seq[JBigDecimal] = {
      val unit = JBigDecimal.ONE.movePointLeft(scale)
      val max = JBigDecimal.ONE.movePointRight(precision - scale).subtract(unit)
      val half = if (scale > 0) new JBigDecimal("0.5") else new JBigDecimal("5")
      val base = Seq(JBigDecimal.ZERO, unit, half, half.add(unit), half.subtract(unit),
        new JBigDecimal("1.5"), new JBigDecimal("2.5"), new JBigDecimal("0.125"),
        new JBigDecimal("15"), new JBigDecimal("25"), new JBigDecimal("149.995"),
        JBigDecimal.ONE.movePointRight(precision - scale - 1).multiply(new JBigDecimal("5")),
        max, max.subtract(unit))
      (base ++ base.map(_.negate()))
        .map(_.setScale(scale, RoundingMode.DOWN))
        .filter(_.abs().compareTo(max) <= 0)
        .distinct
    }
  }

  private val decimals: Seq[Dec] = Seq(
    Dec(5, 5), Dec(9, 2), Dec(18, 0), Dec(18, 6), Dec(20, 0), Dec(38, 0), Dec(38, 18))

  private def bytes(values: Int*): Array[Byte] = values.map(_.toByte).toArray

  private val stringValues: Seq[Any] =
    Seq("", "a", "ab", "b", "A", "tiếng Việt", "tie\u0302\u0301ng", "😀", "\uFFFF", "ß", "İ")
      .map(_.getBytes(UTF_8)) ++
      Seq(bytes(0x00), bytes(0x7f), bytes(0x80), bytes(0xff), bytes(0x61, 0xff), bytes(0xc3),
        bytes(0x61, 0x00), null)

  private val dateValues: Seq[Any] = Seq(
    "-5877641-06-23", "+5881580-07-11", "-0001-12-31", "0001-01-01", "1582-10-04",
    "1582-10-10", "1582-10-15", "1969-12-31", "1970-01-01", "2024-02-29", "9999-12-31",
    "+10000-01-01", null)

  private def literal(value: Any, dataType: String): String = value match {
    case null => s"cast(null as $dataType)"
    case b: Array[Byte] => s"cast(X'${b.map(x => f"$x%02x").mkString}' as $dataType)"
    case d: JBigDecimal => s"cast('${d.toPlainString}' as $dataType)"
    case other => s"cast('$other' as $dataType)"
  }

  /** Tạo view có cột id, lấy dòng dạng trong của Spark để giữ đúng từng byte. */
  private def view(name: String, columns: Seq[(String, String)], rows: Seq[Seq[Any]],
      partitions: Int = 3, notNull: Boolean = false): Unit = {
    val values = rows.zipWithIndex.map { case (cells, id) =>
      val literals = cells.zip(columns).map { case (v, (_, t)) => literal(v, t) }
      (s"${id}L" +: literals).mkString("(", ", ", ")")
    }.mkString(", ")
    val names = ("id" +: columns.map(_._1)).mkString(", ")
    val (data, schema) = withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      val df = spark.sql(s"select * from values $values as v($names)")
      (df.queryExecution.toRdd.map(_.copy()).collect().toSeq, df.schema)
    }
    val typed = schema.copy(fields = schema.fields.map { f =>
      f.copy(nullable = f.name != "id" && !notNull)
    })
    spark.internalCreateDataFrame(spark.sparkContext.parallelize(data, partitions), typed)
      .createOrReplaceTempView(name)
  }

  /** View một cột `a`, kèm bản một partition và bản không null. */
  private def unary(name: String, dataType: String, values: Seq[Any]): Unit = {
    val columns = Seq("a" -> dataType)
    view(name, columns, values.map(Seq(_)))
    view(s"${name}_1", columns, values.map(Seq(_)), partitions = 1)
    view(s"${name}_nn", columns, values.filter(_ != null).map(Seq(_)), notNull = true)
  }

  // Mọi cặp giá trị, cột c xoay vòng để có bộ ba.
  private def pairs(name: String, dataType: String, values: Seq[Any]): Unit = {
    val rows = for ((x, i) <- values.zipWithIndex; (y, j) <- values.zipWithIndex)
      yield Seq(x, y, values((i * 7 + j * 3 + 1) % values.size))
    val columns = Seq("a", "b", "c").map(_ -> dataType)
    view(name, columns, rows)
    view(s"${name}_nn", columns, rows.filterNot(_.contains(null)), notNull = true)
  }

  private val shiftAmounts: Seq[Any] = Seq[Any](
    0, 1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, -1, -31, -32, -33, -63, -64,
    Int.MinValue, Int.MaxValue, null)

  override def beforeAll(): Unit = {
    super.beforeAll()
    intKinds.foreach { kind =>
      val values: Seq[Any] = intValues(kind).map(v => v: Any) :+ null
      unary(s"one_${kind.name}", kind.name, values)
      val edges = Seq[Any](kind.min, kind.max, -1L, 0L, 1L, 5L, -86L, null)
      pairs(s"pairs_${kind.name}", kind.name, edges)
      val shiftRows = for (x <- edges; n <- shiftAmounts) yield Seq(x, n)
      view(s"shift_${kind.name}", Seq("a" -> kind.name, "n" -> "int"), shiftRows)
    }
    unary("one_double", "double", doubleValues)
    unary("one_float", "float", floatValues)
    unary("long_edges", "double", longEdges)
    // Giá trị đủ nhỏ để đổi sang decimal(30,15) và decimal(14,7) không tràn.
    def modest(v: Any): Boolean = v match {
      case d: Double => d.isNaN || math.abs(d) < 1e6
      case f: Float => f.isNaN || math.abs(f) < 1e6f
      case _ => true
    }
    unary("small_double", "double", doubleValues.filter(modest))
    unary("small_float", "float", floatValues.filter(modest))
    decimals.foreach(d => unary(d.view, d.name, d.values.map(v => v: Any) :+ null))

    pairs("pairs_double", "double", Seq[Any](Double.NaN, Double.PositiveInfinity,
      Double.NegativeInfinity, 0.0, -0.0, 1.0, -1.0, Double.MinPositiveValue, Double.MaxValue,
      null))
    pairs("pairs_float", "float", Seq[Any](Float.NaN, Float.PositiveInfinity,
      Float.NegativeInfinity, 0.0f, -0.0f, 1.0f, -1.0f, Float.MinPositiveValue, Float.MaxValue,
      null))
    Seq(Dec(18, 2), Dec(38, 18)).foreach { d =>
      pairs(s"pairs_${d.view}", d.name, d.values.take(6) ++ d.values.takeRight(5) :+ null)
    }
    pairs("pairs_date", "date", dateValues)
    pairs("pairs_string", "string", stringValues)
    pairs("pairs_boolean", "boolean", Seq[Any](true, false, null))
    pairs("pairs_binary", "binary", Seq[Any](bytes(), bytes(0xff), null))
    pairs("pairs_timestamp", "timestamp",
      Seq[Any]("1970-01-01 00:00:00", "2024-01-01 00:00:00", null))

    view("mixed",
      Seq("b" -> "tinyint", "s" -> "smallint", "i" -> "int", "l" -> "bigint", "f" -> "float",
        "d" -> "double", "m" -> "decimal(10,2)", "n" -> "decimal(20,4)"),
      Seq(
        Seq[Any](1, 2, 3, 4L, 5.0f, 6.0, "7.00", "8.0000"),
        Seq[Any](-128, 32767, Int.MinValue, Long.MaxValue, -0.0f, 0.0, "0.00", "-0.0001"),
        Seq[Any](0, 0, 16777217, 9007199254740993L, 1.6777216e7f, Double.NaN, "-1.50",
          "-1.5000"),
        Seq[Any](127, -32768, -1, -1L, Float.NaN, Double.NegativeInfinity, "99999999.99",
          "9999999999999999.9999"),
        Seq[Any](null, 1, null, 2L, null, -0.0, null, "1.0000"),
        Seq[Any](null, null, null, null, null, null, null, null)))

    // Một partition, mỗi dòng nhắm tới một đường lỗi khác nhau.
    view("errs",
      Seq("a" -> "int", "b" -> "int", "x" -> "double", "y" -> "double", "z" -> "double"),
      Seq(
        Seq[Any](1, 2, 1.0, 4.0, 2.0),
        Seq[Any](null, 0, null, 1.0, 0.0),
        Seq[Any](5, 0, 1.0, 1.0, 0.0),
        Seq[Any](7, 1, Double.NaN, 1.0, 0.0)),
      partitions = 1)
  }

  private def ansi(enabled: Boolean): (String, String) =
    SQLConf.ANSI_ENABLED.key -> enabled.toString

  private def wholeStage(enabled: Boolean): (String, String) =
    SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> enabled.toString

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  private def assertSucceeds(query: String, confs: (String, String)*): Unit =
    withSQLConf(confs: _*) {
      val outcome = outcomeOf(spark.sql(query).collect().toSeq)
      assert(outcome.isInstanceOf[Rows], s"Câu đáng lẽ không lỗi: $query\n$outcome")
    }

  private def columnsOf(exprs: Seq[String]): String =
    exprs.zipWithIndex.map { case (e, i) => s"$e as r$i" }.mkString(", ")

  private def select(exprs: Seq[String], from: String): String =
    s"select id, ${columnsOf(exprs)} from $from"

  /** Câu không lỗi chứa mọi dòng trừ dòng xấu; vài dòng xấu chạy riêng từng dòng. */
  private def checkRows(expr: String, table: String, bad: Seq[Int], condition: String,
      confs: (String, String)*): Unit = {
    val where = if (bad.isEmpty) "" else s" where id not in (${bad.mkString(", ")})"
    val good = s"select id, $expr as r from $table$where"
    checkNative(good, confs: _*)
    assertSucceeds(good, confs: _*)
    (bad.take(1) ++ bad.takeRight(1)).distinct.foreach { id =>
      checkNativeFails(s"select $expr as r from ${table}_1 where id = $id", condition, confs: _*)
    }
  }

  // Biểu thức không có dòng lỗi gộp một câu, biểu thức có dòng lỗi chạy riêng.
  private def checkMayFail(cases: Seq[(String, Seq[Int])], table: String, condition: String,
      modes: Seq[Boolean]): Unit = {
    val (safe, failing) = cases.partition(_._2.isEmpty)
    modes.foreach { enabled =>
      if (safe.nonEmpty) {
        val query = select(safe.map(_._1), table)
        checkNative(query, ansi(enabled))
        assertSucceeds(query, ansi(enabled))
      }
      failing.foreach { case (expr, bad) =>
        checkRows(expr, table, bad, condition, ansi(enabled))
      }
    }
  }

  private val roundModes: Seq[(String, RoundingMode)] =
    Seq("round" -> RoundingMode.HALF_UP, "bround" -> RoundingMode.HALF_EVEN)

  for (kind <- intKinds) {
    test(s"round, bround trên ${kind.name}, scale không âm giữ nguyên, cả hai chế độ") {
      val exprs = for ((f, _) <- roundModes; args <- Seq("a", "a, 0", "a, 1", "a, 400"))
        yield s"$f($args)"
      withEachAnsiMode {
        checkNative(select(exprs, s"one_${kind.name}"))
        checkNative(select(exprs, s"one_${kind.name}_nn"))
      }
    }

    val negative = Seq(-1, -2, -3, -9, -10, -18, -19, -20, -400)

    test(s"round, bround trên ${kind.name}, scale âm, LEGACY quay vòng") {
      val exprs = for ((f, _) <- roundModes; s <- negative) yield s"$f(a, $s)"
      checkNative(select(exprs, s"one_${kind.name}"), ansi(false))
      checkNative(select(exprs, s"one_${kind.name}_nn"), ansi(false))
    }

    test(s"round, bround trên ${kind.name}, scale âm, ANSI báo tràn từng dòng") {
      val cases = for ((f, mode) <- roundModes; s <- negative) yield {
        val bad = intValues(kind).zipWithIndex.collect {
          case (v, id) if {
            val r = JBigDecimal.valueOf(v).setScale(s, mode)
            r.compareTo(JBigDecimal.valueOf(kind.min)) < 0 ||
              r.compareTo(JBigDecimal.valueOf(kind.max)) > 0
          } => id
        }
        s"$f(a, $s)" -> bad
      }
      checkMayFail(cases, s"one_${kind.name}", "ARITHMETIC_OVERFLOW", Seq(true))
    }
  }

  for (table <- Seq("one_double", "one_float"); (f, _) <- roundModes) {
    test(s"$f trên $table, số nửa, NaN, vô cực, -0.0, scale âm và lớn, cả hai chế độ") {
      val scales = Seq(0, 1, 2, 3, 6, 7, 10, 15, 17, 30, 300,
        -1, -2, -3, -10, -22, -23, -38, -39, -308, -309, -400)
      val exprs = s"$f(a)" +: scales.map(s => s"$f(a, $s)")
      withEachAnsiMode {
        checkNative(select(exprs, table))
        checkNative(select(exprs, s"${table}_nn"))
      }
      // Ngoài khoảng này chữ số của Java và Rust có thể khác nhau
      Seq(301, 324, 400, -401).foreach { s =>
        checkFallback(s"select id, $f(a, $s) as r from $table", FallbackReason.EXPRESSION)
      }
    }
  }

  test("round với scale là biểu thức hằng và scale null") {
    withEachAnsiMode {
      checkNative(select(Seq("round(a, 1 + 1)", "bround(a, 2 - 4)",
        "round(a, cast(null as int))"), "one_double"))
      checkNative(select(Seq("round(a, 3 - 4)", "bround(a, cast(null as int))"), "dec_18_6"))
    }
  }

  private val decimalFunctions: Seq[String] = Seq("round", "bround", "ceil", "floor")

  for (dec <- decimals) {
    test(s"round, bround, ceil, floor trên ${dec.name}, scale không âm, cả hai chế độ") {
      val scales = Seq(0, 1, 2, dec.scale - 1, dec.scale, dec.scale + 1, 38, 40)
        .filter(_ >= 0).distinct
      val exprs = Seq("round(a)", "bround(a)", "ceil(a)", "floor(a)") ++
        (for (f <- decimalFunctions; s <- scales) yield s"$f(a, $s)")
      withEachAnsiMode {
        checkNative(select(exprs, dec.view))
        checkNative(select(exprs, s"${dec.view}_nn"))
      }
    }

    test(s"round, bround, ceil, floor trên ${dec.name}, scale âm") {
      val scales = Seq(-1, -2, -(dec.precision - dec.scale), -37, -38, -40).filter(_ < 0).distinct
      // Kết quả cần hơn 38 chữ số thì có thể lỗi, phần đó do Spark chạy
      val (fits, tooWide) = scales.partition { s =>
        math.max(dec.precision - dec.scale + 1, 1 - s) <= 38
      }
      if (fits.nonEmpty) {
        val query = select(for (f <- decimalFunctions; s <- fits) yield s"$f(a, $s)", dec.view)
        withEachAnsiMode {
          checkNative(query)
          assertSucceeds(query)
        }
      }
      for (f <- decimalFunctions; s <- tooWide) {
        // Một partition, vì nhiều partition cùng lỗi thì dòng nào được báo là ngẫu nhiên
        checkFallback(s"select id, $f(a, $s) as r from ${dec.view}_1", FallbackReason.EXPRESSION)
      }
    }
  }

  test("ceil, floor, ceiling một đối số trên float và double nhỏ, số nguyên") {
    withEachAnsiMode {
      val exprs = Seq("ceil(a)", "floor(a)", "ceiling(a)")
      checkNative(select(exprs, "small_double"))
      checkNative(select(exprs, "small_float"))
      checkNative(select(exprs, "small_double_nn"))
      intKinds.foreach(kind => checkNative(select(exprs, s"one_${kind.name}")))
    }
  }

  for (f <- Seq("ceil", "floor")) {
    test(s"$f trên double ở biên BIGINT, LEGACY bão hoà và NaN thành 0") {
      checkNative(s"select id, $f(a) as r from long_edges", ansi(false))
    }

    test(s"$f trên double ở biên BIGINT, ANSI báo tràn từng dòng") {
      val bad = longEdges.zipWithIndex.collect {
        case (d: Double, id) if !d.isNaN &&
          (d < Long.MinValue.toDouble || d >= Long.MaxValue.toDouble) => id
      }
      val good = s"select id, $f(a) as r from long_edges where id not in (${bad.mkString(", ")})"
      checkNative(good, ansi(true))
      assertSucceeds(good, ansi(true))
      bad.foreach { id =>
        checkNativeFails(s"select $f(a) as r from long_edges_1 where id = $id",
          "ARITHMETIC_OVERFLOW", ansi(true))
      }
    }
  }

  test("ceil, floor hai đối số trên double, float, int, bigint đổi sang DECIMAL") {
    val scales = Seq(0, 1, 2, 7, 15, 20, -1, -3, -10)
    val exprs = for (f <- Seq("ceil", "floor"); s <- scales) yield s"$f(a, $s)"
    withEachAnsiMode {
      Seq("small_double", "small_float", "one_tinyint", "one_int", "one_bigint")
        .foreach(table => checkNative(select(exprs, table)))
    }
  }

  test("sqrt, signum, sign trên mọi kiểu số, số âm, NaN, vô cực, -0.0") {
    val tables = Seq("one_double", "one_float", "one_double_nn", "dec_18_6", "dec_38_0",
      "dec_38_18") ++ intKinds.map(k => s"one_${k.name}")
    withEachAnsiMode {
      tables.foreach(t => checkNative(select(Seq("sqrt(a)", "signum(a)", "sign(a)"), t)))
      checkNative("select id from one_double where sqrt(a) > 1.0 or signum(a) = -1.0")
    }
  }

  // Spark tính chung hai biểu thức chỉ khác thứ tự đối số, nên -0.0 và 0.0 có thể đổi chỗ.
  // Vì vậy mỗi thứ tự nằm ở một câu.
  private val extremes: Seq[Seq[String]] = Seq(
    Seq("greatest(a, b)", "least(a, b)", "greatest(a, b, c)", "least(a, b, c)",
      "greatest(a, a)", "least(a, b, c, b, a)"),
    Seq("greatest(b, a)", "least(b, a)", "greatest(c, b, a)", "least(c, b, a)"))

  private val orderedTables: Seq[String] = intKinds.map(k => s"pairs_${k.name}") ++
    Seq("pairs_float", "pairs_double", "pairs_dec_18_2", "pairs_dec_38_18", "pairs_date",
      "pairs_string", "pairs_boolean", "pairs_binary", "pairs_timestamp")

  for (table <- orderedTables) {
    test(s"greatest, least trên $table, bỏ qua null, giữ đối số đầu khi bằng nhau") {
      withEachAnsiMode {
        extremes.foreach { exprs =>
          checkNative(select(exprs, table))
          checkNative(select(exprs, s"${table}_nn"))
        }
      }
      checkNative(s"select id from $table where greatest(a, b) = c or least(b, c) = a")
    }
  }

  test("greatest, least với hằng số và hằng null") {
    Seq("pairs_double" -> "double" -> Seq("NaN", "-0.0", "0.0"),
      "pairs_float" -> "float" -> Seq("NaN", "-0.0"),
      "pairs_int" -> "int" -> Seq("0"),
      "pairs_date" -> "date" -> Seq("1582-10-10"),
      "pairs_string" -> "string" -> Seq("", "a")
    ).foreach { case ((table, dataType), values) =>
      values.foreach { v =>
        val k = literal(v, dataType)
        checkNative(select(Seq(s"greatest(a, $k)", s"least(a, $k)"), table))
        checkNative(select(Seq(s"greatest($k, a)", s"least($k, a)"), table))
      }
      checkNative(select(Seq(s"greatest(a, cast(null as $dataType))",
        s"least(cast(null as $dataType), a, b)"), table))
    }
  }

  test("greatest, least trộn kiểu số phải đổi kiểu chung") {
    val groups = Seq("b, s", "s, i", "i, l", "l, f", "i, f", "f, d", "l, d", "i, m",
      "l, n", "m, n", "m, d", "b, s, i, l", "b, s, i, l, f, d", "f, i, m")
    withEachAnsiMode {
      Seq(groups, Seq("d, f")).foreach { gs =>
        checkNative(select(gs.flatMap(g => Seq(s"greatest($g)", s"least($g)")), "mixed"))
      }
    }
  }

  for (table <- Seq("pairs_float", "pairs_double")) {
    test(s"isnan và nanvl trên $table") {
      val exprs = Seq("isnan(a)", "not isnan(b)", "nanvl(a, b)", "nanvl(b, a)",
        "nanvl(a, nanvl(b, c))", "nanvl(a, -0.0D)", "nanvl(a, cast(null as double))",
        "isnan(nanvl(a, b))")
      withEachAnsiMode {
        checkNative(select(exprs, table))
        checkNative(select(exprs, s"${table}_nn"))
        checkNative(s"select id, a from $table where isnan(a)")
        checkNative(s"select id, a from $table where not isnan(a) and nanvl(b, a) > 0.0")
      }
    }
  }

  test("isnan và nanvl trộn float với double, đối số số nguyên") {
    withEachAnsiMode {
      checkNative(select(Seq("nanvl(f, d)", "nanvl(d, f)", "isnan(f)", "isnan(i)",
        "nanvl(d, i)"), "mixed"))
    }
  }

  private val bitExprs: Seq[String] = Seq(
    "a & b", "a | b", "a ^ b", "~a", "~b", "~(a & b)", "a & b | c", "a ^ b ^ c")

  for (kind <- intKinds) {
    test(s"AND, OR, XOR, NOT theo bit trên ${kind.name}") {
      withEachAnsiMode {
        checkNative(select(bitExprs, s"pairs_${kind.name}"))
        checkNative(select(bitExprs, s"pairs_${kind.name}_nn"))
      }
      checkNative(s"select id from pairs_${kind.name} where (a & b) <> 0 and ~c < 0")
    }

    test(s"shiftleft, shiftright, shiftrightunsigned trên ${kind.name}, số bit âm và lớn") {
      val byColumn = Seq("shiftleft(a, n)", "shiftright(a, n)", "shiftrightunsigned(a, n)",
        "a << n", "a >> n", "a >>> n")
      val byConstant = for (f <- Seq("shiftleft", "shiftright", "shiftrightunsigned");
        n <- Seq(0, 1, 31, 32, 63, 64, -1)) yield s"$f(a, $n)"
      withEachAnsiMode {
        checkNative(select(byColumn ++ byConstant, s"shift_${kind.name}"))
      }
    }
  }

  test("phép bit trộn các kiểu số nguyên") {
    val exprs = Seq("b & s", "s | i", "i ^ l", "b & l", "l | b", "~b", "~s",
      "shiftleft(i, b)", "shiftrightunsigned(l, s)")
    withEachAnsiMode {
      checkNative(select(exprs, "mixed"))
    }
  }

  // Biểu thức, các dòng không lỗi, các dòng lỗi của view errs.
  private val errorCases: Seq[(String, Seq[Int], Seq[Int])] = Seq(
    ("nanvl(x, y / z)", Seq(0, 1, 2), Seq(3)),
    ("nanvl(y / z, x)", Seq(0), Seq(1, 2, 3)),
    ("sqrt(y / z)", Seq(0), Seq(1, 2, 3)),
    ("signum(y / z)", Seq(0), Seq(2)),
    ("round(y / z, 1)", Seq(0), Seq(2)),
    ("floor(y / z)", Seq(0), Seq(2)),
    ("isnan(y / z)", Seq(0), Seq(2)),
    ("shiftleft(a, cast(10 div b as int))", Seq(0, 1, 3), Seq(2)),
    ("shiftrightunsigned(a, cast(10 div b as int))", Seq(0, 1, 3), Seq(2)),
    ("a & cast(10 div b as int)", Seq(0, 1, 3), Seq(2)),
    ("a ^ cast(10 div b as int)", Seq(0, 1, 3), Seq(2)),
    ("greatest(a, cast(10 div b as int))", Seq(0, 3), Seq(1, 2)),
    ("least(a, b, cast(10 div b as int))", Seq(0, 3), Seq(1, 2)),
    ("~cast(10 div b as int)", Seq(0, 3), Seq(1, 2)))

  errorCases.foreach { case (expr, ok, bad) =>
    test(s"ANSI: thứ tự tính và lỗi của đối số trong $expr") {
      val good = s"select id, $expr as r from errs where id in (${ok.mkString(", ")})"
      checkNative(good, ansi(true))
      assertSucceeds(good, ansi(true))
      bad.foreach { id =>
        checkNativeFails(s"select $expr as r from errs where id = $id",
          "DIVIDE_BY_ZERO", ansi(true))
      }
      checkNative(s"select id, $expr as r from errs", ansi(true))
      checkNative(s"select id, $expr as r from errs", ansi(false))
    }
  }

  test("ANSI: nhánh điều kiện chỉ tính hàm ở dòng cần") {
    val exprs = Seq(
      "if(b = 0, a, greatest(a, cast(10 div b as int)))",
      "case when z <> 0.0 then sqrt(y / z) else signum(x) end",
      "coalesce(a, shiftleft(1, cast(10 div b as int)))")
    exprs.take(2).foreach { expr =>
      val query = s"select id, $expr as r from errs"
      checkNative(query, ansi(true))
      assertSucceeds(query, ansi(true))
    }
    // a chỉ null ở dòng b bằng 0 nên vế sau lỗi đúng ở dòng đó.
    checkNativeFails(s"select id, ${exprs(2)} as r from errs", "DIVIDE_BY_ZERO", ansi(true))
  }

  test("hàm lồng nhau và dùng làm điều kiện lọc") {
    withEachAnsiMode {
      checkNative(select(Seq("round(sqrt(abs(a)), 3)", "floor(signum(a) * 2.5D)",
        "greatest(round(a, 1), bround(a, 2), -0.0D)", "nanvl(sqrt(a), least(a, 0.0D))"),
        "small_double"))
      checkNative("select id from small_double where ceil(a, 1) > floor(a) and round(a) <> a")
      checkNative("select id from dec_18_6 where round(a, 2) >= ceil(a, 1)")
    }
  }

  // Một nhóm câu đại diện, chạy lại với các cấu hình khác nhau.
  private def representative: Seq[String] = Seq(
    select(Seq("round(a, -1)", "bround(a, 0)", "round(a, 2)", "sqrt(a)", "signum(a)"),
      "one_double"),
    select(Seq("round(a, 2)", "bround(a, 1)", "ceil(a)", "floor(a, 3)"), "dec_18_6"),
    select(Seq("ceil(a)", "floor(a)", "ceil(a, 2)"), "small_double"),
    select(extremes.flatten, "pairs_string"),
    select(extremes.head, "pairs_double"),
    select(extremes.last, "pairs_double"),
    select(Seq("nanvl(a, b)", "isnan(a)"), "pairs_float"),
    select(bitExprs, "pairs_bigint"),
    select(Seq("shiftleft(a, n)", "shiftrightunsigned(a, n)"), "shift_int"),
    "select id from pairs_int where greatest(a, b) > 0 and (a & b) = 0")

  Seq("tắt wholeStage" -> wholeStage(false), "batch 1 dòng" -> batch(1),
      "batch 7 dòng" -> batch(7)).foreach { case (label, conf) =>
    test(s"hàm số khi $label, cả hai chế độ") {
      withEachAnsiMode {
        representative.foreach(checkNative(_, conf))
      }
    }

    test(s"ANSI: lỗi tràn của round và ceil khi $label") {
      checkNativeFails("select id, round(a, -1) as r from one_tinyint_1",
        "ARITHMETIC_OVERFLOW", ansi(true), conf)
      checkNativeFails("select id, ceil(a) as r from long_edges_1",
        "ARITHMETIC_OVERFLOW", ansi(true), conf)
      // Dừng trước dòng lỗi thì không được báo lỗi.
      checkNative("select id, round(a, -1) as r from one_tinyint_1 limit 3", ansi(true), conf)
    }
  }

  test("thư viện toán lệch bit và hàm ngoài phạm vi quay về Spark") {
    Seq("sin(a)", "cos(a)", "tan(a)", "tanh(a)", "cbrt(a)").foreach { expr =>
      withClue(s"$expr: ") {
        checkFallback(s"select id, $expr as r from small_double", FallbackReason.EXPRESSION)
      }
    }
  }
}
