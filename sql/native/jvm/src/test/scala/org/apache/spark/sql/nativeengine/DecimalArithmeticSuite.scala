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

import scala.util.control.NonFatal

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.catalyst.expressions.{AttributeSeq, BindReferences, Expression}
import org.apache.spark.sql.catalyst.plans.logical.Project
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/** Số học, một ngôi, so sánh và điều kiện trên DECIMAL phải giống Spark, kể cả lỗi. */
class DecimalArithmeticSuite extends NativeEngineTestBase {

  private case class Dec(precision: Int, scale: Int) {
    val name: String = s"decimal($precision,$scale)"
    val max: BigInt = BigInt(10).pow(precision) - 1

    def decimal(unscaled: BigInt): java.math.BigDecimal =
      new java.math.BigDecimal(unscaled.bigInteger, scale)

    def literal(unscaled: BigInt): String =
      s"cast('${decimal(unscaled).toPlainString}' as $name)"

    /** Các giá trị biên, tính theo số nguyên chưa chia cho 10 mũ scale. */
    val edges: Seq[BigInt] = {
      val one = BigInt(10).pow(scale)
      // Nửa đơn vị nguyên và sát nửa
      val half = if (scale > 0) BigInt(5) * BigInt(10).pow(scale - 1) else BigInt(2)
      val digits = BigInt(("1234567890" * 4).take(precision))
      val long = BigInt(Long.MaxValue)
      Seq[BigInt](0, 1, -1, 5, -5, max, -max, max - 1, BigInt(5) * BigInt(10).pow(precision - 1),
        one, -one, one * 3, half, -half, half - 1, digits, -digits, long, long + 1, -long - 1)
        .filter(_.abs <= max).distinct
    }
  }

  private val sameTypes: Seq[Dec] = Seq(Dec(1, 0), Dec(5, 2), Dec(9, 9), Dec(18, 0), Dec(18, 6),
    Dec(19, 0), Dec(20, 10), Dec(38, 0), Dec(38, 18), Dec(38, 38))

  // Hai vế khác precision hoặc scale
  private val mixedTypes: Seq[(Dec, Dec)] = Seq(
    Dec(5, 2) -> Dec(18, 6),
    Dec(1, 0) -> Dec(38, 0),
    Dec(1, 0) -> Dec(38, 38),
    Dec(38, 0) -> Dec(38, 38),
    Dec(38, 38) -> Dec(38, 0),
    Dec(38, 18) -> Dec(38, 0),
    Dec(38, 38) -> Dec(38, 18),
    Dec(18, 0) -> Dec(9, 9),
    Dec(20, 10) -> Dec(19, 0),
    Dec(38, 0) -> Dec(5, 2))

  private val allPairs: Seq[(Dec, Dec)] =
    sameTypes.map(t => t -> t) ++ mixedTypes :+ (Dec(38, 10) -> Dec(38, 10))

  // Các cặp mà kiểu kết quả có thể đổi theo allowPrecisionLoss
  private val lossPairs: Seq[(Dec, Dec)] = allPairs.filter { case (l, r) =>
    l.precision + r.precision + 1 > 38 ||
      l.precision - l.scale + r.scale + math.max(6, l.scale + r.precision + 1) > 38
  }

  private val arithmetic: Seq[String] =
    Seq("a + b", "a - b", "a * b", "a / b", "a % b", "a div b", "pmod(a, b)")

  private val tryArithmetic: Seq[String] = Seq("try_add(a, b)", "try_subtract(a, b)",
    "try_multiply(a, b)", "try_divide(a, b)", "try_mod(a, b)")

  /** Dữ liệu của một view. Cột id là số thứ tự dòng. */
  private case class Data(name: String, struct: StructType, rows: Seq[Row])

  private var views = Map.empty[String, Data]

  private def viewName(l: Dec, r: Dec): String =
    s"d_${l.precision}_${l.scale}_${r.precision}_${r.scale}"

  private def register(
      name: String, fields: Seq[(String, Dec)], rows: Seq[Seq[Option[BigInt]]],
      notNull: Boolean = false, partitions: Int = 3): Unit = {
    val struct = StructType(StructField("id", LongType, nullable = false) +:
      fields.map { case (column, t) =>
        StructField(column, DecimalType(t.precision, t.scale), !notNull)
      })
    val values = rows.zipWithIndex.map { case (cells, id) =>
      Row.fromSeq(id.toLong +: cells.zip(fields).map { case (cell, (_, t)) =>
        cell.map(t.decimal).orNull
      })
    }
    spark.createDataFrame(spark.sparkContext.parallelize(values, partitions), struct)
      .createOrReplaceTempView(name)
    views += name -> Data(name, struct, values)
  }

  private def registerPair(l: Dec, r: Dec): Unit = {
    val left = l.edges.map(Option(_)) :+ None
    val right = r.edges.map(Option(_)) :+ None
    val rows = for (x <- left; y <- right) yield Seq(x, y)
    val fields = Seq("a" -> l, "b" -> r)
    register(viewName(l, r), fields, rows)
    register(s"${viewName(l, r)}_nn", fields, rows.filter(_.forall(_.isDefined)), notNull = true)
  }

  private val lateRows = 1000
  private val badRow = 700

  override def beforeAll(): Unit = {
    super.beforeAll()
    allPairs.foreach { case (l, r) => registerPair(l, r) }

    // Tích nằm đúng nửa hoặc sát nửa của scale 6, là scale kết quả của phép nhân
    val half = Dec(38, 10)
    val left = Seq[BigInt](5000, -5000, 4999, -4999, 5001, 15000, -15000, 25000, -25000,
      BigInt("123456789012345678901234567"), BigInt("-99999999999999999999995000"))
    val right = Seq[BigInt](10000000000L, -10000000000L, 9999999999L, 10000000001L, 30000000000L)
    register("d_half", Seq("a" -> half, "b" -> half),
      for (x <- left; y <- right) yield Seq(Some(x), Some(y)))

    val wide = Dec(38, 0)
    val late = (0 until lateRows).map { id =>
      val bad = id == badRow
      val big: BigInt = if (bad) wide.max else 1
      Seq[Option[BigInt]](Some(big), Some(if (bad) 0 else 1), Some(big))
    }
    register("dec_late", Seq("a" -> wide, "b" -> wide, "c" -> wide), late, partitions = 1)
  }

  private def ansi(enabled: Boolean): (String, String) =
    SQLConf.ANSI_ENABLED.key -> enabled.toString

  private def precisionLoss(allowed: Boolean): (String, String) =
    SQLConf.DECIMAL_OPERATIONS_ALLOW_PREC_LOSS.key -> allowed.toString

  private def wholeStage(enabled: Boolean): (String, String) =
    SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> enabled.toString

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  private def selectAll(view: String, exprs: Seq[String]): String =
    exprs.zipWithIndex.map { case (e, i) => s"$e as r$i" }
      .mkString("select id, ", ", ", s" from $view")

  /** Tính biểu thức của Spark trên từng dòng ở driver để biết dòng nào lỗi, không tốn job. */
  private def failingRows(
      data: Data, expr: String, confs: Seq[(String, String)]): Seq[(Int, String)] = {
    var failed = Seq.empty[(Int, String)]
    withSQLConf(confs :+ (NativeEngineConf.ENABLED.key -> "false"): _*) {
      val plan = spark.sql(s"select $expr as r from ${data.name}").queryExecution.optimizedPlan
      val bound: Expression = plan match {
        case Project(Seq(e), child) =>
          assert(child.output.map(_.name) == data.struct.fieldNames.toSeq, plan.toString)
          BindReferences.bindReference[Expression](e, child.output)
        case _ => fail(s"Kế hoạch không như mong đợi:\n$plan")
      }
      val toInternal = CatalystTypeConverters.createToCatalystConverter(data.struct)
      failed = data.rows.zipWithIndex.flatMap { case (row, id) =>
        try {
          bound.eval(toInternal(row).asInstanceOf[InternalRow])
          None
        } catch {
          case NonFatal(e: SparkThrowable) => Some(id -> e.getCondition)
        }
      }
    }
    failed
  }

  /** Gộp mọi dòng không lỗi vào một câu, rồi chạy riêng vài dòng lỗi của mỗi loại lỗi. */
  private def checkAnsi(view: String, expr: String, confs: (String, String)*): Unit = {
    val all = ansi(true) +: confs
    val failed = failingRows(views(view), expr, all)
    val where =
      if (failed.isEmpty) "" else failed.map(_._1).mkString(" where id not in (", ", ", ")")
    checkNative(s"select id, $expr as r from $view$where", all: _*)
    failed.groupBy(_._2).toSeq.sortBy(_._1).foreach { case (condition, rows) =>
      // Lỗi chia cho 0 chỉ cần một dòng, lỗi tràn thử cả dòng đầu và dòng cuối
      val ids = if (condition.endsWith("BY_ZERO")) {
        Seq(rows.head._1)
      } else {
        Seq(rows.head._1, rows.last._1).distinct
      }
      ids.foreach { id =>
        checkNativeFails(s"select $expr as r from $view where id = $id", condition, all: _*)
      }
    }
  }

  allPairs.foreach { case (l, r) =>
    val types = s"${l.name} và ${r.name}"
    val view = viewName(l, r)

    test(s"LEGACY: cộng, trừ, nhân, chia, %, div, pmod trên $types") {
      checkNative(selectAll(view, arithmetic), ansi(false))
    }

    test(s"TRY: try_add, try_subtract, try_multiply, try_divide, try_mod trên $types") {
      checkNative(selectAll(view, tryArithmetic), ansi(true))
    }

    arithmetic.foreach { expr =>
      test(s"ANSI: $expr trên $types") {
        checkAnsi(view, expr)
      }
    }
  }

  lossPairs.foreach { case (l, r) =>
    val types = s"${l.name} và ${r.name}"
    val view = viewName(l, r)

    test(s"allowPrecisionLoss=false, LEGACY và TRY: số học trên $types") {
      checkNative(selectAll(view, arithmetic), ansi(false), precisionLoss(false))
      checkNative(selectAll(view, tryArithmetic), ansi(true), precisionLoss(false))
    }

    test(s"allowPrecisionLoss=false, ANSI: số học trên $types") {
      // div không phụ thuộc cấu hình này, trừ và pmod cùng quy tắc kiểu với cộng và %
      Seq("a + b", "a * b", "a / b", "a % b").foreach { expr =>
        checkAnsi(view, expr, precisionLoss(false))
      }
    }
  }

  test("làm tròn HALF_UP ở đúng nửa và sát nửa, cả số âm") {
    Seq(true, false).foreach { loss =>
      checkNative(selectAll("d_half", arithmetic), ansi(false), precisionLoss(loss))
      checkNative(selectAll("d_half", arithmetic), ansi(true), precisionLoss(loss))
    }
  }

  // try_abs, try_negative trên DECIMAL được Spark đổi thành abs và đổi dấu thường
  private val unary = Seq("- a", "+ a", "abs(a)", "try_abs(a)", "try_negative(a)",
    "- abs(a)", "a is null", "a is not null")

  sameTypes.foreach { t =>
    val view = viewName(t, t)

    test(s"một ngôi trên ${t.name}, LEGACY và ANSI") {
      withEachAnsiMode {
        checkNative(selectAll(view, unary))
        checkNative(selectAll(s"${view}_nn", unary))
      }
    }

    test(s"so sánh hai cột ${t.name}") {
      val compare = Seq("=", "<=>", "!=", "<", "<=", ">", ">=").map(op => s"a $op b")
      withEachAnsiMode {
        checkNative(selectAll(view, compare))
        checkNative(selectAll(s"${view}_nn", compare))
      }
    }

    test(s"IN và NOT IN với hằng trên ${t.name}") {
      val values = if (t.precision == 1) (-6 to 6).map(BigInt(_)) else t.edges.take(13)
      val none = s"cast(null as ${t.name})"
      val short = Seq(values(0), values(2), values(5)).map(t.literal)
      // Trên 10 hằng thì Spark đổi thành InSet
      val long = values.map(t.literal)
      val exprs = Seq(short, short :+ none, long, long :+ none).flatMap { items =>
        val list = items.mkString("(", ", ", ")")
        Seq(s"a in $list", s"a not in $list")
      }
      withEachAnsiMode(checkNative(selectAll(view, exprs)))
    }

    test(s"COALESCE, IF, CASE trên ${t.name}") {
      val top = t.literal(t.max)
      val bottom = t.literal(-t.max)
      val exprs = Seq(
        "coalesce(a, b)",
        s"coalesce(a, b, $top)",
        s"coalesce(cast(null as ${t.name}), b, a)",
        "if(a < b, a, b)",
        "if(a is null, b, a)",
        "case when a > b then a when a = b then null else b end",
        s"case when a is null then $bottom when b is null then a end")
      withEachAnsiMode {
        checkNative(selectAll(view, exprs))
        checkNative(selectAll(s"${view}_nn", exprs))
      }
    }

    test(s"bộ lọc trên ${t.name}") {
      val zero = t.literal(0)
      withEachAnsiMode {
        Seq(s"a > $zero", "a <= b", "a = b or a is null", s"a <=> b and b != $zero",
          s"abs(a) >= abs(b) and - b < $zero", "coalesce(a, b) = b").foreach { condition =>
          checkNative(s"select id, a, b from $view where $condition")
        }
      }
    }
  }

  mixedTypes.foreach { case (l, r) =>
    // Kiểu chung quá 38 chữ số thì Spark so chính xác bằng floor và ceil, engine không nhận
    val inexact =
      math.max(l.precision - l.scale, r.precision - r.scale) + math.max(l.scale, r.scale) > 38

    test(s"so sánh ${l.name} với ${r.name}") {
      val view = viewName(l, r)
      Seq("=", "<=>", "!=", "<", "<=", ">", ">=").foreach { op =>
        val query = s"select id, a $op b as r, b $op a as s from $view"
        withEachAnsiMode {
          if (inexact) {
            checkFallback(query, FallbackReason.EXPRESSION)
          } else {
            checkNative(query)
          }
        }
      }
    }
  }

  test("kiểu khác nhau trong COALESCE, IF, CASE được Spark ép về một kiểu") {
    Seq(Dec(5, 2) -> Dec(18, 6), Dec(18, 0) -> Dec(9, 9), Dec(38, 0) -> Dec(5, 2))
      .foreach { case (l, r) =>
        val exprs = Seq("coalesce(a, b)", "if(a is null, b, a)",
          "case when b is null then a else b end")
        // Ép về kiểu chung có thể tràn, nên chỉ chạy LEGACY
        checkNative(selectAll(viewName(l, r), exprs), ansi(false))
      }
  }

  test("ANSI: phần không cần tính thì không được báo lỗi chia cho 0") {
    val t = Dec(18, 6)
    val view = viewName(t, t)
    val zero = t.literal(0)
    Seq(view, s"${view}_nn").foreach { table =>
      Seq(
        s"if(b = $zero, a, a / b)",
        s"case when b != $zero then a % b else a end",
        s"case when b = $zero then null when a / b > 0 then b else a end").foreach { expr =>
        checkNative(s"select id, $expr as r from $table", ansi(true))
      }
      checkNative(s"select id from $table where b != $zero and a / b > 0", ansi(true))
      checkNative(s"select id from $table where b = $zero or a % b = $zero", ansi(true))
    }
    // pmod chỉ được tính ở dòng a null, và chỉ các dòng đó có b khác null mới lỗi
    checkAnsi(view, s"coalesce(a, pmod(b, $zero))")
  }

  private val nested: Seq[String] = Seq(
    "a + b - a",
    "a * b + a",
    "(a + b) * (a - b)",
    "a / b + b",
    "- (a % b)",
    "abs(a - b) div b",
    "coalesce(a * b, a)",
    "if(a > b, a - b, b - a)")

  Seq(Dec(18, 6), Dec(38, 0), Dec(38, 18), Dec(38, 38)).foreach { t =>
    test(s"biểu thức lồng nhau trên ${t.name}") {
      val view = viewName(t, t)
      checkNative(selectAll(view, nested), ansi(false))
      nested.foreach(expr => checkAnsi(view, expr))
    }
  }

  Seq(Dec(5, 2) -> Dec(18, 6), Dec(38, 0) -> Dec(38, 38), Dec(38, 18) -> Dec(38, 0))
    .foreach { case (l, r) =>
      val types = s"${l.name} và ${r.name}"

      test(s"wholeStage=false: số học trên $types, có và không có null") {
        val view = viewName(l, r)
        Seq(view, s"${view}_nn").foreach { table =>
          checkNative(selectAll(table, arithmetic), ansi(false), wholeStage(false))
          arithmetic.foreach(expr => checkAnsi(table, expr, wholeStage(false)))
        }
      }

      test(s"batch nhỏ: số học trên $types") {
        val view = viewName(l, r)
        Seq(1, 7).foreach { size =>
          checkNative(selectAll(view, arithmetic), ansi(false), batch(size))
        }
        arithmetic.foreach(expr => checkAnsi(view, expr, batch(3)))
      }
    }

  Seq(1, 64, 10000).foreach { size =>
    test(s"ANSI: dòng lỗi nằm sâu, LIMIT dừng trước thì không lỗi, batch=$size") {
      Seq(
        "a / b" -> "DIVIDE_BY_ZERO",
        "a % b" -> "REMAINDER_BY_ZERO",
        "a + c" -> "NUMERIC_VALUE_OUT_OF_RANGE",
        "a * c" -> "NUMERIC_VALUE_OUT_OF_RANGE").foreach { case (expr, condition) =>
        val query = s"select $expr as r from dec_late"
        checkNativeFails(query, condition, ansi(true), batch(size))
        checkNative(s"$query limit 5", ansi(true), batch(size))
        checkNative(query, ansi(false), batch(size))
      }
    }
  }

  test("hàm DECIMAL đã hỗ trợ chạy bằng Rust, hàm khác quay về Spark") {
    val t = Dec(18, 6)
    val view = viewName(t, t)
    withEachAnsiMode {
      Seq("round(a, 2)", "floor(a)", "ceil(a)", "greatest(a, b)", "least(a, b)",
          "format_number(a, 2)", "exp(a / 1000000)").foreach { expr =>
        checkNative(s"select id, $expr as r from $view")
      }
      checkFallback(s"select id, sin(a) as r from $view", FallbackReason.EXPRESSION)
    }
  }
}
