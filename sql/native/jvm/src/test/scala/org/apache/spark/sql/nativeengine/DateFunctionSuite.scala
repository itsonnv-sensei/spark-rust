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

import java.time.{DayOfWeek, LocalDate}
import java.time.temporal.TemporalAdjusters
import java.util.Locale

import scala.util.{Failure => Thrown, Random, Success, Try}

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Hàm ngày trên cột DATE, gồm cả biên i32, phải giống Spark. */
class DateFunctionSuite extends NativeEngineTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")

  private def ansi(enabled: Boolean): (String, String) =
    SQLConf.ANSI_ENABLED.key -> enabled.toString

  private val noWholeStage: (String, String) = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  private val Min = Int.MinValue
  private val Max = Int.MaxValue

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def cell(value: Option[Any]): Any = value.orNull

  private def text(value: String): Any = if (value == null) null else UTF8String.fromString(value)

  private def fits(days: => Long): Boolean = Try(days.isValidInt).getOrElse(false)

  // Dựng view từ giá trị dạng trong để giữ được mọi ngày i32 và byte sai UTF-8.
  private def view(
      name: String,
      columns: Seq[(String, DataType)],
      rows: Seq[Seq[Any]],
      partitions: Int = 3): Unit = {
    val schema = StructType(StructField("id", LongType, nullable = false) +:
      columns.map { case (column, dataType) => StructField(column, dataType) })
    val data = rows.zipWithIndex.map { case (cells, id) =>
      new GenericInternalRow((id.toLong +: cells).toArray[Any]): InternalRow
    }
    spark.internalCreateDataFrame(spark.sparkContext.parallelize(data, partitions), schema)
      .createOrReplaceTempView(name)
  }

  private lazy val namedDays: Seq[Int] = Seq(
    "-262145-06-15", "-262144-01-01", "-262143-01-01", "-0100-03-01", "-0004-02-29",
    "-0001-12-31", "0000-01-01", "0000-02-29", "0000-03-01", "0000-12-31", "0001-01-01",
    "0004-02-29", "0100-02-28", "0400-02-29", "1500-02-28", "1500-03-01", "1582-10-04",
    "1582-10-05", "1582-10-14", "1582-10-15", "1600-02-29", "1700-02-28", "1700-03-01",
    "1899-12-31", "1900-02-28", "1900-03-01", "1969-12-31", "1970-01-01", "2000-02-29",
    "2023-02-28", "2024-02-28", "2024-02-29", "2024-03-01", "2100-02-28", "2100-03-01",
    "2400-02-29", "9999-12-31", "+10000-01-01", "+262142-12-31", "+262143-01-01",
    "+262144-06-15").map(day)

  private val edgeDays: Seq[Int] = Seq(
    Min, Min + 1, Min + 30, Min + 200, Min + 400, -1, 0, 1,
    Max - 400, Max - 200, Max - 31, Max - 11, Max - 10, Max - 1, Max)

  // Quanh giao thừa để bắt tuần ISO thứ 52, 53 và 1.
  private lazy val weekDays: Seq[Int] =
    Seq(2004, 2005, 2009, 2010, 2015, 2016, 2020, 2021, 2024, 2025, 2026, 2027).flatMap { year =>
      val first = day(s"$year-01-01")
      (first - 6) to (first + 6)
    }

  private def randomDays: Seq[Int] = {
    val random = new Random(20260725L)
    Seq.fill(600)(random.nextInt()) ++ Seq.fill(600)(random.nextInt(2000000) - 1000000)
  }

  private def lastDayFits(days: Int): Boolean = {
    val date = LocalDate.ofEpochDay(days)
    date.withDayOfMonth(date.lengthOfMonth).toEpochDay <= Max
  }

  private lazy val fieldRows: Seq[Option[Int]] =
    (edgeDays ++ namedDays ++ weekDays ++ randomDays).map(Option(_)) ++ Seq.fill(5)(None)

  private def createFieldViews(): Unit = {
    view("fld", Seq("d" -> DateType, "nn" -> DateType, "last_ok" -> BooleanType),
      fieldRows.map(d => Seq(cell(d), d.getOrElse(0), d.forall(lastDayFits))))
  }

  // Phép cộng trừ ngày và datediff.

  private val shiftDays: Seq[Option[Int]] = Seq(
    Some(Min), Some(Min + 1), Some(day("0001-01-01")), Some(-1), Some(0), Some(1),
    Some(day("2024-02-28")), Some(day("9999-12-31")), Some(Max - 1), Some(Max), None)

  private val shiftCounts: Seq[Option[Int]] =
    Seq(Some(Min), Some(Min + 1), Some(-366), Some(-1), Some(0), Some(1), Some(365),
      Some(Max - 1), Some(Max), None)

  private lazy val shiftRows: Seq[(Option[Int], Option[Int])] =
    for (d <- shiftDays; n <- shiftCounts) yield (d, n)

  private def addFits(row: (Option[Int], Option[Int])): Boolean = row match {
    case (Some(d), Some(n)) => (d.toLong + n).isValidInt
    case _ => true
  }

  private def subFits(row: (Option[Int], Option[Int])): Boolean = row match {
    case (Some(d), Some(n)) => (d.toLong - n).isValidInt
    case _ => true
  }

  private lazy val diffRows: Seq[(Option[Int], Option[Int])] =
    for (a <- shiftDays; b <- shiftDays) yield (a, b)

  private def createShiftViews(): Unit = {
    view("shift",
      Seq("d" -> DateType, "n" -> IntegerType, "add_ok" -> BooleanType, "sub_ok" -> BooleanType),
      shiftRows.map(r => Seq(cell(r._1), cell(r._2), addFits(r), subFits(r))))
    view("diff", Seq("a" -> DateType, "b" -> DateType, "ok" -> BooleanType),
      diffRows.map(r => Seq(cell(r._1), cell(r._2), subFits(r))))

    // Số ngày kiểu SMALLINT và TINYINT, ngày ở xa hai biên trừ hai dòng cuối.
    val shorts: Seq[Any] = Seq(Short.MinValue, (-1).toShort, 0.toShort, Short.MaxValue, null)
    val bytes: Seq[Any] = Seq(Byte.MinValue, (-1).toByte, 0.toByte, Byte.MaxValue, null)
    val normal: Seq[Any] = Seq(day("0001-01-01"), 0, day("2024-02-29"), null)
    val rows = for (d <- normal; i <- shorts.indices) yield Seq(d, shorts(i), bytes(i))
    view("narrow", Seq("d" -> DateType, "s" -> ShortType, "b" -> ByteType), rows)
    view("narrowbad", Seq("d" -> DateType, "s" -> ShortType, "b" -> ByteType),
      Seq(Seq[Any](Max, 1.toShort, 1.toByte), Seq[Any](Min, (-1).toShort, (-1).toByte)))
  }

  // ADD_MONTHS.

  private lazy val monthRows: Seq[(Option[Int], Option[Int])] = {
    val dates = Seq(Min, -1, 0, Max) ++ Seq(
      "0001-01-01", "1582-10-04", "2023-01-31", "2023-02-28", "2024-01-31", "2024-02-29",
      "2024-03-31", "2024-11-30", "9999-12-31").map(day)
    val months = Seq(Min, Min + 1, -100000000, -1200, -13, -12, -11, -1, 0, 1, 11, 12, 13,
      1200, 100000000, Max - 1, Max)
    for (d <- dates.map(Option(_)) :+ None; n <- months.map(Option(_)) :+ None) yield (d, n)
  }

  private def monthsFit(row: (Option[Int], Option[Int])): Boolean = row match {
    case (Some(d), Some(n)) => fits(LocalDate.ofEpochDay(d).plusMonths(n).toEpochDay)
    case _ => true
  }

  private def createMonthView(): Unit =
    view("months", Seq("d" -> DateType, "n" -> IntegerType, "ok" -> BooleanType),
      monthRows.map(r => Seq(cell(r._1), cell(r._2), monthsFit(r))))

  // TRUNC.

  private val validFormats: Seq[String] = Seq(
    "year", "YYYY", "yy", "YeAr", "quarter", "QUARTER", "month", "MM", "mOn", "week", "WEEK")

  private val invalidFormats: Seq[String] = Seq(
    "day", "DD", "hour", "minute", "second", "microsecond", "", " year", "year ", "weeks",
    "q", "năm", null)

  private def truncated(days: Int, format: String): Long = {
    val date = LocalDate.ofEpochDay(days)
    format.toUpperCase(Locale.ROOT) match {
      case "YEAR" | "YYYY" | "YY" => date.withDayOfYear(1).toEpochDay
      case "QUARTER" =>
        date.withMonth((date.getMonthValue - 1) / 3 * 3 + 1).withDayOfMonth(1).toEpochDay
      case "MONTH" | "MM" | "MON" => date.withDayOfMonth(1).toEpochDay
      case "WEEK" => date.`with`(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY)).toEpochDay
      case _ => days.toLong
    }
  }

  private lazy val truncRows: Seq[(Option[Int], String, Boolean)] = {
    val dates = Seq(Min, Min + 1, Min + 7, Min + 30, Min + 100, Min + 200, Min + 400, Max - 1,
      Max) ++ Seq("0001-01-01", "1582-10-10", "1970-01-01", "2024-01-01", "2024-03-31",
      "2024-04-01", "2024-07-07", "2024-12-31", "9999-12-31").map(day)
    val formats = validFormats ++ invalidFormats
    for (d <- dates.map(Option(_)) :+ None; f <- formats)
      yield (d, f, d.forall(v => f == null || truncated(v, f) >= Min))
  }

  private def createTruncView(): Unit = {
    val broken: Seq[Seq[Any]] = Seq(Array[Byte](-1), Array[Byte](121, 121, -61)).map { bytes =>
      Seq(0, UTF8String.fromBytes(bytes), true)
    }
    view("trunc", Seq("d" -> DateType, "f" -> StringType, "ok" -> BooleanType),
      truncRows.map { case (d, f, ok) => Seq(cell(d), text(f), ok) } ++ broken)
  }

  // MAKE_DATE: ok, bad là trường sai, over là hợp lệ nhưng vượt DATE.

  private val years: Seq[Option[Int]] = Seq(Min, -1000000000, -999999999, -5877641, -1, 0, 1,
    1582, 1900, 2000, 2023, 2024, 9999, 10000, 262143, 5881580, 5881581, 999999999,
    1000000000, Max).map(Option(_)) :+ None

  private val monthValues: Seq[Option[Int]] =
    Seq(Min, -1, 0, 1, 2, 4, 6, 7, 10, 12, 13, Max).map(Option(_)) :+ None

  private val dayValues: Seq[Option[Int]] =
    Seq(Min, -1, 0, 1, 5, 11, 12, 22, 23, 28, 29, 30, 31, 32, Max).map(Option(_)) :+ None

  private lazy val dateParts: Seq[(Option[Int], Option[Int], Option[Int])] =
    for (y <- years; m <- monthValues; d <- dayValues) yield (y, m, d)

  private def kind(parts: (Option[Int], Option[Int], Option[Int])): String = parts match {
    case (Some(y), Some(m), Some(d)) =>
      Try(LocalDate.of(y, m, d).toEpochDay) match {
        case Success(days) => if (days.isValidInt) "ok" else "over"
        case Thrown(_) => "bad"
      }
    case _ => "ok"
  }

  private def partsId(y: Int, m: Int, d: Int): Int = {
    val id = dateParts.indexOf((Some(y), Some(m), Some(d)))
    assert(id >= 0, s"thiếu dòng $y-$m-$d")
    id
  }

  private def createMakeView(): Unit =
    view("mk",
      Seq("y" -> IntegerType, "m" -> IntegerType, "dd" -> IntegerType, "kind" -> StringType),
      dateParts.map(p => Seq(cell(p._1), cell(p._2), cell(p._3), text(kind(p)))))

  // NEXT_DAY.

  private val weekNames: Map[DayOfWeek, Seq[String]] = Map(
    DayOfWeek.SUNDAY -> Seq("su", "SUN", "Sunday", "\u017Fu"),
    DayOfWeek.MONDAY -> Seq("mo", "Mon", "MONDAY"),
    DayOfWeek.TUESDAY -> Seq("tu", "TUE", "tuesday"),
    DayOfWeek.WEDNESDAY -> Seq("we", "Wed", "wednesday"),
    DayOfWeek.THURSDAY -> Seq("th", "THU", "Thursday"),
    DayOfWeek.FRIDAY -> Seq("fr", "fri", "FriDay", "fr\u0131day"),
    DayOfWeek.SATURDAY -> Seq("sa", "Sat", "saturday", "\u017Fat"))

  private val wrongNames: Seq[String] = Seq(
    "", "m", "mond", "thur", "tues", " mon", "mon ", "mon\u0000", "xx", "thứ hai", "😀")

  private lazy val nextRows: Seq[(Option[Int], Any, String)] = {
    val dates = Seq(Min, Min + 1, -8, -1, 0, 1, Max - 8, Max - 7, Max - 4, Max - 2, Max - 1,
      Max) ++ Seq("0001-01-01", "1582-10-15", "2024-02-29", "9999-12-31").map(day)
    val named = weekNames.toSeq.sortBy(_._1.getValue).flatMap { case (dow, names) =>
      names.map(name => (name, Option(dow)))
    }
    val broken: Seq[(Any, Option[DayOfWeek])] =
      Seq(Array[Byte](-1), Array[Byte](77, 79, -1)).map(b => (UTF8String.fromBytes(b), None))
    val strings: Seq[(Any, Option[DayOfWeek])] =
      (named ++ wrongNames.map(name => (name, None))).map { case (name, dow) =>
        (text(name), dow)
      } ++ broken :+ ((null, None))
    for (d <- dates.map(Option(_)) :+ None; (w, dow) <- strings) yield {
      val result = (d, w) match {
        case (Some(v), name) if name != null =>
          dow match {
            case Some(target) =>
              val next = LocalDate.ofEpochDay(v).`with`(TemporalAdjusters.next(target))
              if (next.toEpochDay <= Max) "ok" else "over"
            case None => "bad"
          }
        case _ => "ok"
      }
      (d, w, result)
    }
  }

  private def createNextViews(): Unit = {
    view("nx", Seq("d" -> DateType, "w" -> StringType, "kind" -> StringType),
      nextRows.map { case (d, w, k) => Seq(cell(d), w, text(k)) })
    // Một partition, hai dòng đầu có ngày null nên không được báo lỗi.
    view("nxl", Seq("d" -> DateType),
      Seq(Seq(null), Seq(null), Seq(0), Seq(null), Seq(100)), partitions = 1)
  }

  // Thứ tự tính đối số: z bằng 0 chỉ được lỗi khi các đối số trước khác null.
  private val orderRows: Seq[Seq[Any]] = {
    val d = day("2024-01-31")
    Seq(
      Seq(null, null, 5, 0, text("mon"), text("year")),
      Seq(null, null, 5, 0, null, text("bad")),
      Seq(d, d, 5, 3, text("mon"), text("year")),
      Seq(d, null, null, 0, text("xx"), text("bad")),
      Seq(d, d, 5, null, null, null),
      // Từ đây là các dòng phải lỗi.
      Seq(d, d, 5, 0, text("mon"), text("year")),
      Seq(d, d, 5, 0, text("xx"), text("bad")),
      Seq(d, d, 5, 0, null, null))
  }

  private def createOrderViews(): Unit = {
    val columns = Seq("d" -> DateType, "d2" -> DateType, "n" -> IntegerType,
      "z" -> IntegerType, "w" -> StringType, "f" -> StringType)
    view("ord", columns, orderRows)
    // Dòng thứ sáu tràn số, năm dòng đầu hợp lệ.
    view("lim", Seq("d" -> DateType, "n" -> IntegerType),
      (0 until 10).map(i => Seq(if (i == 5) Max else i, 1)), partitions = 1)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    createFieldViews()
    createShiftViews()
    createMonthView()
    createTruncView()
    createMakeView()
    createNextViews()
    createOrderViews()
  }

  // Mỗi dòng lỗi chạy một câu riêng.
  private def failsEach(
      expr: String, from: String, ids: Seq[Int], condition: String,
      confs: (String, String)*): Unit = {
    assert(ids.nonEmpty, s"không có dòng lỗi cho $expr")
    ids.foreach { id =>
      checkNativeFails(s"select id, $expr as r from $from where id = $id", condition, confs: _*)
    }
  }

  private def idsWhere[A](rows: Seq[A])(p: A => Boolean): Seq[Int] =
    rows.zipWithIndex.collect { case (row, id) if p(row) => id }

  // Trích trường từ DATE.

  private val fields: Seq[String] = Seq(
    "year", "quarter", "month", "day", "dayofmonth", "dayofweek", "weekday", "dayofyear",
    "weekofyear")

  fields.foreach { function =>
    test(s"$function trên cột DATE mọi miền i32, cả ANSI và LEGACY") {
      withEachAnsiMode {
        checkNative(s"select id, $function(d) as r, $function(nn) as k from fld")
      }
    }
  }

  test("last_day trên DATE không vượt biên, cả ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative("select id, last_day(d) as r from fld where last_ok")
    }
  }

  test("last_day vượt DATE lớn nhất báo lỗi ở cả hai chế độ") {
    val bad = idsWhere(fieldRows)(!_.forall(lastDayFits))
    Seq(true, false).foreach { mode =>
      failsEach("last_day(d)", "fld", bad, "DATETIME_OVERFLOW", ansi(mode))
    }
  }

  test("extract và date_part trên DATE") {
    val parts = Seq("year", "quarter", "month", "week", "day", "dow", "dayofweek_iso", "doy")
    val columns = parts.zipWithIndex.map { case (p, i) => s"extract($p from d) as c$i" }
    withEachAnsiMode {
      checkNative(s"select id, ${columns.mkString(", ")} from fld")
      checkNative("select id, date_part('week', d) as w, date_part('dow', d) as dw from fld")
    }
  }

  test("trích trường lồng phép tính ngày và dùng trong Filter") {
    withEachAnsiMode {
      checkNative("select id, year(date_add(d, n)) as y, weekofyear(date_sub(d, n)) as w " +
        "from shift where add_ok and sub_ok")
      checkNative("select id from fld where year(d) = 2024 and month(d) < 3")
      checkNative("select id, if(last_ok, last_day(d), d) as r from fld")
      checkNative("select id, case when d is null then 0 when dayofweek(d) in (1, 7) then 1 " +
        "else dayofyear(d) end as r from fld")
    }
  }

  // Cộng trừ ngày.

  Seq(
    ("date_add", "date_add(d, n)", "add_ok"),
    ("toán tử date + int", "d + n", "add_ok"),
    ("toán tử int + date", "n + d", "add_ok"),
    ("date_sub", "date_sub(d, n)", "sub_ok"),
    ("toán tử date - int", "d - n", "sub_ok")
  ).foreach { case (name, expr, ok) =>
    test(s"$name không tràn, cả ANSI và LEGACY") {
      withEachAnsiMode {
        checkNative(s"select id, $expr as r from shift where $ok")
      }
    }
  }

  test("date_add tràn i32 báo lỗi ở cả ANSI và LEGACY") {
    val bad = idsWhere(shiftRows)(!addFits(_))
    failsEach("date_add(d, n)", "shift", bad, "DATETIME_OVERFLOW", ansi(true))
    failsEach("d + n", "shift", bad.take(3), "DATETIME_OVERFLOW", ansi(false))
  }

  test("date_sub tràn i32 báo lỗi ở cả ANSI và LEGACY") {
    val bad = idsWhere(shiftRows)(!subFits(_))
    failsEach("date_sub(d, n)", "shift", bad, "DATETIME_OVERFLOW", ansi(true))
    failsEach("d - n", "shift", bad.take(3), "DATETIME_OVERFLOW", ansi(false))
  }

  Seq("try_add(d, n)", "try_add(n, d)", "try_subtract(d, n)").foreach { expr =>
    test(s"$expr trả null khi tràn, cả ANSI và LEGACY") {
      withEachAnsiMode {
        checkNative(s"select id, $expr as r from shift")
      }
    }
  }

  test("date_add, date_sub với số ngày SMALLINT, TINYINT và hằng số") {
    withEachAnsiMode {
      checkNative("select id, date_add(d, s) as a, date_add(d, b) as c, " +
        "date_sub(d, s) as e, date_sub(d, b) as g from narrow")
      checkNative("select id, date_add(d, 1) as a, date_sub(d, -365) as c, " +
        "date_add(date'2024-02-28', s) as e from narrow")
    }
  }

  test("date_add, date_sub với SMALLINT, TINYINT tràn ở biên") {
    Seq(true, false).foreach { mode =>
      Seq("date_add(d, s)", "date_add(d, b)").foreach { expr =>
        failsEach(expr, "narrowbad", Seq(0, 1), "DATETIME_OVERFLOW", ansi(mode))
      }
    }
  }

  // DATEDIFF.

  test("datediff không tràn, cả ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative("select id, datediff(a, b) as r from diff where ok")
      checkNative("select id, date_diff(a, date'1970-01-01') as r from diff where ok")
      checkNative("select id from diff where ok and datediff(a, b) > 0")
    }
  }

  test("datediff tràn i32 báo lỗi ở cả ANSI và LEGACY") {
    val bad = idsWhere(diffRows)(!subFits(_))
    Seq(true, false).foreach { mode =>
      failsEach("datediff(a, b)", "diff", bad, "DATETIME_OVERFLOW", ansi(mode))
    }
  }

  // ADD_MONTHS.

  test("add_months kẹp cuối tháng và không tràn, cả ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative("select id, add_months(d, n) as r from months where ok")
      checkNative("select id, add_months(d, 1) as a, add_months(d, -12) as b from shift " +
        "where d < date'9999-01-01' and d > date'0001-02-01'")
    }
  }

  test("add_months vượt DATE báo lỗi ở cả ANSI và LEGACY") {
    val bad = idsWhere(monthRows)(!monthsFit(_))
    val sample = bad.grouped(3).map(_.head).toSeq
    failsEach("add_months(d, n)", "months", sample, "ARITHMETIC_OVERFLOW", ansi(true))
    failsEach("add_months(d, n)", "months", bad.take(2) ++ bad.takeRight(2),
      "ARITHMETIC_OVERFLOW", ansi(false))
  }

  // TRUNC.

  test("trunc với định dạng là cột do Spark chạy") {
    withEachAnsiMode {
      checkFallback("select id, trunc(d, f) as r from ord", FallbackReason.EXPRESSION)
      checkPartlyNative("select id, trunc(d, f) as r from trunc where ok",
        FallbackReason.EXPRESSION)
    }
  }

  (validFormats ++ Seq("day", "hour", "", "xx")).foreach { format =>
    test(s"trunc với định dạng hằng '$format'") {
      withEachAnsiMode {
        // Lọc bỏ những ngày sát biên dưới, định dạng sai thì không cần lọc.
        val where = if (invalidFormats.contains(format) || format == "xx") ""
          else "where d is null or d > date_add(date'-5877641-06-23', 400)"
        checkNative(s"select id, trunc(d, '$format') as r from trunc $where")
      }
    }
  }

  test("trunc xuống dưới DATE nhỏ nhất báo lỗi ở cả ANSI và LEGACY") {
    val bad = idsWhere(truncRows)(!_._3)
    // Mỗi đơn vị lấy tối đa hai dòng.
    val sample = bad.groupBy(id => truncRows(id)._2.toUpperCase(Locale.ROOT)).toSeq
      .sortBy(_._1).flatMap(_._2.take(2))
    for (mode <- Seq(true, false); id <- sample) {
      failsEach(s"trunc(d, '${truncRows(id)._2}')", "trunc", Seq(id), "DATETIME_OVERFLOW",
        ansi(mode))
    }
  }

  // MAKE_DATE.

  test("make_date trường sai trả null, chế độ LEGACY") {
    checkNative("select id, make_date(y, m, dd) as r from mk where kind <> 'over'",
      ansi(false))
    checkNative("select id, make_date(y, 2, 29) as a, make_date(2024, m, 31) as b, " +
      "make_date(2023, 2, dd) as c from mk where kind <> 'over' and y >= -5877000 " +
      "and y <= 5881000", ansi(false))
  }

  test("make_date hợp lệ, chế độ ANSI") {
    checkNative("select id, make_date(y, m, dd) as r from mk where kind = 'ok'", ansi(true))
  }

  test("make_date trường sai báo lỗi, chế độ ANSI") {
    val bad = Seq(
      (2023, 2, 29), (1900, 2, 29), (2024, 2, 30), (2024, 4, 31), (2024, 0, 1), (2024, 13, 1),
      (2024, 1, 0), (2024, 1, 32), (2024, Min, 1), (2024, Max, 1), (2024, 1, Min),
      (2024, 1, Max), (Min, 1, 1), (Max, 1, 1), (1000000000, 1, 1), (-1000000000, 1, 1),
      // Nhiều trường cùng sai thì thông điệp phải nêu đúng trường Java kiểm tra trước.
      (Max, 13, 32), (2024, 13, 32), (2023, 2, 32))
    failsEach("make_date(y, m, dd)", "mk", bad.map { case (y, m, d) => partsId(y, m, d) },
      "DATETIME_FIELD_OUT_OF_BOUNDS", ansi(true))
  }

  test("make_date hợp lệ nhưng vượt DATE báo lỗi ở cả ANSI và LEGACY") {
    val over = Seq((5881580, 7, 12), (5881580, 12, 31), (5881581, 1, 1), (999999999, 12, 31),
      (-5877641, 6, 22), (-5877641, 1, 1), (-999999999, 1, 1))
    Seq(true, false).foreach { mode =>
      failsEach("make_date(y, m, dd)", "mk", over.map { case (y, m, d) => partsId(y, m, d) },
        "ARITHMETIC_OVERFLOW", ansi(mode))
    }
  }

  // NEXT_DAY.

  test("next_day với tên thứ là cột, tên sai trả null, chế độ LEGACY") {
    checkNative("select id, next_day(d, w) as r from nx where kind <> 'over'", ansi(false))
  }

  test("next_day hợp lệ, chế độ ANSI") {
    checkNative("select id, next_day(d, w) as r from nx where kind = 'ok'", ansi(true))
  }

  test("next_day tên thứ sai báo lỗi, chế độ ANSI") {
    // Mỗi chuỗi sai lấy một dòng.
    val bad = idsWhere(nextRows)(_._3 == "bad").groupBy(id => nextRows(id)._2).values
      .map(_.min).toSeq.sorted
    failsEach("next_day(d, w)", "nx", bad, "ILLEGAL_DAY_OF_WEEK", ansi(true))
  }

  test("next_day vượt DATE lớn nhất báo lỗi ở cả ANSI và LEGACY") {
    val over = idsWhere(nextRows)(_._3 == "over")
    val sample = over.grouped(9).map(_.head).toSeq.take(12)
    Seq(true, false).foreach { mode =>
      failsEach("next_day(d, w)", "nx", sample, "DATETIME_OVERFLOW", ansi(mode))
    }
  }

  Seq("Mon", "su", "FRIDAY", "\u017Fat").foreach { name =>
    test(s"next_day với tên thứ hằng $name") {
      withEachAnsiMode {
        checkNative(s"select id, next_day(d, '$name') as r from fld " +
          "where d < date_sub(date'+5881580-07-11', 7)")
      }
    }
  }

  test("next_day tên thứ hằng sai và hằng null") {
    checkNative("select id, next_day(d, 'xx') as r from nx", ansi(false))
    withEachAnsiMode {
      checkNative("select id, next_day(d, cast(null as string)) as r from nx")
      checkNative("select id, next_day(d, 'xx') as r from nxl where d is null")
    }
    checkNativeFails("select next_day(d, 'xx') as r from nxl", "ILLEGAL_DAY_OF_WEEK",
      ansi(true))
    Seq(1, 2, 3).foreach { size =>
      checkNative("select next_day(d, 'xx') as r from nxl limit 2", ansi(true), batch(size))
      checkNativeFails("select next_day(d, 'xx') as r from nxl limit 3", "ILLEGAL_DAY_OF_WEEK",
        ansi(true), batch(size))
    }
  }

  // Thứ tự tính đối số và lỗi.

  private val guarded: Seq[String] = Seq(
    "date_add(d, n % z)",
    "date_sub(d, n % z)",
    "datediff(d, date_add(d2, n % z))",
    "add_months(d, n % z)",
    "make_date(year(d), n % z, 1)",
    "make_date(2024, month(d), n % z)",
    "next_day(date_add(d, n % z), w)")

  guarded.foreach { expr =>
    test(s"đối số sau không được tính khi đối số trước null: $expr") {
      // Năm dòng đầu không được lỗi dù z bằng 0.
      checkNative(s"select id, $expr as r from ord where id < 5", ansi(true))
      checkNative(s"select id, $expr as r from ord", ansi(false))
      checkNativeFails(s"select id, $expr as r from ord where id = 5", "REMAINDER_BY_ZERO",
        ansi(true))
    }
  }

  test("trunc định dạng hằng sai trên biểu thức do Spark chạy vì không tính ngày") {
    withEachAnsiMode {
      checkFallback("select id, trunc(date_add(d, n % z), 'xx') as r from ord",
        FallbackReason.EXPRESSION)
      checkFallback("select id, trunc(date_add(d, 2147483647), 'day') as r from ord",
        FallbackReason.EXPRESSION)
    }
  }

  test("trunc định dạng hằng đúng tính ngày trước nên lỗi của ngày được báo") {
    checkNative("select id, trunc(date_add(d, n % z), 'MM') as r from ord where id < 5",
      ansi(true))
    failsEach("trunc(date_add(d, n % z), 'MM')", "ord", Seq(5, 6, 7), "REMAINDER_BY_ZERO",
      ansi(true))
  }

  test("nhánh IF và AND che dòng tràn số") {
    withEachAnsiMode {
      checkNative("select id, if(add_ok, date_add(d, n), d) as r from shift")
      checkNative("select id, case when sub_ok then date_sub(d, n) end as r from shift")
      checkNative("select id, ok and datediff(a, b) > 0 as r from diff")
      checkNative("select id, coalesce(d, date_add(d, n % z)) as r from ord where d is null")
    }
  }

  Seq(1, 2, 4096).foreach { size =>
    test(s"LIMIT dừng trước dòng tràn số, batch $size") {
      withEachAnsiMode {
        checkNative("select date_add(d, n) as r from lim limit 5", batch(size))
        checkNativeFails("select date_add(d, n) as r from lim limit 6", "DATETIME_OVERFLOW",
          batch(size))
      }
    }
  }

  // Cách chạy khác.

  private val bulkQueries: Seq[String] = Seq(
    "select id, year(d) as a, month(d) as b, weekofyear(d) as c, weekday(d) as e from fld",
    "select id, last_day(d) as r from fld where last_ok",
    "select id, date_add(d, n) as r from shift where add_ok",
    "select id, datediff(a, b) as r from diff where ok",
    "select id, add_months(d, n) as r from months where ok",
    "select id, trunc(d, 'MM') as r from trunc where d > date_add(date'-5877641-06-23', 400)",
    "select id, make_date(y, m, dd) as r from mk where kind = 'ok'",
    "select id, next_day(d, w) as r from nx where kind = 'ok'")

  Seq(
    "tắt whole stage codegen" -> noWholeStage,
    "batch 7 dòng" -> batch(7)
  ).foreach { case (name, conf) =>
    test(s"hàm ngày khi $name, cả ANSI và LEGACY") {
      withEachAnsiMode {
        bulkQueries.foreach(query => checkNative(query, conf))
      }
    }
  }

  test("lỗi hàm ngày khi tắt whole stage codegen và batch 1 dòng") {
    Seq(noWholeStage, batch(1)).foreach { conf =>
      checkNativeFails("select date_add(d, n) as r from lim", "DATETIME_OVERFLOW", conf)
      checkNativeFails("select make_date(y, m, dd) as r from mk where id = " +
        partsId(2023, 2, 29), "DATETIME_FIELD_OUT_OF_BOUNDS", conf, ansi(true))
    }
  }

  // Những thứ phải quay về Spark.

  test("quay về Spark với lý do EXPRESSION: extract(yearofweek from d)") {
    checkFallback(
      "select id, extract(yearofweek from d) as r from fld", FallbackReason.EXPRESSION)
  }

  test("quay về Spark khi tên thứ có collation khác") {
    checkFallback("select id, next_day(d, 'Mon' collate utf8_lcase) as r from nxl",
      FallbackReason.COLLATION)
  }

  Seq("timestamp", "timestamp_ntz").foreach { dataType =>
    test(s"trích trường ngày từ $dataType") {
      withEachAnsiMode {
        checkNative(s"select id, year(cast(d as $dataType)) as y, " +
          s"weekofyear(cast(d as $dataType)) as w from nxl")
      }
    }
  }

  test("unix_date và date_from_unix_date trên mọi miền i32") {
    withEachAnsiMode {
      checkNative("select id, unix_date(d) as r, date_from_unix_date(unix_date(d)) as s from fld")
    }
  }
}
