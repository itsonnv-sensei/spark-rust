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

import java.math.{BigDecimal => JBigDecimal}
import java.nio.charset.StandardCharsets.UTF_8

import scala.util.Random

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Cast, EvalMode, GenericInternalRow, Literal}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** CAST từ STRING phải giống Spark từng bit và từng lỗi, ở cả ba chế độ. */
class StringCastSuite extends NativeEngineTestBase {

  private def utf(values: String*): Seq[Array[Byte]] = values.map(_.getBytes(UTF_8))

  private def raw(values: Int*): Array[Byte] = values.map(_.toByte).toArray

  private val integralTexts: Seq[String] = {
    val edges = Seq(Byte.MinValue.toLong, Byte.MaxValue.toLong, Short.MinValue.toLong,
      Short.MaxValue.toLong, Int.MinValue.toLong, Int.MaxValue.toLong, Long.MinValue,
      Long.MaxValue).flatMap(v => Seq(BigInt(v) - 1, BigInt(v), BigInt(v) + 1)).map(_.toString)
    edges ++ edges.filterNot(_.startsWith("-")).map("+" + _) ++ Seq(
      "0", "-0", "+0", "1", "-1", "+1", "000000000000000000000000127", "-000000000000000128",
      "99999999999999999999", "-99999999999999999999", "18446744073709551617",
      "1.", "1.0", "1.5", "1.9", "-1.9", ".5", "-.5", "+.5", ".", "+.", "-.", "+", "-",
      "1..", "1..0", "1.a", "1.-1", "1.+1", "1.5 5", "127.999", "128.0", "-128.999",
      "- 1", "+ 1", "+-1", "--1", "++1", "1-", "1+", "1 2", "1e2", "1E0", "0x1", "0b1",
      "1_000", "1,000", "1L", "1d", "\uff11", "\u0661", "\u2212" + "1")
  }

  private val booleanTexts: Seq[String] = {
    val words = Seq("t", "true", "y", "yes", "1", "f", "false", "n", "no", "0")
    words ++ words.map(_.toUpperCase(java.util.Locale.ROOT)) ++ Seq(
      "True", "tRuE", "Yes", "yEs", "False", "fAlSe", "No", "nO", " true ", "\tno\n",
      "tr", "tru", "truee", "true1", "fals", "ye", "on", "off", "ok", "2", "-1", "+1", "00",
      "01", "1.0", "t rue", "null", "\uff54", "\uff11", "\u212a")
  }

  private val floatTexts: Seq[String] = {
    val special = Seq("inf", "+inf", "-inf", "infinity", "+infinity", "-infinity", "nan",
      "+nan", "-nan", "Inf", "INF", "-INF", "iNfInItY", "-Infinity", "Infinity", "NaN", "+NaN",
      "-NaN", "NAN", "Nan", "+Inf", "in", "infi", "infinit", "infinityy", "na", "nanf", "infd",
      "Infinityd", "NaNd", "+ inf", "\u0130nf", "\u0131nf", " nAn ", "\t-InF\n")
    val syntax = Seq("1d", "1D", "1f", "1F", "-1.5d", "1.5e3f", ".5f", "5.d", "1df", "1 d",
      "d", "f", "1l", "0x1p3", "0X1P3", "-0x1.8p1", "+0x.8p1", "0x1.p-2", "0x1p3d", "0x1P+3f",
      "0x10", "0x", "0xp1", "0x1p", "0x1.fffffffffffffp1023", "0x1p-1074", "0x1p-1075",
      "0x1.000001p0", "1e5", "1E5", "1e+5", "1e-5", "1.e5", ".1e1", ".5", "5.", "-.0e1", ".",
      "e1", ".e1", "1e", "1e+", "1ee1", "1e1.0", "1..2", "1.2.3", "--1", "+-1", "1_000",
      "1,5", "\uff11", "\u0661", "1\u0000" + "1")
    val bounds = Seq("0", "-0", "0.0", "-0.0", "0.1", "16777217", "9007199254740993",
      "1.000000059604644775390625", "1.00000005960464477539062500001",
      "1.00000005960464477539062499999", "1.000000178813934326171875",
      "3.4028234663852886E38", "3.4028235677973366E38", "3.4028235677973362E38",
      "-3.4028236E38", "1.4E-45", "7.006492321624085E-46", "7.006492321624086E-46",
      "1.1754943508222875E-38", "2.2250738585072011E-308", "2.2250738585072014E-308",
      "4.9E-324", "2.4703282292062327E-324", "2.4703282292062328E-324",
      "1.7976931348623157E308", "1.7976931348623159E308", "1e309", "-1e309", "1e-400",
      "1e999999999999", "-1e-999999999999", "0e999999999999", "1e2147483648",
      "0." + "0" * 400 + "1e400", "1" + "0" * 400 + "e-400", "9" * 400, "1." + "9" * 400)
    special ++ syntax ++ bounds
  }

  // Điểm giữa hai số thực liền kề, và lệch một đơn vị ở chữ số cuối, để lộ lỗi làm tròn hai lần.
  private val midpointTexts: Seq[String] = {
    val random = new Random(7L)
    def around(low: Double, high: Double): Seq[String] = {
      val middle = new JBigDecimal(low).add(new JBigDecimal(high))
        .divide(new JBigDecimal(2))
      Seq(middle, middle.add(middle.ulp), middle.subtract(middle.ulp)).map(_.toString)
    }
    val floats = Iterator.continually(java.lang.Float.intBitsToFloat(random.nextInt()))
      .filter(x => java.lang.Float.isFinite(x) && java.lang.Float.isFinite(Math.nextUp(x)))
      .take(60).toSeq
    val doubles = Iterator.continually(java.lang.Double.longBitsToDouble(random.nextLong()))
      .filter(x => java.lang.Double.isFinite(x) && java.lang.Double.isFinite(Math.nextUp(x)))
      .take(40).toSeq
    floats.flatMap(x => around(x.toDouble, Math.nextUp(x).toDouble)) ++
      doubles.flatMap(x => around(x, Math.nextUp(x)))
  }

  private val decimalTexts: Seq[String] = Seq(
    "0.00", "-0.000", "0e39", "0e-39", "0E+100", "0e2147483647", "-0e5", "0." + "0" * 50,
    "0.005", "-0.005", "0.0049999999999999999999999999999999999999999", "1.005", "-1.005",
    "2.675", "99.994999", "99.995", "-99.995", "999.99", "1000", "0.995", "9.995",
    "99999999.99", "99999999.995", "100000000", "9999999999999999.99", "999999999999999.99995",
    "9" * 18, "9" * 19, "9" * 37, "9" * 38, "-" + "9" * 38, "9" * 39, "-" + "9" * 39,
    "9" * 38 + ".4", "9" * 38 + ".5", "0." + "9" * 38, "0." + "9" * 39, "9" * 20 + "." + "9" * 18,
    "1e18", "1e19", "1e20", "1e37", "1e38", "-1e38", "1e39", "1E+100", "1e100000", "1e-18",
    "1e-19", "1e-38", "1e-39", "1e-400", "1e-100000", "5e-39", "1e2147483648", "+1.5E+3",
    "1.5e-3", "12345e-2", "000001.10000", "1_000", "1,000", "1d", "0x1", "NaN", "Infinity",
    "-inf", "1 .5", "1. 5", "e5", "1e", "1e1.5", "1e+-1", "\uff11\uff12.\uff13", "\u0661\u0662",
    "\u06f5", "\u0967e\u0968", "-\uff10", "\u00bd", "\u00b2")

  private val dateTexts: Seq[String] = Seq(
    "2020-01-02", "2020-1-2", "2020-01-2", "2020", "2020-01", "2020-1", "+2020-01-02",
    "-2020-01-02", "0001-01-01", "0000-01-01", "0000-02-29", "-0001-12-31", "-0000-01-01",
    "1582-10-04", "1582-10-05", "1582-10-10", "1582-10-15", "1969-12-31", "1970-01-01",
    "9999-12-31", "10000-01-01", "+10000-01-01", "99999", "999999-12-31", "1000000-01-01",
    "5881580-07-11", "5881580-07-12", "-5877641-06-23", "-5877641-06-22", "9999999-12-31",
    "-9999999-01-01", "10000000-01-01", "00002020-01-01", "0002020-01-01", "999-01-01",
    "99-1-1", "1", "20200102", "2020-001-01", "2020-01-001", "2020-02-29", "2019-02-29",
    "1900-02-29", "2000-02-29", "2020-04-31", "2020-13-01", "2020-00-01", "2020-01-00",
    "2020-01-32", "2020-99-99", "2020-01-02T", "2020-01-02T03:04:05", "2020-01-02Tabc",
    "2020-01-02 03:04:05", "2020-01-02 abc", "2020-01-02  ", "2020-01-02 \u0000x",
    "2020-01-02x", "2020-01-02-", "2020-01-02-03", "2020-01-02.5", "2020-01-02+07:00",
    "2020-01-02Z", "2020 ", "2020 x", "2020T", "2020-01 x", "2020-01T", "2020-01-",
    "2020-", "-01-01", "2020--01", "2020- 1-01", "2020 -01-01", "2020/01/02", "2020.01.02",
    "01-02-2020", "--", "-", "+", "+-2020-01-01", "T", " T2020", "today", "tomorrow",
    "yesterday", "epoch", "now", "\uff12\uff10\uff12\uff10-01-01", "2020\u201301\u201302")

  // Khoảng trắng và ký tự điều khiển mà mỗi bộ đọc của Spark cắt theo một cách khác nhau.
  private val paddedTexts: Seq[String] = {
    val pads = Seq(" ", "  \t", "\n", "\r\n", "\u000b", "\f", "\u0000", "\u0008", "\u001c",
      "\u001f", "\u007f", "\u0085", "\u00a0", "\u1680", "\u2003", "\u2028", "\u3000", "\ufeff")
    val cores = Seq("1", "1.5", "true", "2020-01-02", "NaN", "-Infinity")
    pads.flatMap(p => cores.flatMap(c => Seq(p + c, c + p, p + c + p))) ++ pads
  }

  // Byte sai UTF-8 đặt ở đầu, giữa và cuối của chuỗi vốn hợp lệ.
  private val invalidBytes: Seq[Array[Byte]] = {
    val bad = Seq(raw(0xff), raw(0x80), raw(0xc3), raw(0xc0, 0xa0), raw(0xc2),
      raw(0xed, 0xa0, 0x80))
    val cores = utf("1", "1.5", "true", "2020-01-02", "NaN")
    bad.flatMap(b => b +: cores.flatMap { c =>
      Seq(b ++ c, c ++ b, c.take(1) ++ b ++ c.drop(1))
    }) ++ bad.map(b => utf("2020-01-02 ").head ++ b) ++
      bad.map(b => utf("2020-01-02T").head ++ b) ++ bad.map(b => utf("1.").head ++ b)
  }

  private val values: Seq[Array[Byte]] =
    (utf(Seq("", " ", "   ", "a", "abc", "ti\u1ebfng Vi\u1ec7t", "\ud83d\ude00",
      "1\ud83d\ude00") ++ integralTexts ++ booleanTexts ++ floatTexts ++ decimalTexts ++
      dateTexts ++ paddedTexts: _*) ++ invalidBytes).distinctBy(_.toSeq)

  // Dòng 0 là null, view NOT NULL bỏ dòng này nhưng giữ nguyên id.
  private val rowsWithNull: Seq[Array[Byte]] = null +: values

  private val targets: Seq[DataType] = Seq(BooleanType, ByteType, ShortType, IntegerType,
    LongType, FloatType, DoubleType, DateType)

  private val decimals: Seq[DataType] = Seq(DecimalType(1, 0), DecimalType(2, 2),
    DecimalType(5, 2), DecimalType(10, 0), DecimalType(18, 2), DecimalType(19, 4),
    DecimalType(38, 0), DecimalType(38, 18), DecimalType(38, 38))

  // Chuỗi mà chế độ ANSI dễ nhận nhầm, luôn chạy riêng nếu Spark báo lỗi.
  private def tricky(target: DataType): Seq[String] = target match {
    case BooleanType => Seq("", "01", "tr", "1.0")
    case ByteType => Seq("", "1.", "1.0", "1.5", ".", "128", "-129", "+", "1e2")
    case ShortType | IntegerType | LongType =>
      Seq("", "1.", "1.5", "-.5", "32768", "2147483648", "9223372036854775808",
        "-9223372036854775809")
    case FloatType | DoubleType => Seq("", "0x10", "1_000", "infd", "-nan", "\u00a01")
    case DateType =>
      Seq("", "2019-02-29", "2020-01-02x", "10000000-01-01", "5881580-07-12", "today",
        "9999999-12-31")
    case _ => Seq("", "NaN", "1e38", "1e39", "9" * 39, "1,000", "99.995", "1e2147483648")
  }

  private def view(name: String, columns: Seq[StructField], rows: Seq[Seq[Any]],
      partitions: Int): Unit = {
    val schema = StructType(StructField("id", LongType, nullable = false) +: columns)
    val data = rows.zipWithIndex.map { case (cells, id) =>
      val converted: Seq[Any] = cells.map {
        case bytes: Array[Byte] => UTF8String.fromBytes(bytes)
        case text: String => UTF8String.fromString(text)
        case other => other
      }
      new GenericInternalRow((id.toLong +: converted).toArray[Any]): InternalRow
    }
    spark.internalCreateDataFrame(spark.sparkContext.parallelize(data, partitions), schema)
      .createOrReplaceTempView(name)
  }

  private def text(name: String, nullable: Boolean = true): StructField =
    StructField(name, StringType, nullable)

  private val fuzzRows: Seq[Seq[Any]] = {
    val random = new Random(42L)
    val alphabet = "0123456789012345678901234567890123456789+-+-.. :TeEdfxXpPtrueflasnoiINay\t"
    def next(): String = {
      val length = random.nextInt(14)
      Seq.fill(length)(alphabet.charAt(random.nextInt(alphabet.length))).mkString
    }
    def dateLike(): String = {
      val year = random.nextInt(12000) - 1000
      val tail = Seq("", " ", "T", "x", " x", "-")(random.nextInt(6))
      s"$year-${random.nextInt(15)}-${random.nextInt(34)}$tail"
    }
    def numberLike(): String = {
      val sign = Seq("", "-", "+")(random.nextInt(3))
      val whole = Seq.fill(random.nextInt(22))(random.nextInt(10)).mkString
      val fraction = if (random.nextBoolean()) "" else "." + random.nextInt(1000000)
      val exponent = if (random.nextInt(4) > 0) "" else "e" + (random.nextInt(90) - 45)
      sign + whole + fraction + exponent
    }
    (Seq.fill(800)(next()) ++ Seq.fill(400)(dateLike()) ++ Seq.fill(800)(numberLike()))
      .map(Seq(_))
  }

  // Dòng ok chứa số và ngày hợp lệ, dòng còn lại chứa rác mà nhánh đúng không được đọc tới.
  private val guardRows: Seq[Seq[Any]] = Seq(
    Seq("1", "2020-01-02", true), Seq("abc", "abc", false), Seq("-5", "1999-12-31", true),
    Seq("1e99", "2019-02-29", false), Seq(null, null, true), Seq(null, null, false),
    Seq("127", "0001-01-01", true), Seq("", "", false), Seq(" 42 ", " 2020 ", true))

  // Một partition: lỗi đầu ở cột b dòng 3, lỗi sau ở cột a dòng 5 và dòng 7.
  private val orderedRows: Seq[Seq[Any]] = Seq(
    Seq("1", "2020-01-01"), Seq("2", "2020-01-02"), Seq("3", null), Seq("4", "hỏng"),
    Seq("5", "2020-01-03"), Seq("x", "2020-01-04"), Seq("7", "2020-01-05"),
    Seq("128.5", "2020-01-06"))

  override def beforeAll(): Unit = {
    super.beforeAll()
    view("strs", Seq(text("a")), rowsWithNull.map(Seq(_)), 3)
    val schema = StructType(Seq(StructField("id", LongType, nullable = false),
      text("a", nullable = false)))
    val nonNull = values.zipWithIndex.map { case (bytes, i) =>
      new GenericInternalRow(Array[Any](i + 1L, UTF8String.fromBytes(bytes))): InternalRow
    }
    spark.internalCreateDataFrame(spark.sparkContext.parallelize(nonNull, 3), schema)
      .createOrReplaceTempView("strs_nn")
    view("mid", Seq(text("a")), midpointTexts.map(Seq(_)), 3)
    view("fuzz", Seq(text("a")), fuzzRows, 3)
    view("guard", Seq(text("a"), text("d"), StructField("ok", BooleanType, nullable = false)),
      guardRows, 2)
    view("ordered", Seq(text("a"), text("b")), orderedRows, 1)
    view("none", Seq(text("a")), Seq.empty, 2)
    view("nulls", Seq(text("a")), Seq.fill(20)(Seq(null)), 2)
    view("collated", Seq(StructField("a", StringType("UTF8_LCASE"))), Seq(Seq("1"), Seq("x")), 2)
    assert(!spark.table("strs_nn").schema("a").nullable)
  }

  private def ansi(enabled: Boolean): (String, String) =
    SQLConf.ANSI_ENABLED.key -> enabled.toString

  private val noWholeStage: (String, String) =
    SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  // Tên, hàm ép kiểu, cấu hình ANSI. ANSI dùng cast nên được xét riêng theo từng dòng.
  private val lenientModes: Seq[(String, String, (String, String))] = Seq(
    ("LEGACY", "cast", ansi(false)),
    ("TRY", "try_cast", ansi(true)),
    ("TRY khi tắt ANSI", "try_cast", ansi(false)))

  private def columns(function: String, types: Seq[DataType]): String =
    types.zipWithIndex.map { case (t, i) => s"$function(a as ${t.sql}) as r$i" }.mkString(", ")

  // Điều kiện lỗi ANSI của một chuỗi theo chính biểu thức Spark, null nếu không lỗi.
  private def errorOf(bytes: Array[Byte], target: DataType): Option[String] =
    try {
      Cast(Literal(UTF8String.fromBytes(bytes), StringType), target, Some("UTC"), EvalMode.ANSI)
        .eval()
      None
    } catch {
      case e: SparkThrowable => Some(e.getCondition)
    }

  private def badRows(target: DataType): Seq[(Long, String)] =
    rowsWithNull.zipWithIndex.drop(1).flatMap { case (bytes, id) =>
      errorOf(bytes, target).map(id.toLong -> _)
    }

  private def excluding(ids: Seq[Long]): String =
    if (ids.isEmpty) "" else s" where id not in (${ids.mkString(", ")})"

  // Mỗi điều kiện lỗi lấy vài dòng rải đều, cộng các chuỗi dễ sai.
  private def sample(target: DataType, bad: Seq[(Long, String)]): Seq[Long] = {
    val spread = bad.groupBy(_._2).values.toSeq.flatMap { rows =>
      val step = math.max(1, rows.size / 5)
      rows.indices.by(step).map(rows(_)._1)
    }
    val wanted = tricky(target).map(_.getBytes(UTF_8).toSeq).toSet
    val chosen = bad.map(_._1).filter(id => wanted(rowsWithNull(id.toInt).toSeq))
    (spread ++ chosen).distinct.sorted
  }

  for (target <- targets; (mode, function, conf) <- lenientModes) {
    test(s"STRING sang ${target.sql}, mọi giá trị biên, chế độ $mode") {
      Seq("strs", "strs_nn").foreach { from =>
        checkNative(s"select id, $function(a as ${target.sql}) as r from $from", conf)
      }
    }
  }

  for ((mode, function, conf) <- lenientModes) {
    test(s"STRING sang DECIMAL nhiều precision và scale, chế độ $mode") {
      Seq("strs", "strs_nn").foreach { from =>
        checkNative(s"select id, ${columns(function, decimals)} from $from", conf)
      }
    }
  }

  for (target <- targets ++ decimals) {
    test(s"STRING sang ${target.sql}, giá trị hợp lệ và lỗi, chế độ ANSI") {
      val bad = badRows(target)
      assert(bad.nonEmpty)
      Seq("strs", "strs_nn").foreach { from =>
        checkNative(s"select id, cast(a as ${target.sql}) as r from $from" +
          excluding(bad.map(_._1)), ansi(true))
      }
      // DECIMAL chung một bộ đọc nên chỉ ba kiểu chạy đủ các dòng lỗi.
      val ids = target match {
        case d: DecimalType if !Seq(5, 19).contains(d.precision) && d.scale != 18 =>
          sample(target, bad).take(3)
        case _ => sample(target, bad)
      }
      ids.foreach { id =>
        checkNativeFails(s"select cast(a as ${target.sql}) as r from strs where id = $id", "",
          ansi(true))
      }
    }
  }

  for ((mode, function, conf) <- lenientModes) {
    test(s"STRING sang FLOAT, DOUBLE, DECIMAL ở điểm giữa hai số liền kề, chế độ $mode") {
      checkNative(s"select id, $function(a as float) as f, $function(a as double) as d, " +
        s"$function(a as decimal(38,18)) as m from mid", conf)
    }

    test(s"STRING ngẫu nhiên cố định hạt giống sang mọi kiểu, chế độ $mode") {
      checkNative(s"select id, ${columns(function, targets)} from fuzz", conf)
      val some = Seq(DecimalType(10, 2), DecimalType(38, 6), DecimalType(20, 20))
      checkNative(s"select id, ${columns(function, some)} from fuzz", conf)
    }
  }

  test("STRING sang FLOAT, DOUBLE ở điểm giữa hai số liền kề, chế độ ANSI") {
    checkNative("select id, cast(a as float) as f, cast(a as double) as d from mid", ansi(true))
  }

  for ((label, conf) <- Seq("tắt wholeStage" -> noWholeStage, "batch 7 dòng" -> batch(7))) {
    test(s"STRING sang mọi kiểu hỗ trợ khi $label, chế độ LEGACY và TRY") {
      checkNative(s"select id, ${columns("cast", targets)} from strs", ansi(false), conf)
      checkNative(s"select id, ${columns("try_cast", decimals)} from strs", ansi(true), conf)
      checkNative(s"select id, ${columns("try_cast", targets)} from strs_nn", ansi(true), conf)
    }

    test(s"STRING sang mọi kiểu hỗ trợ khi $label, chế độ ANSI") {
      (targets :+ DecimalType(10, 2)).foreach { target =>
        val bad = badRows(target)
        checkNative(s"select id, cast(a as ${target.sql}) as r from strs" +
          excluding(bad.map(_._1)), ansi(true), conf)
        checkNativeFails(s"select cast(a as ${target.sql}) as r from strs " +
          s"where id = ${bad.last._1}", "", ansi(true), conf)
      }
    }
  }

  test("STRING trên bảng rỗng và cột toàn null, ba chế độ") {
    val types = targets :+ DecimalType(38, 10)
    Seq("none", "nulls").foreach { from =>
      withEachAnsiMode {
        checkNative(s"select id, ${columns("cast", types)} from $from")
        checkNative(s"select id, ${columns("try_cast", types)} from $from")
      }
    }
  }

  private val guarded: Seq[String] = Seq(
    "if(ok, cast(a as int), -1) as r",
    "if(ok, cast(d as date), null) as r",
    "case when ok then cast(a as double) else 0.0D end as r",
    "case when not ok then cast(-1 as bigint) else cast(a as bigint) end as r",
    "coalesce(try_cast(a as tinyint), cast(if(ok, a, '7') as tinyint)) as r",
    "cast(coalesce(if(ok, a, '1'), '9') as decimal(10,2)) as r",
    "cast(cast(if(ok, d, '2000-01-01') as date) as string) as r",
    "ok and cast(a as int) > 0 as r",
    "not ok or cast(a as int) > 0 as r")

  guarded.foreach { select =>
    test(s"CAST từ STRING không đọc dòng bị nhánh loại: $select") {
      withEachAnsiMode {
        checkNative(s"select id, $select from guard")
        checkNative(s"select id, $select from guard", batch(2))
        checkNative(s"select id, $select from guard", noWholeStage)
      }
    }
  }

  test("CAST từ STRING trong điều kiện lọc, ba chế độ") {
    withEachAnsiMode {
      Seq("ok and cast(a as int) > 0", "ok and cast(d as date) >= date'2000-01-01'",
        "ok and cast(a as decimal(10,2)) > 0", "try_cast(a as int) > 0",
        "try_cast(d as date) is not null", "a = 'abc' or (ok and cast(a as float) > 0)"
      ).foreach { condition =>
        checkNative(s"select id from guard where $condition")
      }
    }
    checkNative("select id from strs where cast(a as boolean)", ansi(false))
    checkNative("select id from strs where cast(a as int) >= 0", ansi(false))
    checkNative("select id from strs where cast(a as date) < date'2020-01-01'", ansi(false))
  }

  for ((label, conf) <- Seq("batch 1 dòng" -> batch(1), "batch 3 dòng" -> batch(3),
      "batch mặc định" -> batch(10000), "tắt wholeStage" -> noWholeStage)) {
    test(s"lỗi đầu tiên theo thứ tự dòng và LIMIT, chế độ ANSI, $label") {
      val project = "select id, cast(a as tinyint) as r, cast(b as date) as s from ordered"
      Seq(1, 3, 4, 6).foreach { n =>
        checkNative(s"$project limit $n", ansi(true), conf)
      }
      checkNativeFails(project, "CAST_INVALID_INPUT", ansi(true), conf)
      checkNativeFails("select cast(a as tinyint) as r from ordered", "CAST_INVALID_INPUT",
        ansi(true), conf)
      checkNativeFails("select id from ordered where cast(a as int) > 0",
        "CAST_INVALID_INPUT", ansi(true), conf)
    }
  }

  Seq("timestamp", "timestamp_ntz").foreach { target =>
    test(s"STRING sang $target, chế độ LEGACY và TRY") {
      checkNative(s"select cast(a as $target) as r from guard", ansi(false))
      checkNative(s"select try_cast(a as $target) as r from guard", ansi(true))
    }
  }

  test("STRING sang binary giữ nguyên từng byte, ba chế độ") {
    withEachAnsiMode {
      checkNative("select id, cast(a as binary) as r, try_cast(a as binary) as s from strs")
    }
  }

  test("CAST từ STRING có collation chỉ khác kiểu khai báo") {
    Seq("int", "boolean", "date", "double", "decimal(10,2)").foreach { target =>
      checkNative(s"select try_cast(a as $target) as r from collated")
    }
  }
}
