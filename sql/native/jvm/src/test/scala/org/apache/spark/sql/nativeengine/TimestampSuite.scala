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

import java.time.{Instant, LocalDate, LocalDateTime, ZoneId, ZoneOffset}
import java.time.zone.ZoneOffsetTransition

import scala.jdk.CollectionConverters._
import scala.util.Random

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Hàm và CAST của TIMESTAMP, TIMESTAMP_NTZ theo nhiều múi giờ phải giống Spark. */
class TimestampSuite extends NativeEngineTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")

  private val zones: Seq[String] = Seq(
    "UTC", "Asia/Ho_Chi_Minh", "America/New_York", "Europe/London", "Asia/Kathmandu",
    "Australia/Lord_Howe", "Africa/Casablanca", "+07:30")

  // Những múi giờ có ngày mà nửa đêm không tồn tại, lặp lại hoặc cả ngày bị bỏ.
  private val midnightZones: Seq[String] =
    Seq("America/Santiago", "America/Havana", "Pacific/Apia")

  private def tz(zone: String): (String, String) = SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone

  private def ansi(enabled: Boolean): (String, String) =
    SQLConf.ANSI_ENABLED.key -> enabled.toString

  private val noWholeStage: (String, String) = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  private val Second = 1000000L
  private val Day = 86400L * Second
  private val MinLong = Long.MinValue
  private val MaxLong = Long.MaxValue

  private def micros(text: String): Long = {
    val time = LocalDateTime.parse(text)
    time.toEpochSecond(ZoneOffset.UTC) * Second + time.getNano / 1000
  }

  private def transitions(zone: String, from: String, to: String): Seq[ZoneOffsetTransition] = {
    val rules = ZoneId.of(zone).getRules
    val end = Instant.parse(to)
    Iterator.iterate(rules.nextTransition(Instant.parse(from)))(
      t => rules.nextTransition(t.getInstant))
      .takeWhile(t => t != null && t.getInstant.isBefore(end))
      .toSeq
  }

  private lazy val allTransitions: Seq[ZoneOffsetTransition] =
    (zones ++ midnightZones).flatMap { zone =>
      val history = ZoneId.of(zone).getRules.getTransitions.asScala.toSeq.take(3)
      val recent = transitions(zone, "2023-01-01T00:00:00Z", "2026-01-01T00:00:00Z")
      val far = transitions(zone, "2500-01-01T00:00:00Z", "2501-01-01T00:00:00Z").take(2)
      history ++ recent ++ far ++
        transitions(zone, "2011-12-01T00:00:00Z", "2012-01-02T00:00:00Z")
    }.distinct

  // Cả thời điểm UTC lẫn giờ địa phương quanh lần đổi, vì t và n dùng chung giá trị.
  private lazy val transitionValues: Seq[Long] = allTransitions.flatMap { t =>
    val utc = t.getInstant.getEpochSecond
    val before = utc + t.getOffsetBefore.getTotalSeconds
    val after = utc + t.getOffsetAfter.getTotalSeconds
    Seq(-3600 * Second, -1L, 0L, 1L, 1800 * Second).map(utc * Second + _) ++
      Seq(before * Second - 1, before * Second, after * Second, after * Second - 1,
        (before + after) / 2 * Second + 123456)
  }.distinct

  private val extremes: Seq[Long] = Seq(MinLong, MinLong + 1, MaxLong - 1, MaxLong)

  private lazy val namedValues: Seq[Long] = Seq(
    -1000001L, -1000000L, -999999L, -1001L, -1000L, -999L, -1L, 0L, 1L, 999L, 1000L, 999999L,
    -Day - 1, -Day, -Day + 1, -128 * Second, -129 * Second, 127 * Second, 128 * Second,
    32767 * Second, 32768 * Second, Int.MaxValue * Second, (Int.MaxValue + 1L) * Second,
    Int.MinValue * Second, Int.MinValue * Second - 1) ++ Seq(
    "-200000-06-15T12:34:56", "-0001-12-31T23:59:59.999999", "0000-02-29T00:00:00",
    "0001-01-01T00:00:00", "0001-01-01T12:00:00.000001", "1582-10-04T23:59:59",
    "1582-10-15T00:00:00", "1883-11-18T12:00:00", "1899-12-31T23:59:59.999999",
    "1900-01-01T00:00:00", "1969-12-31T23:59:59.5", "2000-02-29T23:59:59.999999",
    "2024-12-30T01:02:03.000004", "2024-12-31T23:59:59.1", "2500-07-01T12:00:00",
    "9999-12-31T23:59:59.999999", "+10000-01-01T00:00:00", "+100000-03-01T05:06:07.008009")
    .map(micros)

  private lazy val randomValues: Seq[Long] = {
    val random = new Random(20261225L)
    val low = micros("0001-01-01T00:00:00")
    val high = micros("9999-12-31T23:59:59")
    Seq.fill(150)(low + (random.nextDouble() * (high - low)).toLong) ++
      Seq.fill(100)(random.nextInt(2000000000) * 1000L + random.nextInt(1000)) ++
      Seq.fill(50)(random.nextLong())
  }

  private lazy val tsValues: Seq[Option[Long]] =
    (extremes ++ namedValues ++ transitionValues ++ randomValues).map(Option(_)) ++
      Seq.fill(5)(None)

  // Xa hai biên đủ để đổi múi giờ và cắt tới đầu năm không tràn.
  private def isSafe(value: Long): Boolean =
    value > MinLong + 800 * Day && value < MaxLong - 800 * Day

  private def seconds(value: Long): Long = Math.floorDiv(value, Second)

  private def cell(value: Option[Any]): Any = value.orNull

  private def text(value: String): Any = if (value == null) null else UTF8String.fromString(value)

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

  private def createTsView(): Unit = {
    view("ts",
      Seq("t" -> TimestampType, "n" -> TimestampNTZType, "safe" -> BooleanType,
        "byte_ok" -> BooleanType, "short_ok" -> BooleanType, "int_ok" -> BooleanType,
        "dec_ok" -> BooleanType, "nn" -> TimestampType),
      tsValues.map { v =>
        val s = v.map(seconds)
        Seq(cell(v), cell(v), v.forall(isSafe), s.forall(_.isValidByte),
          s.forall(_.isValidShort), s.forall(_.isValidInt),
          v.forall(m => m > -99999999L * Second && m < 99999999L * Second), v.getOrElse(0L))
      })
  }

  // Cặp giá trị cho timestampdiff và months_between, hiệu không tràn BIGINT.
  private lazy val pairValues: Seq[Option[Long]] = {
    val named = Seq(
      "0001-01-01T00:00:00", "1899-12-31T23:59:59", "1969-12-31T23:59:59.999999",
      "1970-01-01T00:00:00", "2023-01-31T00:00:00", "2023-02-28T23:59:59.999999",
      "2024-01-31T12:00:00", "2024-02-29T00:00:00", "2024-02-29T11:59:59.5",
      "2024-03-31T00:00:00.000001", "2024-04-30T23:00:00", "2025-02-28T12:00:00",
      "9999-12-31T23:59:59.999999").map(micros)
    val changes = Seq("America/New_York", "Australia/Lord_Howe").flatMap { zone =>
      transitions(zone, "2024-01-01T00:00:00Z", "2025-01-01T00:00:00Z").flatMap { t =>
        val utc = t.getInstant.getEpochSecond * Second
        Seq(utc - Day, utc - 1, utc, utc + 1800 * Second, utc + Day)
      }
    }
    (named ++ changes ++ Seq(-4000000000000000000L, 4000000000000000000L)).map(Option(_)) :+ None
  }

  private def createPairView(): Unit = {
    val rows = for (a <- pairValues; b <- pairValues)
      yield Seq(cell(a), cell(b), cell(a), cell(b))
    view("pairs",
      Seq("a" -> TimestampType, "b" -> TimestampType,
        "na" -> TimestampNTZType, "nb" -> TimestampNTZType), rows)
  }

  private lazy val addBases: Seq[Option[Long]] = {
    val named = Seq(
      "1899-12-31T23:59:59", "1969-12-31T23:59:59.999999", "2023-01-31T10:00:00",
      "2024-01-31T23:59:59.999999", "2024-02-29T00:00:00", "2500-03-31T01:30:00").map(micros)
    val changes = Seq("America/New_York", "Europe/London", "Australia/Lord_Howe",
      "Africa/Casablanca").flatMap { zone =>
      transitions(zone, "2024-01-01T00:00:00Z", "2025-01-01T00:00:00Z").take(2).flatMap { t =>
        val utc = t.getInstant.getEpochSecond * Second
        // Cách lần đổi đúng một ngày để phép cộng rơi vào khoảng trống hoặc khoảng lặp.
        Seq(utc - Day, utc - Day + 1800 * Second, utc - 1, utc + 1800 * Second, utc + Day)
      }
    }
    (named ++ changes).map(Option(_)) :+ None
  }

  private val quantities: Seq[Option[Long]] =
    Seq(-10000L, -25L, -13L, -1L, 0L, 1L, 13L, 25L, 48L, 10000L).map(Option(_)) :+ None

  private def createAddViews(): Unit = {
    val rows = for (v <- addBases; q <- quantities) yield Seq(cell(v), cell(v), cell(q))
    view("adds", Seq("t" -> TimestampType, "n" -> TimestampNTZType, "q" -> LongType), rows)
    val broken: Seq[(Long, Long)] =
      Seq((MaxLong, 1L), (MinLong, -1L), (0L, MaxLong), (0L, MinLong))
    view("addbad", Seq("t" -> TimestampType, "n" -> TimestampNTZType, "q" -> LongType),
      broken.map { case (v, q) => Seq(v, v, q) })
  }

  // Ngày mà nửa đêm của mọi múi giờ vẫn nằm trong miền micro giây.
  private val dayLimit = 106751000

  private lazy val dayValues: Seq[Option[Int]] = {
    val changes = allTransitions.flatMap { t =>
      val day = t.getDateTimeBefore.toLocalDate.toEpochDay.toInt
      Seq(day - 1, day, day + 1)
    }
    val named = Seq(
      "0001-01-01", "1582-10-10", "1899-12-31", "1970-01-01", "2011-12-30", "2024-02-29",
      "2500-07-01", "9999-12-31", "+10000-01-01").map(LocalDate.parse(_).toEpochDay.toInt)
    val edges = Seq(Int.MinValue, -dayLimit - 2000, -dayLimit, -1, 0, 1, dayLimit,
      dayLimit + 2000, Int.MaxValue)
    (edges ++ named ++ changes).distinct.map(Option(_)) :+ None
  }

  private def createDayView(): Unit =
    view("days", Seq("d" -> DateType, "safe" -> BooleanType),
      dayValues.map(d => Seq(cell(d), d.forall(v => v >= -dayLimit && v <= dayLimit))))

  private def createNumberView(): Unit = {
    val booleans: Seq[Any] = Seq(true, false, null)
    val bytes: Seq[Any] = Seq(Byte.MinValue, (-1).toByte, 0.toByte, Byte.MaxValue, null)
    val shorts: Seq[Any] = Seq(Short.MinValue, (-1).toShort, 0.toShort, Short.MaxValue, null)
    val ints: Seq[Any] = Seq(Int.MinValue, -1, 0, 1, 1700000000, Int.MaxValue, null)
    val longs: Seq[Any] = Seq(MinLong, MinLong / 1000, -9223372036855L, -9223372036854L, -1L,
      0L, 1L, 1700000000L, 9223372036854L, 9223372036855L, 9223372036854775L,
      9223372036854776L, MaxLong, null)
    val floats: Seq[Any] = Seq(Float.NaN, Float.PositiveInfinity, Float.NegativeInfinity,
      -Float.MaxValue, -1.5f, -0.0f, 0.0000015f, 1.7e9f, 1e13f, Float.MaxValue, null)
    val doubles: Seq[Any] = Seq(Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity,
      -1e300, -1e13, -1.0000015, -0.0000015, -0.0, 0.0000015, 1700000000.123456, 1e13, 1e300,
      null)
    def decimals(precision: Int, scale: Int, values: String*): Seq[Any] =
      values.map(v => Decimal(BigDecimal(v), precision, scale)) :+ null
    val small = decimals(20, 6, "-99999999999999.999999", "-1.000001", "-0.000001", "0",
      "0.000001", "1700000000.123456", "9223372036854.775807", "99999999999999.999999")
    val wide = decimals(38, 9, "-99999999999999999999999999999.999999999", "-1.999999999",
      "-0.000000001", "0.000000999", "1.0000015", "99999999999999999999999999999.999999999")
    val columns = Seq(booleans, bytes, shorts, ints, longs, floats, doubles, small, wide)
    val size = columns.map(_.size).max * 3
    view("num",
      Seq("bo" -> BooleanType, "y" -> ByteType, "s" -> ShortType, "i" -> IntegerType,
        "l" -> LongType, "f" -> FloatType, "d" -> DoubleType, "m" -> DecimalType(20, 6),
        "w" -> DecimalType(38, 9)),
      (0 until size).map(row => columns.map(values => values(row % values.size))))
  }

  private def createTextView(): Unit =
    view("txt", Seq("s" -> StringType, "t" -> TimestampType),
      Seq("2024-01-02 03:04:05", "EEE", "yyyy", null).map(s => Seq(text(s), 0L)))

  override def beforeAll(): Unit = {
    super.beforeAll()
    createTsView()
    createPairView()
    createAddViews()
    createDayView()
    createNumberView()
    createTextView()
  }

  // Các câu truy vấn không có dòng lỗi.

  private val timeQueries: Seq[String] = Seq(
    "select id, hour(t) as a, minute(t) as b, second(t) as c, extract(second from t) as e, " +
      "hour(n) as f, minute(n) as g, second(n) as h, extract(second from n) as i, " +
      "date_part('hour', t) as j from ts",
    "select id, unix_seconds(t) as a, unix_millis(t) as b, unix_micros(t) as c, " +
      "unix_micros(nn) as e, timestamp_micros(unix_micros(t)) as f from ts")

  private val dateFieldQueries: Seq[String] = Seq(
    "select id, year(t) as a, month(t) as b, day(t) as c, quarter(t) as e, dayofweek(t) as f, " +
      "dayofyear(t) as g, weekofyear(t) as h, weekday(t) as i from ts",
    "select id, year(n) as a, month(n) as b, day(n) as c, dayofweek(n) as e, " +
      "weekofyear(n) as f from ts",
    "select id, to_date(t) as a, to_date(n) as b, cast(t as date) as c, cast(n as date) as e, " +
      "trunc(t, 'month') as f, last_day(t) as g from ts")

  private val truncUnits: Seq[String] = Seq(
    "YEAR", "yyyy", "YY", "QUARTER", "MONTH", "mm", "MON", "WEEK", "DAY", "dd", "HOUR",
    "MINUTE", "SECOND", "MILLISECOND", "MICROSECOND")

  // Cột t là TIMESTAMP nên thử cả đơn vị sai, cột n phải qua CAST có thể tràn
  private def truncQuery(column: String): String = {
    val units = if (column == "t") truncUnits :+ "xx" else truncUnits
    val columns = units.zipWithIndex.map { case (u, i) =>
      s"date_trunc('$u', $column) as c$i"
    }
    s"select id, ${columns.mkString(", ")} from ts where safe"
  }

  private val patterns: Seq[String] = Seq(
    "yyyy-MM-dd HH:mm:ss", "yyyyMMddHHmmss", "dd/MM/yyyy", "HH.mm", "yyyy", "MM yyyy dd",
    "ss:mm:HH")

  private def formatQuery(column: String): String = {
    val columns = patterns.zipWithIndex.map { case (p, i) =>
      s"date_format($column, '$p') as c$i"
    }
    s"select id, ${columns.mkString(", ")} from ts where safe"
  }

  private val castQueries: Seq[String] = Seq(
    "select id, cast(t as string) as a, cast(n as string) as b from ts",
    "select id, cast(t as bigint) as a, cast(t as double) as b, cast(t as float) as c, " +
      "cast(t as decimal(38, 6)) as e, cast(t as decimal(20, 3)) as f from ts",
    "select id, cast(t as timestamp_ntz) as a, cast(n as timestamp) as b from ts where safe",
    "select id, try_cast(t as timestamp_ntz) as a, try_cast(n as timestamp) as b, " +
      "try_cast(t as tinyint) as c, try_cast(t as smallint) as e, try_cast(t as int) as f, " +
      "try_cast(t as decimal(12, 2)) as g from ts",
    "select id, cast(t as tinyint) as a from ts where byte_ok",
    "select id, cast(t as smallint) as a from ts where short_ok",
    "select id, cast(t as int) as a from ts where int_ok",
    "select id, cast(t as decimal(12, 4)) as a from ts where dec_ok")

  private val unitNames: Seq[String] = Seq(
    "MICROSECOND", "MILLISECOND", "SECOND", "MINUTE", "HOUR", "DAY", "WEEK", "MONTH",
    "QUARTER", "YEAR")

  private val addUnits: Seq[String] = unitNames :+ "DAYOFYEAR"

  private def addQuery(column: String): String = {
    val columns = addUnits.zipWithIndex.map { case (u, i) =>
      s"timestampadd($u, q, $column) as c$i"
    }
    s"select id, ${columns.mkString(", ")} from adds"
  }

  private def diffQuery(start: String, end: String): String = {
    val columns = unitNames.zipWithIndex.map { case (u, i) =>
      s"timestampdiff($u, $start, $end) as c$i"
    }
    s"select id, ${columns.mkString(", ")} from pairs"
  }

  private val monthsQuery: String =
    "select id, months_between(a, b) as x, months_between(a, b, false) as y, " +
      "months_between(na, nb, true) as z from pairs " +
      "where (a is null or a > timestamp_seconds(-100000000000) and " +
      "a < timestamp_seconds(300000000000)) and (b is null or " +
      "b > timestamp_seconds(-100000000000) and b < timestamp_seconds(300000000000))"

  private val dayCastQueries: Seq[String] = Seq(
    "select id, cast(d as timestamp) as a, cast(d as timestamp_ntz) as b from days where safe",
    "select id, try_cast(d as timestamp) as a, try_cast(d as timestamp_ntz) as b from days")

  zones.foreach { zone =>
    test(s"giờ, phút, giây và số giây Unix của TIMESTAMP, múi giờ $zone") {
      timeQueries.foreach(checkNative(_, tz(zone)))
    }

    test(s"trường ngày của TIMESTAMP, TIMESTAMP_NTZ qua CAST sang DATE, múi giờ $zone") {
      dateFieldQueries.foreach(checkNative(_, tz(zone)))
    }

    test(s"date_trunc mọi đơn vị trên TIMESTAMP và TIMESTAMP_NTZ, múi giờ $zone") {
      checkNative(truncQuery("t"), tz(zone))
      checkNative(truncQuery("n"), tz(zone))
    }

    test(s"date_format với mẫu hằng, múi giờ $zone") {
      checkNative(formatQuery("t"), tz(zone))
      checkNative(formatQuery("n"), tz(zone))
    }

    test(s"CAST từ TIMESTAMP và TIMESTAMP_NTZ, cả ANSI và LEGACY, múi giờ $zone") {
      withEachAnsiMode {
        castQueries.foreach(checkNative(_, tz(zone)))
      }
    }

    test(s"CAST từ DATE sang TIMESTAMP, TIMESTAMP_NTZ, múi giờ $zone") {
      withEachAnsiMode {
        dayCastQueries.foreach(checkNative(_, tz(zone)))
      }
    }

    test(s"timestampadd mọi đơn vị, cả ANSI và LEGACY, múi giờ $zone") {
      withEachAnsiMode {
        checkNative(addQuery("t"), tz(zone))
        checkNative(addQuery("n"), tz(zone))
      }
    }

    test(s"timestampdiff và months_between, múi giờ $zone") {
      checkNative(diffQuery("a", "b"), tz(zone))
      checkNative(diffQuery("na", "nb"), tz(zone))
      checkNative(monthsQuery, tz(zone))
    }
  }

  midnightZones.foreach { zone =>
    test(s"đầu ngày không tồn tại hoặc lặp lại khi đổi giờ, múi giờ $zone") {
      dayCastQueries.foreach(checkNative(_, tz(zone)))
      checkNative(truncQuery("t"), tz(zone))
    }
  }

  // Số sang TIMESTAMP.

  private val integralColumns: Seq[String] = Seq("y", "s", "i")

  test("timestamp_seconds, timestamp_millis, timestamp_micros từ số nguyên không tràn") {
    withEachAnsiMode {
      integralColumns.foreach { c =>
        checkNative(s"select id, timestamp_seconds($c) as a, timestamp_millis($c) as b, " +
          s"timestamp_micros($c) as e from num")
      }
      checkNative("select id, timestamp_micros(l) as a from num")
      checkNative("select id, timestamp_seconds(l) as a from num " +
        "where l between -9223372036854 and 9223372036854")
      checkNative("select id, timestamp_millis(l) as a from num " +
        "where l between -9223372036854775 and 9223372036854775")
    }
  }

  // Lấy id theo điều kiện bằng Spark, mỗi giá trị khác nhau một dòng.
  private def badIds(from: String, column: String, condition: String): Seq[Long] = {
    val rows = withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.sql(s"select min(id) from $from where $condition group by $column order by 1")
        .collect()
    }
    val ids = rows.map(_.getLong(0)).toSeq
    assert(ids.nonEmpty, s"không có dòng lỗi cho $column")
    ids
  }

  private def failsEach(
      expr: String, from: String, ids: Seq[Long], condition: String,
      confs: (String, String)*): Unit = ids.foreach { id =>
    checkNativeFails(s"select id, $expr as r from $from where id = $id", condition, confs: _*)
  }

  test("timestamp_seconds, timestamp_millis tràn BIGINT báo lỗi ở cả hai chế độ") {
    Seq(true, false).foreach { mode =>
      failsEach("timestamp_seconds(l)", "num",
        badIds("num", "l", "l < -9223372036854 or l > 9223372036854"),
        "DATETIME_OVERFLOW", ansi(mode))
      failsEach("timestamp_millis(l)", "num",
        badIds("num", "l", "l < -9223372036854775 or l > 9223372036854775"),
        "DATETIME_OVERFLOW", ansi(mode))
    }
  }

  test("CAST số và BOOLEAN sang TIMESTAMP, chế độ LEGACY") {
    Seq("UTC", "Australia/Lord_Howe").foreach { zone =>
      checkNative("select id, cast(bo as timestamp) as a, cast(y as timestamp) as b, " +
        "cast(s as timestamp) as c, cast(i as timestamp) as e, cast(l as timestamp) as g, " +
        "cast(f as timestamp) as h, cast(d as timestamp) as j, cast(m as timestamp) as k, " +
        "cast(w as timestamp) as o from num", ansi(false), tz(zone))
    }
  }

  test("CAST số sang TIMESTAMP không lỗi, chế độ ANSI") {
    checkNative("select id, cast(y as timestamp) as b, cast(s as timestamp) as c, " +
      "cast(i as timestamp) as e, cast(l as timestamp) as g, cast(m as timestamp) as k, " +
      "cast(w as timestamp) as o from num", ansi(true))
    Seq("f", "d").foreach { c =>
      checkNative(s"select id, cast($c as timestamp) as a from num " +
        s"where $c is null or abs($c) < 9e12", ansi(true))
    }
  }

  test("try_cast số sang TIMESTAMP, cả ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative("select id, try_cast(l as timestamp) as a, try_cast(f as timestamp) as b, " +
        "try_cast(d as timestamp) as c, try_cast(m as timestamp) as e from num")
    }
  }

  Seq("f", "d").foreach { c =>
    test(s"CAST $c NaN, vô cực hoặc quá lớn sang TIMESTAMP báo lỗi, chế độ ANSI") {
      failsEach(s"cast($c as timestamp)", "num",
        badIds("num", c, s"isnan($c) or abs($c) = double('Infinity')"),
        "CAST_INVALID_INPUT", ansi(true))
      failsEach(s"cast($c as timestamp)", "num",
        badIds("num", c, s"abs($c) > 1e13 and abs($c) < double('Infinity')"),
        "CAST_OVERFLOW", ansi(true))
    }
  }

  // Lỗi của CAST và timestampadd.

  Seq(("tinyint", "byte_ok"), ("smallint", "short_ok"), ("int", "int_ok")).foreach {
    case (dataType, ok) =>
      test(s"CAST TIMESTAMP sang $dataType vượt biên báo lỗi, chế độ ANSI") {
        val ids = badIds("ts", "t", s"not $ok")
        failsEach(s"cast(t as $dataType)", "ts", ids.take(4) ++ ids.takeRight(4),
          "CAST_OVERFLOW", ansi(true))
        checkNative(s"select id, cast(t as $dataType) as r from ts", ansi(false))
      }
  }

  test("CAST TIMESTAMP sang DECIMAL không đủ chữ số, ANSI báo lỗi, LEGACY trả null") {
    val ids = badIds("ts", "t", "not dec_ok and abs(unix_micros(t) / 1000000) >= 100000000")
    failsEach("cast(t as decimal(12, 4))", "ts", ids.take(4) ++ ids.takeRight(4),
      "NUMERIC_VALUE_OUT_OF_RANGE", ansi(true))
    checkNative("select id, cast(t as decimal(12, 4)) as r from ts", ansi(false))
  }

  Seq("t", "n").foreach { column =>
    test(s"timestampadd tràn báo lỗi ở cả ANSI và LEGACY, cột $column") {
      // Mỗi đơn vị chỉ nhận những dòng chắc chắn tràn.
      val cases = Seq(
        "MICROSECOND" -> Seq(0L, 1L),
        "SECOND" -> Seq(0L, 1L, 2L, 3L),
        "HOUR" -> Seq(2L, 3L),
        "DAY" -> Seq(2L, 3L),
        "WEEK" -> Seq(2L, 3L),
        "MONTH" -> Seq(2L, 3L),
        "YEAR" -> Seq(2L, 3L))
      Seq(true, false).foreach { mode =>
        cases.foreach { case (unit, ids) =>
          failsEach(s"timestampadd($unit, q, $column)", "addbad", ids, "DATETIME_OVERFLOW",
            ansi(mode), tz("America/New_York"))
        }
      }
    }
  }

  // Lồng nhau, lọc và cách chạy khác.

  test("hàm TIMESTAMP trong Filter, nhánh điều kiện và phép so sánh") {
    Seq("Asia/Ho_Chi_Minh", "America/New_York").foreach { zone =>
      withEachAnsiMode {
        checkNative("select id from ts where year(t) = 2024 and hour(t) < 3", tz(zone))
        checkNative("select id, if(safe, date_trunc('day', t), t) as r, " +
          "case when hour(t) < 12 then unix_seconds(t) else minute(t) end as s from ts", tz(zone))
        checkNative("select id, hour(date_trunc('hour', t)) as a, " +
          "date_format(timestampadd(DAY, 1, t), 'yyyy-MM-dd HH') as b from adds", tz(zone))
      }
    }
  }

  private def bulkQueries: Seq[String] = timeQueries ++ dateFieldQueries ++ castQueries ++
    dayCastQueries ++ Seq(truncQuery("t"), formatQuery("t"), addQuery("t"),
      diffQuery("a", "b"), monthsQuery)

  Seq(
    "tắt whole stage codegen" -> noWholeStage,
    "batch 7 dòng" -> batch(7)
  ).foreach { case (name, conf) =>
    test(s"hàm TIMESTAMP khi $name, múi giờ America/New_York và Australia/Lord_Howe") {
      Seq("America/New_York", "Australia/Lord_Howe").foreach { zone =>
        bulkQueries.foreach(checkNative(_, conf, tz(zone)))
      }
    }
  }

  // Những thứ phải quay về Spark.

  test("CAST từ STRING sang TIMESTAMP, TIMESTAMP_NTZ") {
    Seq("timestamp", "timestamp_ntz").foreach { dataType =>
      checkNative(s"select id, try_cast(s as $dataType) as r from txt")
    }
  }

  Seq(
    "date_format(t, 'EEE')",
    "date_format(t, 'yyyy-MM-dd HH:mm:ss.SSS')",
    "timestamp_seconds(cast(id as double))"
  ).foreach { expr =>
    test(s"chạy bằng Rust: $expr") {
      checkNative(s"select id, $expr as r from txt")
    }
  }

  Seq(
    "date_format(t, s)",
    "date_trunc(s, t)",
    "date_trunc('xx', cast(t as timestamp_ntz))"
  ).foreach { expr =>
    test(s"quay về Spark với lý do EXPRESSION: $expr") {
      // Không thêm WHERE vì bộ lọc sẽ chạy bằng Rust.
      checkFallback(s"select id, $expr as r from txt", FallbackReason.EXPRESSION)
    }
  }

  test("quay về Spark khi date_format chạy với timeParserPolicy LEGACY") {
    checkFallback("select id, date_format(t, 'yyyy-MM-dd') as r from txt",
      FallbackReason.EXPRESSION, SQLConf.LEGACY_TIME_PARSER_POLICY.key -> "LEGACY")
  }
}
