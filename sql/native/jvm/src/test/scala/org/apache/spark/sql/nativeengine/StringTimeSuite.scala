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

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Đổi chuỗi sang thời gian, unix_timestamp và from_unixtime phải giống Spark. */
class StringTimeSuite extends NativeEngineTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")

  private val zones: Seq[String] = Seq(
    "UTC", "Asia/Ho_Chi_Minh", "America/New_York", "+07:30", "Australia/Lord_Howe",
    "Pacific/Apia")

  private val policies: Seq[String] = Seq("EXCEPTION", "CORRECTED", "LEGACY")

  private def tz(zone: String): (String, String) = SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone

  private def ansi(enabled: Boolean): (String, String) =
    SQLConf.ANSI_ENABLED.key -> enabled.toString

  private def policy(name: String): (String, String) =
    SQLConf.LEGACY_TIME_PARSER_POLICY.key -> name

  private val noWholeStage: (String, String) = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  private def text(value: String): Any = if (value == null) null else UTF8String.fromString(value)

  private def raw(prefix: String, tail: Int*): UTF8String =
    UTF8String.fromBytes(prefix.getBytes("UTF-8") ++ tail.map(_.toByte))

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

  // Chuỗi cho CAST. Chuỗi chỉ có giờ hợp lệ nằm riêng ở timeOnly.

  private val dateStrings: Seq[String] = Seq(
    "2021", "2021-1", "2021-01", "2021-1-1", "2021-01-01", "2021-12-31", "0001-01-01",
    "0000-02-29", "9999-12-31 23:59:59.999999", "12345-01-01", "123456-06-15 01:02:03",
    "+2021-01-01", "-2021-01-01", "+10000-01-01", "-0001-12-31", "-200000-01-01",
    "+294247-01-10 04:00:54.775807Z", "+294247-01-10 04:00:54.775808Z",
    "-290308-12-21 19:59:05.224192Z", "+300000-01-01", "-300000-01-01",
    "999-01-01", "1234567-01-01", "21-01-01", "2021-", "2021-01-", "2021--01", "2021-001-01",
    "2021-01-001", "2021/01/01", "20210101", "01-01-2021", "++2021-01-01", "+-2021", "+", "-")

  private val invalidDays: Seq[String] = Seq(
    "2020-02-29", "2021-02-29", "1900-02-29", "2000-02-29", "2021-04-31", "2021-13-01",
    "2021-00-10", "2021-01-00", "1582-10-10 12:00:00")

  private val timeStrings: Seq[String] = Seq(
    "2021-01-01 00:00:00", "2021-01-01T23:59:59", "2021-01-01 1:2:3", "2021-01-01 12",
    "2021-01-01T1", "2021-01-01 12:34", "2021-01-01 12:", "2021-01-01 12:34:",
    "2021-01-01T", "2021-01-01 24:00:00", "2021-01-01 23:60:00", "2021-01-01 23:59:60",
    "2021-01-01 123:00:00", "2021-01-01 12:345", "2021-01-01  12:00:00",
    "2021-01-01\t12:00:00", "2021-01-01t12:00:00", "2021-01-01 T12:00:00",
    "2021-01-01TT12:00:00", "2021-01-01 12:00:00:00", "2021-01-01 12.00.00",
    "2021 12:00:00", "2021-01 12:00:00", "2021-01-01x")

  private val fractionStrings: Seq[String] =
    (0 to 11).map(n => "2021-06-15 12:34:56." + "123456789012".take(n)) ++
      Seq("2021-06-15 12:34:56.000000999", "1969-12-31 23:59:59.9999999",
        "2021-06-15 12:34:56..1", "2021-06-15 12:34:56.12.3", "2021-06-15 12:34.5",
        "2021-06-15 12:34:56.123abc", "2021-06-15 12:34:56.123 +07:00")

  private val zoneSuffixes: Seq[String] = Seq(
    "Z", " Z", "z", "UTC", " utc", "GMT", "UT", "GMT0", "Zulu", "UTC+7", "UTC+07", "UTC+07:00",
    "UTC+0700", "UTC+07:00:30", "UTC+070030", "GMT-8", "UT+1", "GMT+19", "+7", "+07", "+0700",
    "+07:00", "+07:00:30", "+070030", "+7:00", "+07:0", "+7:0", "-00:00", "+18:00", "-18:00",
    "+18:01", "+19:00", "+07:60", "+", "-", "+7:", "+007", "  +07:00", "+07:00 x", "+07 :00",
    " Asia/Ho_Chi_Minh", "Asia/Saigon", " asia/ho_chi_minh", " Europe/Paris", " Etc/GMT+7",
    " EST5EDT", " CET", " Japan", " EST", " PST", " MST", " HST", " VST", " JST", " CST",
    " IST", " ACT", " AET", " est", " Foo/Bar", " America/", " +07:00Z", "X", " \u0000Z")

  private val zoneStrings: Seq[String] = zoneSuffixes.map("2021-06-15 12:34:56" + _) ++ Seq(
    "2021-06-15 12:34+07:00", "2021-06-15 12:34 Z", "2021-06-15 12 Z", "2021-06-15Z",
    "2021-06-15 Z", "2021-06-15T12:34:56.5Europe/London", "2021-06-15 12:34:56.Z")

  private val dstStrings: Seq[String] = Seq(
    "2021-03-14 02:30:00", "2021-11-07 01:30:00", "2021-10-03 02:15:00", "2021-04-04 01:45:00",
    "2011-12-30 12:00:00", "2021-03-14 02:30:00 America/New_York",
    "2021-11-07 01:30:00 America/New_York", "2021-03-28 01:30:00 Europe/London",
    "2021-10-31 01:30:00 Europe/London", "2011-12-30 12:00:00 Pacific/Apia",
    "2021-11-07 01:30:00-04:00", "2021-11-07 01:30:00-05:00", "1880-01-01 00:00:00")

  private val spaceStrings: Seq[String] = Seq(
    " 2021-01-01 ", "\t\r\n2021-01-01 12:00:00\n", "\u00002021-01-01\u001f",
    "\u007f2021-01-01\u007f", "\u00a02021-01-01", "2021-01-01\u3000", "２０２１-01-01",
    "", " ", "\t", "abc", "null", "epoch", "now", "today", " T", "T", " T12:34:56",
    "24:00:00", "12:60", "123:00", ":12", "12::00", "+12:00:00", "12:34:", "Z")

  private lazy val brokenBytes: Seq[UTF8String] = Seq(
    raw("", 0xff), raw("2021", 0xff), raw("2021-01-01", 0x80), raw("2021-01-01 ", 0xc3),
    raw("2021-01-01 00:00:00", 0xff), raw("2021-01-01 00:00:00 ", 0xc2, 0xa0),
    raw("2021-01-01 00:00:00 Asia/", 0xfe), raw("", 0x80, 0x32, 0x30, 0x32, 0x31),
    raw("2021-01-01T00:00:00.", 0xf0, 0x28))

  private lazy val castValues: Seq[Any] =
    (dateStrings ++ invalidDays ++ timeStrings ++ fractionStrings ++ zoneStrings ++ dstStrings ++
      spaceStrings).map(text) ++ brokenBytes ++ Seq(null, null)

  private val timeOnly: Seq[String] = Seq(
    "00:00:00", "12:34:56", "1:2:3", "23:59:59.999999", "12:34", "T12", "T12:34:56", "T1:2",
    "12:34:56.123456789", " 12:34:56 ", "02:30:00", "01:30:00", "12:34:56Z", "12:34:56+05:45",
    "T12:34:56 UTC-3", "12:34:56 Asia/Tokyo", "02:30:00 America/New_York")

  // Mỗi định dạng kèm các chuỗi đúng và sai của riêng nó.

  private def variants(base: String): Seq[String] = Seq(
    base, " " + base, base + " ", base + "x", base.dropRight(1), "+" + base, "-" + base)

  private val formats: Seq[(String, Seq[String])] = Seq(
    "yyyy-MM-dd" -> (variants("2024-03-05") ++ Seq(
      "2024-02-29", "2023-02-29", "2024-04-31", "2024-13-01", "2024-00-01", "2024-01-00",
      "2024-3-05", "2024-03-5", "202-03-05", "12024-03-05", "+12024-03-05", "-12024-03-05",
      "+100000-12-31", "-0001-03-05", "0000-03-05", "0001-01-01", "9999-12-31", "1582-10-10",
      "1969-12-31", "2024/03/05", "2024-03-05 00:00:00", "２０２４-03-05")),
    "yyyyMMdd" -> (variants("20240305") ++ Seq(
      "20240229", "20230229", "20241301", "2024030", "202403050", "+120240305", "00000101",
      "2024-03-05", "2024 305")),
    "dd/MM/yyyy" -> (variants("05/03/2024") ++ Seq(
      "29/02/2024", "29/02/2023", "31/04/2024", "5/3/2024", "05/03/24", "05-03-2024",
      "05/03/+12024", "32/01/2024", "00/01/2024")),
    "yyyy-MM-dd HH:mm:ss" -> (variants("2024-03-05 12:34:56") ++ Seq(
      "2024-03-10 02:30:00", "2024-11-03 01:30:00", "2011-12-30 12:00:00",
      "2024-04-07 01:45:00", "2024-10-06 02:15:00", "2024-03-05 24:00:00",
      "2024-03-05 23:60:00", "2024-03-05 23:59:60", "2024-03-05 1:2:3", "2024-03-05T12:34:56",
      "2024-03-05 12:34:56.0", "2024-03-05 12:34:56Z", "2024-03-05 12:34", "2024-03-05",
      "2024-03-05  12:34:56", "1969-12-31 23:59:59", "1883-11-18 12:00:00")),
    "yyyyMMddHHmmss" -> (variants("20240305123456") ++ Seq(
      "20240310023000", "20241103013000", "20240305240000", "2024030512345", "202403051234567",
      "19691231235959", "+1202403051234567")),
    "HH:mm" -> (variants("12:34") ++ Seq("00:00", "23:59", "24:00", "1:02", "12:60", "12:34:00")),
    "yyyy" -> (variants("2024") ++ Seq("0000", "202", "20240", "+20240", "-20240", "二〇二四")),
    "MM-dd" -> (variants("03-05") ++ Seq("02-29", "02-30", "13-01", "3-5")),
    "dd MM yyyy" -> (variants("05 03 2024") ++ Seq("29 02 2023", "05  03 2024", "05\t03 2024")),
    "MM/yyyy" -> (variants("03/2024") ++ Seq("00/2024", "13/2024", "3/2024")),
    "yyyy.MM.dd, HH_mm" -> (variants("2024.03.05, 12_34") ++ Seq(
      "2024.03.05,12_34", "2024.03.05, 12:34", "2024-03.05, 12_34")),
    "ss" -> (variants("07") ++ Seq("00", "59", "60", "7")))

  private lazy val formatRows: Seq[Seq[Any]] = formats.zipWithIndex.flatMap {
    case ((_, strings), k) =>
      (strings ++ Seq("", "abc", null)).map(s => Seq[Any](k, text(s))) :+
        Seq[Any](k, raw("2024", 0xff))
  }

  private val secondValues: Seq[Any] = {
    val random = new Random(20261226L)
    Seq(0L, 1L, -1L, 59L, -59L, 86399L, 86400L, -86400L, 1615705199L, 1615705200L, 1636264800L,
      1325239200L, 253402300799L, 253402300800L, -62135596800L, -62135596801L, -62198755200L,
      -12219292800L, -2717650800L, 9223372036854L, 9223372036855L, -9223372036855L,
      1000000000000L, -1000000000000L, Long.MaxValue, Long.MinValue) ++
      Seq.fill(40)(random.nextInt().toLong) ++ Seq.fill(20)(random.nextLong()) :+ null
  }

  private def createDateViews(): Unit = {
    val days: Seq[Any] = Seq(-106751000, -719528, -719162, -141427, -25567, -1, 0, 1, 15338,
      19792, 19793, 20030, 2932896, 106751000, null)
    val times: Seq[Any] = Seq(Long.MinValue, -62135596800000001L, -1000001L, -1000000L,
      -999999L, -1L, 0L, 1L, 999999L, 1000000L, 1615705200123456L, 1636264800999999L,
      253402300799999999L, Long.MaxValue, null)
    view("dt", Seq("d" -> DateType, "t" -> TimestampType, "n" -> TimestampNTZType),
      days.zip(times).map { case (d, t) => Seq(d, t, t) })
    view("dtbad", Seq("d" -> DateType), Seq(Seq(Int.MaxValue), Seq(Int.MinValue)))
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    view("cs", Seq("s" -> StringType), castValues.map(Seq(_)))
    view("cs1", Seq("s" -> StringType), castValues.map(Seq(_)), partitions = 1)
    view("tm", Seq("s" -> StringType), timeOnly.map(s => Seq(text(s))))
    view("pf", Seq("k" -> IntegerType, "s" -> StringType), formatRows)
    view("pf1", Seq("k" -> IntegerType, "s" -> StringType), formatRows, partitions = 1)
    view("secs", Seq("l" -> LongType), secondValues.map(Seq(_)))
    view("one", Seq("s" -> StringType, "f" -> StringType, "l" -> LongType),
      Seq(Seq(text("2024-01-02 03:04:05"), text("yyyy-MM-dd HH:mm:ss"), 0L)), partitions = 1)
    view("big", Seq("s" -> StringType),
      Seq("+300000-01-01", "+999999-12-31", "-300000-01-01").map(s => Seq(text(s))))
    createDateViews()
  }

  // Lấy id theo điều kiện bằng Spark.
  private def badIds(from: String, condition: String, confs: (String, String)*): Seq[Long] = {
    val off = confs :+ (NativeEngineConf.ENABLED.key -> "false")
    val ids = withSQLConf(off: _*) {
      spark.sql(s"select id from $from where $condition order by id").collect()
        .map(_.getLong(0)).toSeq
    }
    assert(ids.nonEmpty, s"không có dòng nào: $from, $condition")
    ids
  }

  // Lấy tối đa n phần tử rải đều để giới hạn số câu lỗi.
  private def spread(ids: Seq[Long], n: Int): Seq[Long] =
    if (ids.size <= n) ids else (0 until n).map(i => ids(i * ids.size / n))

  // CAST STRING sang TIMESTAMP, TIMESTAMP_NTZ.

  private val tryCastQuery: String =
    "select id, try_cast(s as timestamp) as a, try_cast(s as timestamp_ntz) as b from cs"

  private val legacyCastQuery: String =
    "select id, cast(s as timestamp) as a, cast(s as timestamp_ntz) as b from cs"

  zones.foreach { zone =>
    test(s"CAST chuỗi sang TIMESTAMP, TIMESTAMP_NTZ trả null khi sai, múi giờ $zone") {
      checkNative(legacyCastQuery, ansi(false), tz(zone))
      checkNative(tryCastQuery, ansi(false), tz(zone))
      checkNative(tryCastQuery, ansi(true), tz(zone))
    }

    test(s"CAST chuỗi hợp lệ, chế độ ANSI, múi giờ $zone") {
      Seq("timestamp", "timestamp_ntz").foreach { dataType =>
        val bad = badIds("cs", s"s is not null and try_cast(s as $dataType) is null", tz(zone))
        checkNative(s"select id, cast(s as $dataType) as r from cs " +
          s"where id not in (${bad.mkString(", ")})", ansi(true), tz(zone))
      }
    }
  }

  policies.foreach { name =>
    test(s"CAST chuỗi sang thời gian không phụ thuộc timeParserPolicy $name") {
      checkNative(legacyCastQuery, ansi(false), policy(name), tz("America/New_York"))
      checkNative(tryCastQuery, ansi(true), policy(name), tz("America/New_York"))
    }
  }

  Seq("timestamp" -> 90, "timestamp_ntz" -> 30).foreach { case (dataType, limit) =>
    test(s"CAST chuỗi sai sang $dataType báo lỗi từng dòng, chế độ ANSI") {
      val zone = tz("America/New_York")
      val bad = badIds("cs", s"s is not null and try_cast(s as $dataType) is null", zone)
      spread(bad, limit).foreach { id =>
        checkNativeFails(s"select id, cast(s as $dataType) as r from cs where id = $id",
          "CAST_INVALID_INPUT", ansi(true), zone)
      }
    }
  }

  // Chuỗi chỉ có giờ lấy ngày hiện tại nên chỉ so phần giờ.

  private def timeParts(expr: String): String =
    s"hour($expr) as h, minute($expr) as m, extract(second from $expr) as x"

  Seq("UTC", "Asia/Ho_Chi_Minh", "America/New_York").foreach { zone =>
    test(s"CAST chuỗi chỉ có giờ sang TIMESTAMP, TIMESTAMP_NTZ, múi giờ $zone") {
      Seq(true, false).foreach { mode =>
        checkNative(s"select id, ${timeParts("cast(s as timestamp)")} from tm",
          ansi(mode), tz(zone))
        checkNative("select id, try_cast(s as timestamp_ntz) as r from tm", ansi(mode), tz(zone))
      }
      checkNative("select id, cast(s as timestamp_ntz) as r from tm", ansi(false), tz(zone))
    }
  }

  test("CAST chuỗi chỉ có giờ sang TIMESTAMP_NTZ báo lỗi, chế độ ANSI") {
    Seq(0, 6, 12).foreach { id =>
      checkNativeFails(s"select id, cast(s as timestamp_ntz) as r from tm where id = $id",
        "CAST_INVALID_INPUT", ansi(true))
    }
  }

  // Hàm có định dạng.

  private def parseColumns(pattern: String, withTry: Boolean): String = {
    val columns = Seq(
      s"to_timestamp(s, '$pattern') as a",
      s"to_timestamp_ntz(s, '$pattern') as b",
      s"to_date(s, '$pattern') as c",
      s"unix_timestamp(s, '$pattern') as e",
      s"to_unix_timestamp(s, '$pattern') as g") ++
      (if (withTry) Seq(s"try_to_timestamp(s, '$pattern') as t") else Nil)
    columns.mkString(", ")
  }

  private def badFormatIds(k: Int, zone: String): Seq[Long] = badIds("pf",
    s"k = $k and s is not null and try_to_timestamp(s, '${formats(k)._1}') is null",
    policy("CORRECTED"), tz(zone))

  private def parseQuery(k: Int, withTry: Boolean, extra: String = ""): String =
    s"select id, ${parseColumns(formats(k)._1, withTry)} from pf where k = $k$extra"

  Seq("UTC", "America/New_York", "Australia/Lord_Howe", "Pacific/Apia").foreach { zone =>
    test(s"phân tích theo định dạng trả null khi sai, CORRECTED, múi giờ $zone") {
      formats.indices.foreach { k =>
        checkNative(parseQuery(k, withTry = true), ansi(false), policy("CORRECTED"), tz(zone))
      }
    }
  }

  Seq("Asia/Ho_Chi_Minh", "America/New_York").foreach { zone =>
    test(s"phân tích theo định dạng chuỗi hợp lệ, chế độ ANSI, múi giờ $zone") {
      formats.indices.foreach { k =>
        val good = s" and id not in (${badFormatIds(k, zone).mkString(", ")})"
        checkNative(parseQuery(k, withTry = true, good),
          ansi(true), policy("CORRECTED"), tz(zone))
        checkNative(parseQuery(k, withTry = false, good),
          ansi(true), policy("EXCEPTION"), tz(zone))
      }
    }
  }

  private val parseFunctions: Seq[String] =
    Seq("to_timestamp", "to_date", "unix_timestamp", "to_timestamp_ntz", "to_unix_timestamp")

  // Điều kiện lỗi để trống vì tuỳ chuỗi, khung đã so đúng lỗi với Spark.
  private def failsFormat(k: Int, id: Long, function: String, name: String): Unit =
    checkNativeFails(s"select id, $function(s, '${formats(k)._1}') as r from pf where id = $id",
      "", ansi(true), policy(name), tz("America/New_York"))

  test("phân tích theo định dạng báo lỗi, ANSI với timeParserPolicy EXCEPTION") {
    formats.indices.foreach { k =>
      spread(badFormatIds(k, "America/New_York"), 7).zipWithIndex.foreach { case (id, i) =>
        failsFormat(k, id, parseFunctions(i % parseFunctions.size), "EXCEPTION")
      }
    }
  }

  test("phân tích theo định dạng báo lỗi, ANSI với timeParserPolicy CORRECTED") {
    formats.indices.foreach { k =>
      spread(badFormatIds(k, "America/New_York").reverse, 2).foreach { id =>
        failsFormat(k, id, parseFunctions(k % parseFunctions.size), "CORRECTED")
      }
    }
  }

  test("unix_timestamp không ghi định dạng dùng định dạng mặc định") {
    checkNative("select id, unix_timestamp(s) as a, to_unix_timestamp(s) as b from pf",
      ansi(false), policy("CORRECTED"), tz("America/New_York"))
  }

  test("to_timestamp, to_date không định dạng chạy như CAST") {
    checkNative("select id, to_timestamp(s) as a, to_timestamp_ntz(s) as b, to_date(s) as c, " +
      "try_to_timestamp(s) as e from cs", ansi(false), tz("America/New_York"))
  }

  // unix_timestamp trên DATE, TIMESTAMP và from_unixtime.

  private val dateUnixQuery: String =
    "select id, unix_timestamp(d) as a, to_unix_timestamp(d) as b, unix_timestamp(t) as c, " +
      "to_unix_timestamp(t) as e, unix_timestamp(n) as f, to_unix_timestamp(n) as g, " +
      "unix_timestamp(d, 'yyyy') as h from dt"

  zones.foreach { zone =>
    test(s"unix_timestamp trên DATE, TIMESTAMP, TIMESTAMP_NTZ, múi giờ $zone") {
      policies.foreach { name =>
        withEachAnsiMode {
          checkNative(dateUnixQuery, policy(name), tz(zone))
        }
      }
    }
  }

  private val outputPatterns: Seq[String] = Seq(
    "yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd", "yyyyMMddHHmmss", "dd/MM/yyyy HH.mm", "yyyy",
    "ss_mm_HH", "MM, dd", "HH:mm")

  private def fromUnixQuery: String = {
    val columns = outputPatterns.zipWithIndex.map { case (p, i) =>
      s"from_unixtime(l, '$p') as c$i"
    }
    s"select id, from_unixtime(l) as d, ${columns.mkString(", ")} from secs"
  }

  zones.foreach { zone =>
    test(s"from_unixtime với định dạng hằng, múi giờ $zone") {
      Seq("EXCEPTION", "CORRECTED").foreach { name =>
        withEachAnsiMode {
          checkNative(fromUnixQuery, policy(name), tz(zone))
        }
      }
    }
  }

  // Lỗi số học không thuộc hệ lỗi của Spark nên khung chung không so được.

  private def arithmeticError(
      query: String, engine: Boolean, confs: Seq[(String, String)]): SparkPlan = {
    val all = confs :+ (NativeEngineConf.ENABLED.key -> engine.toString)
    withSQLConf(all: _*) {
      val df = spark.sql(query)
      val error = intercept[Throwable](df.collect())
      val causes = Iterator.iterate(error)(_.getCause).takeWhile(_ != null).take(20).toSeq
      assert(causes.exists(_.isInstanceOf[ArithmeticException]),
        s"engine=$engine, câu $query không báo lỗi số học: $error")
      df.queryExecution.executedPlan
    }
  }

  private def checkArithmetic(query: String, confs: (String, String)*): Unit = {
    arithmeticError(query, engine = false, confs)
    val plan = arithmeticError(query, engine = true, confs)
    assert(nativePlans(plan).nonEmpty, s"Câu truy vấn chạy hoàn toàn bằng Spark: $query\n$plan")
  }

  test("năm quá lớn khi phân tích theo định dạng báo lỗi số học") {
    Seq(false -> "CORRECTED", true -> "CORRECTED", true -> "EXCEPTION").foreach {
      case (mode, name) =>
        (0 until 3).foreach { id =>
          parseFunctions.foreach { function =>
            // Đủ cả ba năm cho to_timestamp, các hàm khác chỉ cần một năm.
            if (id == 0 || function == "to_timestamp") {
              checkArithmetic(s"select id, $function(s, 'yyyy-MM-dd') as r from big " +
                s"where id = $id", ansi(mode), policy(name))
            }
          }
        }
    }
  }

  test("unix_timestamp của DATE quá lớn báo lỗi số học") {
    Seq(0, 1).foreach { id =>
      Seq(true, false).foreach { mode =>
        checkArithmetic(s"select id, unix_timestamp(d) as r from dtbad where id = $id",
          ansi(mode))
      }
    }
  }

  // Cách chạy khác.

  Seq(
    "tắt whole stage codegen" -> noWholeStage,
    "batch 7 dòng" -> batch(7)
  ).foreach { case (label, conf) =>
    test(s"chuỗi và thời gian khi $label") {
      val zone = tz("America/New_York")
      checkNative(tryCastQuery, conf, zone, ansi(true))
      checkNative(legacyCastQuery, conf, zone, ansi(false))
      formats.indices.foreach { k =>
        checkNative(parseQuery(k, withTry = true), conf, zone, ansi(false), policy("CORRECTED"))
      }
      checkNative(dateUnixQuery, conf, zone)
      checkNative(fromUnixQuery, conf, zone, policy("CORRECTED"))
    }

    test(s"lỗi đầu tiên theo thứ tự dòng khi $label") {
      checkNativeFails("select id, cast(s as timestamp) as r from cs1",
        "CAST_INVALID_INPUT", conf, ansi(true))
      checkNativeFails("select id, to_timestamp(s, 'yyyy-MM-dd') as r from pf1 where k = 0",
        "", conf, ansi(true), policy("CORRECTED"))
    }
  }

  test("CAST và phân tích theo định dạng trong Filter và nhánh điều kiện") {
    val confs = Seq(ansi(true), policy("CORRECTED"), tz("America/New_York"))
    checkNative("select id from cs where try_cast(s as timestamp) > " +
      "timestamp'2000-01-01 00:00:00'", confs: _*)
    // Nhánh không được chọn không được báo lỗi.
    checkNative("select id, if(k = 0 and length(s) = 10 and s like '2024-03-0_', " +
      "to_timestamp(s, 'yyyy-MM-dd'), null) as r from pf", confs: _*)
    checkNative("select id, case when try_cast(s as timestamp) is null then null " +
      "else cast(s as timestamp) end as r from cs", confs: _*)
  }

  // Những thứ phải quay về Spark.

  private val oneColumns: Seq[String] = Seq(
    "to_timestamp(s, 'yyyy-MM-dd HH:mm:ss')", "to_timestamp_ntz(s, 'yyyy-MM-dd HH:mm:ss')",
    "to_date(s, 'yyyy-MM-dd HH:mm:ss')", "unix_timestamp(s, 'yyyy-MM-dd HH:mm:ss')",
    "to_unix_timestamp(s, 'yyyy-MM-dd HH:mm:ss')",
    "try_to_timestamp(s, 'yyyy-MM-dd HH:mm:ss')")

  Seq(true, false).foreach { mode =>
    test(s"phân tích theo định dạng, ANSI $mode: LEGACY để Spark, EXCEPTION chạy bằng Rust") {
      oneColumns.foreach { expr =>
        val query = s"select id, $expr as r from one"
        checkFallback(query, FallbackReason.EXPRESSION, ansi(mode), policy("LEGACY"))
        checkNative(query, ansi(mode), policy("EXCEPTION"))
      }
    }
  }

  Seq(
    "to_timestamp(s, 'yyyy-MM-MM')",
    "to_timestamp(s, f)",
    "to_date(s, f)",
    "unix_timestamp(s, f)",
    "unix_timestamp(s, 'yyyy yyyy')",
    "from_unixtime(l, f)"
  ).foreach { expr =>
    test(s"quay về Spark với định dạng chưa hỗ trợ: $expr") {
      checkFallback(s"select id, $expr as r from one", FallbackReason.EXPRESSION,
        ansi(false), policy("CORRECTED"))
    }
  }

  Seq(
    "to_timestamp(s, 'yy-MM-dd HH:mm:ss')",
    "to_timestamp(s, 'yyyy-MM-dd HH:mm:ss.SSS')",
    "to_timestamp(s, \"yyyy-MM-dd'T'HH:mm:ss\")",
    "from_unixtime(l, 'yy-MM-dd')",
    "from_unixtime(l, 'yyyy-MM-dd HH:mm:ss.SSS')"
  ).foreach { expr =>
    test(s"mẫu có phần lẻ giây, chữ cố định và năm hai chữ số: $expr") {
      checkNative(s"select id, $expr as r from one", ansi(false), policy("CORRECTED"))
    }
  }

  test("quay về Spark khi from_unixtime chạy với timeParserPolicy LEGACY") {
    Seq("from_unixtime(l)", "from_unixtime(l, 'yyyy-MM-dd')").foreach { expr =>
      checkFallback(s"select id, $expr as r from one", FallbackReason.EXPRESSION,
        policy("LEGACY"))
    }
  }
}
