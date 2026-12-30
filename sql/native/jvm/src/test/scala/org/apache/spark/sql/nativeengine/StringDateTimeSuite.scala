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

import java.time.{Instant, LocalDate}

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.optimizer.{CollapseProject, LikeSimplification}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/** Chuỗi, ngày và giờ đi qua engine trong các câu truy vấn thực tế phải giống Spark. */
class StringDateTimeSuite extends NativeEngineTestBase {

  // Ngày giờ lấy ra dạng java.time để không bị đổi lịch với năm cổ.
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.DATETIME_JAVA8API_ENABLED.key, "true")
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")
    .set(SQLConf.TIME_TYPE_ENABLED.key, "true")

  private def ansi(enabled: Boolean): (String, String) =
    SQLConf.ANSI_ENABLED.key -> enabled.toString

  private def zone(id: String): (String, String) = SQLConf.SESSION_LOCAL_TIMEZONE.key -> id

  private val noWholeStage: (String, String) = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  private def maxBytes(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_BYTES_PER_BATCH.key -> size.toString

  // Giữ tầng Project dưới Aggregate để biểu thức được tính bên trong đoạn Rust.
  private val keepProject: (String, String) =
    SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> CollapseProject.ruleName

  /** Lấy dòng dạng trong của Spark để giữ đúng từng byte, kể cả chuỗi không hợp lệ UTF-8. */
  private def source(query: String): (Seq[InternalRow], StructType) =
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      val df = spark.sql(query)
      (df.queryExecution.toRdd.map(_.copy()).collect().toSeq, df.schema)
    }

  private def sqlView(name: String, query: String, partitions: Int = 2): Unit = {
    val (rows, schema) = source(query)
    spark.internalCreateDataFrame(spark.sparkContext.parallelize(rows, partitions), schema)
      .createOrReplaceTempView(name)
  }

  private def rowView(
      name: String, columns: Seq[(String, DataType)], rows: Seq[Seq[Any]],
      partitions: Int = 2): Unit = {
    val schema = StructType(StructField("id", LongType, nullable = false) +:
      columns.map { case (column, dataType) => StructField(column, dataType) })
    val data = rows.zipWithIndex.map { case (cells, id) => Row.fromSeq(id.toLong +: cells) }
    spark.createDataFrame(spark.sparkContext.parallelize(data, partitions), schema)
      .createOrReplaceTempView(name)
  }

  private def quoted(value: String): String =
    Option(value).map(v => s"'$v'").getOrElse("cast(null as string)")

  // Thời điểm UTC quanh lúc đổi giờ, trước 1900 và trước 1582.
  private val instants: Seq[String] = Seq(
    "1500-03-01 12:00:00.000001", "1582-10-10 00:00:00", "1582-10-15 00:00:00",
    "1883-11-18 19:59:59.999999", "1883-11-18 20:00:00", "1899-12-31 23:59:59.999999",
    "1969-12-31 23:59:59.999999", "1972-01-07 00:44:29", "1972-01-07 00:44:30",
    "2024-01-01 00:00:00", "2024-03-10 09:59:59.999999", "2024-03-10 10:00:00",
    "2024-11-03 08:30:00", "2024-11-03 09:30:00", null)

  private val locals: Seq[String] = Seq(
    "1500-03-01 12:00:00.000001", "1582-10-10 00:00:00", "1582-10-15 00:00:00",
    "1883-11-18 12:07:02", "1883-11-18 12:00:00", "1899-12-31 23:59:59.999999",
    "1969-12-31 23:59:59.999999", "1972-01-07 00:00:00", "1972-01-07 00:44:30",
    "2024-01-01 00:00:00", "2024-03-10 02:30:00", "2024-03-10 03:00:00",
    "2024-11-03 01:00:00", "2024-11-03 01:30:00", null)

  private def createTimeViews(): Unit = {
    val size = instants.size
    val values = (0 until size).map { i =>
      val j = if (i % 3 == 0) i else (i + 1) % size
      val k = if (i % 2 == 0) i else (i + 4) % size
      val utc = Seq(instants(i), instants(j)).map(v => quoted(Option(v).map(_ + "Z").orNull))
      val local = Seq(locals(i), locals(k)).map(quoted)
      s"($i, ${(utc ++ local).mkString(", ")})"
    }.mkString(", ")
    sqlView("tz",
      "select cast(id as bigint) as id, cast(a as timestamp) as a, cast(b as timestamp) as b, " +
        "cast(n as timestamp_ntz) as n, cast(m as timestamp_ntz) as m " +
        s"from values $values as v(id, a, b, n, m)", 3)
  }

  private def createMixedViews(): Unit = {
    val days = Seq("1500-03-01", "1582-10-15", "1899-12-31", "2024-03-09", "2024-03-10",
      "2024-03-11", "2024-11-03", null)
    val times = Seq("1500-03-01 00:00:00", "1582-10-15 12:00:00", "1899-12-31 00:00:00",
      "2024-03-10 00:00:00", "2024-03-10 03:00:00", null, "2024-11-03 01:30:00",
      "2024-11-03 00:00:00")
    val values = days.indices.map { i =>
      s"($i, ${quoted(days(i))}, ${quoted(times(i))}, ${quoted(times((i + 3) % times.size))}, " +
        s"${quoted(days((i + 5) % days.size))})"
    }.mkString(", ")
    sqlView("cmp",
      "select cast(id as bigint) as id, cast(d as date) as d, cast(t as timestamp) as ts, " +
        "cast(x as timestamp_ntz) as n, cast(s as string) as s " +
        s"from values $values as v(id, d, t, x, s)")

    sqlView("fn",
      """select * from values
        |  (1L, 'abc', 'x', date'2024-01-01', date'2023-12-31', timestamp'2024-03-10 01:00:00'),
        |  (2L, 'abXc', '', date'2000-02-29', date'2000-03-01', timestamp'1899-01-01 00:00:00'),
        |  (3L, '', null, date'1582-10-15', null, timestamp'2024-11-03 01:30:00'),
        |  (4L, '2024-05-06', 'b', date'9999-01-01', date'1970-01-01', null),
        |  (5L, null, 'abc', null, date'2024-01-01', timestamp'1970-01-01 00:00:00')
        |as v(id, s, t, d, d2, ts)""".stripMargin)
  }

  private val hexStrings: Seq[String] = Seq(
    "", "00", "6100", "610062", "61", "80", "c3", "c328", "c0af", "eda080", "ff", "f09f9880")

  private def createByteViews(): Unit = {
    val literals = hexStrings.map(h => s"cast(X'$h' as string)") :+ "cast(null as string)"
    val inline = literals.zipWithIndex.map { case (v, i) => s"($i, $v)" }.mkString(", ")
    val cte = s"with v as (select * from values $inline as t(i, s)) "
    sqlView("bytes", cte + "select cast(i as bigint) as id, s from v")
    sqlView("bytepairs", cte +
      s"select cast(x.i * ${literals.size} + y.i as bigint) as id, x.s as a, y.s as b " +
      "from v as x cross join v as y", 3)
  }

  // Một chuỗi 5 MB và 60 chuỗi 100 KB, mỗi chuỗi có nội dung lệch nhau để lộ lỗi offset.
  private def text(length: Int, seed: Int): String =
    new String(Array.tabulate(length)(i => ('a' + (i + i / 997 + seed) % 26).toChar))

  private def createBigView(): Unit = {
    val small = 100 * 1024
    val rows = Seq[Any](text(5 * 1024 * 1024, 0), "z") +: (1 to 66).map { i =>
      val a: String = if (i > 60) { if (i % 2 == 0) "" else null } else text(small, i)
      val b: String = if (i % 3 == 0) null else if (i % 3 == 1) "" else s"ngắn $i"
      Seq[Any](a, b)
    }
    rowView("big", Seq("a" -> StringType, "b" -> StringType), rows)
  }

  private def createCollationViews(): Unit = {
    val strings = "values (1L, 'a', 'A'), (2L, 'B', 'b'), (3L, null, 'a'), (4L, 'A', null)"
    sqlView("coll",
      "select id, s, cast(c as string collate utf8_lcase) as c " +
        s"from $strings as t(id, s, c)")
    sqlView("plain", s"select id, s from $strings as t(id, s, c)")
  }

  private def createGroupView(): Unit = {
    val words = Seq("alpha", "mike", "zulu", "", null, "Zulu", "đà nẵng")
    val rows = (0 until 200).map { i =>
      val d: Any = if (i % 11 == 0) null else LocalDate.of(2024, 1, 1).plusDays(i % 17)
      val d2: Any = if (i % 7 == 0) null else LocalDate.of(2024, 1, 1).plusDays(i * 5 % 23)
      Seq[Any](words(i % words.size), d, d2)
    }
    rowView("grp", Seq("s" -> StringType, "d" -> DateType, "d2" -> DateType), rows, 4)
  }

  // Số tiền là bội của 0.25 nên tổng double không phụ thuộc thứ tự cộng.
  private def createTransactions(): Unit = {
    val start = Instant.parse("2023-11-01T00:00:00Z")
    val rows = (0 until 2000).map { i =>
      val created = start.plusSeconds(i * 13751L % (420L * 86400))
      val category: String = if (i % 19 == 0) null else Seq("A", "B", "C", "D", "")(i % 5)
      val status = Seq("OK", "PENDING", "FAIL", "CANCEL")(i * 7 % 4)
      val amount: Any = if (i % 37 == 0) null else (i * 31 % 1000) * 0.25
      val note: String = if (i % 3 == 0) null else if (i % 10 == 1) "" else s"ghi chú ${i % 50}"
      Seq[Any](created, category, status, amount, 1 + i % 10, note)
    }
    rowView("txn", Seq("created" -> TimestampType, "category" -> StringType,
      "status" -> StringType, "amount" -> DoubleType, "qty" -> IntegerType,
      "note" -> StringType), rows, 4)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    createTimeViews()
    createMixedViews()
    createByteViews()
    createBigView()
    createCollationViews()
    createGroupView()
    createTransactions()
  }

  // 1. Múi giờ phiên.

  // Africa/Monrovia và offset +05:30:15 có phần lẻ giây.
  private val zones = Seq("UTC", "Asia/Ho_Chi_Minh", "America/Los_Angeles", "Asia/Kolkata",
    "+05:30", "+05:30:15", "Africa/Monrovia")

  private val gap = "timestamp'2024-03-10 02:30:00'"
  private val overlap = "timestamp'2024-11-03 01:30:00'"
  private val old = "timestamp'1899-12-31 23:59:59.999999'"
  private val julian = "timestamp'1500-03-01 12:00:00.000001'"
  private val gapNtz = "timestamp_ntz'2024-03-10 02:30:00'"
  private val oldNtz = "timestamp_ntz'1883-11-18 12:07:02'"

  private val manyTimes: String =
    (1 to 12).map(i => f"timestamp'2024-$i%02d-01 00:00:00'").mkString(", ")

  private val zoneProject: String =
    s"""select id, a, n, a = b as r0, a < $gap as r1, a >= $overlap as r2, a <=> $old as r3,
       |  n < $gapNtz as r4, n = $oldNtz as r5,
       |  case when a >= $gap then a when n < $gapNtz then b else $julian end as r6,
       |  coalesce(a, b, $old) as r7, coalesce(n, m, $oldNtz) as r8,
       |  a in ($gap, $overlap, $old, $julian) as r9, n in ($gapNtz, $oldNtz) as r10,
       |  a in ($manyTimes, $old) as r11, if(n > m, n, m) as r12
       |from tz""".stripMargin

  for (id <- zones) {
    test(s"timestamp và timestamp_ntz trong Project và Filter, múi giờ $id") {
      checkNative(zoneProject, zone(id))
      checkNative(s"select * from tz where a >= $gap or a < $old or a in ($julian, $overlap)",
        zone(id), noWholeStage)
      checkNative(s"select * from tz where n between $oldNtz and $gapNtz and a is not null " +
        s"or coalesce(n, m) < ${julian.replace("timestamp", "timestamp_ntz")}",
        zone(id), batch(2))
      // Bộ tối ưu đổi CAST sang date trong phép so sánh thành khoảng thời điểm.
      checkNative("select id, cast(a as date) = date'2024-03-10' as r0, " +
        "cast(a as date) < date'1582-10-15' as r1, cast(n as date) >= date'1899-12-31' as r2, " +
        "cast(a as date) > date'2024-11-02' as r3 from tz", zone(id))
    }
  }

  test("đổi múi giờ phiên giữa hai lần chạy cùng một view") {
    val query = s"select id from tz where a >= $gap or cast(a as date) = date'1969-12-31'"
    def ids(id: String): Seq[Long] =
      withSQLConf(NativeEngineConf.ENABLED.key -> "false", zone(id)) {
        spark.sql(query).collect().map(_.getLong(0)).toSeq.sorted
      }
    assert(ids("Asia/Ho_Chi_Minh") != ids("America/Los_Angeles"))
    Seq("UTC", "Asia/Ho_Chi_Minh", "America/Los_Angeles", "UTC").foreach { id =>
      checkNative(query, zone(id))
    }
    checkNative(zoneProject, zone("Asia/Kolkata"))
    checkNative(zoneProject, zone("America/Los_Angeles"))
  }

  // 2. So sánh khác kiểu.

  test("so sánh hai cột khác kiểu ngày giờ hoặc chuỗi chạy bằng Rust, ANSI và LEGACY") {
    withEachAnsiMode {
      Seq("d = ts", "d < n", "ts = n", "ts <=> n", "cast(ts as date)", "cast(s as date) = d",
        "s = date'2024-03-10'", "coalesce(d, ts)").foreach { expr =>
        checkNative(s"select id, $expr as r from cmp")
      }
      Seq("d < ts", "ts >= n").foreach { condition =>
        checkNative(s"select * from cmp where $condition")
      }
    }
  }

  private val literalComparisons: Seq[String] = Seq(
    "d = timestamp'2024-03-10 00:00:00'", "d = timestamp'2024-03-10 12:00:00'",
    "d < timestamp'2024-03-10 12:00:00'", "d >= timestamp'2024-03-10 00:00:00'",
    "d <=> timestamp'2024-03-10 12:00:00'", "d > timestamp_ntz'2024-03-09 23:59:59'",
    "ts < date'2024-03-10'", "ts >= date'1582-10-15'", "n = date'2024-03-10'",
    "d > '2024-03-10'", "d <= '2024-3-1'", "ts <= '2024-03-10 02:30:00'",
    "n = '2024-03-10 00:00:00'", "ts < timestamp_ntz'2024-03-10 02:30:00'",
    "n < timestamp'2024-03-10 12:00:00'", "d in ('2024-03-10', '2024-11-03')")

  test("so sánh cột ngày giờ với hằng khác kiểu chạy bằng Rust, ANSI và LEGACY") {
    val columns = literalComparisons.zipWithIndex.map { case (e, i) => s"$e as r$i" }
    withEachAnsiMode {
      checkNative(s"select id, ${columns.mkString(", ")} from cmp")
      checkNative("select * from cmp where d >= timestamp'2024-03-10 12:00:00' " +
        "and ts < date'2024-11-04' or d = '1500-03-01'", noWholeStage, batch(3))
    }
  }

  test("DATE so với chuỗi hằng khi ép ngày sang chuỗi theo kiểu cũ, LEGACY") {
    val toText = "spark.sql.legacy.typeCoercion.datetimeToString.enabled" -> "true"
    checkNative("select id, d > '2024-03-10' as r0, d <= '2024-3-1' as r1, d = 'abc' as r2 " +
      "from cmp", ansi(false), toText)
  }

  test("NTZ so với thời điểm ở giờ lặp lại sau khi lùi đồng hồ chạy bằng Rust") {
    val losAngeles = zone("America/Los_Angeles")
    val later = "timestamp'2024-11-03 09:30:00Z'"
    checkNative(s"select id, n < $later as r from cmp", losAngeles)
    checkNative(s"select * from cmp where n >= $later", losAngeles)
    checkNative(s"select id, n < $later as r from cmp", zone("UTC"))
  }

  // 3. Hàm chuỗi và ngày giờ.

  private val supported: Seq[String] = Seq(
    "upper(s)", "lower(s)", "concat(s, t)", "concat(s, 'x')", "substring(s, 1, 2)", "length(s)",
    "s like 'abc%'", "s like '%c'", "s like '%b%'", "s like 'a_c'", "s like 'a%c'",
    "startswith(s, 'ab')", "endswith(s, 'c')", "contains(s, 'X')", "year(d)", "month(ts)",
    "date_add(d, 1)", "date_sub(d, 1)", "d + 1", "d - 1", "datediff(d, d2)", "last_day(d)",
    "date_trunc('month', ts)", "trunc(d, 'year')", "add_months(d, 1)",
    "regexp_replace(s, 'a', 'b')", "format_string('%s|%s', s, t)", "initcap(s)",
    "date_format(d, 'EEEE')")

  private val unsupported: Seq[String] = Seq(
    "spark_only(s)", "format_string('%.2f', cast(id as double))", "regexp_replace(s, '\\\\bab', 'b')")

  test("hàm chuỗi và ngày giờ đã hỗ trợ trong Project chạy bằng Rust, ANSI và LEGACY") {
    withEachAnsiMode {
      supported.foreach { expr =>
        checkNative(s"select id, $expr as r from fn")
      }
    }
  }

  test("hàm đã hỗ trợ trong Filter chạy bằng Rust") {
    Seq("s like 'abc%'", "length(s) > 1", "year(d) = 2024", "d + 1 > d2",
      "upper(s) = 'ABC'").foreach { condition =>
      checkNative(s"select * from fn where $condition")
    }
    checkNative("select * from fn where s like 'abc'",
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> LikeSimplification.ruleName)
  }

  test("hàm chưa hỗ trợ trong Project và Filter quay về Spark vì EXPRESSION") {
    registerSparkOnly()
    unsupported.foreach { expr =>
      checkFallback(s"select id, $expr as r from fn", FallbackReason.EXPRESSION)
    }
    Seq("spark_only(s) = 'Abc'",
      "regexp_replace(s, '\\\\bab', 'b') = 'bc'")
      .foreach { condition =>
        checkFallback(s"select * from fn where $condition", FallbackReason.EXPRESSION)
      }
  }

  test("đổi chuỗi hoặc thời điểm sang ngày chạy bằng Rust") {
    Seq("cast(s as date)", "to_date(s)", "cast(ts as date)", "to_date(ts)").foreach { expr =>
      checkNative(s"select id, $expr as r from fn", ansi(false))
    }
  }

  test("đổi chuỗi sang thời điểm chạy bằng Rust") {
    Seq("cast(s as timestamp)", "cast(s as timestamp_ntz)", "to_timestamp(s)").foreach { expr =>
      checkNative(s"select id, $expr as r from fn", ansi(false))
    }
  }

  test("hiệu hai ngày cho cột INTERVAL chạy bằng Rust") {
    checkNative("select id, d - d2 as r from fn")
  }

  test("hàm được tính sẵn hoặc được bộ tối ưu đổi thành phép so sánh thì chạy bằng Rust") {
    checkNative("select * from fn where s like 'abc'")
    checkNative("select * from fn where d < current_date()")
    checkNative("select * from fn where ts < current_timestamp() and d2 is not null")
    checkNative("select id, d < date_add(date'2024-01-01', 30) as r0, s = upper('abc') as r1, " +
      "s = concat('ab', 'c') as r2, year(date'2024-05-05') as r3 from fn")
    checkNative("select * from fn where to_date(ts) = date'2024-03-10'")
  }

  // 4. Chuỗi lớn.

  Seq(1024, 250000, 64 * 1024 * 1024).foreach { bytes =>
    test(s"chuỗi 5 MB và 100 KB nguyên vẹn sau CASE, COALESCE, filter, batch $bytes byte") {
      checkNative("select id, case when id % 2 = 0 then a else b end as r0, " +
        "coalesce(b, a) as r1 from big", maxBytes(bytes))
      checkNative("select * from big where a > b or b is null or a = ''", maxBytes(bytes))
    }
  }

  // 5. Byte của chuỗi qua engine. Lớp ngoài dùng hex để so đúng từng byte, không qua UTF-8.

  private val computedKeys: String =
    """with x as (
      |  select /*+ repartition(2) */ id, coalesce(a, b) as k, nullif(a, b) as m,
      |    case when a < b then a when a in (cast(X'80' as string), '') then b end as c
      |  from bytepairs)
      |""".stripMargin

  test("rỗng, byte 0 và UTF-8 không hợp lệ giữ đúng byte sau CASE, COALESCE, nullif") {
    val query = computedKeys + "select id, hex(k), hex(m), hex(c) from x order by k, m, c, id"
    checkNative(query)
    checkNative(query, batch(5), noWholeStage)
  }

  test("group by và distinct trên khoá chuỗi byte do Rust tính") {
    Seq("k", "m", "c").foreach { key =>
      checkNative(computedKeys +
        s"select hex($key), count(*), min(id), max(id) from x group by $key", batch(7))
    }
    checkNative(computedKeys + "select count(*) from (select distinct k, m, c from x)")
  }

  test("join bằng Spark trên khoá chuỗi byte do Rust tính") {
    val query =
      """with l as (select id, coalesce(nullif(a, ''), b) as k from bytepairs),
        |r as (select id as rid, case when s = '' then cast(null as string) else s end as k
        |  from bytes)
        |select l.id, r.rid from l left join r on l.k = r.k""".stripMargin
    checkNative(query)
    checkNative(query, SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1", batch(3))
  }

  // 6. Collation.

  test("cột utf8_binary trên view không có collation chạy bằng Rust") {
    checkNative("select id, s = 'a' as r0, coalesce(s, 'A') as r1 from plain")
    checkNative("select * from plain where s > 'A'")
  }

  test("view có một cột collation chạy bằng Rust") {
    // View từ RDD không cắt cột nên cột collation vẫn là đầu vào của toán tử.
    checkNative("select id as k, s from coll")
    checkNative("select id, s = 'a' as r from coll")
    checkNative("select * from coll where s = 'a'")
    checkNative("select id, c = 'a' as r from coll")
  }

  test("biểu thức có collation trên cột utf8_binary chạy bằng Rust") {
    Seq("s collate utf8_lcase = 'A'", "collate(s, 'unicode')", "s collate utf8_lcase",
      "case when id > 1 then s collate utf8_lcase else 'x' end").foreach { expr =>
      checkNative(s"select id, $expr as r from plain")
    }
    checkNative("select * from plain where s collate utf8_lcase = 'a'")
  }

  test("Parquet có cột collation đọc và lọc bằng Rust") {
    withTempPath { path =>
      spark.table("coll").write.parquet(path.getCanonicalPath)
      withView("coll_pq") {
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("coll_pq")
        checkNative("select id, s = 'a' as r, coalesce(s, 'z') as k from coll_pq")
        checkNative("select * from coll_pq where s = 'a'")
        checkNative("select id, c = 'a' as r from coll_pq")
      }
    }
  }

  // 7. Kiểu chưa hỗ trợ.

  Seq(
    "TIME" -> "time'12:34:56.123456'",
    "INTERVAL ngày" -> "interval '1 02:03:04' day to second",
    "INTERVAL tháng" -> "interval '1-2' year to month").foreach { case (name, value) =>
    test(s"cột $name đi qua engine") {
      sqlView("other_type", s"select * from values (1L, $value), (2L, null) as t(id, c)")
      checkNative("select * from other_type where id > 0")
      checkNative("select id as k, c from other_type")
    }
  }

  Seq(
    "INTERVAL lịch" -> "make_interval(1, 2, 3, 4)",
    "VARIANT" -> "parse_json('{\"a\": 1}')").foreach { case (name, value) =>
    test(s"cột $name giữ dưới dạng STRUCT") {
      sqlView("other_type", s"select * from values (1L, $value), (2L, null) as t(id, c)")
      checkNative("select * from other_type where id > 0")
      checkNative("select id as k, c from other_type")
    }
  }

  test("CHAR và VARCHAR ở chế độ mặc định và chế độ giữ kiểu") {
    withTable("char_t", "varchar_t") {
      spark.sql("create table char_t (id int, c char(5)) using parquet")
      spark.sql("create table varchar_t (id int, v varchar(5)) using parquet")
      spark.sql("insert into char_t values (1, 'ab'), (2, ''), (3, null)")
      spark.sql("insert into varchar_t values (1, 'ab'), (2, ''), (3, null)")

      checkNative("select id, v, v = 'ab' as r from varchar_t where id > 0")
      // Spark thêm biểu thức đệm khoảng trắng khi đọc CHAR
      checkNative("select * from char_t where id > 0")
      checkNative("select * from char_t where id > 0",
        SQLConf.READ_SIDE_CHAR_PADDING.key -> "false")

      val preserve = SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true"
      checkFallback("select * from varchar_t where id > 0", FallbackReason.DATA_TYPE, preserve)
      checkFallback("select * from char_t where id > 0", FallbackReason.DATA_TYPE, preserve)
    }
  }

  // 8. Parquet.

  Seq(true, false).foreach { vectorized =>
    test(s"đọc Parquet phân vùng theo ngày rồi lọc bằng Rust, vectorized=$vectorized") {
      val rows = (0 until 120).map { i =>
        val s: String = if (i % 9 == 0) null else if (i % 9 == 1) "" else s"dòng $i"
        val bin: Array[Byte] = if (i % 8 == 0) null else Array.fill(i % 5)((i * 37).toByte)
        val d: Any = if (i % 10 == 0) null else LocalDate.of(1500, 1, 1).plusDays(i * 1777L)
        val ts: Any = if (i % 11 == 0) null
          else Instant.parse("1800-01-01T00:00:00Z").plusSeconds(i * 70000000L + i)
        val p: Any = if (i % 13 == 0) null else LocalDate.of(2024, 1, 1 + i % 4)
        Seq[Any](s, bin, d, ts, p)
      }
      rowView("pq_src", Seq("s" -> StringType, "bin" -> BinaryType, "d" -> DateType,
        "ts" -> TimestampType, "p" -> DateType), rows)
      withTempPath { path =>
        spark.table("pq_src").write.partitionBy("p").parquet(path.getCanonicalPath)
        withView("pq") {
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("pq")
          val reader = SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized.toString
          checkNative("select * from pq where p >= date'2024-01-02' and d < date'2000-01-01' " +
            "or p is null", reader)
          checkNative("select id, coalesce(s, 'trống') as s, if(bin > X'', bin, null) as bin, " +
            "case when d < date'1582-10-15' then d else p end as d, ts, p from pq " +
            "where ts >= timestamp'1899-01-01 00:00:00' or s = ''", reader, batch(11))
          checkNative("select id, ts < date'1900-01-01' as r, d, s, bin from pq " +
            "where s is not null", reader, zone("Asia/Kolkata"))
        }
      }
    }
  }

  // 9. AQE và shuffle.

  Seq(true, false).foreach { aqe =>
    test(s"group by, distinct và order by trên kết quả của Rust, AQE=$aqe") {
      val conf = SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString
      val keys =
        """with x as (
          |  select /*+ repartition(3) */ id, if(d < d2, d, d2) as m,
          |    case when s > 'm' then s when s = '' then 'rỗng' else coalesce(s, 'thiếu') end as k
          |  from grp)
          |""".stripMargin
      checkNative(keys + "select k, count(*), sum(id), min(m) from x group by k", conf)
      checkNative(keys + "select distinct k, m from x", conf)
      checkNative("select id, coalesce(d, d2) as k from grp order by k desc, id", conf)
    }
  }

  // 10. Báo cáo giao dịch.

  private def report(extra: String): String =
    s"""with f as (
       |  select
       |    case when category in ('A', 'B') then 'chính'
       |      when amount * qty > 500 then 'lớn'
       |      else coalesce(nullif(category, ''), 'khác') end as grp
       |    , $extra as status
       |    , amount * qty as total
       |    , qty
       |    , note
       |  from txn
       |  where created >= timestamp'2024-01-01 00:00:00'
       |    and created < timestamp'2024-07-01 00:00:00'
       |    and status in ('OK', 'PENDING')
       |)
       |select grp, status, count(*) as n, count(note) as notes, sum(total) as total
       |  , avg(total) as mean, max(qty) as top_qty, min(note) as first_note
       |from f
       |group by grp, status
       |having count(*) > 5
       |order by grp, status""".stripMargin

  test("báo cáo giao dịch theo khoảng ngày, IN, CASE và group by, ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative(report("status"))
      checkNative(report("status"), keepProject)
      checkNative(report("status"), keepProject, noWholeStage, batch(64),
        zone("Asia/Ho_Chi_Minh"))
      checkNative(report("lower(status)"), keepProject)
    }
  }

  test("báo cáo giao dịch có hàm chưa hỗ trợ chỉ quay về Spark một phần, ANSI và LEGACY") {
    registerSparkOnly()
    withEachAnsiMode {
      checkPartlyNative(report("spark_only(status)"), FallbackReason.EXPRESSION, keepProject)
    }
  }
}
