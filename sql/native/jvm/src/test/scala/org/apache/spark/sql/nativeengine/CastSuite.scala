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

import java.lang.{Double => JDouble, Float => JFloat}
import java.time.{Instant, LocalDate, LocalDateTime}

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.optimizer.UnwrapCastInBinaryComparison
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/** CAST phải giống Spark từng bit và từng lỗi, cặp chưa hỗ trợ phải quay về Spark. */
class CastSuite extends NativeEngineTestBase {

  private case class Source(name: String, dataType: DataType, values: Seq[Any])

  // Biên của từng kiểu số nguyên, xếp từ hẹp đến rộng.
  private val bounds: Seq[(String, Long, Long)] = Seq(
    ("tinyint", Byte.MinValue.toLong, Byte.MaxValue.toLong),
    ("smallint", Short.MinValue.toLong, Short.MaxValue.toLong),
    ("int", Int.MinValue.toLong, Int.MaxValue.toLong),
    ("bigint", Long.MinValue, Long.MaxValue))

  private val integralNames: Seq[String] = bounds.map(_._1)

  // Các số mà đổi sang số thực phải làm tròn, gồm cả điểm giữa của hai float liền kề.
  private val roundingLongs: Seq[Long] = {
    val positive = Seq(
      (1L << 24), (1L << 24) + 1, (1L << 24) + 3, (1L << 25) + 2, (1L << 25) + 6,
      (1L << 53), (1L << 53) + 1, (1L << 53) + 3, (1L << 54) + 2, (1L << 54) + 6,
      (1L << 60) + (1L << 36), (1L << 60) + (1L << 36) + 1, (1L << 60) + (1L << 36) - 1,
      (1L << 60) + 3 * (1L << 36), (1L << 60) + 3 * (1L << 36) - 1,
      (1L << 62) + (1L << 38) + 1, Long.MaxValue - 1, Long.MaxValue - 512)
    positive ++ positive.map(-_)
  }

  private def integralValues(dataType: String): Seq[Long] = {
    val (_, low, high) = bounds.find(_._1 == dataType).get
    val edges = bounds.flatMap { case (_, min, max) =>
      Seq(BigInt(min) - 1, BigInt(min), BigInt(max), BigInt(max) + 1)
    }
    val all = edges ++ Seq(BigInt(0), BigInt(1), BigInt(-1)) ++ roundingLongs.map(BigInt(_))
    all.filter(v => v >= low && v <= high).distinct.map(_.toLong)
  }

  private val doublePoints: Seq[Double] = {
    val edges = bounds.flatMap { case (_, min, max) =>
      val (low, high) = (min.toDouble, max.toDouble)
      Seq(low - 1, low - 0.999, low - 0.5, low, high, high + 0.5, high + 0.999, high + 1)
    }
    edges ++ Seq(0.0, -0.0, 1.0, -1.0, 0.5, -0.5, 1.5, -1.5, 127.9, -128.9,
      math.pow(2, 31), math.pow(2, 63), -math.pow(2, 63), JDouble.MIN_NORMAL,
      Double.MinPositiveValue, -Double.MinPositiveValue, Double.MaxValue, -Double.MaxValue,
      Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity)
  }

  // Điểm giữa, ngưỡng tràn và số denormal khi thu hẹp DOUBLE về FLOAT.
  private val narrowingPoints: Seq[Double] = {
    val halfUlp = math.pow(2, -24)
    val tiny = Float.MinPositiveValue.toDouble
    val overflow = Float.MaxValue.toDouble + math.pow(2, 103)
    val positive = Seq(1 + halfUlp, 1 + 3 * halfUlp, Float.MaxValue.toDouble, overflow,
      tiny, tiny / 2, tiny * 1.5, tiny * 2.5, JFloat.MIN_NORMAL.toDouble,
      JFloat.MIN_NORMAL.toDouble - tiny / 2, 1e39, 1e-50, 0.1, 16777217.0)
    positive ++ positive.map(-_)
  }

  private val doubleValues: Seq[Double] =
    (doublePoints ++ narrowingPoints)
      .flatMap(x => Seq(x, Math.nextUp(x), Math.nextDown(x)))
      .distinctBy(JDouble.doubleToLongBits)

  private val floatValues: Seq[Float] =
    (doublePoints.map(_.toFloat) ++ Seq(Float.MinPositiveValue, -Float.MinPositiveValue,
      Float.MaxValue, -Float.MaxValue, JFloat.MIN_NORMAL, 0.1f, 16777216.0f))
      .flatMap(x => Seq(x, Math.nextUp(x), Math.nextDown(x)))
      .distinctBy(JFloat.floatToIntBits)

  private val dates: Seq[LocalDate] = Seq(
    LocalDate.of(1, 1, 1), LocalDate.of(0, 12, 31), LocalDate.of(0, 1, 1),
    LocalDate.of(-1, 12, 31), LocalDate.of(-1, 1, 1), LocalDate.of(-9999, 1, 1),
    LocalDate.of(-10000, 12, 31), LocalDate.of(999, 12, 31), LocalDate.of(1582, 10, 4),
    LocalDate.of(1582, 10, 10), LocalDate.of(1582, 10, 15), LocalDate.of(1969, 12, 31),
    LocalDate.of(1970, 1, 1), LocalDate.of(2000, 2, 29), LocalDate.of(9999, 12, 31),
    LocalDate.of(10000, 1, 1), LocalDate.of(100000, 1, 1),
    LocalDate.ofEpochDay(Int.MinValue.toLong), LocalDate.ofEpochDay(Int.MaxValue.toLong))

  private val sources: Seq[Source] = Seq(
    Source("boolean", BooleanType, Seq(true, false)),
    Source("tinyint", ByteType, integralValues("tinyint").map(v => Byte.box(v.toByte))),
    Source("smallint", ShortType, integralValues("smallint").map(v => Short.box(v.toShort))),
    Source("int", IntegerType, integralValues("int").map(v => Int.box(v.toInt))),
    Source("bigint", LongType, integralValues("bigint").map(v => Long.box(v))),
    Source("float", FloatType, floatValues.map(v => Float.box(v))),
    Source("double", DoubleType, doubleValues.map(v => Double.box(v))),
    Source("date", DateType, dates))

  // Dòng null đứng đầu, view NOT NULL bỏ dòng này nhưng giữ nguyên id của các dòng khác.
  private def valuesWithNull(source: Source): Seq[Any] = null +: source.values

  private def targetsOf(source: String): Seq[String] = source match {
    case "date" => Seq("string")
    case "float" | "double" =>
      ("boolean" +: integralNames) ++ Seq("float", "double").filter(_ != source)
    case _ =>
      (("boolean" +: integralNames) ++ Seq("float", "double", "string")).filter(_ != source)
  }

  // Cặp có thể báo lỗi ở chế độ ANSI.
  private def canFail(source: String, target: String): Boolean =
    integralNames.contains(target) && (source == "float" || source == "double" ||
      integralNames.indexOf(source) > integralNames.indexOf(target))

  private def castColumns(function: String, targets: Seq[String]): String =
    targets.map(t => s"$function(a as $t) as r_$t").mkString(", ")

  private def ansi(enabled: Boolean): (String, String) =
    SQLConf.ANSI_ENABLED.key -> enabled.toString

  private def wholeStage(enabled: Boolean): (String, String) =
    SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> enabled.toString

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  private def timeParser(policy: String): (String, String) =
    SQLConf.LEGACY_TIME_PARSER_POLICY.key -> policy

  private val keepCompareCast: (String, String) =
    SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> UnwrapCastInBinaryComparison.ruleName

  // Ba chế độ: tên, hàm ép kiểu, cấu hình ANSI.
  private val modes: Seq[(String, String, (String, String))] = Seq(
    ("LEGACY", "cast", ansi(false)),
    ("ANSI", "cast", ansi(true)),
    ("TRY", "try_cast", ansi(true)))

  private def view(name: String, columns: Seq[(String, DataType)], rows: Seq[Seq[Any]],
      nullable: Boolean = true, partitions: Int = 3): Unit = {
    val schema = StructType(StructField("id", LongType, nullable = false) +:
      columns.map { case (column, dataType) => StructField(column, dataType, nullable) })
    val data = rows.zipWithIndex.map { case (cells, id) => Row.fromSeq(id.toLong +: cells) }
    spark.createDataFrame(spark.sparkContext.parallelize(data, partitions), schema)
      .createOrReplaceTempView(name)
  }

  // Các dòng của view sums, gồm cả lỗi cộng và lỗi ép kiểu nhưng mỗi dòng chỉ một lỗi.
  private val sumRows: Seq[Seq[Any]] = Seq(
    Seq(1, 2), Seq(100, 27), Seq(100, 28), Seq(Int.MaxValue, 1), Seq(Int.MinValue, -1),
    Seq(-100, -28), Seq(-100, -29), Seq(null, 1), Seq(1, null), Seq(0, 0))

  // Cột: a int, l bigint, d double.
  private val mixRows: Seq[Seq[Any]] = Seq(
    Seq(1, 1L, 1.0), Seq(-1, Long.MaxValue, 0.5), Seq(1, Long.MaxValue, -129.0),
    Seq(16777217, 16777216L, 16777217.0), Seq(Int.MaxValue, 2147483648L, 2147483647.5),
    Seq(null, 300L, 1e10), Seq(5, null, Double.NaN), Seq(null, null, null),
    Seq(-128, -129L, -128.9), Seq(100, 40000L, 127.9), Seq(7, 7L, 3e19))

  private val limitRows: Seq[Seq[Any]] =
    (0 until 40).map(i => Seq(if (i == 25) 1000 else i))

  private def createOtherViews(): Unit = {
    view("sums", Seq("a" -> IntegerType, "b" -> IntegerType), sumRows)
    view("mix", Seq("a" -> IntegerType, "l" -> LongType, "d" -> DoubleType), mixRows)
    view("lim", Seq("a" -> IntegerType), limitRows, nullable = false, partitions = 1)

    val columns = Seq(
      "b" -> BooleanType, "i" -> IntegerType, "l" -> LongType, "f" -> FloatType,
      "d" -> DoubleType, "s_num" -> StringType, "s_bool" -> StringType,
      "s_date" -> StringType, "s_ts" -> StringType, "bin" -> BinaryType,
      "dec" -> DecimalType(10, 2), "dt" -> DateType, "ts" -> TimestampType,
      "ntz" -> TimestampNTZType)
    val rows: Seq[Seq[Any]] = Seq(
      Seq(true, 1, 100L, 1.5f, 2.5, "1", "true", "2020-01-02", "2020-01-02 03:04:05",
        Array[Byte](65, 66), new java.math.BigDecimal("1.25"), LocalDate.of(2020, 1, 2),
        Instant.ofEpochSecond(100), LocalDateTime.of(2020, 1, 2, 3, 4, 5)),
      Seq(false, 0, -100L, -0.0f, 0.1, "0", "false", "1999-12-31", "1969-12-31 23:59:59",
        Array[Byte](), new java.math.BigDecimal("-2.50"), LocalDate.of(1969, 12, 31),
        Instant.ofEpochSecond(-100, 500000000L), LocalDateTime.of(1969, 12, 31, 23, 59, 59)),
      Seq.fill(columns.size)(null))
    view("other", columns, rows)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    sources.foreach { source =>
      val columns = Seq("a" -> source.dataType)
      val rows = valuesWithNull(source).map(Seq(_))
      view(s"src_${source.name}", columns, rows)
      val schema = StructType(Seq(StructField("id", LongType, nullable = false),
        StructField("a", source.dataType, nullable = false)))
      val data = rows.zipWithIndex.drop(1).map { case (cells, id) =>
        Row.fromSeq(id.toLong +: cells)
      }
      spark.createDataFrame(spark.sparkContext.parallelize(data, 3), schema)
        .createOrReplaceTempView(s"src_${source.name}_nn")
    }
    createOtherViews()
    assert(!spark.table("src_int_nn").schema("a").nullable)
  }

  private def excluding(ids: Seq[Long]): String =
    if (ids.isEmpty) "" else s" where id not in (${ids.mkString(", ")})"

  // Dòng lỗi của một cặp: có giá trị nhưng Spark cho try_cast ra null.
  private def badIds(source: String, target: String): Seq[Long] =
    withSQLConf(NativeEngineConf.ENABLED.key -> "false", ansi(true)) {
      spark.sql(s"select id from src_$source " +
        s"where a is not null and try_cast(a as $target) is null")
        .collect().map(_.getLong(0)).toSeq.sorted
    }

  // Chạy riêng mọi dòng lỗi thì quá chậm: giữ NaN, vô cùng và hai dòng sát biên nhất mỗi phía.
  private def sample(source: Source, bad: Seq[Long]): Seq[Long] = {
    val values = valuesWithNull(source)
    val numbers = bad.map(id => id -> values(id.toInt).asInstanceOf[Number].doubleValue())
    val (finite, special) = numbers.partition { case (_, v) => !v.isNaN && !v.isInfinite }
    val (positive, negative) = finite.sortBy(_._2).partition(_._2 > 0)
    (special ++ positive.take(2) ++ negative.takeRight(2)).map(_._1)
  }

  // Dòng nào Spark báo lỗi thì chạy riêng, các dòng còn lại gộp một câu.
  private def checkEachRow(select: String, from: String, size: Int,
      confs: (String, String)*): Unit = {
    val bad = (0 until size).filter { id =>
      withSQLConf(confs :+ (NativeEngineConf.ENABLED.key -> "false"): _*) {
        outcomeOf(spark.sql(s"select $select from $from where id = $id").collect().toSeq)
          .isInstanceOf[Failure]
      }
    }.map(_.toLong)
    checkNative(s"select id, $select from $from${excluding(bad)}", confs: _*)
    bad.foreach { id =>
      checkNativeFails(s"select $select from $from where id = $id", "", confs: _*)
    }
  }

  // Ma trận mọi cặp kiểu chạy bằng Rust.
  for (source <- sources; (mode, function, conf) <- modes if mode != "ANSI") {
    test(s"ép kiểu từ ${source.name} sang mọi kiểu hỗ trợ, chế độ $mode") {
      val columns = castColumns(function, targetsOf(source.name))
      Seq("", "_nn").foreach { suffix =>
        checkNative(s"select id, $columns from src_${source.name}$suffix", conf)
      }
    }
  }

  for (source <- sources) {
    test(s"ép kiểu từ ${source.name} không thể lỗi, chế độ ANSI") {
      val safe = targetsOf(source.name).filterNot(canFail(source.name, _))
      Seq("", "_nn").foreach { suffix =>
        checkNative(s"select id, ${castColumns("cast", safe)} from src_${source.name}$suffix",
          ansi(true))
      }
    }

    val failing = targetsOf(source.name).filter(canFail(source.name, _))
    failing.foreach { target =>
      test(s"ép kiểu từ ${source.name} sang $target, giá trị sát biên và lỗi, ANSI") {
        val bad = badIds(source.name, target)
        assert(bad.nonEmpty)
        val view = s"src_${source.name}"
        checkNative(s"select id, cast(a as $target) as r from $view${excluding(bad)}",
          ansi(true))
        sample(source, bad).foreach { id =>
          checkNativeFails(s"select cast(a as $target) as r from $view where id = $id",
            "CAST_OVERFLOW", ansi(true))
        }
      }
    }

    if (failing.nonEmpty) {
      test(s"ép kiểu thu hẹp từ ${source.name} trên cột NOT NULL, ANSI") {
        val bad = failing.flatMap(badIds(source.name, _)).distinct.sorted
        checkNative(s"select id, ${castColumns("cast", failing)} " +
          s"from src_${source.name}_nn${excluding(bad)}", ansi(true))
      }
    }
  }

  // Làm tròn một lần khác làm tròn hai lần ở các số này.
  for ((mode, function, conf) <- modes) {
    test(s"làm tròn BIGINT và DOUBLE sang số thực, chế độ $mode") {
      checkNative(s"select id, $function(a as float) as f, $function(a as double) as d, " +
        s"$function($function(a as double) as float) as df from src_bigint", conf)
      checkNative(s"select id, $function(a as float) as f, " +
        s"$function($function(a as float) as double) as fd from src_double", conf)
    }
  }

  for ((policy, mode, function, conf) <- modes.map(m => ("CORRECTED", m._1, m._2, m._3)) :+
      (("EXCEPTION", "ANSI", "cast", ansi(true)))) {
    test(s"DATE sang STRING kể cả năm âm và ngày cực trị, $policy, chế độ $mode") {
      checkNative(s"select id, $function(a as string) as r from src_date", conf,
        timeParser(policy))
    }
  }

  test("DATE sang STRING trong điều kiện lọc") {
    Seq("= '2000-02-29'", "< '2000-02-29'", ">= '1582-10-15'", "= '-0001-12-31'",
      "= '+10000-01-01'").foreach { condition =>
      checkNative(s"select id from src_date where cast(a as string) $condition", keepCompareCast)
    }
  }

  for ((mode, function, conf) <- modes) {
    test(s"DATE sang STRING quay về Spark khi timeParserPolicy là LEGACY, chế độ $mode") {
      checkFallback(s"select $function(dt as string) as r from other", FallbackReason.CAST,
        conf, timeParser("LEGACY"))
    }

    test(s"số thực sang STRING quay về Spark, chế độ $mode") {
      Seq("src_float", "src_double").foreach { from =>
        checkFallback(s"select id, $function(a as string) as r from $from",
          FallbackReason.CAST, conf)
      }
    }
  }

  private val stringCasts: Seq[(String, String)] = Seq(
    "s_bool" -> "boolean", "s_num" -> "tinyint", "s_num" -> "smallint", "s_num" -> "int",
    "s_num" -> "bigint", "s_num" -> "float", "s_num" -> "double", "s_date" -> "date",
    "s_ts" -> "timestamp", "s_ts" -> "timestamp_ntz", "s_num" -> "decimal(10,2)",
    "s_num" -> "binary")

  stringCasts.zipWithIndex.foreach { case ((column, target), i) =>
    val (mode, function, conf) = modes(i % modes.size)
    test(s"STRING sang $target chạy bằng Rust, chế độ $mode") {
      checkNative(s"select $function($column as $target) as r from other", conf)
    }
  }

  // Cột nguồn, kiểu đích, một chế độ mà Spark cho phép.
  private val sparkCasts: Seq[(String, String, String)] = Seq(
    ("dt", "boolean", "LEGACY"), ("dt", "int", "LEGACY"), ("dt", "double", "LEGACY"),
    ("dt", "decimal(10,2)", "LEGACY"), ("ts", "boolean", "LEGACY"), ("i", "binary", "LEGACY"))

  sparkCasts.foreach { case (column, target, mode) =>
    test(s"$column sang $target quay về Spark, chế độ $mode") {
      val (_, function, conf) = modes.find(_._1 == mode).get
      checkFallback(s"select $function($column as $target) as r from other",
        FallbackReason.CAST, conf)
    }
  }

  Seq(("bin", "string", "LEGACY"), ("bin", "string", "ANSI"), ("i", "decimal(20,2)", "ANSI"),
    ("b", "decimal(10,0)", "LEGACY"),
    ("d", "decimal(38,10)", "TRY"), ("dec", "int", "ANSI"), ("dec", "double", "LEGACY"),
    ("dec", "boolean", "LEGACY"), ("dec", "string", "TRY"), ("dec", "decimal(20,4)", "ANSI"),
    ("ts", "string", "LEGACY"), ("ts", "string", "ANSI"), ("ts", "date", "TRY"),
    ("ts", "bigint", "ANSI"), ("ts", "tinyint", "LEGACY"), ("ts", "double", "TRY"),
    ("ntz", "string", "TRY"), ("ntz", "date", "ANSI"), ("i", "timestamp", "ANSI"),
    ("l", "timestamp", "TRY"), ("d", "timestamp", "LEGACY"), ("b", "timestamp", "LEGACY"),
    ("dt", "timestamp", "LEGACY"), ("dt", "timestamp", "TRY"), ("dt", "timestamp_ntz", "ANSI"),
    ("dec", "timestamp", "LEGACY"))
    .foreach { case (column, target, mode) =>
      test(s"$column sang $target chạy bằng Rust, chế độ $mode") {
        val (_, function, conf) = modes.find(_._1 == mode).get
        checkNative(s"select $function($column as $target) as r from other", conf)
      }
    }

  test("CHAR và VARCHAR mặc định được coi là STRING") {
    withEachAnsiMode {
      checkNative("select cast(i as char(3)) as c, cast(b as varchar(1)) as v, " +
        "cast(dt as varchar(20)) as d from other")
      checkFallback("select cast(d as varchar(10)) as r from other", FallbackReason.CAST)
    }
  }

  test("sang CHAR, VARCHAR khi giữ thông tin kiểu thì quay về Spark") {
    val keep = SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true"
    Seq("char(10)", "varchar(10)").foreach { target =>
      checkFallback(s"select cast(i as $target) as r from other", FallbackReason.DATA_TYPE, keep)
    }
  }

  test("sang STRING có collation LCASE, RTRIM chạy bằng Rust, ICU thì không") {
    Seq("i", "b", "dt").foreach { column =>
      Seq("utf8_binary", "utf8_lcase", "utf8_binary_rtrim", "utf8_lcase_rtrim").foreach { c =>
        checkNative(s"select cast($column as string collate $c) as r from other")
      }
      checkFallback(s"select cast($column as string collate unicode) as r from other",
        FallbackReason.COLLATION)
    }
  }

  // CAST lồng trong biểu thức.
  Seq(
    "cast(a + b as tinyint) as r",
    "try_cast(a + b as tinyint) as r",
    "try_cast(try_add(a, b) as tinyint) as r",
    "cast(cast(a as bigint) + b as int) as r",
    "cast(a as tinyint) + cast(0 as tinyint) as r"
  ).foreach { select =>
    test(s"cộng và ép kiểu lồng nhau: $select") {
      checkEachRow(select, "sums", sumRows.size, ansi(true))
      checkNative(s"select id, $select from sums", ansi(false))
    }
  }

  Seq(
    "cast(a as bigint) + l as r",
    "cast(cast(d as int) as tinyint) as r",
    "cast(cast(l as int) as smallint) as r",
    "cast(cast(d as float) as int) as r",
    "case when d < 100.0 and d > -100.0 then cast(d as tinyint) else cast(a as bigint) end " +
      "as r",
    "if(a is null, cast(l as int), -1) as r",
    "coalesce(cast(a as bigint), cast(d as bigint)) as r",
    "coalesce(try_cast(d as int), cast(l as int)) as r",
    "case when a = 1 then cast(d as smallint) when l < 100 then cast(l as smallint) end as r"
  ).foreach { select =>
    test(s"CAST trong biểu thức và nhánh không được chọn: $select") {
      checkEachRow(select, "mix", mixRows.size, ansi(true))
      checkNative(s"select id, $select from mix", ansi(false))
    }
  }

  test("CAST trong điều kiện lọc") {
    Seq("cast(d as tinyint) > 0", "d < 100.0 and d > -100.0 and cast(d as tinyint) > 0",
      "a is null or cast(a as string) <> '1'", "cast(l as boolean) and cast(a as float) > 0"
    ).foreach { condition =>
      checkNative(s"select id from mix where $condition", ansi(false))
    }
    checkNative("select id from mix where d < 100.0 and d > -100.0 and cast(d as tinyint) > 0",
      ansi(true))
    checkNative("select id from mix where try_cast(d as tinyint) > 0", ansi(true))
  }

  test("ép kiểu ngầm khi so sánh int, bigint và double") {
    val columns = "a = l as e, a < l as lt, a <=> l as n, a = d as ed, a > d as gd, " +
      "l = d as ld, l >= d as lg"
    withEachAnsiMode {
      checkNative(s"select id, $columns from mix")
      Seq("a = l", "a < d", "l = d").foreach { condition =>
        checkNative(s"select id from mix where $condition")
      }
    }
  }

  for ((label, conf) <- Seq("batch 1 dòng" -> batch(1), "batch 7 dòng" -> batch(7),
      "batch mặc định" -> batch(10000), "tắt wholeStage" -> wholeStage(false))) {
    test(s"LIMIT dừng trước dòng lỗi và dòng lỗi sau vài batch, $label") {
      val project = "select id, cast(a as tinyint) as r from lim"
      checkNative(s"$project limit 10", ansi(true), conf)
      checkNative(s"$project limit 25", ansi(true), conf)
      checkNative(s"$project limit 30", ansi(true), conf)
      checkNative(project, ansi(true), conf)
      checkNative("select id from lim where cast(a as tinyint) >= 0 limit 10", ansi(true), conf)
    }
  }

  for ((label, conf) <- Seq("batch 1 dòng" -> batch(1), "batch 7 dòng" -> batch(7),
      "tắt wholeStage" -> wholeStage(false))) {
    test(s"ma trận ép kiểu khi $label") {
      sources.filter(_.name != "boolean").foreach { source =>
        val columns = castColumns("try_cast", targetsOf(source.name))
        checkNative(s"select id, $columns from src_${source.name}", ansi(false), conf)
      }
    }
  }

  // Phép so sánh mà bộ tối ưu có thể gỡ CAST.
  private val comparedCasts: Seq[(String, Seq[String])] = Seq(
    "boolean" -> Seq("cast(a as int) = 1", "cast(a as int) = 2", "cast(a as bigint) > 0"),
    "tinyint" -> Seq("cast(a as int) > 127", "cast(a as int) = 128",
      "cast(a as int) < -129", "cast(a as bigint) <= -128", "cast(a as double) >= 126.5D",
      "cast(a as int) <=> cast(null as int)", "cast(a as int) in (127, 128, -128)"),
    "int" -> Seq("cast(a as bigint) > 2147483647L", "cast(a as bigint) >= 2147483648L",
      "cast(a as bigint) = -2147483649L", "cast(a as double) = 16777217.0D",
      "cast(a as float) = cast(16777216 as float)"),
    "bigint" -> Seq("cast(a as double) = 9007199254740992.0D",
      "cast(a as float) >= cast(16777216 as float)"),
    "float" -> Seq("cast(a as double) > 0.1D", "cast(a as double) = 0.1D",
      "cast(a as double) <= 3.4028234663852886E38D",
      "cast(a as double) = cast('NaN' as double)", "cast(a as double) = -0.0D"),
    "date" -> Seq("cast(a as string) = '2000-02-29'", "cast(a as string) < '2000-02-29'",
      "cast(a as string) >= '1582-10-15'", "cast(a as string) = '0000-01-01'"))

  comparedCasts.foreach { case (source, conditions) =>
    test(s"so sánh sau CAST từ $source, bật và tắt UnwrapCastInBinaryComparison") {
      val columns = conditions.zipWithIndex.map { case (c, i) => s"$c as r$i" }.mkString(", ")
      val query = s"select id, $columns from src_$source"
      checkNative(query)
      checkNative(query, keepCompareCast)
      checkNative(s"select id from src_$source where ${conditions.head}", keepCompareCast)
    }
  }
}
