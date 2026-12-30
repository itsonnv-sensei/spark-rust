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
import java.math.{BigDecimal => JBigDecimal}
import java.time.{Instant, LocalDate}

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.optimizer.UnwrapCastInBinaryComparison
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/** CAST có DECIMAL ở một trong hai phía phải giống Spark từng bit và từng lỗi. */
class DecimalCastSuite extends NativeEngineTestBase {

  private case class Source(view: String, dataType: DataType, values: Seq[Any])

  private val decimalTypes: Seq[DecimalType] = Seq(
    (1, 0), (5, 2), (9, 9), (18, 0), (18, 6), (19, 0), (20, 10), (38, 0), (38, 18), (38, 38),
    (3, 1)).map { case (p, s) => DecimalType(p, s) }

  // Thêm scale 30 để có điểm giữa của hai float liền kề.
  private val decimalSourceTypes: Seq[DecimalType] = decimalTypes :+ DecimalType(38, 30)

  private val plainTargets: Seq[String] =
    Seq("boolean", "tinyint", "smallint", "int", "bigint", "float", "double", "string")

  private def power(exponent: Int): BigInt = BigInt(10).pow(exponent)

  // Số mà đổi sang FLOAT, DOUBLE sẽ sai nếu làm tròn hai lần.
  private val roundingTexts: Seq[String] = Seq(
    "16777217", "16777219", "9007199254740993", "9007199254740995", "1152921573326323713",
    "9007199254740993.000000000000000001", "1.000000059604644775390625",
    "1.000000059604644775390625000001", "1.000000178813934326171875",
    "1.000000178813934326171874999999", "0.1", "0.000001", "0.0000001", "123.45", "1.005",
    "99999999999999999999999.999999999999999")

  private def decimalValues(t: DecimalType): Seq[JBigDecimal] = {
    val scale = t.scale
    val max = power(t.precision) - 1
    val one = power(scale)
    val edges = Seq(BigInt(0), BigInt(1), BigInt(2), max, max - 1)
    // Đúng nửa và sát nửa đơn vị cuối của mỗi scale đích nhỏ hơn
    val drops = (decimalTypes.map(_.scale) :+ 2).filter(_ < scale).map(scale - _).distinct
    val halves = drops.flatMap { k =>
      val unit = power(k)
      val half = unit / 2
      Seq(half - 1, half, half + 1, unit + half, unit * 2 + half, max - half, max - half + 1)
    }
    // Ngưỡng tràn của mỗi kiểu đích, tính cả phần làm tròn lên
    val limits = decimalTypes.flatMap { to =>
      val first = if (to.scale < scale) {
        val unit = power(scale - to.scale)
        power(to.precision) * unit - unit / 2
      } else {
        power(to.precision - to.scale + scale)
      }
      Seq(first - 1, first)
    }
    val integrals = Seq(
      BigInt(1), BigInt(127), BigInt(128), BigInt(129), BigInt(32767), BigInt(32768),
      BigInt(32769), BigInt(Int.MaxValue), BigInt(Int.MaxValue) + 1, BigInt(Int.MaxValue) + 2,
      BigInt(Long.MaxValue), BigInt(Long.MaxValue) + 1, BigInt(Long.MaxValue) + 2,
      BigInt(2).pow(64) + 5
    ).flatMap(n => Seq(n * one - 1, n * one, n * one + one / 2, n * one + one - 1))
    val exact = roundingTexts.map(new JBigDecimal(_))
      .filter(_.stripTrailingZeros.scale <= scale)
      .map(d => BigInt(d.setScale(scale).unscaledValue.toString))
    val all = edges ++ halves ++ limits ++ integrals ++ exact
    (all ++ all.map(-_)).filter(_.abs <= max).distinct
      .map(u => new JBigDecimal(u.bigInteger, scale))
  }

  private def integralValues(low: Long, high: Long): Seq[Long] = {
    val powers = Seq(1, 2, 3, 5, 9, 10, 12, 18).flatMap(k => Seq(power(k) - 1, power(k)))
    val all = powers ++ Seq(BigInt(0), BigInt(1), BigInt(2))
    (all ++ all.map(-_) ++ Seq(BigInt(low), BigInt(low) + 1, BigInt(high) - 1, BigInt(high)))
      .filter(v => v >= low && v <= high).distinct.map(_.toLong)
  }

  private val doublePoints: Seq[Double] = {
    val positive = Seq(0.0, 0.1, 0.125, 0.5, 1.0, 1.0 / 3, 1.005, 2.675, 0.005, 9.995, 99.95,
      999.994999, 999.995, 1000.0, 123456.7895, 0.9999999995, 0.999999999, 0.0000000005,
      5e-11, 5e-19, 1.5e-18, 5e-38, 5e-39, 4.9999999e-39, 1e-45, 127.9, 128.0, 9999999999.5,
      999999999999.9999995, 1e12, 999999999999999999.0, 1e18, 9223372036854775807.0, 1e19,
      99999999999999999999.0, 1e20, 1e23, 9.999999999999999e37, 1e37, 1e38, 1e39, 1e300,
      JDouble.MIN_NORMAL, Double.MinPositiveValue, Double.MaxValue)
    positive ++ positive.map(-_) ++
      Seq(Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity)
  }

  private val doubleValues: Seq[Double] = doublePoints
    .flatMap(x => Seq(x, Math.nextUp(x), Math.nextDown(x)))
    .distinctBy(JDouble.doubleToLongBits)

  // FLOAT được nới thành DOUBLE trước khi đổi, nên 1.005f khác 1.005.
  private val floatValues: Seq[Float] = (doublePoints.map(_.toFloat) ++
    Seq(Float.MinPositiveValue, Float.MaxValue, -Float.MaxValue, 16777216.0f, 0.3f, 1.15f))
    .flatMap(x => Seq(x, Math.nextUp(x), Math.nextDown(x)))
    .distinctBy(JFloat.floatToIntBits)

  private val decimalSources: Seq[Source] = decimalSourceTypes.map { t =>
    Source(s"dec_${t.precision}_${t.scale}", t, decimalValues(t))
  }

  private val otherSources: Seq[Source] = Seq(
    Source("src_boolean", BooleanType, Seq(true, false)),
    Source("src_tinyint", ByteType,
      integralValues(Byte.MinValue.toLong, Byte.MaxValue.toLong).map(v => Byte.box(v.toByte))),
    Source("src_smallint", ShortType,
      integralValues(Short.MinValue.toLong, Short.MaxValue.toLong)
        .map(v => Short.box(v.toShort))),
    Source("src_int", IntegerType,
      integralValues(Int.MinValue.toLong, Int.MaxValue.toLong).map(v => Int.box(v.toInt))),
    Source("src_bigint", LongType,
      integralValues(Long.MinValue, Long.MaxValue).map(v => Long.box(v))),
    Source("src_float", FloatType, floatValues.map(v => Float.box(v))),
    Source("src_double", DoubleType, doubleValues.map(v => Double.box(v))))

  private val sources: Seq[Source] = decimalSources ++ otherSources

  private def targetsOf(source: Source): Seq[String] = {
    val decimals = decimalTypes.filter(_ != source.dataType).map(_.sql)
    source.dataType match {
      case _: DecimalType => plainTargets ++ decimals
      case _ => decimals
    }
  }

  private def castColumns(function: String, targets: Seq[String]): String =
    targets.zipWithIndex.map { case (t, i) => s"$function(a as $t) as r$i" }.mkString(", ")

  private def ansi(enabled: Boolean): (String, String) =
    SQLConf.ANSI_ENABLED.key -> enabled.toString

  private def wholeStage(enabled: Boolean): (String, String) =
    SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> enabled.toString

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  private val keepCompareCast: (String, String) =
    SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> UnwrapCastInBinaryComparison.ruleName

  // Ba chế độ: tên, hàm ép kiểu, cấu hình ANSI. TRY không phụ thuộc cấu hình ANSI.
  private val lenientModes: Seq[(String, String, (String, String))] = Seq(
    ("LEGACY", "cast", ansi(false)),
    ("TRY khi bật ANSI", "try_cast", ansi(true)),
    ("TRY khi tắt ANSI", "try_cast", ansi(false)))

  private def view(name: String, columns: Seq[(String, DataType)], rows: Seq[Seq[Any]],
      nullable: Boolean = true, partitions: Int = 3): Unit = {
    val schema = StructType(StructField("id", LongType, nullable = false) +:
      columns.map { case (column, dataType) => StructField(column, dataType, nullable) })
    val data = rows.zipWithIndex.map { case (cells, id) => Row.fromSeq(id.toLong +: cells) }
    spark.createDataFrame(spark.sparkContext.parallelize(data, partitions), schema)
      .createOrReplaceTempView(name)
  }

  // Cột: a int, d double, x decimal(38,18), y decimal(10,4). Mỗi dòng nhiều nhất một lỗi mỗi cột.
  private val mixRows: Seq[Seq[Any]] = Seq[(Any, Any, String, String)](
    (1, 1.0, "1.005", "1.0050"),
    (-1, -0.005, "-1.005", "-1.0050"),
    (100, 99.995, "99.995", "99.9949"),
    (1000, 1.5, "1000", "1.0000"),
    (5, 2.5, "1.5", "999999.9999"),
    (null, 1e10, "128.5", "-128.5000"),
    (7, Double.NaN, null, "9.9950"),
    (99999, 1e30, "-100000000000000000000", "0.0000"),
    (null, null, null, null)
  ).map { case (a, d, x, y) =>
    def decimal(text: String): Any = if (text == null) null else new JBigDecimal(text)
    Seq(a, d, decimal(x), decimal(y))
  }

  private val limitRows: Seq[Seq[Any]] =
    (0 until 40).map(i => Seq(new JBigDecimal(if (i == 25) "1000.00" else s"$i.50")))

  override def beforeAll(): Unit = {
    super.beforeAll()
    sources.foreach { source =>
      // Dòng null đứng đầu, view NOT NULL bỏ dòng này nhưng giữ nguyên id của các dòng khác
      val rows: Seq[Seq[Any]] = Seq(null) +: source.values.map(v => Seq(v))
      view(source.view, Seq("a" -> source.dataType), rows)
      val schema = StructType(Seq(StructField("id", LongType, nullable = false),
        StructField("a", source.dataType, nullable = false)))
      val data = rows.zipWithIndex.drop(1).map { case (cells, id) =>
        Row.fromSeq(id.toLong +: cells)
      }
      spark.createDataFrame(spark.sparkContext.parallelize(data, 3), schema)
        .createOrReplaceTempView(s"${source.view}_nn")
    }
    view("mix", Seq("a" -> IntegerType, "d" -> DoubleType, "x" -> DecimalType(38, 18),
      "y" -> DecimalType(10, 4)), mixRows)
    view("lim", Seq("a" -> DecimalType(10, 2)), limitRows, nullable = false, partitions = 1)
    view("other",
      Seq("s" -> StringType, "dt" -> DateType, "ts" -> TimestampType,
        "dec" -> DecimalType(10, 2)),
      Seq(
        Seq("1.25", LocalDate.of(2020, 1, 2), Instant.ofEpochSecond(100),
          new JBigDecimal("1.25")),
        Seq("-2.5", LocalDate.of(1969, 12, 31), Instant.ofEpochSecond(-100, 500000000L),
          new JBigDecimal("-2.50")),
        Seq(null, null, null, null)))
  }

  // Dòng lỗi của từng kiểu đích. NaN và vô cùng cho null ở mọi chế độ nên không tính là lỗi.
  private def badIds(source: Source, targets: Seq[String]): Map[String, Seq[Long]] =
    withSQLConf(NativeEngineConf.ENABLED.key -> "false", ansi(true)) {
      val finite = source.dataType match {
        case FloatType | DoubleType => "not isnan(a) and abs(a) <> double('Infinity') and "
        case _ => ""
      }
      val columns = targets.zipWithIndex.map { case (t, i) =>
        s"a is not null and ${finite}try_cast(a as $t) is null as b$i"
      }
      val rows = spark.sql(s"select id, ${columns.mkString(", ")} from ${source.view}").collect()
      targets.zipWithIndex.map { case (t, i) =>
        t -> rows.filter(_.getBoolean(i + 1)).map(_.getLong(0)).toSeq.sorted
      }.toMap
    }

  // Mỗi phía chọn giá trị lỗi sát số 0 nhất, tức ngay ngoài ngưỡng.
  private def sample(source: Source, bad: Seq[Long]): Seq[Long] = {
    val numbers = bad.map { id =>
      val number = source.values(id.toInt - 1) match {
        case _: Boolean => BigDecimal(1)
        case v => BigDecimal(v.toString)
      }
      id -> number
    }
    val (positive, negative) = numbers.sortBy(_._2).partition(_._2 > 0)
    (positive.take(1) ++ negative.takeRight(1)).map(_._1)
  }

  private def conditionOf(target: String): String =
    if (target.startsWith("DECIMAL")) "NUMERIC_VALUE_OUT_OF_RANGE" else "CAST_OVERFLOW"

  // Ma trận LEGACY và TRY không bao giờ lỗi nên gộp mọi kiểu đích vào một câu.
  for (source <- sources; (mode, function, conf) <- lenientModes) {
    test(s"ép kiểu từ ${source.dataType.sql} (${source.view}), chế độ $mode") {
      val columns = castColumns(function, targetsOf(source))
      Seq("", "_nn").foreach { suffix =>
        checkNative(s"select id, $columns from ${source.view}$suffix", conf)
      }
    }
  }

  sources.foreach { source =>
    test(s"ép kiểu từ ${source.dataType.sql} (${source.view}), giá trị sát ngưỡng và lỗi, ANSI") {
      val targets = targetsOf(source)
      val bad = badIds(source, targets)
      // Cột có thể lỗi chỉ được ép ở dòng không lỗi, engine không được tính thừa
      val columns = targets.zipWithIndex.map { case (t, i) =>
        if (bad(t).isEmpty) s"cast(a as $t) as r$i"
        else s"if(id in (${bad(t).mkString(", ")}), null, cast(a as $t)) as r$i"
      }.mkString(", ")
      Seq("", "_nn").foreach { suffix =>
        checkNative(s"select id, $columns from ${source.view}$suffix", ansi(true))
      }
      targets.foreach { target =>
        sample(source, bad(target)).foreach { id =>
          withClue(s"đích $target, id $id: ") {
            checkNativeFails(s"select cast(a as $target) as r from ${source.view} where id = $id",
              conditionOf(target), ansi(true))
          }
        }
      }
    }
  }

  private val matrixConfs: Seq[(String, (String, String))] = Seq(
    "batch 1 dòng" -> batch(1), "batch 7 dòng" -> batch(7),
    "tắt wholeStage" -> wholeStage(false))

  for ((label, conf) <- matrixConfs) {
    test(s"ma trận try_cast và cast LEGACY có DECIMAL khi $label") {
      Seq("dec_5_2", "dec_18_6", "dec_38_18", "src_boolean", "src_int", "src_double")
        .map(name => sources.find(_.view == name).get)
        .foreach { source =>
          checkNative(s"select id, ${castColumns("try_cast", targetsOf(source))} " +
            s"from ${source.view}", ansi(false), conf)
          checkNative(s"select id, ${castColumns("cast", targetsOf(source))} " +
            s"from ${source.view}", ansi(false), conf)
        }
    }

    test(s"lỗi CAST có DECIMAL ở ANSI khi $label") {
      Seq(("dec_38_18", "DECIMAL(5,2)"), ("dec_38_0", "bigint"), ("src_double", "DECIMAL(18,6)"),
        ("src_int", "DECIMAL(5,2)")).foreach { case (name, target) =>
        val source = sources.find(_.view == name).get
        val bad = badIds(source, Seq(target))(target)
        assert(bad.nonEmpty)
        checkNative(s"select id, cast(a as $target) as r from $name " +
          s"where id not in (${bad.mkString(", ")})", ansi(true), conf)
        sample(source, bad).foreach { id =>
          checkNativeFails(s"select cast(a as $target) as r from $name where id = $id",
            conditionOf(target), ansi(true), conf)
        }
      }
    }

    test(s"LIMIT dừng trước dòng lỗi CAST có DECIMAL, $label") {
      Seq("decimal(5,2)", "tinyint").foreach { target =>
        val project = s"select id, cast(a as $target) as r from lim"
        checkNative(s"$project limit 10", ansi(true), conf)
        checkNative(s"$project limit 25", ansi(true), conf)
        checkNative(s"$project limit 30", ansi(true), conf)
        checkNative(project, ansi(true), conf)
      }
    }
  }

  // Dòng nào Spark báo lỗi thì chạy riêng, các dòng còn lại gộp một câu.
  private def checkEachRow(select: String, conf: (String, String)*): Unit = {
    val bad = mixRows.indices.filter { id =>
      withSQLConf(conf :+ (NativeEngineConf.ENABLED.key -> "false"): _*) {
        outcomeOf(spark.sql(s"select $select from mix where id = $id").collect().toSeq)
          .isInstanceOf[Failure]
      }
    }
    val rest = if (bad.isEmpty) "" else s" where id not in (${bad.mkString(", ")})"
    checkNative(s"select id, $select from mix$rest", conf: _*)
    bad.foreach { id =>
      checkNativeFails(s"select $select from mix where id = $id", "", conf: _*)
    }
  }

  // CAST lồng nhau và CAST ở nhánh không được chọn.
  Seq(
    "cast(cast(x as decimal(10,2)) as int) as r",
    "cast(cast(x as decimal(5,2)) as string) as r",
    "cast(cast(y as decimal(38,18)) as string) as r",
    "cast(cast(d as decimal(38,18)) as double) as r",
    "cast(cast(d as decimal(10,4)) as string) as r",
    "cast(cast(a as decimal(5,0)) as decimal(3,0)) as r",
    "cast(try_cast(x as decimal(5,2)) as tinyint) as r",
    "case when x < 100 and x > -100 then cast(x as decimal(4,2)) " +
      "else cast(y as decimal(4,2)) end as r",
    "if(a is null, cast(x as tinyint), cast(cast(a as decimal(10,0)) as tinyint)) as r",
    "coalesce(try_cast(x as decimal(5,2)), cast(y as decimal(5,2))) as r",
    "coalesce(cast(a as decimal(12,2)), cast(d as decimal(12,2))) as r"
  ).foreach { select =>
    test(s"CAST có DECIMAL lồng trong biểu thức: $select") {
      checkEachRow(select, ansi(true))
      checkEachRow(select, ansi(true), wholeStage(false))
      checkNative(s"select id, $select from mix", ansi(false))
    }
  }

  test("CAST có DECIMAL trong điều kiện lọc, không lỗi") {
    val conditions = Seq(
      "cast(x as int) > 0", "cast(x as boolean)", "cast(x as string) = '1.005000000000000000'",
      "cast(x as double) >= 1.005D", "cast(x as float) < cast(100 as float)",
      "try_cast(x as decimal(5,2)) is null", "cast(y as decimal(38,18)) = x",
      "cast(a as decimal(12,2)) = 1.00", "cast(a as decimal(12,2)) > 99.99",
      "cast(a as decimal(12,2)) <= 100.01", "cast(d as decimal(10,2)) = 1.01",
      "cast(y as int) in (1, -1, 9)")
    conditions.foreach { condition =>
      val query = s"select id from mix where $condition"
      checkNative(query, ansi(false))
      checkNative(query, ansi(false), keepCompareCast)
    }
  }

  test("CAST có DECIMAL sau điều kiện chặn lỗi trong bộ lọc, ANSI") {
    val guarded = "select id from mix where x < 100 and x > -100 and cast(x as decimal(4,2)) > 0"
    checkNative(guarded, ansi(true))
    checkNative(guarded, ansi(true), wholeStage(false))
    checkNative("select id from mix where try_cast(x as decimal(4,2)) > 0", ansi(true))
    checkNative("select id from mix where a is null or cast(a as decimal(5,0)) <> 1 or a > 0",
      ansi(true))
  }

  test("DECIMAL sang STRING có collation chạy bằng Rust, ICU thì không") {
    withEachAnsiMode {
      checkNative("select cast(dec as string collate utf8_binary) as r from other")
      checkNative("select cast(dec as string collate utf8_lcase) as r from other")
      checkFallback("select cast(dec as string collate unicode_ci) as r from other",
        FallbackReason.COLLATION)
    }
  }

  // Cột, kiểu đích, các chế độ mà Spark cho phép.
  private val rustCasts: Seq[(String, String, Seq[String])] = Seq(
    ("s", "decimal(10,2)", Seq("LEGACY", "ANSI", "TRY")),
    ("s", "decimal(38,18)", Seq("LEGACY", "ANSI", "TRY")),
    ("ts", "decimal(20,6)", Seq("LEGACY", "ANSI", "TRY")),
    ("dec", "timestamp", Seq("LEGACY", "ANSI")))

  private val sparkCasts: Seq[(String, String, Seq[String])] = Seq(
    ("dt", "decimal(10,2)", Seq("LEGACY")))

  private val modes: Map[String, (String, (String, String))] = Map(
    "LEGACY" -> (("cast", ansi(false))),
    "ANSI" -> (("cast", ansi(true))),
    "TRY" -> (("try_cast", ansi(true))))

  for ((column, target, names) <- rustCasts; name <- names) {
    test(s"$column sang $target chạy bằng Rust, chế độ $name") {
      val (function, conf) = modes(name)
      checkNative(s"select $function($column as $target) as r from other", conf)
    }
  }

  for ((column, target, names) <- sparkCasts; name <- names) {
    test(s"$column sang $target quay về Spark, chế độ $name") {
      val (function, conf) = modes(name)
      checkFallback(s"select $function($column as $target) as r from other",
        FallbackReason.CAST, conf)
    }
  }
}
