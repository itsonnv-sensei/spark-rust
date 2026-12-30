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

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{AtLeastNNonNulls, Expression}
import org.apache.spark.sql.catalyst.expressions.{MakeDecimal, UnscaledValue}
import org.apache.spark.sql.catalyst.optimizer.NormalizeNaNAndZero
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Biểu thức do bộ tối ưu tự chèn và các hàm phụ trợ phải giống Spark. */
class MiscExpressionSuite extends NativeEngineTestBase {

  // Không gộp Partial với Final, vì khi đó không còn bước Partial để thử
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "3")
    .set(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key, "false")

  private val noWholeStage: (String, String) = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"
  private val smallBatch: (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "7"
  private val ansi: (String, String) = SQLConf.ANSI_ENABLED.key -> "true"
  private val legacy: (String, String) = SQLConf.ANSI_ENABLED.key -> "false"

  private val variants: Seq[(String, Seq[(String, String)])] = Seq(
    "mặc định" -> Nil,
    "không sinh mã" -> Seq(noWholeStage),
    "batch nhỏ" -> Seq(smallBatch))

  private val makeDecimalTypes = Seq((1, 0), (7, 2), (10, 10), (17, 2), (18, 0), (18, 18))

  private def hx(hex: String): Array[Byte] =
    hex.grouped(2).map(pair => Integer.parseInt(pair, 16).toByte).toArray

  private def view(
      name: String,
      columns: Seq[(String, DataType)],
      rows: Seq[Seq[Any]],
      nullable: Boolean = true,
      partitions: Int = 3): Unit = {
    val schema = StructType(StructField("id", LongType, nullable = false) +:
      columns.map { case (column, dataType) => StructField(column, dataType, nullable) })
    val data = rows.zipWithIndex.map { case (cells, id) =>
      val values = cells.zip(columns).map { case (value, (_, dataType)) =>
        (value, dataType) match {
          case (s: String, StringType) => UTF8String.fromString(s)
          case (b: Array[Byte], StringType) => UTF8String.fromBytes(b)
          case (s: String, d: DecimalType) => Decimal(BigDecimal(s), d.precision, d.scale)
          case _ => value
        }
      }
      InternalRow.fromSeq(id.toLong +: values)
    }
    spark.internalCreateDataFrame(spark.sparkContext.parallelize(data, partitions), schema)
      .createOrReplaceTempView(name)
  }

  // Đăng ký hàm tạm để dựng đúng biểu thức mà SQL không viết ra được
  private def register(name: String)(builder: Seq[Expression] => Expression): Unit =
    spark.sessionState.functionRegistry.createOrReplaceTempFunction(name, builder, "scala_udf")

  private def registerFunctions(): Unit = {
    register("test_normalize")(args => NormalizeNaNAndZero(args.head))
    register("test_unscaled")(args => UnscaledValue(args.head))
    (0 to 5).foreach { n =>
      register(s"test_at_least_$n")(args => AtLeastNNonNulls(n, args))
    }
    for ((p, s) <- makeDecimalTypes) {
      register(s"test_md_null_${p}_$s")(args => MakeDecimal(args.head, p, s, true))
      register(s"test_md_err_${p}_$s")(args => MakeDecimal(args.head, p, s, false))
    }
  }

  private def createFloatViews(): Unit = {
    val doubles: Seq[Any] = Seq(0.0d, -0.0d, Double.NaN,
      JDouble.longBitsToDouble(0x7ff0000000000001L), JDouble.longBitsToDouble(0xfff8000000000000L),
      Double.PositiveInfinity, Double.NegativeInfinity, Double.MinPositiveValue,
      -Double.MinPositiveValue, 1.5d, -1.5d, null)
    val floats: Seq[Any] = Seq(0.0f, -0.0f, Float.NaN, JFloat.intBitsToFloat(0x7f800001),
      JFloat.intBitsToFloat(0xffc00000), Float.PositiveInfinity, Float.NegativeInfinity,
      Float.MinPositiveValue, -Float.MinPositiveValue, 1.5f, -1.5f, null)
    val rows = (0 until 120).map { i =>
      Seq[Any](doubles(i % doubles.size), floats((i * 5 + i / 12) % floats.size), i % 4)
    }
    view("flt", Seq("d" -> DoubleType, "f" -> FloatType, "g" -> IntegerType), rows)
  }

  private def createNullViews(): Unit = {
    val d: Seq[Any] = Seq(1.0d, Double.NaN, null)
    val f: Seq[Any] = Seq(-0.0f, Float.NaN, null)
    val s: Seq[Any] = Seq("", "a", null)
    val m: Seq[Any] = Seq("1.50", null)
    view("nulls", Seq("d" -> DoubleType, "f" -> FloatType, "s" -> StringType,
      "m" -> DecimalType(7, 2)),
      for (a <- d; b <- f; c <- s; e <- m) yield Seq(a, b, c, e))
    val shortOk = Seq[Seq[Any]](Seq(1L, 0L), Seq(2L, 5L), Seq(null, 1L), Seq(3L, null))
    view("sc_ok", Seq("x" -> LongType, "z" -> LongType), shortOk)
    view("sc_bad", Seq("x" -> LongType, "z" -> LongType), shortOk :+ Seq[Any](null, 0L))
  }

  private def createDecimalViews(): Unit = {
    val types = Seq("a" -> DecimalType(1, 0), "b" -> DecimalType(7, 2),
      "c" -> DecimalType(10, 5), "e" -> DecimalType(18, 0), "h" -> DecimalType(18, 18))
    val values: Seq[Seq[Any]] = Seq(
      Seq("0", "0.00", "0.00000", "0", "0"),
      Seq("9", "99999.99", "99999.99999", "9" * 18, "0." + "9" * 18),
      Seq("-9", "-99999.99", "-99999.99999", "-" + "9" * 18, "-0." + "9" * 18),
      Seq("1", "0.01", "0.00001", "1", "0." + "0" * 17 + "1"),
      Seq(null, null, null, null, null))
    view("decs", types, values)

    val longs: Seq[Any] = Seq(0L, 1L, -1L, 9L, -9L, 10L, -10L, 9999999L, -9999999L, 10000000L,
      -10000000L, 9999999999L, 10000000000L, -10000000000L, 99999999999999999L,
      100000000000000000L, -100000000000000000L, 999999999999999999L, -999999999999999999L,
      1000000000000000000L, -1000000000000000000L, Long.MaxValue, Long.MinValue, null)
    view("unscaled", Seq("l" -> LongType), longs.map(Seq(_)))

    // Nhóm 4 chỉ toàn null
    val sums = (0 until 200).map { i =>
      val k = i % 41 - 20
      def cell(v: String): Any = if (i % 5 == 4 || i % 13 == 0) null else v
      Seq[Any](i % 5, cell(s"${k * 1234}.${i % 10}5"), cell(s"${k * 4000000}.25"),
        cell(s"${k * 40000000}.75"), cell(s"${k * 4000000000L}.50"))
    }
    view("sums", Seq("g" -> IntegerType, "d7" -> DecimalType(7, 2), "d8" -> DecimalType(10, 2),
      "d9" -> DecimalType(11, 2), "d11" -> DecimalType(13, 2)), sums)
    val small = (0 until 100).map { i =>
      def cell(v: String): Any = if (i % 7 == 0) null else v
      Seq[Any](i % 3, cell(s"${i % 19 - 9}.$i"), cell(s"${(i % 23 - 11) * 90000}.99"),
        cell(s"${(i % 17 - 8) * 110000}.01"))
    }
    view("small_sums", Seq("g" -> IntegerType, "d5" -> DecimalType(5, 2),
      "d8" -> DecimalType(8, 2), "d9" -> DecimalType(9, 2)), small)
  }

  private def createStringViews(): Unit = {
    val texts: Seq[Any] = Seq("", " ", "a", "a,b,c", ",a,,b,", ",,,", "aaaa", "abcabc",
      "tiếng Việt", "a😀b😀c", "a  b c", "hELLO wORLD", "İß ΟΔΟΣ", "a\u0000b", hx("80"),
      hx("ff2c61"), hx("612cc3"), hx("c3a92cc3"), hx("e2826162"), null)
    val delims: Seq[Any] = Seq("", ",", ",,", "a", "aa", "abc", " ", "é", "😀", "\u0000",
      hx("80"), hx("c3"), hx("a9"), null)
    view("parts", Seq("s" -> StringType, "d" -> StringType),
      for (s <- texts; d <- delims) yield Seq(s, d))
    view("strs", Seq("s" -> StringType), texts.map(Seq(_)))
    view("part_n", Seq("s" -> StringType, "d" -> StringType, "n" -> IntegerType),
      for (s <- texts.take(8); n <- Seq[Any](-2, -1, 1, 2, 9, null)) yield Seq(s, ",", n))
    view("one_part", Seq("s" -> StringType, "n" -> IntegerType), Seq(Seq[Any]("a,b", 0)),
      partitions = 1)
    view("null_part", Seq("s" -> StringType, "n" -> IntegerType), Seq(Seq[Any](null, 0)),
      partitions = 1)
  }

  private def createBucketView(): Unit = {
    val values: Seq[Any] = Seq(Double.NegativeInfinity, -10.0d, -0.0d, 0.0d, 0.1d, 2.5d,
      5.0d, 9.999999999999998d, 10.0d, 11.0d, Double.PositiveInfinity, Double.NaN,
      Double.MaxValue, null)
    val bounds: Seq[(Any, Any)] = Seq(0.0d -> 10.0d, 10.0d -> 0.0d, 5.0d -> 5.0d,
      0.0d -> -0.0d, Double.NaN -> 10.0d, 0.0d -> Double.NaN,
      Double.NegativeInfinity -> 10.0d, 0.0d -> Double.PositiveInfinity,
      -Double.MaxValue -> Double.MaxValue, (null, 10.0d), (0.0d, null))
    val counts: Seq[Any] = Seq(Long.MinValue, -1L, 0L, 1L, 3L, 1000000007L,
      Long.MaxValue - 1, Long.MaxValue, null)
    view("buckets", Seq("v" -> DoubleType, "lo" -> DoubleType, "hi" -> DoubleType,
      "n" -> LongType), for (v <- values; (lo, hi) <- bounds; n <- counts)
        yield Seq(v, lo, hi, n))
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    registerFunctions()
    createFloatViews()
    createNullViews()
    createDecimalViews()
    createStringViews()
    createBucketView()
  }

  /** Phép nối chưa chắc chạy bằng Rust nên chỉ so kết quả khi bật và tắt engine. */
  private def checkSame(query: String): Unit = {
    def run(engine: Boolean): Outcome =
      withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
        outcomeOf(spark.sql(query).collect().map(_.toString).sorted.toSeq)
      }
    assert(run(engine = true) == run(engine = false), query)
  }

  variants.foreach { case (label, confs) =>
    test(s"NormalizeNaNAndZero trên DOUBLE và FLOAT, $label") {
      checkNative("select id, test_normalize(d), test_normalize(f) from flt", confs: _*)
      checkNative("select id from flt where 1.0D / test_normalize(d) > 0",
        (legacy +: confs): _*)
    }

    test(s"GROUP BY theo cột số thực, $label") {
      checkNative("select d, count(*), sum(id) from flt group by d", confs: _*)
      checkNative("select f, count(*), sum(id) from flt group by f", confs: _*)
      checkNative("select d, f, g, count(*) from flt group by d, f, g", confs: _*)
      checkNative("select * from (select d, count(*) c from flt group by d) t " +
        "where 1.0D / d > 0", (legacy +: confs): _*)
    }

    test(s"AtLeastNNonNulls với số cần từ 0 đến 5, $label") {
      (0 to 5).foreach { n =>
        checkNative(s"select id, test_at_least_$n(d, f, s, m) from nulls", confs: _*)
      }
      checkNative("select id from nulls where test_at_least_3(d, f, s, m)", confs: _*)
    }

    test(s"width_bucket trên số thực, $label") {
      withEachAnsiMode {
        checkNative("select id, width_bucket(v, lo, hi, n) from buckets", confs: _*)
        checkNative("select id, width_bucket(v, 0D, 10D, 4L) from buckets", confs: _*)
        checkNative("select id from buckets where width_bucket(v, lo, hi, n) > 1", confs: _*)
      }
    }

    test(s"split_part với số thứ tự hằng khác 0, $label") {
      withEachAnsiMode {
        Seq(1, 2, 3, 100, Int.MaxValue, -1, -2, -3, -100, -Int.MaxValue).foreach { n =>
          checkNative(s"select id, split_part(s, d, $n) from parts", confs: _*)
        }
        checkNative("select id from parts where split_part(s, d, 2) = 'b'", confs: _*)
      }
    }
  }

  test("df.na.drop theo how, minNonNulls và danh sách cột") {
    val table = spark.table("nulls")
    val dropped = Seq(
      table.na.drop(),
      table.na.drop("all", Seq("d", "f", "s", "m")),
      table.na.drop("any", Seq("d", "f")),
      table.na.drop(2, Seq("d", "f", "s")),
      table.na.drop(4, Seq("d", "f", "s", "m")),
      table.na.drop(5, Seq("d", "f")))
    dropped.zipWithIndex.foreach { case (df, i) =>
      df.createOrReplaceTempView(s"dropped_$i")
      variants.foreach { case (_, confs) =>
        checkNative(s"select * from dropped_$i", confs: _*)
      }
    }
  }

  test("AtLeastNNonNulls dừng sớm nên không tính biểu thức lỗi phía sau, ANSI và LEGACY") {
    variants.foreach { case (_, confs) =>
      checkNative("select id, test_at_least_1(x, 10 div z) from sc_ok", (ansi +: confs): _*)
      checkNative("select id, test_at_least_0(10 div z) from sc_bad", (ansi +: confs): _*)
      checkNativeFails("select id, test_at_least_1(x, 10 div z) from sc_bad",
        "DIVIDE_BY_ZERO", (ansi +: confs): _*)
      checkNative("select id, test_at_least_1(x, 10 div z) from sc_bad", (legacy +: confs): _*)
    }
  }

  test("na.drop trên cột tính có thể lỗi sau khi bộ lọc bị đẩy xuống, ANSI và LEGACY") {
    Seq(ansi, legacy).foreach { mode =>
      Seq("sc_ok", "sc_bad").foreach { source =>
        // Chế độ ANSI được gắn vào biểu thức lúc tạo view
        withSQLConf(mode) {
          spark.sql(s"select id, x, 10 div z as q from $source")
            .na.drop("all", Seq("x", "q")).createOrReplaceTempView("dropped_q")
        }
        checkNative("select id from dropped_q", mode)
      }
    }
  }

  test("UnscaledValue trên DECIMAL nhỏ và đổi ngược lại bằng MakeDecimal") {
    variants.foreach { case (_, confs) =>
      checkNative("select id, test_unscaled(a), test_unscaled(b), test_unscaled(c), " +
        "test_unscaled(e), test_unscaled(h) from decs", confs: _*)
      checkNative("select id, test_md_err_7_2(test_unscaled(b)), " +
        "test_md_err_18_0(test_unscaled(e)), test_md_err_18_18(test_unscaled(h)) from decs",
        confs: _*)
    }
  }

  test("MakeDecimal trả null khi vượt precision") {
    val columns = makeDecimalTypes.map { case (p, s) => s"test_md_null_${p}_$s(l)" }
    variants.foreach { case (_, confs) =>
      checkNative(s"select id, ${columns.mkString(", ")} from unscaled", confs: _*)
    }
  }

  makeDecimalTypes.filter(t => t == ((7, 2)) || t == ((18, 0))).foreach { case (p, s) =>
    test(s"MakeDecimal báo lỗi khi vượt precision, DECIMAL($p, $s)") {
      val limit = BigInt(10).pow(p).toLong
      val function = s"test_md_err_${p}_$s(l)"
      checkNative(s"select id, $function from unscaled " +
        s"where l is null or (l > -${limit}L and l < ${limit}L)")
      Seq(s"l = ${limit}L", s"l = -${limit}L", "l = 9223372036854775807L",
        "l < -9223372036854775807L").foreach { condition =>
        checkNativeFails(s"select $function from unscaled where $condition",
          "NUMERIC_VALUE_OUT_OF_RANGE")
      }
    }
  }

  Seq("sums" -> Seq("d7", "d8", "d9", "d11"), "small_sums" -> Seq("d5", "d8", "d9"))
    .foreach { case (table, columns) =>
      test(s"SUM và AVG trên DECIMAL nhỏ của bảng $table, ANSI và LEGACY") {
        val aggregates = columns.map(c => s"sum($c), avg($c)").mkString(", ")
        withEachAnsiMode {
          variants.foreach { case (_, confs) =>
            checkNative(s"select g, $aggregates from $table group by g", confs: _*)
            checkNative(s"select $aggregates from $table", confs: _*)
          }
          checkNative(s"select g, sum(${columns.head}) s from $table group by g having s > 0")
        }
      }
    }

  test("nối theo cột DOUBLE và FLOAT có NaN và số 0 âm") {
    Seq("d", "f").foreach { key =>
      checkSame(s"select /*+ broadcast(b) */ a.id, b.id, a.$key from flt a " +
        s"join flt b on a.$key = b.$key")
      checkSame(s"select a.id, b.id from flt a left join flt b " +
        s"on a.$key = b.$key and b.id < 20")
    }
  }

  test("split_part với số thứ tự là cột thì Spark chạy") {
    withEachAnsiMode {
      checkFallback("select id, split_part(s, d, n) from part_n", FallbackReason.EXPRESSION)
    }
  }

  test("split_part với số thứ tự 0 thì Spark chạy và báo lỗi, ANSI và LEGACY") {
    withEachAnsiMode {
      Seq("0", "n").foreach { n =>
        checkFallback(s"select split_part(s, ',', $n) from one_part", FallbackReason.EXPRESSION)
        checkFallback(s"select split_part(s, ',', $n) from null_part", FallbackReason.EXPRESSION)
      }
    }
  }

  test("hàm chỉ Spark tính được, bộ lọc xung quanh vẫn chạy bằng Rust") {
    registerSparkOnly()
    checkFallback("select id, spark_only(s) from strs", FallbackReason.EXPRESSION)
    checkPartlyNative("select id, spark_only(s) from strs where split_part(s, ',', 1) = 'a'",
      FallbackReason.EXPRESSION)
  }
}
