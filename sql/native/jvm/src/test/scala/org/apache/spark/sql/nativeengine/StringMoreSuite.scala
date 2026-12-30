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

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Hàm chuỗi bổ sung và hàm băm chạy bằng Rust phải giống Spark từng byte. */
class StringMoreSuite extends NativeEngineTestBase {

  private val noWholeStage: (String, String) = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  private def hx(hex: String): Array[Byte] =
    hex.grouped(2).map(pair => Integer.parseInt(pair, 16).toByte).toArray

  // Ký tự đầu nào cũng đủ byte theo byte dẫn, nên Spark không đọc quá cuối chuỗi
  private val wholeBroken: Seq[Any] = Seq(
    "80", "ff6162", "61ff62", "6162ff", "c361", "c328", "eda080", "c0af", "a961a9",
    "82ac78", "f4908080", "2c802c").map(hx)

  private val cutBroken: Seq[Any] = Seq("c3", "61e282", "f09f98", "e28261e282").map(hx)

  private val texts: Seq[Any] = Seq(
    "", " ", "a", "A", "abc", "abcabcabc", "aaaa", "www.apache.org", ",", ",,", "a,b,c",
    "ab,,abc,", "tiếng Việt", "tie\u0302\u0301ng", "😀🎉x", "ΟΔΟΣ", "İß", "a\u0000b",
    "Robert", "Tymczak", "Pfister", "Ashcraft", "lee", "h2o", "123", "éa", null)

  private val strings: Seq[Any] = texts ++ wholeBroken ++ cutBroken

  private def view(
      name: String,
      columns: Seq[(String, DataType)],
      rows: Seq[Seq[Any]],
      nullable: Boolean = true): Unit = {
    val schema = StructType(StructField("id", LongType, nullable = false) +:
      columns.map { case (column, dataType) => StructField(column, dataType, nullable) })
    val data = rows.zipWithIndex.map { case (cells, id) =>
      val values = cells.zip(columns).map { case (value, (_, dataType)) =>
        (value, dataType) match {
          case (s: String, StringType) => UTF8String.fromString(s)
          case (b: Array[Byte], StringType) => UTF8String.fromBytes(b)
          case (s: String, BinaryType) => s.getBytes(UTF_8)
          case (s: String, d: DecimalType) => Decimal(BigDecimal(s), d.precision, d.scale)
          case _ => value
        }
      }
      InternalRow.fromSeq(id.toLong +: values)
    }
    spark.internalCreateDataFrame(spark.sparkContext.parallelize(data, 3), schema)
      .createOrReplaceTempView(name)
  }

  private def createUnaryViews(): Unit = {
    view("strs", Seq("s" -> StringType), strings.map(Seq(_)))
    view("nn", Seq("s" -> StringType), strings.filter(_ != null).map(Seq(_)), nullable = false)
  }

  private def createSubstringIndexView(): Unit = {
    val delims: Seq[Any] = Seq("", "a", "aa", "abc", ".", ",", ",,", "é", "😀", hx("80"),
      hx("c3"), hx("a9"), null)
    val counts: Seq[Any] = Seq(Int.MinValue, -100, -3, -2, -1, 0, 1, 2, 3, 100, Int.MaxValue, null)
    view("subidx", Seq("s" -> StringType, "d" -> StringType, "n" -> IntegerType),
      for (s <- strings; d <- delims; n <- counts) yield Seq(s, d, n))
  }

  private def createTranslateView(): Unit = {
    val maps: Seq[(Any, Any)] = Seq(
      "" -> "", "" -> "x", "abc" -> "", "abc" -> "x", "a" -> "xyz", "aab" -> "xyz",
      "abc" -> "bca", "é😀ế" -> "eSE", "ab" -> "é😀", "a,b" -> "\u0000;\u0000",
      "a\u0000" -> "\u0000a", hx("80") -> "x", "a" -> hx("ff"), hx("c3") -> hx("80"),
      "\ufffd" -> "?", (null, "a"), ("a", null))
    view("trans", Seq("s" -> StringType, "f" -> StringType, "t" -> StringType),
      for (s <- strings; (f, t) <- maps) yield Seq(s, f, t))
  }

  private def createNumberViews(): Unit = {
    val longs: Seq[Any] = Seq(Long.MinValue, Long.MinValue + 1, Int.MinValue.toLong, -257L,
      -256L, -255L, -16L, -1L, 511L, 512L, 65535L, 65601L, Int.MaxValue.toLong,
      Long.MaxValue - 255, Long.MaxValue, null) ++ (0L to 300L)
    view("longs", Seq("l" -> LongType), longs.map(Seq(_)))
    val ints: Seq[Any] = Seq(Int.MinValue, -100, -1, 0, 1, 2, 15, 16, 17, 255, 256, 10000,
      Int.MaxValue, null)
    view("ints", Seq("i" -> IntegerType), ints.map(Seq(_)))
    // space chỉ an toàn với độ dài vừa phải
    view("spaces", Seq("n" -> IntegerType),
      Seq[Any](Int.MinValue, -1, 0, 1, 2, 7, 64, 1000, 100000, null).map(Seq(_)))
  }

  private def createUnhexView(): Unit = {
    val values: Seq[Any] = Seq("", "0", "A", "f", "00", "ff", "FF", "aBcDeF", "abc", "0123456",
      "g", "0g", "g0", "0gg", "0x12", " 12", "12 ", "1 2", "-1", "é", "0é", "４１", "7a7A",
      "\u0000", "0123456789abcdefABCDEF", hx("80"), hx("3080"), hx("c3"), null)
    view("unhexes", Seq("s" -> StringType), values.map(Seq(_)))
  }

  // Các chuỗi mà bộ giải mã MIME của Java chấp nhận, gồm cả ký tự lạ bị bỏ qua
  private val decodable: Seq[Any] = {
    val bytes = (0 to 80).map(n => Array.tabulate[Byte](n)(i => (i * 37 + n * 11 + 200).toByte))
    val encoded = bytes.map(b => Base64.getEncoder.encodeToString(b)) ++
      bytes.map(b => Base64.getMimeEncoder.encodeToString(b)) ++
      bytes.take(9).map(b => Base64.getEncoder.withoutPadding.encodeToString(b))
    encoded ++ Seq("", "!!!!", "YQ", "YQ==", "YR==", "YWI", "YWI=", "YWJj", " Y W J j ",
      "YW\nJj\r\n", "YW-J_j", "YWJj!", "YQ==\n  ", "Y😀Q==", "////", "++++",
      hx("80"), hx("5957ff4a6a"), hx("5957c3"), null)
  }

  // Bộ giải mã của Java ném lỗi với các chuỗi này
  private val undecodable: Seq[String] =
    Seq("a", "YWJja", "=", "==", "YQ=", "YWJj=", "YWJj=é", "Y=", "YQ==YQ==", "YWI=a",
      "ab=c")

  // Chuỗi thử cho to_binary, vốn đòi đúng chuẩn chặt hơn unbase64
  private val strictInputs: Seq[Any] = Seq("", "YQ", "YQ==", "YWI=", "YWJj", " Y W J j ",
    "YW\nJj", "YWJjZA", "a", "YQ=", "Y===", "====", "YQ==a", "YW-J", "YW_J", "YWJj!", "é",
    "YWJja", "ab=c", "!!!!", "=", "YQ==YQ==", hx("80"), null)

  private def createBase64Views(): Unit = {
    view("b64", Seq("s" -> StringType), decodable.map(Seq(_)))
    view("badb64", Seq("s" -> StringType), undecodable.map(Seq(_)))
    view("strict", Seq("s" -> StringType), strictInputs.map(Seq(_)))
  }

  private def createBinaryView(): Unit = {
    val lengths = (0 to 40) ++ Seq(41, 47, 48, 55, 56, 63, 64, 65, 95, 96, 97, 111, 112, 127,
      128, 129, 1000)
    val rows = lengths.map { n =>
      val bytes = Array.tabulate[Byte](n)(i => (i * 37 + n * 13 + 200).toByte)
      val ascii = Array.tabulate[Byte](n)(i => ('a' + (i + n) % 26).toByte)
      Seq[Any](bytes, bytes, ascii, ascii)
    }
    val extra = Seq[Any]("tiếng Việt", hx("00ff80"), hx("c328"), null)
      .map(v => Seq[Any](v, v, v, v))
    view("lens", Seq("x" -> BinaryType, "s" -> StringType, "y" -> BinaryType,
      "t" -> StringType), rows ++ extra)
  }

  private val hashColumns: Seq[(String, DataType, Seq[Any])] = Seq(
    ("b", BooleanType, Seq(true, false, null)),
    ("t", ByteType, Seq(Byte.MinValue, (-1).toByte, 0.toByte, 1.toByte, Byte.MaxValue, null)),
    ("h", ShortType, Seq(Short.MinValue, (-1).toShort, 0.toShort, Short.MaxValue, null)),
    ("i", IntegerType, Seq(Int.MinValue, -42, -1, 0, 1, 42, Int.MaxValue, null)),
    ("l", LongType, Seq(Long.MinValue, -1L, 0L, 1L, 1L << 32, Long.MaxValue, null)),
    ("f", FloatType, Seq(0.0f, -0.0f, 1.5f, -1.5f, Float.NaN,
      java.lang.Float.intBitsToFloat(0xffc00001), Float.PositiveInfinity,
      Float.NegativeInfinity, Float.MinPositiveValue, Float.MaxValue, null)),
    ("d", DoubleType, Seq(0.0, -0.0, 1.5, -1.5, Double.NaN,
      java.lang.Double.longBitsToDouble(0xfff8000000000001L), Double.PositiveInfinity,
      Double.NegativeInfinity, Double.MinPositiveValue, Double.MaxValue, null)),
    ("s", StringType, Seq("", "a", "abc", "abcd", "abcde", "tiếng Việt 😀",
      "0123456789012345678901234567890123456789", hx("80"), hx("c3"), null)),
    ("x", BinaryType, Seq(hx(""), hx("00"), hx("ff"), hx("ffffff"), hx("80808080"),
      hx("0102030405"), null)),
    ("dt", DateType, Seq(Int.MinValue, -719162, -1, 0, 1, 2932896, Int.MaxValue, null)),
    ("ts", TimestampType, Seq(Long.MinValue, -1L, 0L, 1700000000123456L, Long.MaxValue, null)),
    ("tn", TimestampNTZType, Seq(Long.MinValue, -1L, 0L, 1700000000123456L, Long.MaxValue,
      null)),
    ("d9", DecimalType(9, 2), Seq("-9999999.99", "-1.28", "-0.01", "0", "0.01", "1.27", "1.28",
      "9999999.99", null)),
    ("d18", DecimalType(18, 4), Seq("-99999999999999.9999", "-0.0001", "0", "0.0128",
      "214748.3648", "99999999999999.9999", null)),
    // Trên 18 chữ số Spark băm mảng byte bù hai, độ dài đổi theo giá trị
    ("d38", DecimalType(38, 10), Seq("-9999999999999999999999999999.9999999999",
      "-922337203.6854775809", "-0.0000000128", "-0.0000000001", "0", "0.0000000127",
      "0.0000000128", "0.0000032768", "922337203.6854775808",
      "9999999999999999999999999999.9999999999", null)))

  private def createHashViews(): Unit = {
    val columns = hashColumns.map { case (name, dataType, _) => name -> dataType }
    val rows = (0 until 77).map { row =>
      hashColumns.zipWithIndex.map { case ((_, _, values), c) =>
        values((row + c * (row / 11)) % values.size)
      }
    }
    view("mixed", columns, rows)
    val solid = (0 until 66).map { row =>
      hashColumns.zipWithIndex.map { case ((_, _, values), c) =>
        val present = values.filter(_ != null)
        present((row + c * (row / 11)) % present.size)
      }
    }
    view("solid", columns, solid, nullable = false)
  }

  private def createPairViews(): Unit = {
    val long = "abcdefg hijklmn " * 12
    val words: Seq[Any] = Seq("", "a", "b", "ab", "ba", "abc", "abd", "kitten", "sitting",
      "tiếng Việt", "tieng Viet", "😀a", "a😀", "aaaaaaaaaa", long, long.drop(3) + "xyz",
      null) ++ wholeBroken
    val thresholds: Seq[Any] = Seq(Int.MinValue, -1, 0, 1, 2, 3, 5, 200, Int.MaxValue, null)
    view("lev", Seq("a" -> StringType, "b" -> StringType),
      for (a <- words; b <- words) yield Seq(a, b))
    view("levt", Seq("a" -> StringType, "b" -> StringType, "n" -> IntegerType),
      for (a <- words.take(20); b <- words.take(20); n <- thresholds) yield Seq(a, b, n))

    val needles: Seq[Any] = Seq("", "a", "b", "c", "abc", "ab,c", ",", "é", "😀", hx("80"),
      hx("c3"), null)
    val sets: Seq[Any] = Seq("", ",", ",,", "a", "a,b,c", "abc,b,ab", ",a", "a,", "é,😀,a",
      "aa,a", null) ++ wholeBroken ++ cutBroken
    view("finds", Seq("w" -> StringType, "s" -> StringType),
      for (w <- needles; s <- sets) yield Seq(w, s))
  }

  private def createOverlayViews(): Unit = {
    val inputs: Seq[Any] = Seq("", "a", "Spark SQL", "tiếng Việt", "😀a😀", hx("80"), hx("c3"),
      hx("61e282"), hx("a961a9"), null)
    val replacements: Seq[Any] = Seq("", "_", "CORE", "é😀", hx("ff"), hx("c3"), null)
    val positions: Seq[Any] = Seq(Int.MinValue, -5, -1, 0, 1, 2, 6, 100, Int.MaxValue, null)
    val lengths: Seq[Any] = Seq(Int.MinValue, -1, 0, 1, 4, 100, Int.MaxValue, null)
    val rows = for (s <- inputs; r <- replacements; p <- positions; n <- lengths)
      yield Seq(s, r, p, n)
    view("overs", Seq("s" -> StringType, "r" -> StringType, "p" -> IntegerType,
      "n" -> IntegerType), rows)
    view("overb", Seq("s" -> BinaryType, "r" -> BinaryType, "p" -> IntegerType,
      "n" -> IntegerType), rows)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    createUnaryViews()
    createSubstringIndexView()
    createTranslateView()
    createNumberViews()
    createUnhexView()
    createBase64Views()
    createBinaryView()
    createHashViews()
    createPairViews()
    createOverlayViews()
    view("plain", Seq("s" -> StringType), Seq(Seq("a"), Seq("A"), Seq(null)))
    withSQLConf(NativeEngineConf.ENABLED.key -> "false") {
      spark.sql("select id, cast(s as string collate utf8_lcase) as c from plain")
        .createOrReplaceTempView("coll")
    }
  }

  private def plannedWith(query: String, confs: Seq[(String, String)]) =
    withSQLConf((confs :+ (NativeEngineConf.ENABLED.key -> "true")): _*) {
      spark.sql(query).queryExecution.executedPlan
    }

  /** Hợp đồng cho phép cả hai cách: chạy bằng Rust hay Spark thì kết quả cũng phải giống. */
  private def checkEither(query: String, confs: (String, String)*): Unit = {
    val plan = plannedWith(query, confs)
    if (nativePlans(plan).nonEmpty) {
      checkNative(query, confs: _*)
    } else {
      val reasons = Set(FallbackReason.EXPRESSION, FallbackReason.DATA_TYPE, FallbackReason.CAST)
      val reason = fallbacks(plan).map(_.reason).find(reasons.contains)
      assert(reason.isDefined, s"$query: lý do ${fallbacks(plan)}")
      checkFallback(query, reason.get, confs: _*)
    }
  }

  // 1. Phép trên một cột STRING.

  Seq("bit_length(s)", "hex(s)", "unhex(hex(s))", "soundex(s)").foreach { expr =>
    test(s"$expr trên STRING có null và không null, ANSI và LEGACY") {
      withEachAnsiMode {
        checkNative(s"select id, $expr as r from strs")
        checkNative(s"select id, $expr as r from nn")
        checkNative(s"select id, $expr as r from strs", noWholeStage, batch(3))
      }
    }
  }

  test("soundex, bit_length, hex trên chuỗi ngắn đủ mọi byte đầu") {
    view("onebyte", Seq("s" -> StringType),
      (0 to 255).map(b => Seq[Any](Array(b.toByte, 'b'.toByte, 'h'.toByte, 'p'.toByte))))
    checkNative("select id, soundex(s) as a, bit_length(s) as b, hex(s) as c from onebyte")
  }

  // 2. substring_index, translate.

  test("substring_index với dấu tách và số lần biên, ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative("select id, substring_index(s, d, n) as r from subidx")
    }
    checkNative("select id, substring_index(s, d, n) as r from subidx", noWholeStage, batch(7))
    checkNative("select id, substring_index(s, '.', 2) as a, substring_index(s, 'a', -2) as b " +
      "from strs")
  }

  test("translate với bảng đổi là cột, gồm xoá ký tự và byte sai UTF-8") {
    withEachAnsiMode {
      checkNative("select id, translate(s, f, t) as r from trans")
    }
    checkNative("select id, translate(s, f, t) as r from trans", noWholeStage, batch(5))
    checkNative("select id, translate(s, 'abcé', 'xy') as r from strs")
  }

  // 3. hex, unhex, to_binary.

  test("hex của BIGINT và INT, gồm số âm, ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative("select id, hex(l) as r from longs")
      checkNative("select id, hex(i) as r from ints", batch(3))
    }
  }

  test("hex và bit_length của BINARY") {
    withEachAnsiMode {
      checkNative("select id, hex(x) as a, bit_length(x) as b, hex(y) as c from lens")
    }
  }

  test("unhex và try_to_binary trả null với chuỗi sai, ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative("select id, unhex(s) as r from unhexes")
      checkNative("select id, try_to_binary(s) as a, try_to_binary(s, 'hex') as b " +
        "from unhexes", noWholeStage, batch(4))
    }
    checkNative("select id from unhexes where unhex(s) is null")
  }

  test("to_binary hex báo lỗi giống Spark từng dòng, ANSI và LEGACY") {
    withEachAnsiMode {
      // Mỗi câu một dòng để thấy đúng lỗi của dòng đó
      (0 until 29).foreach { id =>
        checkNative(s"select id, to_binary(s) as r from unhexes where id = $id")
      }
    }
  }

  // 4. base64, unbase64.

  test("base64 của BINARY mọi độ dài, chia dòng hoặc không") {
    withEachAnsiMode {
      checkNative("select id, base64(x) as a, base64(y) as b from lens")
    }
    val chunk = SQLConf.CHUNK_BASE64_STRING_ENABLED.key -> "true"
    checkEither("select id, base64(x) as a, base64(y) as b from lens", chunk)
    checkNative("select id, base64(x) as a from lens", noWholeStage, batch(5))
  }

  test("unbase64 với chuỗi Java giải mã được, ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative("select id, unbase64(s) as r from b64")
    }
    checkNative("select id, unbase64(s) as r from b64", noWholeStage, batch(6))
  }

  test("unbase64 với chuỗi Java từ chối thì cả hai bên cùng ném lỗi") {
    def rootOf(id: Int, engine: Boolean): Class[_] =
      withSQLConf(NativeEngineConf.ENABLED.key -> engine.toString) {
        val error = intercept[Exception] {
          spark.sql(s"select unbase64(s) as r from badb64 where id = $id").collect()
        }
        Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).take(20)
          .toSeq.last.getClass
      }
    val plan = plannedWith("select unbase64(s) as r from badb64 where id = 0", Nil)
    assert(nativePlans(plan).nonEmpty, s"Phải chạy bằng Rust: ${fallbacks(plan)}")
    undecodable.indices.foreach { id =>
      assert(rootOf(id, engine = true) == rootOf(id, engine = false), undecodable(id))
    }
  }

  test("try_to_binary base64 trả null với chuỗi không đúng chuẩn") {
    withEachAnsiMode {
      checkNative("select id, try_to_binary(s, 'base64') as r from strict")
      checkNative("select id, try_to_binary(s, 'base64') as r from b64", batch(9))
    }
  }

  test("to_binary base64 báo lỗi giống Spark từng dòng, ANSI và LEGACY") {
    withEachAnsiMode {
      strictInputs.indices.foreach { id =>
        checkNative(s"select id, to_binary(s, 'base64') as r from strict where id = $id")
      }
    }
  }

  // 5. md5, sha, crc32.

  test("md5, sha1, sha, crc32 của BINARY mọi độ dài đuôi, ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative("select id, md5(x) as a, sha1(x) as b, sha(y) as c, crc32(x) as d, " +
        "md5(y) as e, crc32(y) as f from lens")
    }
    checkNative("select id, md5(x) as a, sha1(x) as b, crc32(x) as c from lens",
      noWholeStage, batch(7))
  }

  Seq(0, 224, 256, 384, 512).foreach { bits =>
    test(s"sha2 của BINARY với độ dài hằng $bits") {
      withEachAnsiMode {
        checkNative(s"select id, sha2(x, $bits) as a, sha2(y, $bits) as b from lens")
      }
      checkNative(s"select id, sha2(x, $bits) as a from lens", noWholeStage, batch(9))
    }
  }

  test("sha2 với độ dài lạ hoặc là cột") {
    withEachAnsiMode {
      Seq("-1", "1", "100", "1024", "cast(null as int)").foreach { bits =>
        checkEither(s"select id, sha2(x, $bits) as r from lens")
      }
      checkEither("select id, sha2(x, cast(id * 32 as int)) as r from lens")
    }
  }

  test("md5, sha1, sha2, crc32, base64 của STRING qua CAST sang BINARY") {
    checkEither("select id, md5(s) as a, sha1(s) as b, sha2(s, 256) as c, crc32(s) as d, " +
      "base64(s) as e from strs")
  }

  // 6. hash, xxhash64.

  Seq("hash", "xxhash64").foreach { name =>
    test(s"$name của STRING và BINARY dài 0 tới 40 byte và hơn, ANSI và LEGACY") {
      withEachAnsiMode {
        checkNative(s"select id, $name(x) as a, $name(s) as b, $name(y) as c, $name(t) as d, " +
          s"$name(x, s, y) as e from lens")
      }
      checkNative(s"select id, $name(s, x) as a from lens", noWholeStage, batch(5))
    }

    hashColumns.foreach { case (column, dataType, _) =>
      test(s"$name của một cột ${dataType.sql}, có null và không null") {
        checkNative(s"select id, $name($column) as r from mixed")
        checkNative(s"select id, $name($column) as r from solid")
      }
    }

    test(s"$name của nhiều cột khác kiểu, bỏ qua null, lồng nhau và hằng") {
      val all = hashColumns.map(_._1).mkString(", ")
      val reversed = hashColumns.map(_._1).reverse.mkString(", ")
      withEachAnsiMode {
        checkNative(s"select id, $name($all) as a, $name($reversed) as b from mixed")
        checkNative(s"select id, $name($all) as a from solid")
      }
      checkNative(s"select id, $name($all) as a from mixed", noWholeStage, batch(4))
      checkNative(s"select id, $name($name(s), i, $name(d38, l)) as a, " +
        s"$name(i, 'x', 1, 2L, cast(null as int)) as b from mixed")
      checkNative(s"select id from mixed where $name(i, s) > 0", batch(6))
    }
  }

  // 7. levenshtein, find_in_set.

  test("levenshtein hai đối số, ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative("select id, levenshtein(a, b) as r from lev")
    }
    checkNative("select id, levenshtein(a, b) as r from lev", noWholeStage, batch(11))
  }

  test("levenshtein có ngưỡng là cột, gồm ngưỡng âm, null và rất lớn") {
    withEachAnsiMode {
      checkNative("select id, levenshtein(a, b, n) as r from levt")
    }
    checkNative("select id, levenshtein(a, b, n) as r from levt", noWholeStage, batch(13))
    checkNative("select id, levenshtein(a, b, 2) as r, levenshtein(a, 'kitten', 0) as q " +
      "from lev")
  }

  test("find_in_set với hai cột và tập là hằng") {
    withEachAnsiMode {
      checkNative("select id, find_in_set(w, s) as r from finds")
    }
    checkNative("select id, find_in_set(w, s) as r from finds", noWholeStage, batch(5))
    checkNative("select id, find_in_set(s, 'abc,a,,é') as r from strs")
  }

  // 8. chr, space.

  test("chr và char với số âm, bội của 256 và trên 255, ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative("select id, chr(l) as a, char(l) as b from longs")
      checkNative("select id, chr(i) as a from ints", noWholeStage, batch(3))
    }
  }

  test("space với độ dài âm, không, null và lớn") {
    withEachAnsiMode {
      checkNative("select id, space(n) as r from spaces")
    }
    checkNative("select id, space(n) as r from spaces", noWholeStage, batch(2))
  }

  // 9. overlay.

  test("overlay STRING với vị trí và độ dài biên, ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative("select id, overlay(s placing r from p for n) as a from overs")
    }
    checkNative("select id, overlay(s placing r from p) as b from overs", noWholeStage, batch(17))
  }

  test("overlay BINARY đếm vị trí theo byte") {
    withEachAnsiMode {
      checkNative("select id, overlay(s placing r from p for n) as a from overb")
    }
  }

  // 10. Lý do quay về Spark.

  test("hàm có bản Rust cho collation") {
    Seq("translate(c, 'a', 'b')", "bit_length(c)", "find_in_set(c, 'a,b')", "hash(c)",
      "xxhash64(c)").foreach(expr => checkNative(s"select id, $expr as r from coll"))
  }

  Seq("hex(c)", "levenshtein(c, 'a')", "soundex(c)", "overlay(c placing 'x' from 1)")
    .foreach { expr =>
    test(s"collation khác nhị phân $expr do Spark chạy") {
      checkFallback(s"select id, $expr as r from coll", FallbackReason.COLLATION)
    }
  }

  test("hash của ARRAY và STRUCT do Spark chạy") {
    Seq("hash(array(id))", "xxhash64(struct(id))").foreach { expr =>
      checkEither(s"select id, $expr as r from mixed")
    }
  }
}
