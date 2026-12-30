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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.optimizer.LikeSimplification
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/** Hàm chuỗi chạy bằng Rust phải cho kết quả và lỗi giống Spark từng byte. */
class StringFunctionSuite extends NativeEngineTestBase {

  private val noWholeStage: (String, String) = SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"

  private def batch(size: Int): (String, String) =
    SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> size.toString

  private val keepLike: (String, String) =
    SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> LikeSimplification.ruleName

  private def hx(hex: String): Array[Byte] =
    hex.grouped(2).map(pair => Integer.parseInt(pair, 16).toByte).toArray

  // Byte sai UTF-8: byte lẻ, ký tự cụt ở đầu, giữa, cuối, surrogate và dạng mã hoá thừa.
  private val broken: Seq[Any] = Seq(
    "80", "ff6162", "61ff62", "6162ff", "c3", "c361", "61e282", "f09f98", "c328", "eda080",
    "c0af", "a961a9", "82ac78e282", "f4908080", "e28261e282").map(hx)

  private val texts: Seq[Any] = Seq(
    "", " ", "a", "abc", "  Hello World  ", "aaaa", "abcabcabc", "tiếng Việt",
    "tie\u0302\u0301ng Vie\u0323\u0302t", "😀🎉x", "ΟΔΟΣ ΣΟΦΙΑΣ", "İstanbul ß ﬁ ǅ",
    "a\u0000b", "\t x \n", "a%b_c\\d", "a\nb\r\nc", "(a.c)*[z]+?", "ééaéé", "€x€",
    "😀😀a😀", null)

  private val strings: Seq[Any] = texts ++ broken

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
    view("bins", Seq("x" -> BinaryType, "y" -> BinaryType), Seq(
      Seq("", "a"), Seq("abc", ""), Seq(hx("00ff80"), hx("ff")), Seq(null, "a"),
      Seq(hx("c328"), null), Seq("tiếng", "ng")))
  }

  private def createSubstringView(): Unit = {
    val positions: Seq[Any] = Seq(Int.MinValue, Int.MinValue + 1, -100, -3, -1, 0, 1, 2, 4,
      100, Int.MaxValue, null)
    val lengths: Seq[Any] = Seq(Int.MinValue, -1, 0, 1, 2, 3, 100, Int.MaxValue, null)
    val rows = for (s <- strings; p <- positions; n <- lengths) yield Seq(s, p, n)
    view("sub", Seq("s" -> StringType, "p" -> IntegerType, "n" -> IntegerType), rows)
  }

  private def createPairViews(): Unit = {
    val needles: Seq[Any] = Seq("", " ", "a", "aa", "abc", "bc", "ng", "é", "ệ", "😀", "Σ",
      "abcabcabcd", hx("80"), hx("a9"), hx("c3"), hx("ff"), hx("82ac"), hx("9f98"), null)
    view("pairs", Seq("s" -> StringType, "t" -> StringType),
      for (s <- strings; t <- needles) yield Seq(s, t))

    val starts: Seq[Any] = Seq(Int.MinValue, -1, 0, 1, 2, 3, 5, 100, Int.MaxValue, null)
    val sources: Seq[Any] = Seq("", "a", "abcabcabc", "aaaa", "tiếng Việt ng", "😀a😀a",
      hx("61ff61c361"), hx("e28261e282"), hx("f09f98a961"), null)
    val wanted: Seq[Any] = Seq("", "a", "aa", "ng", "😀", "é", hx("a9"), hx("82"), null)
    view("loc", Seq("s" -> StringType, "t" -> StringType, "p" -> IntegerType),
      for (s <- sources; t <- wanted; p <- starts) yield Seq(s, t, p))
  }

  private def createTrimView(): Unit = {
    val sources: Seq[Any] = strings ++ Seq("  ab  ", "abba", "baaab x", "\u3000a\u3000",
      "éèéaé", "€€a€", hx("20ff20"), hx("c3a9a9c3"))
    val sets: Seq[Any] = Seq("", " ", "a", "ab ", "é", "😀", "ệt", "€", "\u3000", "xyzabc",
      hx("80"), hx("a9"), hx("c3"), hx("ff"), hx("82ac"), null)
    view("trims", Seq("s" -> StringType, "t" -> StringType),
      for (s <- sources; t <- sets) yield Seq(s, t))
  }

  private def createReplaceView(): Unit = {
    val sources: Seq[Any] = Seq("", "a", "aaaa", "abababa", "tiếng Việt", "😀a😀",
      hx("61ff61c3"), hx("c3a9a9"), hx("e28261e282ac"), null)
    val searches: Seq[Any] = Seq("", "a", "aa", "aba", "ế", "😀", hx("a9"), hx("c3"),
      hx("82"), null)
    val replacements: Seq[Any] = Seq("", "x", "aaa", "đđđđ", hx("ff"), null)
    view("repl", Seq("s" -> StringType, "t" -> StringType, "r" -> StringType),
      for (s <- sources; t <- searches; r <- replacements) yield Seq(s, t, r))
  }

  private def createPadViews(): Unit = {
    val sources: Seq[Any] = Seq("", "a", "abc", "tiếng", "😀é", hx("80"), hx("61c3"),
      hx("f09f98"), hx("ff6162"), null)
    val lengths: Seq[Any] = Seq(Int.MinValue, -1, 0, 1, 2, 3, 5, 8, 17, null)
    val pads: Seq[Any] = Seq("", " ", "ab", "é€", "😀", hx("80"), hx("c3"), hx("61e2"), null)
    view("pads", Seq("s" -> StringType, "n" -> IntegerType, "t" -> StringType),
      for (s <- sources; n <- lengths; t <- pads) yield Seq(s, n, t))
    // Độ dài rất lớn chỉ an toàn khi chuỗi đệm rỗng.
    view("hugepad", Seq("s" -> StringType, "n" -> IntegerType, "t" -> StringType),
      sources.map(s => Seq(s, Int.MaxValue, "")))

    val times: Seq[Any] = Seq(Int.MinValue, -1, 0, 1, 2, 3, 7, 64, null)
    view("reps", Seq("s" -> StringType, "n" -> IntegerType),
      (for (s <- strings; n <- times) yield Seq(s, n)) :+ Seq("", Int.MaxValue))
  }

  private def createConcatView(): Unit = {
    val parts: Seq[Any] = Seq("", "a", "tiếng 😀", hx("c3"), hx("a9ff"), null)
    view("cat", Seq("a" -> StringType, "b" -> StringType, "c" -> StringType),
      for (a <- parts; b <- parts; c <- parts) yield Seq(a, b, c))
  }

  // Mẫu viết trực tiếp dạng giá trị nên không phải thoát lần hai như trong SQL.
  private val columnPatterns: Seq[Any] = Seq("", "%", "_", "__", "a%", "%c", "%b%", "a_c",
    "a%c", "%a%b%", ".*", "a.c", "(%)", "[a-z]%", "a\\%b%", "a\\_c", "\\\\%", "%\\\\d",
    "%😀_", "_iế%", "a_b", "%\n%", hx("80"), hx("255f"), hx("61ff25"), null)

  private def createLikeViews(): Unit = {
    val extra: Seq[Any] = Seq("a%b", "a_c", "%", "_", "\\", "!", "a\\b", "axc", "a😀c",
      "a\u2028c", "a\u0085c", hx("61ff63"), hx("61e28263"), hx("eda08063"))
    view("likes", Seq("s" -> StringType), (strings ++ extra).map(Seq(_)))
    view("likecols", Seq("s" -> StringType, "t" -> StringType),
      for (s <- strings ++ extra; t <- columnPatterns) yield Seq(s, t))
    view("onelike", Seq("s" -> StringType), Seq(Seq("abc")))
    view("badlike", Seq("s" -> StringType, "t" -> StringType), Seq(
      Seq("ab", "a\\b"), Seq("abc", "abc\\"), Seq("", "\\"), Seq(null, "a\\b"),
      Seq("a", null), Seq("a", "a")))
  }

  private def createErrorView(): Unit = {
    val rows = for (
      s <- Seq[Any](null, "abc");
      t <- Seq[Any](null, "b");
      z <- Seq[Any](0, 3, null)) yield Seq(s, t, z)
    view("errs", Seq("s" -> StringType, "t" -> StringType, "z" -> IntegerType), rows)
  }

  // Chữ hoa, chữ thường trên nhiều khối Unicode, mỗi dòng 32 code point.
  private def createCaseViews(): Unit = {
    val ranges = Seq(0x0 -> 0x33FF, 0xA000 -> 0xABFF, 0xF900 -> 0xFFFF,
      0x10000 -> 0x14FFF, 0x16000 -> 0x16FFF, 0x1D000 -> 0x1FAFF)
    val rows = ranges.flatMap { case (low, high) =>
      (low to high).grouped(32).map { group =>
        val points = group.toArray
        Seq[Any](new String(points, 0, points.length))
      }
    }
    view("unicode", Seq("s" -> StringType), rows)

    // Sigma cuối từ phụ thuộc loại của ký tự đứng cạnh.
    val points = (0x20 to 0x1FFFF).filterNot(p => p >= 0xD800 && p <= 0xDFFF) ++
      (0xE0000 to 0xE01FF)
    // Mỗi dòng 64 ký tự, dấu cách ngăn các ký tự không ảnh hưởng nhau.
    val sigma = points.grouped(64).map { group =>
      def around(f: String => String): Any =
        group.map(point => f(new String(Character.toChars(point)))).mkString(" ")
      Seq[Any](around(c => s"A${c}Σ"), around(c => s"AΣ${c}"), around(c => s"AΣ${c}b"),
        around(c => s"${c}Σ"))
    }.toSeq
    view("sigma", Seq("a" -> StringType, "b" -> StringType, "c" -> StringType,
      "d" -> StringType), sigma)

    view("special", Seq("s" -> StringType), Seq(
      "Σ", "ΣΣ", "ΑΣ", "ΑΣ.", "ΑΣ'Α", "ΑΣ\u0301", "Α\u0301Σ", "Σ ΑΣ", "ΑΣ1", "İ", "I\u0307",
      "ı", "ß", "ẞ", "ŉ", "ǰ", "ﬃ", "Ǆǅǆ", "\u1F80\u1FBC", "ᾳ", "Ⅷⓐ", "ABC déjà VU", "ĐẶNG",
      "đặng", "A\u030A", "𐐨𐐀", hx("41ff42"), hx("c389c3"), hx("80ce91cea3"), hx("ce91cea3ff"),
      hx("eda080c389"), hx("f09f98c389"), null).map(Seq(_)))
  }

  private def createBigView(): Unit = {
    val rows = (0 until 6).map { i =>
      val s = ("abcdefg " * 20000) + (if (i % 2 == 0) "tiếng Việt 😀" else "XYZ") * (i + 1)
      Seq[Any](if (i == 4) null else s)
    }
    view("big", Seq("s" -> StringType), rows)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    createUnaryViews()
    createSubstringView()
    createPairViews()
    createTrimView()
    createReplaceView()
    createPadViews()
    createConcatView()
    createLikeViews()
    createErrorView()
    createCaseViews()
    createBigView()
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
      checkRefused(query, confs: _*)
    }
  }

  /** Phải chạy bằng Spark, mã lý do tuỳ phần JVM xét biểu thức hay kiểu trước. */
  private def checkRefused(query: String, confs: (String, String)*): Unit = {
    val reasons = Set(FallbackReason.EXPRESSION, FallbackReason.DATA_TYPE)
    val plan = plannedWith(query, confs)
    val reason = fallbacks(plan).map(_.reason).find(reasons.contains)
    assert(reason.isDefined, s"$query: lý do ${fallbacks(plan)}")
    checkFallback(query, reason.get, confs: _*)
  }

  // 1. Phép trên một cột, STRING.

  private val unary: Seq[String] = Seq("length(s)", "char_length(s)", "octet_length(s)",
    "upper(s)", "ucase(s)", "lower(s)", "trim(s)", "ltrim(s)", "rtrim(s)", "btrim(s)",
    "reverse(s)", "ascii(s)")

  unary.foreach { expr =>
    test(s"$expr trên STRING có null và không null, ANSI và LEGACY") {
      withEachAnsiMode {
        checkNative(s"select id, $expr as r from strs")
        checkNative(s"select id, $expr as r from nn")
        checkNative(s"select id, $expr as r from strs", noWholeStage, batch(3))
      }
    }
  }

  test("ascii, reverse, length trên mọi code point của nhiều khối Unicode") {
    checkNative("select id, ascii(s) as a, reverse(s) as r, length(s) as n, " +
      "octet_length(s) as b from unicode")
  }

  test("upper trên mọi code point của nhiều khối Unicode") {
    checkNative("select id, upper(s) as r from unicode")
  }

  test("lower trên mọi code point của nhiều khối Unicode") {
    checkNative("select id, lower(s) as r from unicode")
  }

  test("lower của sigma đứng cạnh mọi loại ký tự") {
    checkNative("select id, lower(a) as a, lower(b) as b, lower(c) as c, lower(d) as d " +
      "from sigma")
  }

  test("upper, lower với ký tự đặc biệt và byte sai UTF-8") {
    withEachAnsiMode {
      checkNative("select id, upper(s) as u, lower(s) as l, lower(upper(s)) as lu, " +
        "upper(lower(s)) as ul from special")
      checkNative("select id from special where lower(s) = upper(s)", batch(2))
    }
  }

  test("upper, lower khi tắt ICU") {
    val jvm = SQLConf.ICU_CASE_MAPPINGS_ENABLED.key -> "false"
    checkEither("select id, upper(s) as u, lower(s) as l from special", jvm)
    checkEither("select id, upper(s) as u, lower(s) as l from strs", jvm)
  }

  // 2. Cắt chuỗi.

  test("substring STRING với mọi vị trí và độ dài biên, ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative("select id, substring(s, p, n) as r, substring(s, p) as r2 from sub")
    }
    checkNative("select id, substring(s, p, n) as r from sub", noWholeStage, batch(7))
  }

  test("left, right, substr và substring với đối số hằng") {
    withEachAnsiMode {
      checkNative("select id, left(s, n) as l, right(s, n) as r from sub where p = 1 or p is null")
      checkNative("select id, substr(s, 2) as a, substring(s, -3, 2) as b, " +
        "substring(s, 0, 1) as c, left(s, 2) as d, right(s, 2) as e from strs")
    }
  }

  // 3. Trim có tập ký tự.

  Seq("both", "leading", "trailing").foreach { side =>
    test(s"trim $side với tập ký tự là cột, gồm byte lẻ nằm giữa ký tự của tập") {
      withEachAnsiMode {
        checkNative(s"select id, trim($side t from s) as r from trims")
      }
      checkNative(s"select id, trim($side t from s) as r from trims", noWholeStage, batch(5))
    }
  }

  test("trim với tập ký tự là hằng") {
    checkNative("select id, btrim(s, 'ab ') as a, trim(leading 'é€' from s) as b, " +
      "trim(trailing '😀c' from s) as c, trim(both '' from s) as d from trims")
  }

  // 4. Tìm và so khớp.

  Seq("contains", "startswith", "endswith").foreach { name =>
    test(s"$name với hai cột STRING, trong Project và Filter") {
      withEachAnsiMode {
        checkNative(s"select id, $name(s, t) as r from pairs")
        checkNative(s"select id from pairs where $name(s, t)", batch(11))
        checkNative(s"select id from pairs where not $name(s, t)", noWholeStage)
      }
    }
  }

  test("instr và locate với hai đối số, chuỗi cần tìm là cột") {
    withEachAnsiMode {
      checkNative("select id, instr(s, t) as a, locate(t, s) as b, position(t, s) as c " +
        "from pairs")
    }
  }

  test("locate với vị trí bắt đầu là cột, gồm vị trí null, âm và vượt độ dài") {
    withEachAnsiMode {
      checkNative("select id, locate(t, s, p) as r from loc")
      checkNative("select id, locate(t, s, p) as r from loc", noWholeStage, batch(9))
    }
  }

  test("instr và locate với đối số hằng") {
    checkNative("select id, instr(s, 'a') as a, instr(s, '') as b, locate('', s, 9) as c, " +
      "locate('a', s, 2) as d, locate('a', s, 0) as e from strs")
  }

  // 5. Thay, đệm, lặp.

  test("replace với ba cột, gồm chuỗi tìm rỗng, chồng lấn và byte lẻ") {
    withEachAnsiMode {
      checkNative("select id, replace(s, t, r) as x, replace(s, t) as y from repl")
    }
    checkNative("select id, replace(s, t, r) as x from repl", noWholeStage, batch(4))
    checkNative("select id, replace(s, 'a', 'bb') as x, replace(s, 'ế') as y from repl")
  }

  Seq("lpad", "rpad").foreach { name =>
    test(s"$name với độ dài và chuỗi đệm biên") {
      withEachAnsiMode {
        checkNative(s"select id, $name(s, n, t) as r from pads")
        checkNative(s"select id, $name(s, n, t) as r from hugepad")
      }
      checkNative(s"select id, $name(s, n, t) as r from pads", noWholeStage, batch(6))
      checkNative(s"select id, $name(s, 6) as a, $name(s, 7, 'é') as b from strs")
    }
  }

  test("repeat với số lần âm, không, null và chuỗi rỗng lặp tối đa") {
    withEachAnsiMode {
      checkNative("select id, repeat(s, n) as r from reps")
    }
    checkNative("select id, repeat(s, n) as r from reps", noWholeStage, batch(8))
  }

  // 6. Nối chuỗi.

  test("concat STRING từ một tới nhiều cột, gồm concat lồng nhau và hằng") {
    withEachAnsiMode {
      checkNative("select id, concat(a) as x, concat(a, b) as y, concat(a, b, c) as z, " +
        "concat(concat(a, '-'), concat(b, c)) as w, a || 'é' || c as v from cat")
      checkNative("select id, concat(a, b, c) as z from cat", noWholeStage, batch(10))
    }
  }

  test("concat_ws bỏ qua đối số null, dấu nối null cho kết quả null") {
    withEachAnsiMode {
      checkNative("select id, concat_ws(a) as x, concat_ws(a, b) as y, " +
        "concat_ws(a, b, c) as z, concat_ws(',', a, b, c) as w, " +
        "concat_ws('', a, 'k', c) as v from cat")
      checkNative("select id, concat_ws(a, b, c, a) as z from cat", noWholeStage, batch(10))
    }
  }

  test("concat BINARY") {
    withEachAnsiMode {
      checkNative("select id, concat(x, y) as a, concat(x, y, x) as b, " +
        "concat(x, X'00ff') as c from bins")
    }
  }

  test("length và octet_length của BINARY") {
    checkNative("select id, length(x) as a, length(y) as b from bins")
    checkEither("select id, octet_length(x) as a from bins")
  }

  // 7. LIKE.

  // Mẫu viết dạng SQL, dấu gạch chéo ngược phải thoát thêm một lần.
  private val likePatterns: Seq[String] = Seq("''", "'%'", "'_'", "'__'", "'___'", "'a%'",
    "'%c'", "'%b%'", "'abc'", "'a_c'", "'a%c'", "'%a%b%'", "'_bc%'", "'.*'", "'a.c'", "'(%)'",
    "'[a-z]%'", "'%😀_'", "'ti_ng%'", "'%é'", "'a\\\\%b%'", "'a\\\\_c'", "'%\\\\\\\\%'",
    "'a!%b%' escape '!'", "'a!_c' escape '!'", "'!!%' escape '!'", "'a/_%' escape '/'",
    "'a__b%' escape '_'")

  private def likeColumns: String =
    likePatterns.zipWithIndex.map { case (p, i) => s"s like $p as r$i" }.mkString(", ")

  test("like với mẫu hằng sau khi bộ tối ưu đơn giản hoá, ANSI và LEGACY") {
    withEachAnsiMode {
      checkNative(s"select id, $likeColumns from likes")
    }
  }

  test("like với mẫu hằng khi tắt đơn giản hoá, gồm ký tự thoát tự chọn") {
    withEachAnsiMode {
      checkNative(s"select id, $likeColumns from likes", keepLike)
      checkNative(s"select id, $likeColumns from likes", keepLike, noWholeStage, batch(3))
    }
  }

  test("like trong Filter và not like") {
    Seq("s like '%a_c%'", "s not like 'a_%'", "s like '_' or s like '%!%%' escape '!'")
      .foreach { condition =>
        checkNative(s"select id from likes where $condition", keepLike, batch(5))
      }
  }

  test("like với mẫu là cột do Spark chạy") {
    withEachAnsiMode {
      checkFallback("select id, s like t as r, s like t escape '!' as e from likecols",
        FallbackReason.EXPRESSION)
    }
  }

  test("like với mẫu cột sai ký tự thoát báo đúng lỗi, từng dòng") {
    withEachAnsiMode {
      (0 until 6).foreach { id =>
        checkPartlyNative(s"select id, s like t as r from badlike where id = $id",
          FallbackReason.EXPRESSION)
      }
    }
  }

  test("like với mẫu hằng sai ký tự thoát báo đúng lỗi") {
    Seq("'a!b' escape '!'", "'abc!' escape '!'").foreach { pattern =>
      withEachAnsiMode {
        checkEither(s"select id, s like $pattern as r from onelike", keepLike)
      }
    }
  }

  test("ilike được đổi thành like trên lower") {
    checkNative("select id, s ilike 'A_C%' as a, s ilike '%VIỆT' as b, s ilike '%σ' as c " +
      "from likes", keepLike)
  }

  // 8. Ghép nhiều hàm.

  private val composed: Seq[String] = Seq(
    "select id, upper(trim(substring(s, 2, 5))) as r, length(concat(s, s)) as n from strs",
    "select id, lpad(reverse(lower(s)), length(s) + 2, '*') as r from strs",
    "select id, coalesce(nullif(trim(s), ''), 'rỗng') as r from strs",
    "select id, case when s like '%a%' then replace(s, 'a', upper(s)) else s end as r from strs",
    "select id from strs where length(upper(s)) > 3 and startswith(lower(s), 'a')",
    "select id, substring(s, instr(s, ' '), ascii(s) % 5) as r from strs where s is not null",
    "select id, if(octet_length(s) > length(s), reverse(s), repeat(s, 2)) as r from strs")

  composed.zipWithIndex.foreach { case (query, i) =>
    test(s"ghép nhiều hàm chuỗi, câu $i") {
      withEachAnsiMode {
        checkNative(query)
        checkNative(query, noWholeStage, batch(2))
      }
    }
  }

  test("chuỗi hơn 100 KB qua các hàm chuỗi") {
    checkNative("select id, upper(s) as u, reverse(s) as r, replace(s, 'abc', 'đ') as x, " +
      "substring(s, -20) as t, length(s) as n, instr(s, 'XYZ') as i from big", batch(4))
    checkNative("select id, concat(s, s) as c, concat_ws('|', s, s) as w from big")
  }

  // 9. Thứ tự tính: con đứng sau một đối số null không được báo lỗi.

  private val failing = "10 % z"
  private val failingText = s"cast($failing as string)"

  private val ordered: Seq[String] = Seq(
    s"substring(s, $failing, 2)",
    s"substring(s, 1, $failing)",
    s"lpad(s, $failing + 5, t)",
    s"rpad(s, 5, $failingText)",
    s"repeat(s, $failing)",
    s"locate(t, s, $failing)",
    s"locate($failingText, s, 1)",
    s"concat(s, $failingText)",
    s"concat($failingText, s)",
    s"concat(s, t, $failingText)",
    s"concat_ws(s, t, $failingText)",
    s"replace(s, t, $failingText)",
    s"contains(s, $failingText)",
    s"startswith($failingText, s)",
    s"instr(s, $failingText)",
    s"trim(both $failingText from s)",
    s"length(repeat(t, $failing))")

  ordered.foreach { expr =>
    test(s"ANSI và LEGACY, thứ tự tính của $expr") {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        checkNative(s"select id, $expr as r from errs where z is null or z <> 0")
        (0 until 12).filter(_ % 3 == 0).foreach { id =>
          checkNative(s"select id, $expr as r from errs where id = $id")
        }
      }
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
        checkNative(s"select id, $expr as r from errs")
      }
    }
  }

  test("ANSI, hàm chuỗi trong Filter chỉ báo lỗi ở dòng Spark tính tới") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val condition = s"length(substring(s, 1, $failing)) > 0"
      checkNative(s"select id from errs where z <> 0 and $condition")
      checkNative(s"select id from errs where s is null and $condition")
      checkNative(s"select id from errs where id = 6 and $condition")
    }
  }

  // 10. Phần do Spark chạy.

  Seq("spark_only(s)", "s rlike '(?=a)b'", "regexp_replace(s, 'a(?!b)', 'b')")
    .foreach { expr =>
    test(s"hàm chưa hỗ trợ $expr do Spark chạy") {
      registerSparkOnly()
      checkFallback(s"select id, $expr as r from strs", FallbackReason.EXPRESSION)
    }
  }

  Seq("substring(x, 2, 2)", "reverse(x)", "lpad(x, 5, y)", "rpad(x, 5)", "contains(x, y)",
    "startswith(x, y)", "endswith(x, y)")
    .foreach { expr =>
    test(s"hàm chuỗi trên BINARY $expr chạy bằng Rust") {
      checkNative(s"select id, $expr as r from bins")
    }
  }

  Seq("c like 'a%b_'", "ascii(c)").foreach { expr =>
    test(s"collation khác nhị phân $expr do Spark chạy") {
      checkFallback(s"select id, $expr as r from coll", FallbackReason.COLLATION)
    }
  }

  test("hàm chuỗi có bản Rust riêng cho collation") {
    // LIKE có phần trăm ở cuối được Spark đổi thành startswith
    Seq("upper(c)", "lower(c)", "contains(c, 'A')", "replace(c, 'a', 'x')", "instr(c, 'A')",
      "c like 'a%'", "length(c)", "trim(c)", "substring(c, 1, 2)", "concat(c, 'x')",
      "concat_ws(',', c)", "lpad(c, 3, 'x')", "reverse(c)", "repeat(c, 2)")
      .foreach(expr => checkNative(s"select id, $expr as r from coll"))
    Seq("upper(s collate utf8_lcase)", "contains(s collate utf8_lcase, 'A')")
      .foreach(expr => checkNative(s"select id, $expr as r from plain"))
    checkFallback("select id, replace(s collate unicode_ci, 'a', 'x') as r from plain",
      FallbackReason.COLLATION)
  }
}
